//! Word search over text an app stores in rDB (ADR-rdb-0030).
//!
//! The app writes a document's text with [`text_put`] and removes it with [`text_delete`], in the
//! transaction that writes or removes its own row. [`Search::query`] answers with document ids.
//!
//! The word index is a copy, in memory, on the node that owns the workspace. A write never
//! touches it. **Each search first catches the index up with the stored text**, so a crash, a
//! direct delete, a write with an unknown outcome and a rebuild are all the same step, and every
//! write acknowledged before a search started is in its answer (unless
//! [`Answer::recovery_mode`]).
//!
//! Nothing here logs a text, an id or a query's words.
#![deny(missing_docs)]
#![forbid(unsafe_code)]

mod index;

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use bytes::Bytes;
use rdb_api::{
    ApiError, AsyncDb, ErrorKind, Look, ObjectEntry, PartitionId, ScopedDb, ScopedDelete,
    ScopedWrite, MAX_PAGE, MAX_VALUE,
};
use tokio::sync::{OwnedMutexGuard, OwnedSemaphorePermit, Semaphore};

use index::{Changed, WorkspaceIndex};

/// What every stored text's object id starts with: `0xFF`, `fts`, and the layout number. No UTF-8
/// id holds `0xFF`, so an app's own text ids never meet it. Ids that start `\xFFfts` are reserved.
pub const TEXT_PREFIX: &[u8] = b"\xFFfts1";
/// The most stored texts one workspace may have.
pub const MAX_DOCUMENTS: usize = 10_000;
/// The most text one workspace may have, in bytes.
pub const MAX_TEXT_BYTES: usize = 64 * 1024 * 1024;
/// The most the open indexes of one [`Search`] count for together. Each counts 64 KiB, and for each
/// document its text, its id twice and 256 bytes. Past it the least recently used are dropped, and
/// rebuilt when next searched.
///
/// It is an estimate of memory, not a hard limit. Measured, short texts hold at most 1.1 times what
/// they count for, and texts of 4 KB whose words are all different 1.6 times. It leaves out the
/// up to 15 MB that index work uses while it runs, one at a time. And an index a call is using is
/// never dropped, so many calls at once can go over it.
pub const MAX_OPEN_BYTES: usize = 256 * 1024 * 1024;
/// The longest query, in bytes.
pub const MAX_QUERY_BYTES: usize = 1_024;
/// The most hits one query answers.
pub const MAX_HITS: usize = 100;

/// Read by each search for the partition's position, and never written.
const PROBE_ID: &[u8] = b"\xFFfts0";
/// The most text one batch reads before it is indexed.
const MAX_BATCH_BYTES: usize = 8 * 1024 * 1024;
/// The texts a call reads before its deadline can stop it. Listing the ids alone can take longer
/// than a short deadline, and a call that then read one text would need a call per document.
const MIN_FETCHED: usize = 100;
/// What an open index counts for in [`MAX_OPEN_BYTES`] before its first document.
const MIN_CHARGE: usize = 64 * 1024;

/// The object id that holds the text of `document`, in the document's own workspace. A document
/// id is at most `MAX_SCOPED_ID` less 5 bytes (880); a write of a longer one is `TOO_LARGE`.
#[must_use]
pub fn text_key(document: &[u8]) -> Bytes {
    Bytes::from([TEXT_PREFIX, document].concat())
}

/// The write that stores `text` for `document`: put it in the transaction that writes the row.
#[must_use]
pub fn text_put(document: &[u8], text: &str, if_version: Option<u64>) -> ScopedWrite {
    ScopedWrite {
        id: text_key(document),
        value: Bytes::copy_from_slice(text.as_bytes()),
        if_version,
    }
}

/// The delete that removes the text of `document`: put it in the transaction that deletes the
/// row ([`ScopedDb::txn_with_deletes`]).
#[must_use]
pub fn text_delete(document: &[u8], if_version: Option<u64>) -> ScopedDelete {
    ScopedDelete {
        id: text_key(document),
        if_version,
    }
}

/// One document that matches.
#[derive(Debug, Clone, PartialEq)]
pub struct Hit {
    /// The document id, as [`text_put`] took it.
    pub id: Bytes,
    /// The version of the text that matched.
    pub version: u64,
    /// How well it matches. Comparable inside one answer only.
    pub score: f32,
}

/// What [`Search::query`] found.
#[derive(Debug, Clone, PartialEq)]
pub struct Answer {
    /// The matches, best score first, at most the call's `limit`.
    pub hits: Vec<Hit>,
    /// Every document that matches. More than `hits` means the limit cut them.
    pub matched: usize,
    /// The documents in the index now.
    pub documents: usize,
    /// The stored texts this call read. 0: none had changed.
    pub fetched: usize,
    /// The documents this call dropped, because they are no longer stored.
    pub removed: usize,
    /// This call started from an empty index.
    pub rebuilt: bool,
    /// The values stored under [`TEXT_PREFIX`] that are not UTF-8 text. They match nothing.
    pub unreadable: usize,
    /// Read from a recovery read-only copy, which may lack the newest writes: as
    /// [`rdb_api::ReadOk::recovery_mode`].
    pub recovery_mode: bool,
}

/// Why [`Search::query`] did not answer. It never gives part of an answer as if it were all.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SearchError {
    /// No node in this process leads the workspace's partition, or it stopped leading it during
    /// the call. Ask [`AsyncDb::route`] for the owner and send the search there.
    #[error("no node in this process owns partition {}", partition.0)]
    NotOwner {
        /// The partition.
        partition: PartitionId,
    },
    /// The deadline passed before the index had caught up. Call again: what this call indexed is
    /// kept.
    #[error("the index is still catching up; it holds {documents} documents; call again")]
    Behind {
        /// The documents in the index now, or 0 when the call was still waiting for the
        /// workspace's turn.
        documents: usize,
    },
    /// The workspace holds more than [`MAX_DOCUMENTS`] texts or [`MAX_TEXT_BYTES`] of text.
    #[error(
        "the workspace is too large to search: at least {documents} documents and {text_bytes} \
         bytes of text, over {MAX_DOCUMENTS} documents or {MAX_TEXT_BYTES} bytes"
    )]
    WorkspaceTooLarge {
        /// The texts counted when the call stopped. There may be more.
        documents: usize,
        /// The text bytes counted when the call stopped. There may be more.
        text_bytes: usize,
    },
    /// The query itself is refused.
    #[error("{0}")]
    Query(&'static str),
    /// An rDB read was refused: follow [`ApiError::retry`].
    #[error(transparent)]
    Rdb(#[from] ApiError),
    /// The index failed and was dropped. Call again: it is rebuilt.
    #[error("index: {0}")]
    Index(String),
}

/// Word search over the texts stored in one [`AsyncDb`]. Keep one per `AsyncDb`, for as long as
/// it is open; share it by reference or in an `Arc`. Drop it before [`AsyncDb::shutdown`].
pub struct Search {
    db: AsyncDb,
    limits: Limits,
    open: Mutex<OpenIndexes>,
    /// One permit covers one page of ids, or one batch of texts and its commit, so all catch-ups
    /// together have one call on rDB in flight and one index writer, and tenants take turns.
    work: Arc<Semaphore>,
    /// Test-only: run once, after a query has searched and before it checks the owner again.
    #[cfg(test)]
    before_answer: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

/// The limits a [`Search`] keeps to: the constants above, or smaller ones in a crate test.
#[derive(Clone, Copy)]
struct Limits {
    documents: usize,
    text_bytes: usize,
    open_bytes: usize,
    batch_bytes: usize,
    page: usize,
}

const LIMITS: Limits = Limits {
    documents: MAX_DOCUMENTS,
    text_bytes: MAX_TEXT_BYTES,
    open_bytes: MAX_OPEN_BYTES,
    batch_bytes: MAX_BATCH_BYTES,
    page: MAX_PAGE,
};

/// The place of one workspace's index. `None` before the first catch-up, and after a failure
/// dropped the index.
type Slot = Arc<tokio::sync::Mutex<Option<WorkspaceIndex>>>;

/// The open indexes, by scope and workspace.
#[derive(Default)]
struct OpenIndexes {
    /// By [`rdb_api::Scope::prefix`], which no two workspaces of any two scopes share.
    indexes: BTreeMap<Vec<u8>, OpenIndex>,
    /// Counts the queries, for [`OpenIndex::used`].
    queries: u64,
}

impl OpenIndexes {
    /// The slot of the index under `key`, made when there is none, and its charge.
    fn open(&mut self, key: &[u8]) -> (Slot, Arc<AtomicUsize>) {
        self.queries += 1;
        let used = self.queries;
        let index = self
            .indexes
            .entry(key.to_vec())
            .or_insert_with(|| OpenIndex {
                slot: Arc::default(),
                charge: Arc::new(AtomicUsize::new(MIN_CHARGE)),
                used,
            });
        index.used = used;
        (Arc::clone(&index.slot), Arc::clone(&index.charge))
    }

    /// Take out the index under `key` when it holds nothing, then the least recently used ones
    /// until the rest fit `max_bytes`. Never one in use.
    fn close_unused(&mut self, key: &[u8], max_bytes: usize) -> Vec<OpenIndex> {
        let empty = self.indexes.get(key).is_some_and(|index| {
            index.idle()
                && index
                    .slot
                    .try_lock()
                    .is_ok_and(|slot| slot.as_ref().is_none_or(WorkspaceIndex::is_empty))
        });
        let mut closed = Vec::new();
        if empty {
            closed.extend(self.indexes.remove(key));
        }
        let mut total: usize = self.indexes.values().map(OpenIndex::charge).sum();
        while total > max_bytes {
            let Some(oldest) = self
                .indexes
                .iter()
                .filter(|(_, index)| index.idle())
                .min_by_key(|(_, index)| index.used)
                .map(|(key, _)| key.clone())
            else {
                break;
            };
            let evicted = self.indexes.remove(&oldest);
            total -= evicted.as_ref().map_or(0, OpenIndex::charge);
            closed.extend(evicted);
            tracing::debug!(
                open = self.indexes.len(),
                open_bytes = total,
                "search_evicted"
            );
        }
        closed
    }
}

/// One workspace's index, and what the others need to know of it without its lock.
struct OpenIndex {
    slot: Slot,
    /// What it counts for in [`MAX_OPEN_BYTES`].
    charge: Arc<AtomicUsize>,
    /// The number of the last query that used it.
    used: u64,
}

impl OpenIndex {
    /// Whether no query, and no index work a dropped query left running, is using it. True only
    /// under the lock of [`Search::open`], where the slot's `Arc` is cloned.
    fn idle(&self) -> bool {
        Arc::strong_count(&self.slot) == 1
    }

    fn charge(&self) -> usize {
        self.charge.load(Ordering::Relaxed)
    }
}

/// A workspace's index, locked for one query.
struct Held {
    slot: OwnedMutexGuard<Option<WorkspaceIndex>>,
    charge: Arc<AtomicUsize>,
}

impl Held {
    fn index(&self) -> &WorkspaceIndex {
        self.slot
            .as_ref()
            .expect("filled before use; index work that fails ends the query")
    }

    /// Run `work` on the index, off the async workers. The lock and the permit go with it, so a
    /// caller that is dropped frees neither while the work still runs. The index is put back only
    /// when `work` succeeds: after an error or a panic its words and its list of documents may
    /// differ, so it is dropped.
    async fn run<T: Send + 'static>(
        mut self,
        permit: Option<OwnedSemaphorePermit>,
        work: impl FnOnce(&mut WorkspaceIndex) -> Result<T, SearchError> + Send + 'static,
    ) -> Result<(Self, T), SearchError> {
        let ran = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let mut index = self
                .slot
                .take()
                .expect("filled before use; index work that fails ends the query");
            let done = work(&mut index)?;
            self.charge
                .store(MIN_CHARGE + index.charge(), Ordering::Relaxed);
            *self.slot = Some(index);
            Ok((self, done))
        });
        ran.await
            .unwrap_or_else(|_| Err(SearchError::Index("its task did not finish".to_owned())))
    }
}

/// How long a query may take.
#[derive(Clone, Copy)]
struct Clock {
    started: Instant,
    deadline: Duration,
}

impl Clock {
    fn passed(&self) -> bool {
        self.started.elapsed() >= self.deadline
    }

    /// `turn`, or `None` when the deadline passes first. A turn that is free is taken even after
    /// the deadline, so a call always gets some work done.
    async fn wait<T>(&self, turn: impl Future<Output = T>) -> Option<T> {
        let left = self.deadline.saturating_sub(self.started.elapsed());
        tokio::time::timeout(left, turn).await.ok()
    }
}

/// What one catch-up did.
#[derive(Default)]
struct Caught {
    fetched: usize,
    removed: usize,
}

/// One workspace, as one query reads it.
struct Workspace<'a> {
    tenant: &'a ScopedDb,
    group: u64,
    partition: PartitionId,
    clock: Clock,
}

impl Workspace<'_> {
    /// What is stored at `entry` now, a listed text whose version the index does not hold.
    /// `None`: nothing any more.
    async fn fetch(&self, entry: &ObjectEntry) -> Result<Option<Changed>, SearchError> {
        // A copy: a slice would keep the listed id's whole allocation while the index is open.
        let id = Bytes::copy_from_slice(&document_of(&entry.id));
        match self.tenant.get(self.group, entry.id.clone()).await {
            Ok(got) => Ok(got.value.map(|(version, bytes)| Changed {
                id,
                version,
                text: String::from_utf8(bytes.into()).ok(),
            })),
            // Not a byte string: another document, or a map, set, list or blob.
            Err(refused) if refused.kind == ErrorKind::InvalidArgument => Ok(Some(Changed {
                id,
                version: entry.version,
                text: None,
            })),
            Err(refused) => Err(refused.into()),
        }
    }
}

/// The document id in a listed text's object id.
fn document_of(object: &Bytes) -> Bytes {
    object.slice(TEXT_PREFIX.len()..)
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    // Every change under these locks is one map operation, so a panic leaves nothing half done.
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Search {
    /// Search over the texts stored in `db`. It opens no index until a query needs one.
    #[must_use]
    pub fn new(db: AsyncDb) -> Self {
        Self {
            db,
            limits: LIMITS,
            open: Mutex::default(),
            work: Arc::new(Semaphore::new(1)),
            #[cfg(test)]
            before_answer: Mutex::default(),
        }
    }

    /// The documents of `workspace` that hold every word of `words`, best `limit` first. A word
    /// is a run of letters and digits, in any case. There is no query syntax and no stemming.
    ///
    /// It catches the workspace's index up first: the first query after a restart, an owner
    /// change or an eviction reads every text of the workspace. `deadline` bounds the wait for a
    /// turn, and then the reading of texts. A call past it still lists the ids it must check and
    /// reads up to 100 texts, so calling again always gets further, however short it is.
    /// Dropping the future is safe.
    ///
    /// # Errors
    ///
    /// [`SearchError`]. `Rdb` with `INVALID_ARGUMENT` for a `tenant` made by another [`AsyncDb`].
    pub async fn query(
        &self,
        tenant: &ScopedDb,
        workspace: u64,
        words: &str,
        limit: usize,
        deadline: Duration,
    ) -> Result<Answer, SearchError> {
        let clock = Clock {
            started: Instant::now(),
            deadline,
        };
        if words.len() > MAX_QUERY_BYTES {
            return Err(SearchError::Query("the query is over 1024 bytes"));
        }
        if !(1..=MAX_HITS).contains(&limit) {
            return Err(SearchError::Query("the limit is not 1 to 100"));
        }
        let words = index::words(words);
        if words.is_empty() {
            return Err(SearchError::Query("the query has no word"));
        }
        if !tenant.is_of(&self.db) {
            return Err(ApiError::invalid(
                "the tenant handle was made by another AsyncDb than this Search",
            )
            .into());
        }
        let workspace = Workspace {
            tenant,
            group: workspace,
            partition: self.db.db().partition_of(tenant.affinity(workspace)),
            clock,
        };
        let key = tenant.scope().prefix(workspace.group);
        let answer = self.answer(&key, &workspace, words, limit).await;
        let closed = lock(&self.open).close_unused(&key, self.limits.open_bytes);
        // Freed here, after the lock: a full index is many allocations.
        drop(closed);
        match &answer {
            Ok(answer) => tracing::debug!(
                partition = workspace.partition.0,
                fetched = answer.fetched,
                removed = answer.removed,
                rebuilt = answer.rebuilt,
                documents = answer.documents,
                unreadable = answer.unreadable,
                matched = answer.matched,
                "search_answered"
            ),
            Err(error) => tracing::debug!(
                partition = workspace.partition.0,
                reason = reason(error),
                "search_refused"
            ),
        }
        answer
    }

    async fn answer(
        &self,
        key: &[u8],
        workspace: &Workspace<'_>,
        words: Vec<String>,
        limit: usize,
    ) -> Result<Answer, SearchError> {
        let partition = workspace.partition;
        let (slot, charge) = lock(&self.open).open(key);
        let Some(slot) = workspace.clock.wait(slot.lock_owned()).await else {
            return Err(SearchError::Behind { documents: 0 });
        };
        let mut held = Held { slot, charge };

        let token = self
            .db
            .db()
            .ownership(partition)
            .ok_or(SearchError::NotOwner { partition })?
            .token;
        let probe = workspace
            .tenant
            .read(workspace.group, Bytes::from_static(PROBE_ID), Look::Doc)
            .await?;
        // Read before the walk: a write during the walk moves it, so the next query looks again.
        let position = (probe.generation, probe.at);

        let rebuilt = held.slot.as_ref().is_none_or(|index| index.token != token);
        if rebuilt {
            *held.slot = Some(WorkspaceIndex::new(token)?);
        }
        let current = held.index().caught_up == Some(position);
        tracing::debug!(
            partition = partition.0,
            token = %token,
            generation = position.0 .0,
            at = position.1 .0,
            rebuilt,
            current,
            "search_catch_up"
        );
        let mut caught = Caught::default();
        if !current {
            held = self.catch_up(workspace, held, &mut caught).await?;
        }
        let (mut held, (hits, matched)) = held
            .run(None, move |index| {
                index.caught_up = Some(position);
                index.search(&words, limit)
            })
            .await?;
        #[cfg(test)]
        if let Some(step) = lock(&self.before_answer).take() {
            step();
        }
        if !self.db.db().still_owner(partition, token) {
            *held.slot = None;
            return Err(SearchError::NotOwner { partition });
        }
        let index = held.index();
        Ok(Answer {
            hits,
            matched,
            documents: index.documents(),
            fetched: caught.fetched,
            removed: caught.removed,
            rebuilt,
            unreadable: index.unreadable(),
            recovery_mode: probe.recovery_mode,
        })
    }

    /// Make the index hold what is stored: walk the workspace's texts by id and version, read
    /// each one the index does not hold at that version, and drop each one that is gone.
    async fn catch_up(
        &self,
        workspace: &Workspace<'_>,
        mut held: Held,
        caught: &mut Caught,
    ) -> Result<Held, SearchError> {
        // The last document id of the page before: this page's range starts after it.
        let mut after: Option<Bytes> = None;
        let (mut documents, mut text_bytes) = (0, 0);
        for page_number in 1_u32.. {
            let permit = self.turn(workspace, &held).await?;
            let page = workspace
                .tenant
                .list(
                    workspace.group,
                    Bytes::from_static(TEXT_PREFIX),
                    after.as_ref().map(|id| text_key(id)),
                    self.limits.page,
                )
                .await?;
            drop(permit);

            // Through the page's last id, or to the end of the prefix when no page follows.
            let last = page.next.as_ref().map(document_of);
            let stored: BTreeSet<Bytes> = page.entries.iter().map(|e| document_of(&e.id)).collect();
            let mut gone: Vec<Bytes> = held
                .index()
                .ids_between(after.as_ref(), last.as_ref())
                .filter(|id| !stored.contains(*id))
                .cloned()
                .collect();
            documents += stored.len();
            let mut stale = Vec::new();
            for entry in page.entries {
                match held.index().len_at(&document_of(&entry.id), entry.version) {
                    Some(len) => text_bytes += len,
                    None => stale.push(entry),
                }
            }
            tracing::debug!(
                partition = workspace.partition.0,
                page = page_number,
                listed = stored.len(),
                stale = stale.len(),
                gone = gone.len(),
                last = last.is_none(),
                "search_page"
            );
            if documents > self.limits.documents || text_bytes > self.limits.text_bytes {
                return Err(SearchError::WorkspaceTooLarge {
                    documents,
                    text_bytes,
                });
            }

            let mut stale = stale.into_iter().peekable();
            while stale.peek().is_some() || !gone.is_empty() {
                let permit = self.turn(workspace, &held).await?;
                let (mut changed, mut batch_bytes) = (Vec::new(), 0);
                let mut late = false;
                let started = Instant::now();
                // A page is at most 1,000 texts. Stop while one more of any size still fits.
                while batch_bytes + MAX_VALUE <= self.limits.batch_bytes {
                    if caught.fetched >= MIN_FETCHED
                        && workspace.clock.passed()
                        && stale.peek().is_some()
                    {
                        late = true;
                        break;
                    }
                    let Some(entry) = stale.next() else { break };
                    let Some(text) = workspace.fetch(&entry).await? else {
                        gone.push(document_of(&entry.id));
                        continue;
                    };
                    caught.fetched += 1;
                    let len = text.text.as_ref().map_or(0, String::len);
                    batch_bytes += len;
                    text_bytes += len;
                    if text_bytes > self.limits.text_bytes {
                        return Err(SearchError::WorkspaceTooLarge {
                            documents,
                            text_bytes,
                        });
                    }
                    changed.push(text);
                }
                let (fetched, gone) = (changed.len(), std::mem::take(&mut gone));
                let read = started.elapsed();
                let removed;
                (held, removed) = held
                    .run(Some(permit), move |index| index.apply(&gone, changed))
                    .await?;
                caught.removed += removed;
                tracing::debug!(
                    partition = workspace.partition.0,
                    page = page_number,
                    fetched,
                    batch_bytes,
                    removed,
                    documents = held.index().documents(),
                    late,
                    read_us = read.as_micros(),
                    commit_us = (started.elapsed() - read).as_micros(),
                    "search_batch"
                );
                if late {
                    return Err(SearchError::Behind {
                        documents: held.index().documents(),
                    });
                }
            }
            if last.is_none() {
                break;
            }
            after = last;
        }
        Ok(held)
    }

    /// The permit for one page or one batch, or `Behind` when the deadline passes first.
    async fn turn(
        &self,
        workspace: &Workspace<'_>,
        held: &Held,
    ) -> Result<OwnedSemaphorePermit, SearchError> {
        workspace
            .clock
            .wait(Arc::clone(&self.work).acquire_owned())
            .await
            .map(|permit| permit.expect("the semaphore is never closed"))
            .ok_or_else(|| SearchError::Behind {
                documents: held.index().documents(),
            })
    }
}

/// The error's name, for the log: its text may carry an id.
fn reason(error: &SearchError) -> &'static str {
    match error {
        SearchError::NotOwner { .. } => "not_owner",
        SearchError::Behind { .. } => "behind",
        SearchError::WorkspaceTooLarge { .. } => "workspace_too_large",
        SearchError::Query(_) => "query",
        SearchError::Rdb(_) => "rdb",
        SearchError::Index(_) => "index",
    }
}

#[cfg(test)]
mod tests;
