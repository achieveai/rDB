//! Word search over text an app stores in rDB (ADR-rdb-0030).
//!
//! One user's texts are one workspace of the user's scope, a **space**. In it documents belong to
//! groups, such as conversations. The app stores them with [`push`] and removes a group with
//! [`delete_group`]. [`Search::query`] finds the documents that hold every word of a typed
//! question. [`Search::recall`] finds what fits a whole message. Both answer with document ids: the
//! group, then the rest the app chose.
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
mod stored;

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::hash::{BuildHasher as _, Hasher as _};
use std::ops::RangeInclusive;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use bytes::Bytes;
use rdb_api::{
    ApiError, AsyncDb, ErrorKind, Look, OwnerToken, PartitionId, ScopedDb, ScopedPutError, Seen,
    Value, VersionPage, MAX_PAGE, MAX_VALUE,
};
use tokio::sync::{OwnedMutexGuard, OwnedSemaphorePermit, Semaphore};

use index::{Changed, Found, GroupState, WorkspaceIndex};
use stored::{facts_key, group_of, text_key, MARKER_ID};

pub use stored::{
    delete_group, push, Deleted, Document, Group, PushError, Record, FACTS_PREFIX, MAX_PUSHED,
    MAX_TAGS, MAX_TAG_BYTES, TEXT_PREFIX,
};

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
/// The longest message [`Search::recall`] takes, in bytes.
pub const MAX_MESSAGE_BYTES: usize = 16 * 1024;
/// The most hits one query answers.
pub const MAX_HITS: usize = 100;

/// The most text one batch reads before it is indexed.
const MAX_BATCH_BYTES: usize = 8 * 1024 * 1024;
/// The texts a call reads before its deadline can stop it. Listing the ids alone can take longer
/// than a short deadline, and a call that then read one text would need a call per document.
const MIN_FETCHED: usize = 100;
/// What an open index counts for in [`MAX_OPEN_BYTES`] before its first document.
const MIN_CHARGE: usize = 64 * 1024;
/// The most documents one read of a recall's last look asks for, beside the facts of their groups.
const CHECKED_AT_ONCE: usize = 100;
/// How long a call that rDB had no room for waits before it asks again, in milliseconds.
const NO_ROOM: RangeInclusive<u64> = 1..=10;

/// One document that matches.
#[derive(Debug, Clone, PartialEq)]
pub struct Hit {
    /// The document id: its [`Group`], then its [`Document::rest`].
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
    /// The stored texts that this program cannot read, or whose group has no facts it can read.
    /// They match nothing. A removed one is not counted.
    pub unreadable: usize,
    /// Read from a recovery read-only copy, which may lack the newest writes: as
    /// [`rdb_api::ReadOk::recovery_mode`].
    pub recovery_mode: bool,
}

/// What [`Search::recall`] looks for.
#[derive(Debug, Clone, Copy)]
pub struct Ask<'a> {
    /// What the user said: one message, in their own words.
    pub said: &'a str,
    /// The most groups to answer, 1 to 100. 10 is usual.
    pub limit: usize,
}

/// What [`Search::recall`] found.
#[derive(Debug, Clone, PartialEq)]
pub struct Recalled {
    /// The best document of each group that fits, best first. Often none.
    pub hits: Vec<Hit>,
    /// The documents in the index now.
    pub documents: usize,
    /// The stored texts this call read to catch up.
    pub fetched: usize,
    /// As [`Answer::unreadable`].
    pub unreadable: usize,
    /// How long the last look at the store took, that each hit is still there.
    pub check: Duration,
    /// As [`Answer::recovery_mode`].
    pub recovery_mode: bool,
}

/// Why [`Search::query`] or [`Search::recall`] did not answer. It never gives part of an answer as if it were all.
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
    /// An rDB read was refused: follow [`ApiError::retry`]. `OVERLOADED` only after the search had
    /// tried again until its deadline.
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

    fn index_mut(&mut self) -> &mut WorkspaceIndex {
        self.slot
            .as_mut()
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

/// What rDB answered to a call it refused: a read's error, or a write's.
trait Refused {
    fn error(&self) -> &ApiError;
}

impl Refused for ApiError {
    fn error(&self) -> &ApiError {
        self
    }
}

impl Refused for ScopedPutError {
    fn error(&self) -> &ApiError {
        &self.error
    }
}

/// How long a call may take.
#[derive(Clone, Copy)]
struct Clock {
    started: Instant,
    deadline: Duration,
}

impl Clock {
    fn start(deadline: Duration) -> Self {
        Self {
            started: Instant::now(),
            deadline,
        }
    }

    fn left(&self) -> Duration {
        self.deadline.saturating_sub(self.started.elapsed())
    }

    fn passed(&self) -> bool {
        self.started.elapsed() >= self.deadline
    }

    /// `turn`, or `None` when the deadline passes first. A turn that is free is taken even after
    /// the deadline, so a call always gets some work done.
    async fn wait<T>(&self, turn: impl Future<Output = T>) -> Option<T> {
        tokio::time::timeout(self.left(), turn).await.ok()
    }

    /// What `call` answers. rDB lets a few calls wait on a partition, and refuses more as
    /// `OVERLOADED`, with nothing written. Such a call is made again after a short random wait, as
    /// long as that ends before the deadline. Every call this crate makes on rDB goes through here,
    /// except the resend of a write that may have landed.
    async fn admitted<T, E: Refused, F>(&self, call: impl Fn() -> F) -> Result<T, E>
    where
        F: Future<Output = Result<T, E>>,
    {
        loop {
            let refused = match call().await {
                Err(refused) => refused,
                done => return done,
            };
            let error = refused.error();
            // `retry_after`: when there can be room, if rDB knows it.
            let wait = random(NO_ROOM) + error.retry_after.unwrap_or_default();
            let again = error.kind == ErrorKind::Overloaded && error.no_mutation;
            if !again || wait >= self.left() {
                return Err(refused);
            }
            tokio::time::sleep(wait).await;
        }
    }
}

/// A random time of `millis`, so that callers who met do not meet again.
fn random(millis: RangeInclusive<u64>) -> Duration {
    let random = std::hash::RandomState::new().build_hasher().finish();
    let (least, most) = millis.into_inner();
    Duration::from_millis(least + random % (most - least + 1))
}

/// What one catch-up did.
#[derive(Default)]
struct Caught {
    fetched: usize,
    removed: usize,
}

/// An index that has caught up, for one query.
struct Ready {
    held: Held,
    token: OwnerToken,
    caught: Caught,
    /// It started from an empty index.
    rebuilt: bool,
    recovery_mode: bool,
}

/// One workspace, as one query reads it.
struct Workspace<'a> {
    tenant: &'a ScopedDb,
    space: u64,
    partition: PartitionId,
    clock: Clock,
}

impl Workspace<'_> {
    /// What is stored now at `listed`, the object id of a text the index does not hold at
    /// `version`. `None`: nothing any more.
    async fn fetch(&self, listed: &Bytes, version: u64) -> Result<Option<Changed>, SearchError> {
        // A copy: a slice would keep the listed id's whole allocation while the index is open.
        let id = Bytes::copy_from_slice(&document_of(listed));
        let read = || self.tenant.get(self.space, listed.clone());
        match self.clock.admitted(read).await {
            Ok(got) => Ok(got.value.map(|(version, bytes)| Changed {
                id,
                version,
                found: match Record::of_text(&bytes) {
                    Record::Live { text, .. } => Found::Text(text),
                    Record::Deleted => Found::Mark,
                    Record::Plain | Record::Unreadable => Found::Unreadable,
                },
            })),
            // Not a byte string: another document, or a map, set, list or blob.
            Err(refused) if refused.kind == ErrorKind::InvalidArgument => Ok(Some(Changed {
                id,
                version,
                found: Found::Unreadable,
            })),
            Err(refused) => Err(refused.into()),
        }
    }

    /// What the stored facts of `group` say now, and their version. `None`: it has none.
    async fn facts(&self, group: &Group) -> Result<Option<(u64, GroupState)>, SearchError> {
        let read = || self.tenant.read(self.space, facts_key(group), Look::Doc);
        Ok(match self.clock.admitted(read).await {
            Ok(read) => match read.seen {
                Seen::Doc(facts) => Some((
                    facts.version,
                    match &facts.value {
                        Value::Bytes(bytes) => match Record::of_facts(bytes) {
                            Record::Live { .. } => GroupState::Live,
                            Record::Deleted => GroupState::Deleted,
                            Record::Plain | Record::Unreadable => GroupState::Unreadable,
                        },
                        _ => GroupState::Unreadable,
                    },
                )),
                _ => None,
            },
            // A map, set, list or blob. It has a version, but no use to a search: read each time.
            Err(refused) if refused.kind == ErrorKind::InvalidArgument => None,
            Err(refused) => return Err(refused.into()),
        })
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
        let clock = Clock::start(deadline);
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
        let workspace = self.workspace(tenant, workspace, clock)?;
        let key = tenant.scope().prefix(workspace.space);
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

    /// What `ask` reminds of: for each group at most its best document, best `limit` first. Any of
    /// the message's words may match, and the rare ones count most. A document needs 30% of what the
    /// message's 12 rarest known words weigh, and two of them; one is enough when the message has at
    /// most three words. Nothing fits: no hit, and no error.
    ///
    /// It catches the index up first and takes `deadline`, both as [`Self::query`]. Then it looks at
    /// the store again: a hit whose text changed or was removed, or whose group was deleted, is
    /// dropped, and the next best takes its place. **So nothing removed before that look is
    /// answered.**
    ///
    /// # Errors
    ///
    /// As [`Self::query`].
    pub async fn recall(
        &self,
        user: &ScopedDb,
        space: u64,
        ask: &Ask<'_>,
        deadline: Duration,
    ) -> Result<Recalled, SearchError> {
        let clock = Clock::start(deadline);
        if ask.said.len() > MAX_MESSAGE_BYTES {
            return Err(SearchError::Query("the message is over 16 KiB"));
        }
        if !(1..=MAX_HITS).contains(&ask.limit) {
            return Err(SearchError::Query("the limit is not 1 to 100"));
        }
        let workspace = self.workspace(user, space, clock)?;
        let key = user.scope().prefix(space);
        let words = index::words(ask.said);
        let recalled = self.recalled(&key, &workspace, words, ask.limit).await;
        let closed = lock(&self.open).close_unused(&key, self.limits.open_bytes);
        drop(closed);
        match &recalled {
            Ok(recalled) => tracing::debug!(
                partition = workspace.partition.0,
                hits = recalled.hits.len(),
                fetched = recalled.fetched,
                documents = recalled.documents,
                unreadable = recalled.unreadable,
                check_us = recalled.check.as_micros(),
                "recall_answered"
            ),
            Err(error) => tracing::debug!(
                partition = workspace.partition.0,
                reason = reason(error),
                "recall_refused"
            ),
        }
        recalled
    }

    async fn recalled(
        &self,
        key: &[u8],
        workspace: &Workspace<'_>,
        words: Vec<String>,
        limit: usize,
    ) -> Result<Recalled, SearchError> {
        let ready = self.caught_up(key, workspace).await?;
        let (mut held, mut found) = ready
            .held
            .run(None, move |index| index.recall(words))
            .await?;
        #[cfg(test)]
        if let Some(step) = lock(&self.before_answer).take() {
            step();
        }
        let started = Instant::now();
        let mut hits = Vec::new();
        // The groups that have their hit, or are no longer there.
        let mut settled = BTreeSet::new();
        while hits.len() < limit {
            // The next best ones, until as many groups as hits are missing.
            let (mut batch, mut groups) = (Vec::new(), BTreeSet::new());
            while groups.len() < limit - hits.len() && batch.len() < CHECKED_AT_ONCE {
                let Some(hit) = held.index().next_of(&mut found) else {
                    break;
                };
                let hit = hit.inspect_err(|_| *held.slot = None)?;
                let group = group_of(&hit.id).expect("only a text of a live group is indexed");
                if !settled.contains(&group) {
                    groups.insert(group);
                    batch.push((group, hit));
                }
            }
            if batch.is_empty() {
                break;
            }
            let texts = batch.iter().map(|(_, hit)| text_key(&hit.id));
            let ids: Vec<_> = texts.chain(groups.iter().map(facts_key)).collect();
            let read = || workspace.tenant.versions_of(workspace.space, &ids);
            let versions = self.led(workspace, ready.token, read).await?;
            let (texts, facts) = versions.split_at(batch.len());
            let facts: BTreeMap<_, _> = groups.iter().zip(facts).collect();
            let mut facts_read = 0;
            for ((group, hit), text) in batch.iter().zip(texts) {
                if *text != Some(hit.version) || !settled.insert(*group) {
                    continue;
                }
                let live = match facts[group] {
                    None => false,
                    Some(version) if held.index().has_facts(group, *version) => true,
                    // Every push to the group moves its facts: read what they say now.
                    Some(_) => {
                        facts_read += 1;
                        matches!(workspace.facts(group).await?, Some((_, GroupState::Live)))
                    }
                };
                if live {
                    hits.push(hit.clone());
                }
            }
            tracing::debug!(
                partition = workspace.partition.0,
                texts = batch.len(),
                groups = groups.len(),
                facts_read,
                "recall_checked"
            );
        }
        let check = started.elapsed();
        self.still_leads(workspace, ready.token, &mut held)?;
        let index = held.index();
        Ok(Recalled {
            hits,
            documents: index.documents(),
            fetched: ready.caught.fetched,
            unreadable: index.unreadable(),
            check,
            recovery_mode: ready.recovery_mode,
        })
    }

    /// `space` of `user`, for one call. Refused for a handle that another [`AsyncDb`] made.
    fn workspace<'a>(
        &self,
        user: &'a ScopedDb,
        space: u64,
        clock: Clock,
    ) -> Result<Workspace<'a>, SearchError> {
        if !user.is_of(&self.db) {
            return Err(ApiError::invalid(
                "the tenant handle was made by another AsyncDb than this Search",
            )
            .into());
        }
        Ok(Workspace {
            tenant: user,
            space,
            partition: self.db.db().partition_of(user.affinity(space)),
            clock,
        })
    }

    /// Drops the index and refuses, when this process stopped leading the partition under `token`.
    fn still_leads(
        &self,
        workspace: &Workspace<'_>,
        token: OwnerToken,
        held: &mut Held,
    ) -> Result<(), SearchError> {
        let partition = workspace.partition;
        if self.db.db().still_owner(partition, token) {
            return Ok(());
        }
        *held.slot = None;
        Err(SearchError::NotOwner { partition })
    }

    async fn answer(
        &self,
        key: &[u8],
        workspace: &Workspace<'_>,
        words: Vec<String>,
        limit: usize,
    ) -> Result<Answer, SearchError> {
        let ready = self.caught_up(key, workspace).await?;
        let (mut held, (hits, matched)) = ready
            .held
            .run(None, move |index| index.search(&words, limit))
            .await?;
        #[cfg(test)]
        if let Some(step) = lock(&self.before_answer).take() {
            step();
        }
        self.still_leads(workspace, ready.token, &mut held)?;
        let index = held.index();
        Ok(Answer {
            hits,
            matched,
            documents: index.documents(),
            fetched: ready.caught.fetched,
            removed: ready.caught.removed,
            rebuilt: ready.rebuilt,
            unreadable: index.unreadable(),
            recovery_mode: ready.recovery_mode,
        })
    }

    /// The workspace's index, locked, once it holds everything that was stored when this call
    /// looked.
    async fn caught_up(&self, key: &[u8], workspace: &Workspace<'_>) -> Result<Ready, SearchError> {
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
        let marker = || {
            let (user, id) = (workspace.tenant, Bytes::from_static(MARKER_ID));
            user.read(workspace.space, id, Look::Doc)
        };
        let probe = workspace.clock.admitted(marker).await?;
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
        held.index_mut().caught_up = Some(position);
        Ok(Ready {
            held,
            token,
            caught,
            rebuilt,
            recovery_mode: probe.recovery_mode,
        })
    }

    /// Make the index hold what is stored: read the facts of each group whose facts changed, walk
    /// the workspace's texts by id and version, read each one the index does not hold at that
    /// version, and drop each one that is gone. A text of a group that is not live is not read. One
    /// damaged after it was indexed is not noticed here; reading it is what notices.
    async fn catch_up(
        &self,
        workspace: &Workspace<'_>,
        mut held: Held,
        caught: &mut Caught,
    ) -> Result<Held, SearchError> {
        // Before the texts: whoever creates a group writes its facts first.
        self.catch_up_facts(workspace, &mut held).await?;
        // The last document id of the page before: this page's range starts after it.
        let mut after: Option<Bytes> = None;
        let (mut documents, mut text_bytes) = (0, 0);
        for page_number in 1_u32.. {
            let permit = self.turn(workspace, &held).await?;
            let from = after.as_ref().map(|id| text_key(id));
            let page = self.listed(workspace, &held, TEXT_PREFIX, from).await?;
            drop(permit);

            // Through the page's last id, or to the end of the prefix when no page follows.
            let last = page.next.as_ref().map(document_of);
            let stored: BTreeSet<Bytes> =
                page.entries.iter().map(|(id, _)| document_of(id)).collect();
            let mut gone: Vec<Bytes> = held
                .index()
                .ids_between(after.as_ref(), last.as_ref())
                .filter(|id| !stored.contains(*id))
                .cloned()
                .collect();
            documents += stored.len();
            let (mut stale, mut unread) = (Vec::new(), Vec::new());
            for (id, version) in page.entries {
                let document = document_of(&id);
                if let Some(len) = held.index().len_at(&document, version) {
                    text_bytes += len;
                } else if let Some(found) = held.index().unread(&document) {
                    unread.push(Changed {
                        id: Bytes::copy_from_slice(&document),
                        version,
                        found,
                    });
                } else {
                    stale.push((id, version));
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
            while stale.peek().is_some() || !gone.is_empty() || !unread.is_empty() {
                let permit = self.turn(workspace, &held).await?;
                let (mut changed, mut batch_bytes) = (std::mem::take(&mut unread), 0);
                let unread = changed.len();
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
                    let Some((id, version)) = stale.next() else {
                        break;
                    };
                    let Some(text) = workspace.fetch(&id, version).await? else {
                        gone.push(document_of(&id));
                        continue;
                    };
                    caught.fetched += 1;
                    let len = match &text.found {
                        Found::Text(text) => text.len(),
                        _ => 0,
                    };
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
                let (fetched, gone) = (changed.len() - unread, std::mem::take(&mut gone));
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
                    unread,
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

    /// The first part of [`Self::catch_up`]: what the stored facts of each group say.
    async fn catch_up_facts(
        &self,
        workspace: &Workspace<'_>,
        held: &mut Held,
    ) -> Result<(), SearchError> {
        let (mut stored, mut read) = (BTreeSet::new(), 0);
        let mut after: Option<Bytes> = None;
        loop {
            let _permit = self.turn(workspace, held).await?;
            let page = self.listed(workspace, held, FACTS_PREFIX, after).await?;
            for (id, version) in page.entries {
                // An id of another length is nobody's group.
                let Ok(group) = Group::try_from(&id[FACTS_PREFIX.len()..]) else {
                    continue;
                };
                stored.insert(group);
                if held.index().has_facts(&group, version) {
                    continue;
                }
                if read >= MIN_FETCHED && workspace.clock.passed() {
                    return Err(SearchError::Behind {
                        documents: held.index().documents(),
                    });
                }
                read += 1;
                match workspace.facts(&group).await? {
                    Some((version, state)) => held.index_mut().set_facts(group, version, state),
                    None => {
                        stored.remove(&group);
                    }
                }
            }
            after = page.next;
            if after.is_none() {
                break;
            }
        }
        held.index_mut().keep_groups(&stored);
        tracing::debug!(
            partition = workspace.partition.0,
            groups = stored.len(),
            read,
            "search_facts"
        );
        Ok(())
    }

    /// The next page of the object ids that start with `prefix`, and their versions.
    async fn listed(
        &self,
        workspace: &Workspace<'_>,
        held: &Held,
        prefix: &'static [u8],
        after: Option<Bytes>,
    ) -> Result<VersionPage, SearchError> {
        let (user, page) = (workspace.tenant, self.limits.page);
        let list = || {
            let prefix = Bytes::from_static(prefix);
            user.list_versions(workspace.space, prefix, after.clone(), page)
        };
        self.led(workspace, held.index().token, list).await
    }

    /// What `read`, a read of versions, answers; [`Clock::admitted`]. It has no wire form.
    async fn led<T, F>(
        &self,
        workspace: &Workspace<'_>,
        token: OwnerToken,
        read: impl Fn() -> F,
    ) -> Result<T, SearchError>
    where
        F: Future<Output = Result<T, ApiError>>,
    {
        let read = workspace.clock.admitted(read).await;
        read.map_err(|refused| self.not_led_here(workspace, token, refused))
    }

    /// A read of versions the store refused. It is answered only where the partition is led, so
    /// `NOT_PRIMARY` once this process no longer leads it is [`SearchError::NotOwner`].
    fn not_led_here(
        &self,
        workspace: &Workspace<'_>,
        token: OwnerToken,
        refused: ApiError,
    ) -> SearchError {
        let partition = workspace.partition;
        if refused.kind == ErrorKind::NotPrimary && !self.db.db().still_owner(partition, token) {
            return SearchError::NotOwner { partition };
        }
        refused.into()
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
