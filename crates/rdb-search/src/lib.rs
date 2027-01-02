//! Word search over text an app stores in rDB (ADR-rdb-0030).
//!
//! One user's texts are one workspace of the user's scope, a **space**. In it documents belong to
//! groups, such as conversations. The app stores them with [`push`], removes one with
//! [`remove_documents`], gives a group other tags with [`set_group_tags`], deletes it with
//! [`delete_group`] and opens it again with [`restore_group`]. [`Search::query`] finds what a
//! person types into a search box. [`Search::recall`] finds what fits a whole message. Both answer
//! with document ids: the group, then the rest the app chose.
//!
//! The word index is a copy, in memory, on the node that owns the workspace. A write never touches
//! it. **A search first catches the index up with the stored text**, so a crash, a write with an
//! unknown outcome and a rebuild are all the same step, and every write acknowledged before the
//! search started is in its answer (unless [`Answer::recovery_mode`]). Only a recall with
//! [`Fresh::Held`] does not wait for that.
//!
//! Each of those functions writes the space's marker and the facts of its group, and a catch-up
//! looks only where those changed. **So what a write past these functions adds or changes is seen
//! only after the next push to its group, or when the index is next loaded.** A text it deletes is
//! no longer answered, but [`Answer::matched`] and [`Answer::groups`] may count it until then.
//!
//! An index stays loaded until [`Search::unload_idle`] finds it unused. The app calls that about
//! every 30 seconds: nothing here runs by itself.
//!
//! Nothing here logs a text, an id or a query's words.
#![deny(missing_docs)]
#![forbid(unsafe_code)]

mod common;
mod index;
mod stored;

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::hash::{BuildHasher as _, Hasher as _};
use std::ops::RangeInclusive;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use bytes::Bytes;
use rdb_api::{
    ApiError, AsyncDb, ErrorKind, ListedValue, Look, OwnerToken, PartitionId, ScopedDb,
    ScopedPutError, Seen, Value, ValuePage, VersionPage, MAX_PAGE, MAX_VALUE,
};
use tokio::sync::{OwnedMutexGuard, OwnedSemaphorePermit, Semaphore};

use index::{Changed, Found, GroupState, Ranking, Text, View, Word, WorkspaceIndex};
use stored::{facts_key, text_key, MARKER_ID};

pub use stored::{
    delete_group, push, remove_documents, restore_group, set_group_tags, Deleted, Document, Group,
    PushError, Record, FACTS_PREFIX, MAX_PUSHED, MAX_TAGS, MAX_TAG_BYTES, TEXT_PREFIX,
};

/// The most stored texts one workspace may have. Those of a deleted group do not count.
pub const MAX_DOCUMENTS: usize = 100_000;
/// The most text one workspace may have, in bytes, with the texts' own tags. Counted as
/// [`MAX_DOCUMENTS`].
pub const MAX_TEXT_BYTES: usize = 256 * 1024 * 1024;
/// The most the open indexes of one [`Search`] count for together. Each counts 64 KiB, and for each
/// document its text, its id twice and 256 bytes. Past it the least recently used are dropped, and
/// rebuilt when next searched. It is a safety net: [`Search::unload_idle`] is what keeps memory low.
///
/// It is an estimate of memory, not a hard limit. Measured, short texts hold at most 1.1 times what
/// they count for, and texts of 4 KB whose words are all different 1.6 times; ordinary text holds
/// about a quarter. It leaves out the up to 15 MB that each of 8 pieces of index work uses while it
/// runs. And an index a call is using is never dropped, so many calls at once can go over it.
pub const MAX_OPEN_BYTES: usize = 8 * 1024 * 1024 * 1024;
/// The longest query, in bytes.
pub const MAX_QUERY_BYTES: usize = 1_024;
/// The longest message [`Search::recall`] takes, in bytes, and the longest text pasted into it.
pub const MAX_MESSAGE_BYTES: usize = 16 * 1024;
/// The most groups one query or recall answers.
pub const MAX_HITS: usize = 100;

/// The most text one batch reads before it is indexed. The last page of a load's batch can pass it.
const MAX_BATCH_BYTES: usize = 8 * 1024 * 1024;
/// The texts a call reads before its deadline can stop it. Listing the ids alone can take longer
/// than a short deadline, and a call that then read one text would need a call per document.
const MIN_FETCHED: usize = 100;
/// What an open index counts for in [`MAX_OPEN_BYTES`] before its first document.
const MIN_CHARGE: usize = 64 * 1024;
/// The most documents one read of the last look asks for, beside the facts of their groups.
const CHECKED_AT_ONCE: usize = 100;
/// How long an index stays loaded after the last search that used it.
const KEPT: Duration = Duration::from_secs(20 * 60);
/// How long one stays loaded that was only warmed.
const KEPT_WARM: Duration = Duration::from_secs(60);
/// How long the catch-up that a recall starts waits, so that a message and its reply share it.
const CATCH_UP_WAIT: Duration = Duration::from_secs(10);
/// The deadline of a catch-up or load nobody waits for.
const IN_BACKGROUND: Duration = Duration::from_secs(60);
/// The pages and batches, of all users together, worked on at once.
const WORKERS: usize = 8;
/// The loads that [`Search::warm`] starts, at once.
const WARMERS: usize = 2;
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

/// How well a document fits a typed question, the best first.
///
/// **About 400 everyday words do not count**, such as `the`, `work`, `new` and `help`, unless one
/// is written as a name inside a sentence, such as `Will`. So `work report` finds every text with
/// `report` as [`Self::All`]; one that also has `work` comes first. A question of only such words
/// finds them as typed, without other endings, and has no weak hits.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
#[non_exhaustive]
pub enum Fit {
    /// It holds every word that counts, or another English ending of it. In
    /// [`Search::query_while_typing`], the last word may be only the beginning of the one it holds.
    All,
    /// As `All`, but at least one of the words may be misspelled, and it holds one that is close:
    /// `recipt` finds `receipt`. Show it as a guess. One or two letters may be wrong, see
    /// [`Search::query`]. Only when no document that passes the filter is `All`.
    Guessed,
    /// It holds at least 60% of them, rounded up: 2 of 3, 3 of 4, 3 of 5. Some may be guesses.
    Most,
    /// It holds at least one of them, or a guess for one of 6 letters or more. Only when no
    /// document that passes the filter is better: show it as such, `nothing fits, this comes near`.
    /// Or below better ones that hold a guess, when it holds at least one word as typed, and no
    /// fewer than the best of them. So when the first hit is weak, all are.
    Weak,
}

/// One document that [`Search::query`] found.
#[derive(Debug, Clone, PartialEq)]
pub struct Match {
    /// As [`Hit::id`].
    pub id: Bytes,
    /// As [`Hit::version`].
    pub version: u64,
    /// How well it fits.
    pub fit: Fit,
    /// How well it matches among those of one `fit`. 0 when nothing was typed. Comparable inside
    /// one answer only.
    pub score: f32,
}

/// What [`Search::query`] found.
#[derive(Debug, Clone, PartialEq)]
pub struct Answer {
    /// The best document of each group that fits, at most the call's `limit`. By `fit`, then by
    /// `score`, then the newest first; those without a date last.
    pub hits: Vec<Match>,
    /// The documents that fit, those of `hits` with them: weak ones only as [`Fit::Weak`] says.
    /// Below a guess those can be many, when only one word was typed right.
    /// This and [`Self::groups`] are counted once, in the index as it was when it had caught up,
    /// before the store is asked about each hit. So with [`Self::behind`] both may be off.
    pub matched: usize,
    /// The groups of these documents. More than `hits` means that the limit cut them, unless
    /// [`Self::behind`].
    pub groups: usize,
    /// More than 4 of the words are in no document, or a word is close to more than 20 stored
    /// ones. The rest was not tried, so more documents may fit. **Not** set when a long query
    /// has a word that is stored but may be a mistake: that one is never tried, see
    /// [`Search::query`].
    pub guesses_cut: bool,
    /// Something was pushed, moved or removed **during the call**. So a text may be missing from
    /// `hits`, one that was pushed again too, and what was removed may still be counted.
    ///
    /// **A whole group can be missing**, also one with a text that fits and that nobody touched:
    /// when the group was moved, even from one tag that passes to another, and when its better text
    /// was removed or pushed again. Search again to see it. `false`: no change hid anything.
    pub behind: bool,
    /// The documents in the index now.
    pub documents: usize,
    /// The stored texts this call read. 0: none had changed.
    pub fetched: usize,
    /// The documents this call dropped, because they or their groups were deleted.
    pub removed: usize,
    /// This call started from an empty index.
    pub rebuilt: bool,
    /// The stored texts that this program cannot read, or whose group has no facts it can read.
    /// They match nothing. A removed one is not counted. **With [`Self::behind`] it may be no fault:**
    /// a group that was pushed for the first time while the index was loading is counted too, until
    /// the next catch-up.
    pub unreadable: usize,
    /// Read from a recovery read-only copy, which may lack the newest writes: as
    /// [`rdb_api::ReadOk::recovery_mode`].
    pub recovery_mode: bool,
}

/// Which documents a search looks through. The default is all of them. A document has its own tags
/// and those of its group.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Filter {
    /// Only what happened at this time or later, in milliseconds since 1970, as [`Document::when`].
    /// A document without a date does not pass this, nor [`Self::before`].
    pub from: Option<i64>,
    /// Only what happened earlier than this time.
    pub before: Option<i64>,
    /// A document needs one tag of each list: `[[a], [b]]` is both, `[[a, b]]` is one of them.
    pub tags: Vec<Vec<Bytes>>,
    /// And none of these tags.
    pub not_tags: Vec<Bytes>,
    /// Not the documents of these groups, such as the conversation that is going on.
    pub not_groups: Vec<Group>,
}

impl Filter {
    fn check(&self) -> Result<(), SearchError> {
        if self.tags.iter().any(Vec::is_empty) {
            return Err(SearchError::Query("a list of tags is empty"));
        }
        let ends = self.from.zip(self.before);
        if ends.is_some_and(|(from, before)| from >= before) {
            return Err(SearchError::Query("`from` is not before `before`"));
        }
        Ok(())
    }

    /// Whether each document of a group passes with the tags `now` as it did with `then`: they do
    /// not differ in a tag this filter names. When they do, only the document's own tags could
    /// tell.
    fn takes_alike(&self, then: &[Bytes], now: &[Bytes]) -> bool {
        let mut named = self.tags.iter().flatten().chain(&self.not_tags);
        named.all(|tag| then.contains(tag) == now.contains(tag))
    }
}

/// What [`Search::recall`] looks for.
#[derive(Debug, Clone, Copy)]
pub struct Ask<'a> {
    /// What the user said: one message, in their own words.
    pub said: &'a str,
    /// What they pasted into it, such as an error text, when the app can tell it apart. Empty: none.
    pub pasted: &'a str,
    /// Which documents to look through.
    pub filter: &'a Filter,
    /// The time now, in milliseconds since 1970: newer documents count more.
    pub now: i64,
    /// The most groups to answer, 1 to 100. 10 is usual.
    pub limit: usize,
    /// Whether to wait for the newest texts.
    pub fresh: Fresh,
}

/// How new the texts are that a recall looks through.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fresh {
    /// Every push acknowledged before the call. It waits until the index has caught up.
    Now,
    /// What is loaded, without a wait. When something was pushed since, the answer says
    /// [`Recalled::behind`], and a catch-up starts 10 seconds later. Nothing loaded: as
    /// [`Self::Now`].
    Held,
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
    /// Something was pushed, moved or removed that this recall did not look through. With
    /// [`Fresh::Now`]: during the call. A whole group can be missing, as in [`Answer::behind`].
    pub behind: bool,
    /// How long the last look at the store took, that each hit is still there.
    pub check: Duration,
    /// As [`Answer::recovery_mode`], when the index last caught up.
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
        /// The text bytes counted when the call stopped. There may be more. 0 when it stopped at the
        /// number of texts.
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
/// it is open; share it in an `Arc`. [`Self::close`] it and drop it before [`AsyncDb::shutdown`]. A
/// catch-up that no call waits for may still run then, for about a minute at most: shutdown is
/// refused until it has ended.
pub struct Search {
    db: AsyncDb,
    limits: Limits,
    open: Mutex<OpenIndexes>,
    /// One permit covers one page of ids, or one batch of texts and its commit, so all catch-ups
    /// together have at most [`WORKERS`] calls on rDB and index writers, and users take turns.
    work: Arc<Semaphore>,
    /// One permit covers one load that [`Self::warm`] started. Closed by [`Self::close`].
    warming: Arc<Semaphore>,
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
    /// [`CATCH_UP_WAIT`].
    wait: Duration,
}

const LIMITS: Limits = Limits {
    documents: MAX_DOCUMENTS,
    text_bytes: MAX_TEXT_BYTES,
    open_bytes: MAX_OPEN_BYTES,
    batch_bytes: MAX_BATCH_BYTES,
    page: MAX_PAGE,
    wait: CATCH_UP_WAIT,
};

/// The place of one workspace's index. `None` before the first catch-up, and after a failure
/// dropped the index.
type Slot = Arc<tokio::sync::Mutex<Option<WorkspaceIndex>>>;

/// What the calls on one workspace share without its lock.
struct Shared {
    /// What the index counts for in [`MAX_OPEN_BYTES`].
    charge: AtomicUsize,
    /// What a search reads. `None` until the first catch-up has ended.
    view: Mutex<Option<Arc<View>>>,
    /// A load that [`Search::warm`] or a recall started waits for its turn, or runs.
    warming: AtomicBool,
    /// The catch-up that a recall started waits for its time.
    catching_up: AtomicBool,
}

impl Default for Shared {
    fn default() -> Self {
        Self {
            charge: AtomicUsize::new(MIN_CHARGE),
            view: Mutex::default(),
            warming: AtomicBool::new(false),
            catching_up: AtomicBool::new(false),
        }
    }
}

/// The open indexes, by scope and workspace: by [`rdb_api::Scope::prefix`], which no two
/// workspaces of any two scopes share.
#[derive(Default)]
struct OpenIndexes {
    indexes: BTreeMap<Vec<u8>, OpenIndex>,
}

impl OpenIndexes {
    /// The index under `key`, made when there is none, to stay loaded for `keep` or longer.
    fn open(&mut self, key: &[u8], keep: Duration) -> (Slot, Arc<Shared>) {
        let now = Instant::now();
        let index = self
            .indexes
            .entry(key.to_vec())
            .or_insert_with(|| OpenIndex {
                slot: Arc::default(),
                shared: Arc::default(),
                used: now,
                keep: now,
            });
        index.used = now;
        index.keep = index.keep.max(now + keep);
        index.parts()
    }

    /// Take out each index that is not in use and was to stay loaded until `now` or earlier.
    fn close_idle(&mut self, now: Instant) -> Vec<OpenIndex> {
        let indexes = self.indexes.iter();
        let idle = indexes.filter(|(_, index)| index.idle() && index.keep <= now);
        let idle: Vec<_> = idle.map(|(key, _)| key.clone()).collect();
        let closed = idle.iter().filter_map(|key| self.indexes.remove(key));
        closed.collect()
    }

    /// Take out the index under `key` when it holds nothing, then the least recently used until the
    /// rest fit `max_bytes`. Never one in use.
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

/// One workspace's index.
struct OpenIndex {
    slot: Slot,
    shared: Arc<Shared>,
    /// When a call last asked for it, or a warm-up last ended.
    used: Instant,
    /// Until when it stays loaded, used or not.
    keep: Instant,
}

impl OpenIndex {
    /// Whether no catch-up, and no index work a dropped call left running, is using it. True only
    /// under the lock of [`Search::open`], where the slot's `Arc` is cloned.
    fn idle(&self) -> bool {
        Arc::strong_count(&self.slot) == 1
    }

    fn charge(&self) -> usize {
        self.shared.charge.load(Ordering::Relaxed)
    }

    fn parts(&self) -> (Slot, Arc<Shared>) {
        (Arc::clone(&self.slot), Arc::clone(&self.shared))
    }
}

/// A workspace's index, locked for one catch-up.
struct Held {
    slot: OwnedMutexGuard<Option<WorkspaceIndex>>,
    shared: Arc<Shared>,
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

    /// Refuse a workspace over a limit: now, and without reading it again until its marker, which
    /// was at `marker`, moves. A recall does not answer from what was loaded before either.
    fn refuse(&mut self, marker: Option<u64>, documents: usize, text_bytes: usize) -> SearchError {
        *lock(&self.shared.view) = None;
        let refused = SearchError::WorkspaceTooLarge {
            documents,
            text_bytes,
        };
        self.index_mut().refused = Some((marker, refused.clone()));
        refused
    }

    /// Run `work` on the index, off the async workers. The lock and the permit go with it, so a
    /// caller that is dropped frees neither while the work still runs. The index is put back only
    /// when `work` succeeds: after an error or a panic its words and its list of documents may
    /// differ, so it is dropped.
    async fn run<T: Send + 'static>(
        mut self,
        permit: OwnedSemaphorePermit,
        work: impl FnOnce(&mut WorkspaceIndex) -> Result<T, SearchError> + Send + 'static,
    ) -> Result<(Self, T), SearchError> {
        blocking(move || {
            let _permit = permit;
            let mut index = self
                .slot
                .take()
                .expect("filled before use; index work that fails ends the query");
            let done = work(&mut index)?;
            let charge = MIN_CHARGE + index.charge();
            self.shared.charge.store(charge, Ordering::Relaxed);
            *self.slot = Some(index);
            Ok((self, done))
        })
        .await
    }
}

/// Run `work`, which may take milliseconds, off the async workers.
async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> Result<T, SearchError> + Send + 'static,
) -> Result<T, SearchError> {
    let ran = tokio::task::spawn_blocking(work).await;
    ran.unwrap_or_else(|_| Err(SearchError::Index("its task did not finish".to_owned())))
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

/// What one catch-up did, and what it still has to do.
#[derive(Default)]
struct CatchUp {
    /// The version of the marker, read before it began.
    marker: Option<u64>,
    fetched: usize,
    removed: usize,
    /// The documents that are no longer stored, or whose group is deleted.
    gone: Vec<Bytes>,
    /// Those of `stale` that the index holds an older text of.
    old: Vec<Bytes>,
    /// The ones known without reading them.
    unread: Vec<Changed>,
    /// The listed ids to read, and their versions.
    stale: Vec<(Bytes, u64)>,
}

/// An index that has caught up, for one query.
struct Ready {
    view: Arc<View>,
    fetched: usize,
    removed: usize,
    /// It started from an empty index.
    rebuilt: bool,
    recovery_mode: bool,
}

/// What the last look at the store left of what a search found.
struct Checked<F> {
    /// With what else the search said of each.
    hits: Vec<(Hit, F)>,
    /// The marker is not where the index has it.
    behind: bool,
    /// How long the look took.
    check: Duration,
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
                found: found_in(&bytes),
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
                        Value::Bytes(bytes) => state_in(bytes),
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

/// What the stored text `bytes` is.
fn found_in(bytes: &[u8]) -> Found<Text> {
    match Record::of_text(bytes) {
        Record::Live {
            when, tags, text, ..
        } => Found::Text(Text { text, when, tags }),
        Record::Deleted { .. } => Found::Mark,
        Record::Plain | Record::Unreadable => Found::Unreadable,
    }
}

/// What the stored facts `bytes` say of their group.
fn state_in(bytes: &[u8]) -> GroupState {
    match Record::of_facts(bytes) {
        Record::Live { tags, .. } => GroupState::Live(tags.into()),
        Record::Deleted { .. } => GroupState::Deleted,
        Record::Plain | Record::Unreadable => GroupState::Unreadable,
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
            work: Arc::new(Semaphore::new(WORKERS)),
            warming: Arc::new(Semaphore::new(WARMERS)),
            #[cfg(test)]
            before_answer: Mutex::default(),
        }
    }

    /// What a person looks for who typed `words`, among the documents of `space` that pass
    /// `filter`: for each group its best document, best `limit` groups first, each with its
    /// [`Fit`].
    ///
    /// A word is a run of letters and digits, in any case, with or without accents. One with
    /// another English ending matches too, but counts less for the order. A document need not hold
    /// all the words, and everyday words such as `work` and `new` do not count: see [`Fit`]. They
    /// only add to the score of those that hold all the others.
    ///
    /// Only whole words match: `bicy` does not find `bicycle`, but see
    /// [`Self::query_while_typing`]. There is no query syntax: quotes,
    /// `AND` and the `-` of `-word` have no meaning.
    ///
    /// **Mistakes.** When no document holds all the words, those that none holds are taken for
    /// misspelled, at most 4, the longest first. When that does not help, the others too, but only
    /// in a query of at most 4 words that count: so in a longer one a mistake that is itself stored
    /// somewhere is not forgiven. And only for documents that then hold all the words, unless
    /// another one held more of them before that. A word may have one letter too many, missing,
    /// wrong or changed places with the next, and one of 8 letters or more two such mistakes when
    /// no stored word is closer. Not a word under 4 letters, over 40 bytes, or with a digit. An
    /// everyday word is never taken for a mistake, nor guessed: `tommorow` does not find
    /// `tomorrow`. Only words of documents that pass `filter` are tried, and each stands for one
    /// word of the query. What was found so is [`Fit::Guessed`], and the answer does not say by
    /// which word.
    ///
    /// **Nothing typed** (`words` is empty or blank) and a filter: every document that passes, the
    /// newest first. Words without a letter or digit, such as `?!`, are refused, with a filter too:
    /// no document holds them, and all of them would look like an answer.
    ///
    /// It catches the space's index up first: the first query after a restart, an owner change or
    /// an unload reads every text of the space. So it looks through every push acknowledged before
    /// the call. Then it looks at the store again, as [`Self::recall`], so that nothing removed or
    /// moved away before that look is answered. What changes during the call may be missing or
    /// counted wrong, and [`Answer::behind`] says so.
    ///
    /// `deadline` bounds the wait for a turn, and then the reading of texts. A call past it still
    /// lists the ids it must check and reads up to 100 texts, so calling again always gets further,
    /// however short it is. Dropping the future is safe.
    ///
    /// # Errors
    ///
    /// [`SearchError`]. `Rdb` with `INVALID_ARGUMENT` for a `user` made by another [`AsyncDb`].
    pub async fn query(
        &self,
        user: &ScopedDb,
        space: u64,
        words: &str,
        filter: &Filter,
        limit: usize,
        deadline: Duration,
    ) -> Result<Answer, SearchError> {
        let clock = Clock::start(deadline);
        self.typed(user, space, (words, index::words_of), filter, limit, clock)
            .await
    }

    /// As [`Self::query`], for somebody who still types: the last of `words` may be only the
    /// beginning of the word they mean. `red bicy` finds the red bicycle.
    ///
    /// The last word is unfinished when `words` ends in a letter or a digit. With a space or a sign
    /// after it, the answer is that of [`Self::query`]. An unfinished word matches every word that
    /// begins with it, which counts less for the order than the word itself, or than that with
    /// another English ending. **So a document can be [`Fit::All`] that holds only a longer word:
    /// `cat` finds the catalogue.** It is never taken for a mistake. Finished words are, as in
    /// [`Self::query`]. Each word of a document still stands for one word of `words`.
    ///
    /// An unfinished word of one or two letters, or one that can still become an everyday word, as
    /// `fro` can, does not count yet: `receipt fro` finds what `receipt` does. Nor does it ever
    /// find an everyday word. But when it is the only word, it counts from 3 letters on, and finds
    /// these too.
    ///
    /// **When they press Enter, call [`Self::query`].** It finds whole words only, so it can find
    /// less. If it finds nothing, or its first hit has a worse `fit` than the first one on the
    /// screen, leave the list on the screen as it is. Compare with the answer for the text **as it
    /// stands now**, and an empty one loses to every other. Never with an older list that was kept
    /// because a later answer was empty: else `contarct` keeps what `cont` found, and that hides
    /// the contracts that [`Self::query`] finds as [`Fit::Guessed`].
    ///
    /// Each call is a whole search. Wait until no key was pressed for about 150 ms, and have one
    /// call at a time for each search box: one that is dropped still runs to its end. For the first
    /// word, ask from 3 letters on: one letter finds a document with just that letter as a word,
    /// such as `Plan B`, and the second letter loses it again.
    ///
    /// # Errors
    ///
    /// As [`Self::query`].
    pub async fn query_while_typing(
        &self,
        user: &ScopedDb,
        space: u64,
        words: &str,
        filter: &Filter,
        limit: usize,
        deadline: Duration,
    ) -> Result<Answer, SearchError> {
        let clock = Clock::start(deadline);
        self.typed(
            user,
            space,
            (words, index::words_so_far),
            filter,
            limit,
            clock,
        )
        .await
    }

    /// The answer to what somebody typed, and how to read its words.
    async fn typed(
        &self,
        user: &ScopedDb,
        space: u64,
        (words, read): (&str, fn(&str) -> Vec<Word>),
        filter: &Filter,
        limit: usize,
        clock: Clock,
    ) -> Result<Answer, SearchError> {
        if words.len() > MAX_QUERY_BYTES {
            return Err(SearchError::Query("the query is over 1024 bytes"));
        }
        filter.check()?;
        if !(1..=MAX_HITS).contains(&limit) {
            return Err(SearchError::Query("the limit is not 1 to 100"));
        }
        let typed = read(words);
        if typed.is_empty() && !(words.trim().is_empty() && *filter != Filter::default()) {
            return Err(SearchError::Query(
                "the query has no word; a filter alone, with nothing typed, is enough",
            ));
        }
        let workspace = self.workspace(user, space, clock)?;
        let key = user.scope().prefix(space);
        let answer = self.answer(&key, &workspace, typed, filter, limit).await;
        self.close_unused(&key);
        match &answer {
            Ok(answer) => tracing::debug!(
                partition = workspace.partition.0,
                fetched = answer.fetched,
                removed = answer.removed,
                rebuilt = answer.rebuilt,
                documents = answer.documents,
                unreadable = answer.unreadable,
                matched = answer.matched,
                groups = answer.groups,
                guesses_cut = answer.guesses_cut,
                hits = answer.hits.len(),
                behind = answer.behind,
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

    /// What `ask` reminds of: for each group at most its best document, best `limit` first. Nothing
    /// fits: no hit, and no error. That is the usual answer to small talk.
    ///
    /// Any of the message's words may match, with or without accents, and the rare ones count most.
    /// One with another English ending matches too, but counts less for the order. About 400 common
    /// words, such as `the`, `thanks`, `work` and `new`, do not count, unless one is written as a
    /// name inside a sentence, such as `Will`. When no document holds a word that counts, and the
    /// message has a word for the speaker, such as `my`, or a question word, a few common words
    /// count after all, such as `work` in `so where do i work`; this is not done for a pasted text.
    ///
    /// A document needs 30% of what the message's 12 rarest known words weigh, and two of them; one
    /// is enough when the message has at most three words. A word is known when a document that
    /// passes the filter holds it. Text pasted into the message is judged by itself, and a document
    /// that fits either is a hit. Last, a document that is old or has no date gets half the score
    /// of a new one: a month halves the lead.
    ///
    /// [`Fresh`] says whether it catches the index up first, as [`Self::query`]. With
    /// [`Fresh::Held`] it only does when nothing is loaded. Then it looks at the store again: a hit
    /// whose text changed or was removed, or whose group was deleted, is dropped, and the next best
    /// takes its place. So is one whose group got or lost a tag that the filter names: a group that
    /// was moved may be missing until the index has caught up. **So nothing removed or moved away
    /// before that look is answered.**
    ///
    /// When `deadline` passes before the index is loaded for the first time, the load goes on as if
    /// [`Self::warm`] had started it. So ask again a little later: each call then says
    /// [`SearchError::Behind`], with 0 documents while the load runs, until one is answered.
    ///
    /// `deadline` as in [`Self::query`]. When it passes while a recall loads the index, the texts
    /// already read, at most 8 MiB, are still indexed before the recall is refused. **So a refusal
    /// can come late**: measured, 0.13 s after a deadline of 0.3 s, and 0.4 s after one of 1 s.
    ///
    /// # Errors
    ///
    /// As [`Self::query`].
    pub async fn recall(
        self: &Arc<Self>,
        user: &ScopedDb,
        space: u64,
        ask: &Ask<'_>,
        deadline: Duration,
    ) -> Result<Recalled, SearchError> {
        let clock = Clock::start(deadline);
        if ask.said.len() > MAX_MESSAGE_BYTES || ask.pasted.len() > MAX_MESSAGE_BYTES {
            return Err(SearchError::Query("the message is over 16 KiB"));
        }
        ask.filter.check()?;
        if !(1..=MAX_HITS).contains(&ask.limit) {
            return Err(SearchError::Query("the limit is not 1 to 100"));
        }
        let workspace = self.workspace(user, space, clock)?;
        let key = user.scope().prefix(space);
        let recalled = self.recalled(&key, &workspace, ask).await;
        if matches!(recalled, Err(SearchError::Behind { .. })) && !self.is_loaded(&key) {
            self.warm(user, space);
        }
        self.close_unused(&key);
        match &recalled {
            Ok(recalled) => tracing::debug!(
                partition = workspace.partition.0,
                hits = recalled.hits.len(),
                fetched = recalled.fetched,
                behind = recalled.behind,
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

    /// Load the index of `space` of `user` soon, or catch it up, because a search is likely, such as
    /// when the user opens the app. Only a hint: it does not wait, tells nothing, and does nothing
    /// where this process does not lead. At most two run at once. A search does not wait in that
    /// queue, but one of the same user waits for a load that has begun, and shares it. An index that
    /// is not searched stays loaded for a minute after that.
    ///
    /// # Panics
    ///
    /// Outside a Tokio runtime.
    pub fn warm(self: &Arc<Self>, user: &ScopedDb, space: u64) {
        if user.is_of(&self.db) {
            lock(&self.open).open(&user.scope().prefix(space), KEPT_WARM);
            let turn = Arc::clone(&self.warming).acquire_owned();
            self.catch_up_after(user, space, turn, |shared| &shared.warming);
        }
    }

    /// Drop the index of each user who has not searched for 20 minutes, or for whom
    /// [`Self::warm`] loaded it a minute ago and no search came. Never one in use, or one that a
    /// warm-up still waits to load. How many it dropped. Call it about every 30 seconds: nothing
    /// else unloads an index because of its age.
    ///
    /// The memory goes back to the allocator, which may keep it. Whether to ask it for more, as with
    /// `malloc_trim`, is the program's choice.
    pub fn unload_idle(&self) -> usize {
        let closed = lock(&self.open).close_idle(Instant::now());
        let unloaded = closed.len();
        // Freed here, after the lock: a full index is many allocations.
        drop(closed);
        tracing::debug!(unloaded, open = self.open_indexes(), "search_unloaded");
        unloaded
    }

    /// Begin no more loads and catch-ups that no call waits for. The queue of [`Self::warm`] ends
    /// here, and a later `warm` does nothing. What has begun goes on, and calls are still answered.
    /// Call it before you drop the last `Search`: one that has begun keeps it alive, so the drop
    /// alone does not stop the queue.
    pub fn close(&self) {
        self.warming.close();
    }

    /// How many indexes are loaded now, or being loaded.
    #[must_use]
    pub fn open_indexes(&self) -> usize {
        lock(&self.open).indexes.len()
    }

    fn close_unused(&self, key: &[u8]) {
        let closed = lock(&self.open).close_unused(key, self.limits.open_bytes);
        // As in [`Self::unload_idle`].
        drop(closed);
    }

    /// Once `turn` has come, catch up the index of `space` of `user`, if it is still open then. Not
    /// a second time while one with the same flag, `waits`, waits for its turn, or loads the index
    /// for the first time. Nobody waits for it, and until the turn comes it keeps the index loaded,
    /// but neither this `Search` nor the database alive.
    fn catch_up_after<T: Send + 'static>(
        self: &Arc<Self>,
        user: &ScopedDb,
        space: u64,
        turn: impl Future<Output = T> + Send + 'static,
        waits: fn(&Shared) -> &AtomicBool,
    ) {
        let (scope, search) = (user.scope().clone(), Arc::downgrade(self));
        let key = scope.prefix(space);
        let open = lock(&self.open).indexes.get(&key).map(OpenIndex::parts);
        let Some((slot, shared)) = open else {
            return;
        };
        if waits(&shared).swap(true, Ordering::Relaxed) {
            return;
        }
        tokio::spawn(async move {
            let _turn = turn.await;
            if lock(&shared.view).is_some() {
                // Before the marker is read: a push from here on starts another one.
                waits(&shared).store(false, Ordering::Relaxed);
            }
            let Some(search) = search.upgrade() else {
                return;
            };
            if search.warming.is_closed() {
                return;
            }
            let Some(open) = lock(&search.open).indexes.get(&key).map(OpenIndex::parts) else {
                return;
            };
            let user = search.db.scoped(scope);
            let caught_up = async {
                let workspace = search.workspace(&user, space, Clock::start(IN_BACKGROUND))?;
                search.caught_up(&workspace, open).await
            };
            if let Err(error) = caught_up.await {
                tracing::debug!(reason = reason(&error), "search_catch_up_stopped");
            }
            waits(&shared).store(false, Ordering::Relaxed);
            // The minute of a warm-up counts from here, also when it was refused. Until now `slot`
            // kept the index in use.
            drop(lock(&search.open).open(&key, KEPT_WARM));
            drop(slot);
            search.close_unused(&key);
        });
    }

    /// Whether the index under `key` has caught up once.
    fn is_loaded(&self, key: &[u8]) -> bool {
        let open = lock(&self.open);
        let index = open.indexes.get(key);
        index.is_some_and(|index| lock(&index.shared.view).is_some())
    }

    /// What is loaded under `key`, when a recall may answer from it.
    fn loaded(&self, key: &[u8], partition: PartitionId) -> Option<Arc<View>> {
        let (_, shared) = lock(&self.open).open(key, KEPT);
        let view = lock(&shared.view).clone()?;
        let still = self.db.db().still_owner(partition, view.token);
        still.then_some(view)
    }

    async fn recalled(
        self: &Arc<Self>,
        key: &[u8],
        workspace: &Workspace<'_>,
        ask: &Ask<'_>,
    ) -> Result<Recalled, SearchError> {
        let loaded = match ask.fresh {
            Fresh::Now => None,
            Fresh::Held => self.loaded(key, workspace.partition),
        };
        let (view, fetched) = match loaded {
            Some(view) => (view, 0),
            None => {
                let open = lock(&self.open).open(key, KEPT);
                let ready = self.caught_up(workspace, open).await?;
                (ready.view, ready.fetched)
            }
        };
        let (now, from) = (ask.now, Arc::clone(&view));
        let (said, pasted) = (ask.said.to_owned(), ask.pasted.to_owned());
        let filter = ask.filter.clone();
        let found = blocking(move || from.recall(&said, &pasted, &filter, now)).await?;
        let checked = self.checked(workspace, &view, ask.filter, ask.limit, found);
        let checked = checked.await;
        // First: a node that stopped leading refuses the look too.
        self.still_leads(key, workspace, view.token)?;
        let Checked {
            hits,
            behind,
            check,
        } = checked?;
        if behind {
            let wait = tokio::time::sleep(self.limits.wait);
            let (user, space) = (workspace.tenant, workspace.space);
            self.catch_up_after(user, space, wait, |shared| &shared.catching_up);
        }
        Ok(Recalled {
            hits: hits.into_iter().map(|(hit, ())| hit).collect(),
            documents: view.documents,
            fetched,
            unreadable: view.unreadable,
            behind,
            check,
            recovery_mode: view.recovery_mode,
        })
    }

    /// The first of `found` that are still as `view` has them, one of each group, `limit` at most.
    /// So nothing that was removed or moved away is answered.
    async fn checked<F: Copy + Send + 'static>(
        &self,
        workspace: &Workspace<'_>,
        view: &View,
        filter: &Filter,
        limit: usize,
        mut found: Ranking<F>,
    ) -> Result<Checked<F>, SearchError> {
        #[cfg(test)]
        if let Some(step) = lock(&self.before_answer).take() {
            step();
        }
        let started = Instant::now();
        let mut hits = Vec::new();
        let mut behind = false;
        // Whether a group whose facts moved is still to be shown, and the version that says so.
        let mut moved: BTreeMap<Group, (u64, bool)> = BTreeMap::new();
        for look in 0.. {
            let missing = limit - hits.len();
            let batch;
            (found, batch) = blocking(move || {
                let batch = found.next(missing, CHECKED_AT_ONCE)?;
                Ok((found, batch))
            })
            .await?;
            // One look at least: it also tells whether something was pushed.
            if batch.is_empty() && look > 0 {
                break;
            }
            let groups: BTreeSet<_> = batch.iter().map(|(_, group, ..)| *group).collect();
            let texts = batch.iter().map(|(_, _, hit, _)| text_key(&hit.id));
            let mut ids: Vec<_> = texts.chain(groups.iter().map(facts_key)).collect();
            ids.push(Bytes::from_static(MARKER_ID));
            let read = || workspace.tenant.versions_of(workspace.space, &ids);
            let mut versions = self.led(workspace, view.token, read).await?;
            behind |= versions.pop() != Some(view.marker);
            let (texts, facts) = versions.split_at(batch.len());
            let facts: BTreeMap<_, _> = groups.iter().zip(facts).collect();
            let mut facts_read = 0;
            let mut still = BTreeMap::new();
            for (candidate, text) in batch.iter().zip(texts) {
                let (_, group, hit, _) = candidate;
                if *text == Some(hit.version) {
                    still.entry(group).or_insert(candidate);
                }
            }
            for group in &groups {
                let hit = still.get(group);
                // With no text left here it may be gone, and a look at its others in vain.
                if hit.is_none() && !found.waits(group) {
                    continue;
                }
                let live = match (facts[group], moved.get(group)) {
                    (None, _) => false,
                    (Some(version), _) if view.has_facts(group, *version) => true,
                    (Some(version), Some((at, live))) if at == version => *live,
                    // Every push to the group moves its facts: read what they say now.
                    (Some(_), _) => {
                        facts_read += 1;
                        let now = workspace.facts(group).await?;
                        let live = match (&now, view.tags_of(group)) {
                            (Some((_, GroupState::Live(now))), Some(then)) => {
                                filter.takes_alike(then, now)
                            }
                            _ => false,
                        };
                        moved.extend(now.map(|(version, _)| (*group, (version, live))));
                        live
                    }
                };
                if hit.is_some() || !live {
                    found.settle(*group);
                }
                if let (Some((place, _, hit, fit)), true) = (hit, live) {
                    hits.push((*place, hit.clone(), *fit));
                }
            }
            tracing::debug!(
                partition = workspace.partition.0,
                texts = batch.len(),
                groups = groups.len(),
                facts_read,
                ids_read = found.read,
                "hits_checked"
            );
            if hits.len() == limit {
                break;
            }
        }
        // A later look can find a better one: of a group whose best document was gone.
        hits.sort_by_key(|(place, ..)| *place);
        let hits = hits.into_iter().map(|(_, hit, fit)| (hit, fit));
        Ok(Checked {
            hits: hits.collect(),
            behind,
            check: started.elapsed(),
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
        key: &[u8],
        workspace: &Workspace<'_>,
        token: OwnerToken,
    ) -> Result<(), SearchError> {
        let partition = workspace.partition;
        if self.db.db().still_owner(partition, token) {
            return Ok(());
        }
        let closed = lock(&self.open).indexes.remove(key);
        drop(closed);
        Err(SearchError::NotOwner { partition })
    }

    async fn answer(
        &self,
        key: &[u8],
        workspace: &Workspace<'_>,
        words: Vec<Word>,
        filter: &Filter,
        limit: usize,
    ) -> Result<Answer, SearchError> {
        let open = lock(&self.open).open(key, KEPT);
        let ready = self.caught_up(workspace, open).await?;
        let (from, through) = (Arc::clone(&ready.view), filter.clone());
        let found = blocking(move || from.search(&words, &through)).await?;
        let checked = self.checked(workspace, &ready.view, filter, limit, found.ranking);
        let checked = checked.await;
        self.still_leads(key, workspace, ready.view.token)?;
        let checked = checked?;
        let hits = checked.hits.into_iter().map(|(hit, fit)| Match {
            id: hit.id,
            version: hit.version,
            fit,
            score: hit.score,
        });
        Ok(Answer {
            hits: hits.collect(),
            matched: found.matched,
            groups: found.groups,
            guesses_cut: found.guesses_cut,
            behind: checked.behind,
            documents: ready.view.documents,
            fetched: ready.fetched,
            removed: ready.removed,
            rebuilt: ready.rebuilt,
            unreadable: ready.view.unreadable,
            recovery_mode: ready.recovery_mode,
        })
    }

    /// What a search reads, once the index that is `open` holds everything that was
    /// stored when this call looked. Calls for one workspace come one after the other, so those that
    /// meet share one load.
    async fn caught_up(
        &self,
        workspace: &Workspace<'_>,
        open: (Slot, Arc<Shared>),
    ) -> Result<Ready, SearchError> {
        let partition = workspace.partition;
        let (slot, shared) = open;
        let Some(slot) = workspace.clock.wait(slot.lock_owned()).await else {
            return Err(SearchError::Behind { documents: 0 });
        };
        let mut held = Held { slot, shared };

        let token = self
            .db
            .db()
            .ownership(partition)
            .ok_or(SearchError::NotOwner { partition })?
            .token;
        // After the wait, so that nothing pushed before this call is missed, and before the
        // catch-up: a push during it moves the marker, so the next call looks again.
        let marker = || {
            let (user, id) = (workspace.tenant, Bytes::from_static(MARKER_ID));
            user.read(workspace.space, id, Look::Doc)
        };
        let probe = workspace.clock.admitted(marker).await?;
        let marker = match probe.seen {
            Seen::Doc(marker) => Some(marker.version),
            _ => None,
        };

        let rebuilt = held.slot.as_ref().is_none_or(|index| index.token != token);
        if rebuilt {
            *held.slot = Some(WorkspaceIndex::new(token)?);
            *lock(&held.shared.view) = None;
        }
        let view = lock(&held.shared.view).clone();
        let current = view.filter(|view| view.marker == marker);
        tracing::debug!(
            partition = partition.0,
            token = %token,
            marker,
            rebuilt,
            current = current.is_some(),
            "search_catch_up"
        );
        match &held.index().refused {
            Some((at, refused)) if *at == marker => return Err(refused.clone()),
            _ => {}
        }
        let mut done = CatchUp {
            marker,
            ..CatchUp::default()
        };
        let view = match current {
            Some(view) if view.recovery_mode == probe.recovery_mode => view,
            current => {
                // Otherwise only a recovery began or ended, with nothing written since.
                if current.is_none() {
                    held = self.catch_up(workspace, held, &mut done).await?;
                }
                let view = Arc::new(held.index().view(marker, probe.recovery_mode));
                *lock(&held.shared.view) = Some(Arc::clone(&view));
                view
            }
        };
        Ok(Ready {
            view,
            fetched: done.fetched,
            removed: done.removed,
            rebuilt,
            recovery_mode: probe.recovery_mode,
        })
    }

    /// Make the index hold what is stored: read the facts of each group whose facts moved, walk
    /// the texts of those groups by id and version, read each one the index does not hold at that
    /// version and with the tags its group has now, and drop each one that is gone. A text of a
    /// group that is not live is not read. One damaged after it was indexed is not noticed here;
    /// reading it is what notices.
    ///
    /// The first time it walks all texts at once: [`Self::load`]. What a load that ended `Behind`
    /// left in the index is looked at by version, as above, and the load goes on after it.
    ///
    /// It reads no text while an id that the index holds is still to be met: that one may be gone. So
    /// a workspace is refused for what is stored, not for what the index still held. More ids than
    /// the limit: it stops at once. So it keeps at most a page over [`MAX_DOCUMENTS`] of them, and
    /// the index, which drops the old texts with the first batch, never grows past the limits by
    /// more than a batch, however many calls there are.
    async fn catch_up(
        &self,
        workspace: &Workspace<'_>,
        mut held: Held,
        done: &mut CatchUp,
    ) -> Result<Held, SearchError> {
        let first = lock(&held.shared.view).is_none();
        // Before the texts: whoever creates a group writes its facts first.
        self.catch_up_facts(workspace, &mut held, first).await?;
        // How far a load that goes on has come.
        let loaded = held.index().last_id().filter(|_| first).cloned();
        let walks: Vec<_> = if first {
            loaded.iter().map(|_| Bytes::new()).collect()
        } else {
            let moved = held.index().moved().iter();
            moved.map(|group| Bytes::copy_from_slice(group)).collect()
        };
        // The ids met, and what the index will hold: the new ones more, and the gone ones less.
        let (mut met, mut documents) = (0, held.index().stored().0);
        let mut page_number = 0;
        for walk in walks {
            // The last document id of the page before: this page's range starts after it.
            let mut after: Option<Bytes> = None;
            loop {
                page_number += 1;
                let permit = self.turn(workspace, &held).await?;
                let from = after.as_ref().map(|id| text_key(id));
                let mut page = self.listed(workspace, &held, text_key(&walk), from).await?;
                drop(permit);
                if let Some(loaded) = loaded.as_ref().map(|id| text_key(id)) {
                    page.entries.retain(|(id, _)| *id <= loaded);
                    page.next = page.next.filter(|next| *next < loaded);
                }

                // Through the page's last id, or to the end of the walk when no page follows.
                let last = page.next.as_ref().map(document_of);
                let index = held.index();
                let (gone, stale) = (done.gone.len(), done.stale.len());
                let (listed, mut stored) = (page.entries.len(), BTreeSet::new());
                for (id, version) in page.entries {
                    let document = document_of(&id);
                    if index.hidden(&document) {
                        continue;
                    }
                    let known = index.knows(&document);
                    documents += usize::from(!known);
                    if !index.holds(&document, version) {
                        match index.unread(&document) {
                            None => {
                                done.stale.push((id, version));
                                done.old.extend(known.then(|| document.clone()));
                            }
                            Some(found) => done.unread.push(Changed {
                                id: Bytes::copy_from_slice(&document),
                                version,
                                found,
                            }),
                        }
                    }
                    stored.insert(document);
                }
                let ids = index.ids_between(&walk, after.as_ref(), last.as_ref());
                done.gone
                    .extend(ids.filter(|id| !stored.contains(*id)).cloned());
                let gone = done.gone.len() - gone;
                documents -= gone;
                tracing::debug!(
                    partition = workspace.partition.0,
                    page = page_number,
                    listed,
                    stale = done.stale.len() - stale,
                    gone,
                    last = last.is_none(),
                    "search_page"
                );
                met += stored.len();
                if met > self.limits.documents {
                    return Err(held.refuse(done.marker, met, 0));
                }
                if last.is_none() {
                    break;
                }
                after = last;
            }
        }
        // With the groups that were not walked. Not earlier: a new one may come before a gone one.
        if documents > self.limits.documents {
            return Err(held.refuse(done.marker, documents, 0));
        }
        held = self.read_listed(workspace, held, done).await?;
        if first {
            held = self.load(workspace, held, done, loaded, met).await?;
        }
        held.index_mut().looked_at_groups();
        Ok(held)
    }

    /// The last part of a first [`Self::catch_up`]: read all texts after `after`, of which the
    /// index holds none, page by page with their ids, and index them in batches. `met`: how many
    /// stored ones come before.
    async fn load(
        &self,
        workspace: &Workspace<'_>,
        mut held: Held,
        done: &mut CatchUp,
        after: Option<Bytes>,
        mut met: usize,
    ) -> Result<Held, SearchError> {
        let mut after = after.map(|id| text_key(&id));
        let (mut pages, mut last, mut late) = (0, false, false);
        loop {
            let (documents, text_bytes) = held.index().stored();
            if text_bytes > self.limits.text_bytes {
                return Err(held.refuse(done.marker, documents, text_bytes));
            }
            if last {
                return Ok(held);
            }
            if late {
                return Err(SearchError::Behind {
                    documents: held.index().documents(),
                });
            }
            let permit = self.turn(workspace, &held).await?;
            let (mut changed, mut batch_bytes) = (Vec::new(), 0);
            let mut fetched = 0;
            let started = Instant::now();
            // Stop while one more of any size still fits; the page that gets there ends first.
            while batch_bytes + MAX_VALUE <= self.limits.batch_bytes
                && changed.len() < self.limits.page
            {
                let mut room = self.limits.page - changed.len();
                if workspace.clock.passed() {
                    let least = MIN_FETCHED.saturating_sub(done.fetched + fetched);
                    if least == 0 {
                        // Late only when something is left.
                        let rest = self.listed_values(workspace, &held, TEXT_PREFIX, &after, 1);
                        late = !rest.await?.entries.is_empty();
                        last = !late;
                        break;
                    }
                    room = room.min(least);
                }
                let page = self.listed_values(workspace, &held, TEXT_PREFIX, &after, room);
                let page = page.await?;
                pages += 1;
                tracing::debug!(
                    partition = workspace.partition.0,
                    page = pages,
                    listed = page.entries.len(),
                    last = page.next.is_none(),
                    "search_page"
                );
                for (id, version, value) in page.entries {
                    let document = document_of(&id);
                    if held.index().hidden(&document) {
                        continue;
                    }
                    met += 1;
                    let (version, found) = match (held.index().unread(&document), value) {
                        (Some(unread), _) => (version, unread),
                        (None, ListedValue::Bytes(bytes)) => (version, found_in(&bytes)),
                        (None, ListedValue::Other) => (version, Found::Unreadable),
                        // Read by itself: that refuses, and names the object in the log.
                        (None, ListedValue::Damaged) => {
                            match workspace.fetch(&id, version).await? {
                                Some(text) => (text.version, text.found),
                                None => continue,
                            }
                        }
                    };
                    fetched += usize::from(!matches!(found, Found::NoFacts));
                    if let Found::Text(text) = &found {
                        batch_bytes += text.len();
                    }
                    changed.push(Changed {
                        id: Bytes::copy_from_slice(&document),
                        version,
                        found,
                    });
                }
                if met > self.limits.documents {
                    return Err(held.refuse(done.marker, met, 0));
                }
                after = page.next;
                if after.is_none() {
                    last = true;
                    break;
                }
            }
            done.fetched += fetched;
            if changed.is_empty() {
                continue;
            }
            let (read, unread) = (started.elapsed(), changed.len() - fetched);
            (held, ()) = held
                .run(permit, move |index| index.apply(&[], changed).map(|_| ()))
                .await?;
            tracing::debug!(
                partition = workspace.partition.0,
                fetched,
                unread,
                batch_bytes,
                documents = held.index().documents(),
                late,
                read_us = read.as_micros(),
                commit_us = (started.elapsed() - read).as_micros(),
                "search_batch"
            );
        }
    }

    /// The last part of [`Self::catch_up`]: read what `done` lists and index it, in batches.
    async fn read_listed(
        &self,
        workspace: &Workspace<'_>,
        mut held: Held,
        done: &mut CatchUp,
    ) -> Result<Held, SearchError> {
        let mut stale = std::mem::take(&mut done.stale).into_iter().peekable();
        let mut late = false;
        loop {
            // Before each batch, also the first: every call would add one to an index over the limit.
            // A text that the first batch takes out or replaces does not count.
            let index = held.index();
            let (documents, text_bytes) = index.stored();
            let unread = done.unread.iter().map(|text| &text.id);
            let replaced = done.gone.iter().chain(&done.old).chain(unread);
            let text_bytes = text_bytes - index.text_bytes(replaced);
            if text_bytes > self.limits.text_bytes {
                let documents = documents - done.gone.len();
                return Err(held.refuse(done.marker, documents, text_bytes));
            }
            if late {
                return Err(SearchError::Behind {
                    documents: held.index().documents(),
                });
            }
            if stale.peek().is_none() && done.gone.is_empty() && done.unread.is_empty() {
                return Ok(held);
            }
            let permit = self.turn(workspace, &held).await?;
            let (mut changed, mut batch_bytes) = (std::mem::take(&mut done.unread), 0);
            let unread = changed.len();
            let started = Instant::now();
            // Stop while one more of any size still fits.
            while batch_bytes + MAX_VALUE <= self.limits.batch_bytes
                && changed.len() - unread < self.limits.page
            {
                if done.fetched >= MIN_FETCHED && workspace.clock.passed() && stale.peek().is_some()
                {
                    late = true;
                    break;
                }
                let Some((id, version)) = stale.next() else {
                    break;
                };
                let Some(text) = workspace.fetch(&id, version).await? else {
                    done.gone.push(document_of(&id));
                    continue;
                };
                done.fetched += 1;
                if let Found::Text(text) = &text.found {
                    batch_bytes += text.len();
                }
                changed.push(text);
            }
            let (fetched, gone) = (changed.len() - unread, std::mem::take(&mut done.gone));
            // All of them with the first batch: from here on the index holds only what is stored.
            let old = std::mem::take(&mut done.old);
            let read = started.elapsed();
            let removed;
            (held, removed) = held
                .run(permit, move |index| {
                    let removed = gone.iter().filter(|id| index.knows(id)).count();
                    index.apply(&[gone, old].concat(), changed)?;
                    Ok(removed)
                })
                .await?;
            done.removed += removed;
            tracing::debug!(
                partition = workspace.partition.0,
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
        }
    }

    /// The first part of [`Self::catch_up`]: what the stored facts of each group say. The `first`
    /// time it lists them with their values.
    async fn catch_up_facts(
        &self,
        workspace: &Workspace<'_>,
        held: &mut Held,
        first: bool,
    ) -> Result<(), SearchError> {
        let (mut stored, mut read) = (BTreeSet::new(), 0);
        let mut after: Option<Bytes> = None;
        loop {
            let _permit = self.turn(workspace, held).await?;
            let (entries, next) = if first {
                let limit = self.limits.page;
                let page = self.listed_values(workspace, held, FACTS_PREFIX, &after, limit);
                let page = page.await?;
                let entries = page.entries.into_iter().map(|(id, version, value)| {
                    let state = match value {
                        ListedValue::Bytes(bytes) => Some(state_in(&bytes)),
                        ListedValue::Other | ListedValue::Damaged => None,
                    };
                    (id, version, state)
                });
                (entries.collect(), page.next)
            } else {
                let prefix = Bytes::from_static(FACTS_PREFIX);
                let page = self.listed(workspace, held, prefix, after).await?;
                let entries = page.entries.into_iter();
                let entries: Vec<_> = entries.map(|(id, version)| (id, version, None)).collect();
                (entries, page.next)
            };
            for (id, version, state) in entries {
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
                let facts = match state {
                    Some(state) => Some((version, state)),
                    None => workspace.facts(&group).await?,
                };
                match facts {
                    Some((version, state)) => held.index_mut().set_facts(group, version, state),
                    None => {
                        stored.remove(&group);
                    }
                }
            }
            after = next;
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
        prefix: Bytes,
        after: Option<Bytes>,
    ) -> Result<VersionPage, SearchError> {
        let (user, page) = (workspace.tenant, self.limits.page);
        let list = || user.list_versions(workspace.space, prefix.clone(), after.clone(), page);
        self.led(workspace, held.index().token, list).await
    }

    /// The next page of the objects whose id starts with `prefix`, with their values.
    async fn listed_values(
        &self,
        workspace: &Workspace<'_>,
        held: &Held,
        prefix: &'static [u8],
        after: &Option<Bytes>,
        limit: usize,
    ) -> Result<ValuePage, SearchError> {
        let (user, prefix) = (workspace.tenant, Bytes::from_static(prefix));
        let list = || user.list_values(workspace.space, prefix.clone(), after.clone(), limit);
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
