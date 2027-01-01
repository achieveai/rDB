//! [`Search`] rows. The first ones have no database. The others run three real nodes in this
//! process, on an in-memory rEtcd, with small [`Limits`] so that a page edge or an eviction needs
//! a handful of documents.

use std::future::Future;
use std::sync::mpsc;

use config_log::retcd_test;
use rdb_api::{
    Change, Db, DbConfig, Delta, ElemOp, Generation, NodeId, Op, OwnerEpoch, OwnerToken, Scope,
    ScopedDelete, ScopedOk, Timeouts, Value,
};

use tracing::instrument::WithSubscriber as _;
use tracing_subscriber::layer::SubscriberExt as _;

use super::stored::tests::{hex, refused_read};
use super::*;

const TOKEN: OwnerToken = OwnerToken {
    generation: Generation(1),
    owner_epoch: OwnerEpoch(1),
};
/// Only a row about deadlines meets one.
const LONG: Duration = rdb_api::MAX_TXN_DEADLINE;

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("runtime")
}

/// The group of every document here that does not name another.
const G: Group = *b"the group of all";

/// The document `rest` of [`G`].
fn id(rest: &str) -> Bytes {
    Bytes::from([&G[..], rest.as_bytes()].concat())
}

fn text(rest: &str, version: u64, text: &str) -> Changed {
    Changed {
        id: id(rest),
        version,
        found: Found::Text(crate::index::Text {
            text: text.to_owned(),
            when: None,
            tags: Vec::new(),
        }),
    }
}

/// An index that holds document `a`.
fn one_document() -> WorkspaceIndex {
    let mut index = WorkspaceIndex::new(TOKEN).expect("an empty index");
    index.set_facts(G, 1, GroupState::Live(Arc::default()));
    index.apply(&[], vec![text("a", 1, "alpha")]).expect("a");
    index
}

/// The least recently used indexes go, only until the rest fit, and never one in use. An index
/// that holds nothing goes at once.
#[retcd_test]
fn eviction_is_by_bytes_and_age_and_spares_an_index_in_use() {
    let mut open = OpenIndexes::default();
    let fill = |open: &mut OpenIndexes, key: &str, bytes: usize| {
        let (slot, shared) = open.open(key.as_bytes(), KEPT);
        *slot.try_lock().expect("free") = Some(one_document());
        shared.charge.store(bytes, Ordering::Relaxed);
    };
    let keys = |open: &OpenIndexes| {
        let keys = open.indexes.keys().cloned();
        String::from_utf8(keys.collect::<Vec<_>>().concat()).expect("text keys")
    };
    for key in ["a", "b", "c", "d"] {
        fill(&mut open, key, 100);
    }
    assert_eq!(open.close_unused(b"d", 400).len(), 0, "they fit exactly");
    // `a` is used again, so `b` is now the oldest.
    drop(open.open(b"a", KEPT));
    assert_eq!(open.close_unused(b"a", 399).len(), 1);
    assert_eq!(keys(&open), "acd");
    // `c` is the oldest, and a call holds it: `d` goes instead.
    let held = Arc::clone(&open.indexes[b"c".as_slice()].slot);
    assert_eq!(open.close_unused(b"a", 200).len(), 1);
    assert_eq!(keys(&open), "ac");
    // With every index in use nothing goes, however far over.
    let also = open.open(b"a", KEPT);
    assert_eq!(open.close_unused(b"a", 0).len(), 0);
    assert_eq!(keys(&open), "ac");
    drop((held, also));
    // `a` was used last, by a warm-up that has ended. It is due first, but not the oldest.
    let long = |index: &mut OpenIndex| index.keep += KEPT;
    open.indexes.get_mut(b"c".as_slice()).map(long);
    drop(open.open(b"a", KEPT_WARM));
    assert_eq!(open.close_unused(b"a", 100).len(), 1);
    assert_eq!(keys(&open), "a");
    assert_eq!(open.close_unused(b"a", 0).len(), 1);
    assert_eq!(keys(&open), "");

    // Nothing in it: an index of no document, and a slot whose index was dropped.
    fill(&mut open, "keep", 1);
    let (slot, _) = open.open(b"none", KEPT);
    *slot.try_lock().expect("free") = Some(WorkspaceIndex::new(TOKEN).expect("an empty index"));
    assert_eq!(open.close_unused(b"none", 1_000_000).len(), 0, "in use");
    drop(slot);
    assert_eq!(open.close_unused(b"none", 1_000_000).len(), 1);
    drop(open.open(b"none", KEPT));
    assert_eq!(open.close_unused(b"none", 1_000_000).len(), 1);
    assert_eq!(keys(&open), "keep");
}

/// Texts of a few bytes cost memory for each document, not for their text. They count for it, so
/// a workspace of many short texts pushes others out, until its texts are gone.
#[retcd_test]
fn many_short_texts_count_for_their_documents_and_push_others_out() {
    runtime().block_on(async {
        let mut open = OpenIndexes::default();
        drop(open.open(b"old", KEPT));
        let (slot, shared) = open.open(b"many", KEPT);
        let mut slot = slot.lock_owned().await;
        *slot = Some(WorkspaceIndex::new(TOKEN).expect("an empty index"));
        let held = Held { slot, shared };
        let work = Arc::new(Semaphore::new(2));
        let mut permits = [(); 2].map(|()| Arc::clone(&work).try_acquire_owned().ok());
        let mut permit = || permits.iter_mut().find_map(Option::take).expect("two");
        let ids: Vec<_> = (0..1_000).map(|n| format!("{n:04}")).collect();
        let new = ids.iter().map(|id| text(id, 1, "x")).collect();
        let (held, _) = held
            .run(permit(), |index| index.apply(&[], new))
            .await
            .expect("a thousand");
        // Each: one byte of text, two of its twenty-byte id, and 256.
        let counted = MIN_CHARGE + 1_000 * (1 + 40 + 256);
        assert_eq!(held.shared.charge.load(Ordering::Relaxed), counted);
        assert_eq!(open.close_unused(b"many", MIN_CHARGE + counted).len(), 0);
        assert_eq!(
            open.close_unused(b"many", MIN_CHARGE + counted - 1).len(),
            1
        );
        assert!(!open.indexes.contains_key(b"old".as_slice()));

        let gone: Vec<_> = ids.iter().map(|rest| id(rest)).collect();
        let (held, _) = held
            .run(permit(), move |index| index.apply(&gone, Vec::new()))
            .await
            .expect("all gone");
        assert_eq!(held.shared.charge.load(Ordering::Relaxed), MIN_CHARGE);
    });
}

/// Index work that fails or panics leaves no index behind, and work whose caller is gone still
/// ends before the next caller sees the index: nobody meets a half-changed one. The permit is
/// held just as long, so two pieces of work never run at once.
#[retcd_test]
fn index_work_that_fails_or_loses_its_caller_leaves_no_half_changed_index() {
    let rt = runtime();
    rt.block_on(async {
        let slot: Slot = Arc::new(tokio::sync::Mutex::new(None));
        let work = Arc::new(Semaphore::new(1));
        let hold = || async {
            let mut slot = Arc::clone(&slot).lock_owned().await;
            slot.get_or_insert_with(one_document);
            let shared = Arc::default();
            Held { slot, shared }
        };

        let permit = || Arc::clone(&work).try_acquire_owned().expect("free");
        let failed = hold().await.run(permit(), |index| {
            index.apply(&[id("a")], Vec::new())?;
            Err::<(), _>(SearchError::Index("test".to_owned()))
        });
        let failed = failed.await.map(|_| ());
        assert_eq!(failed, Err(SearchError::Index("test".to_owned())));
        assert!(slot.lock().await.is_none(), "dropped after an error");

        let panicked = hold()
            .await
            .run(permit(), |_| -> Result<(), _> { panic!("test") });
        let panicked = panicked.await.map(|_| ());
        assert!(
            matches!(panicked, Err(SearchError::Index(_))),
            "{panicked:?}"
        );
        assert!(slot.lock().await.is_none(), "dropped after a panic");

        let (started, running) = mpsc::channel();
        let (release, released) = mpsc::channel::<()>();
        let mut call = Box::pin(hold().await.run(permit(), move |index| {
            index.apply(&[id("a")], Vec::new())?;
            started.send(()).expect("the row waits");
            released.recv().expect("the row releases it");
            index.apply(&[], vec![text("b", 2, "beta")])
        }));
        // Polled once, so the work is running, then dropped as a cancelled query is.
        let first = tokio::time::timeout(Duration::ZERO, call.as_mut()).await;
        assert!(first.is_err(), "the work waits for this row");
        tokio::task::block_in_place(|| running.recv()).expect("it started");
        drop(call);
        assert!(slot.try_lock().is_err(), "the index is still locked");
        assert_eq!(work.available_permits(), 0, "and the permit still taken");
        release.send(()).expect("the work waits");
        let index = slot.lock().await;
        let index = index.as_ref().expect("whole, so put back");
        assert!(index.holds(&id("b"), 2), "both halves of the work");
        assert_eq!(index.documents(), 1);
    });
}

/// Three nodes of `partitions` partitions under `dir`, all in this process.
fn config(dir: &std::path::Path, partitions: u32) -> DbConfig {
    DbConfig {
        failover: None,
        partitions: Some(partitions),
        ack_floor: true,
        dir: dir.to_path_buf(),
        hold: Vec::new(),
        timeouts: Timeouts::default(),
        dedup_cap: None,
        dedup_retention: None,
        local: rdb_api::db::ALL_NODES.to_vec(),
        links: None,
        client: rdb_api::db::DEFAULT_CLIENT,
        boot: None,
        storage: rdb_api::StorageOptions::default(),
        addresses: None,
        history_budget_bytes: None,
        history_keep: None,
    }
}

/// A database of three nodes in this process, and a [`Search`] over it.
struct World {
    rt: tokio::runtime::Runtime,
    db: AsyncDb,
    search: Arc<Search>,
    _dir: Box<dyn std::any::Any + Send>,
}

impl World {
    fn open(partitions: u32, limits: Limits) -> Self {
        let rt = runtime();
        let dir = config_testkit::fs::temp_dir();
        let store = Arc::new(config_testkit::MemStore::new());
        let handle = rt.handle().clone();
        let db = rt.block_on(async {
            let db = AsyncDb::new(Arc::new(
                Db::open(config(dir.path(), partitions), store, handle)
                    .await
                    .expect("open"),
            ));
            db.wait_ready(LONG).await.expect("ready");
            db
        });
        let mut search = Search::new(db.clone());
        search.limits = limits;
        Self {
            rt,
            db,
            search: Arc::new(search),
            _dir: Box::new(dir),
        }
    }

    fn on<F: Future>(&self, call: F) -> F::Output {
        self.rt.block_on(call)
    }

    fn tenant(&self, app: &str) -> Tenant {
        let scope = Scope::new(app.as_bytes(), None).expect("a scope");
        Tenant {
            db: self.db.scoped(scope),
            workspace: 1,
            search: Arc::clone(&self.search),
        }
    }
}

fn document(rest: &str, text: &str) -> Document {
    Document {
        rest: Bytes::copy_from_slice(rest.as_bytes()),
        when: None,
        tags: Vec::new(),
        text: text.to_owned(),
    }
}

/// A delete that leaves no mark, past the helpers.
fn unmarked(rest: &str) -> ScopedDelete {
    ScopedDelete {
        id: text_key(&id(rest)),
        if_version: None,
    }
}

/// Runs `step`, on a thread of its own, each of the first `times` that the search or a write logs
/// `message`. The call that logs it waits for the step.
struct At {
    message: &'static str,
    step: Mutex<(usize, Box<dyn FnMut() + Send>)>,
}

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for At {
    fn on_event(
        &self,
        event: &tracing::Event<'_>,
        _ctx: tracing_subscriber::layer::Context<'_, S>,
    ) {
        if event.metadata().target().starts_with("rdb_search")
            && fields(event).contains(&format!("message={} ", self.message))
        {
            let (times, step) = &mut *lock(&self.step);
            if *times > 0 {
                *times -= 1;
                // The other calls of the runtime go on meanwhile.
                tokio::task::block_in_place(|| {
                    std::thread::scope(|scope| scope.spawn(step).join().expect("the step"));
                });
            }
        }
    }
}

/// What runs `step` when a call under it logs `message`; see [`At`].
fn at(
    message: &'static str,
    times: usize,
    step: impl FnMut() + Send + 'static,
) -> impl tracing::Subscriber {
    let step = Mutex::new((times, Box::new(step) as Box<dyn FnMut() + Send>));
    tracing_subscriber::registry().with(At { message, step })
}

/// One scope, and one workspace of it.
#[derive(Clone)]
struct Tenant {
    db: ScopedDb,
    workspace: u64,
    search: Arc<Search>,
}

impl Tenant {
    async fn put(&self, id: &str, text: &str) -> u64 {
        let documents = [document(id, text)];
        push(&self.db, self.workspace, G, &[], &documents, LONG)
            .await
            .expect("a push");
        let key = text_key(&self::id(id));
        let got = self.db.get(self.workspace, key).await.expect("a read");
        got.value.expect("stored").0
    }

    async fn delete(&self, id: &str) {
        let deletes = vec![unmarked(id)];
        let sent: Option<ScopedOk> = self
            .db
            .txn_with_deletes(self.workspace, None, Vec::new(), deletes, LONG)
            .await
            .expect("delete");
        assert!(sent.is_some(), "{id} was there");
        self.touch().await;
    }

    /// Move the facts of `G` and the marker, as every push does: the next search looks at the
    /// texts of `G` again.
    async fn touch(&self) {
        let facts = self.stored(facts_key(&G)).await.expect("facts");
        self.raw(facts_key(&G), facts).await;
        self.raw(Bytes::from_static(MARKER_ID), b"\xFF\x01").await;
    }

    async fn query(&self, words: &str, deadline: Duration) -> Result<Answer, SearchError> {
        self.search
            .query(
                &self.db,
                self.workspace,
                words,
                &Filter::default(),
                100,
                deadline,
            )
            .await
    }

    async fn recall(&self, said: &str) -> Result<Recalled, SearchError> {
        self.recall_with(said, Fresh::Now, LONG).await
    }

    async fn recall_with(
        &self,
        said: &str,
        fresh: Fresh,
        deadline: Duration,
    ) -> Result<Recalled, SearchError> {
        let ask = Ask {
            said,
            pasted: "",
            filter: &Filter::default(),
            now: 0,
            limit: 10,
            fresh,
        };
        self.search
            .recall(&self.db, self.workspace, &ask, deadline)
            .await
    }

    /// Push `documents` to `group`.
    async fn push(&self, group: Group, documents: &[Document]) -> Result<(), PushError> {
        push(&self.db, self.workspace, group, &[], documents, LONG).await
    }

    /// The documents `said` recalls, best first, each as the first byte of its group and its rest.
    async fn recalled(&self, said: &str) -> String {
        let recalled = self.recall(said).await.expect("an answer");
        let ids: Vec<_> = recalled
            .hits
            .iter()
            .map(|hit| {
                let rest = String::from_utf8_lossy(&hit.id[16..]);
                format!("{}{rest}", char::from(hit.id[0]))
            })
            .collect();
        ids.join(" ")
    }

    /// Store `value` as it is, past the helpers.
    async fn raw(&self, id: Bytes, value: impl AsRef<[u8]>) {
        let value = Bytes::copy_from_slice(value.as_ref());
        let put = self.db.put(self.workspace, id, value, None).await;
        put.expect("a plain put");
    }

    /// What is stored at `id`.
    async fn stored(&self, id: Bytes) -> Option<Bytes> {
        let got = self.db.get(self.workspace, id).await.expect("a read");
        got.value.map(|(_, value)| value)
    }

    /// How many groups `filter` lets a recall of "alpha" find, and whether it is behind.
    async fn passes(&self, filter: &Filter, fresh: Fresh) -> (usize, bool) {
        let ask = Ask {
            said: "alpha",
            pasted: "",
            filter,
            now: 0,
            limit: 10,
            fresh,
        };
        let recalled = self.search.recall(&self.db, self.workspace, &ask, LONG);
        let recalled = recalled.await.expect("an answer");
        (recalled.hits.len(), recalled.behind)
    }

    /// Remove `rests` from `group`.
    async fn remove(&self, group: Group, rests: &[&str]) -> Result<(), PushError> {
        let rests: Vec<_> = rests.iter().map(|r| Bytes::from(r.to_string())).collect();
        remove_documents(&self.db, self.workspace, group, &[], &rests, LONG).await
    }

    async fn delete_group(&self, group: Group) -> Result<Deleted, PushError> {
        delete_group(&self.db, self.workspace, group, LONG).await
    }

    /// Hide `group` and stop there, before any of its texts is deleted: the deadline passes at that
    /// moment. To drop the call instead is too late, when rDB answers before it is polled again.
    async fn hide(&self, group: Group) {
        let soon = Duration::from_millis(500);
        let late = at("group_hidden", 1, move || std::thread::sleep(soon));
        let deleted = delete_group(&self.db, self.workspace, group, soon);
        let deleted = deleted.with_subscriber(late).await;
        assert!(
            matches!(deleted, Ok(Deleted::Hidden | Deleted::Unsure)),
            "{deleted:?}"
        );
    }

    /// The ids of all documents that fit `words`. An answer names only the best of each group, so
    /// they are read from the index as the last search left it.
    fn fitting(&self, words: &str) -> Vec<Bytes> {
        let key = self.db.scope().prefix(self.workspace);
        let open = lock(&self.search.open);
        let view = open.indexes.get(&key[..]).and_then(|index| {
            let view = lock(&index.shared.view);
            view.clone()
        });
        view.map(|view| view.ids(words)).unwrap_or_default()
    }

    /// The answer to `words`, and the ids of all documents it counts, in order.
    async fn found(&self, words: &str) -> (String, Answer) {
        let answer = self.query(words, LONG).await.expect("an answer");
        let ids = self.fitting(words).into_iter().map(|id| {
            let rest = id.strip_prefix(&G).expect("of the one group");
            String::from_utf8(rest.to_vec()).expect("a text id")
        });
        let mut ids: Vec<_> = ids.collect();
        ids.sort();
        assert_eq!(answer.hits.len(), answer.groups);
        (ids.join(" "), answer)
    }
}

/// What one catch-up did: read, dropped, held after, and whether it began from nothing.
fn did(answer: &Answer) -> (usize, usize, usize, bool) {
    (
        answer.fetched,
        answer.removed,
        answer.documents,
        answer.rebuilt,
    )
}

/// rDB lets 8 reads wait on one partition and refuses the ones beyond. Every call here tries again,
/// so 16 users at the same moment are all answered. Cut: ask once in `Clock::admitted`, red.
/// Integration (~1 s): one database of three nodes.
#[retcd_test]
fn sixteen_users_at_once_on_one_partition_are_all_answered() {
    let world = World::open(1, LIMITS);
    let deadline = Duration::from_secs(5) * config_testkit::poll::deadline_scale();
    world.on(async {
        let mut users = tokio::task::JoinSet::new();
        for n in 0..16 {
            let t = world.tenant(&format!("user{n}"));
            users.spawn(async move {
                for round in 0..3_u8 {
                    let (group, said) = ([round; 16], format!("alpha{round}"));
                    let documents = [document("a", &said)];
                    let pushed = push(&t.db, 1, group, &[], &documents, deadline).await;
                    assert!(pushed.is_ok(), "push: {pushed:?}");
                    let ask = Ask {
                        said: &said,
                        pasted: "",
                        filter: &Filter::default(),
                        now: 0,
                        limit: 10,
                        fresh: Fresh::Now,
                    };
                    let recalled = t.search.recall(&t.db, 1, &ask, deadline).await;
                    let recalled = recalled.map(|recalled| recalled.hits.len());
                    assert_eq!(recalled, Ok(1), "recall");
                    let answer = t.query(&said, deadline).await;
                    assert_eq!(answer.map(|answer| answer.matched), Ok(1), "query");
                    let deleted = delete_group(&t.db, 1, group, deadline).await;
                    assert!(
                        matches!(deleted, Ok(Deleted::Cleared)),
                        "delete: {deleted:?}"
                    );
                }
            });
        }
        while let Some(user) = users.join_next().await {
            user.expect("every call of this user");
        }
    });
}

/// A call is made again only while rDB says it had no room and wrote nothing, and only when the
/// wait ends before the deadline. No database.
#[retcd_test]
fn a_call_rdb_had_no_room_for_is_made_again_until_the_deadline() {
    let no_room = ApiError::from_kernel(&rdb_api::RdbError::Overloaded {
        partition: PartitionId(1),
    });
    assert!(no_room.no_mutation, "{no_room}");
    let (mut maybe_written, mut other) = (no_room.clone(), no_room.clone());
    maybe_written.no_mutation = false;
    other.kind = ErrorKind::Unavailable;
    let much_later = no_room.clone().with_retry_after(LONG + LONG);
    let short = Duration::from_millis(30);
    runtime().block_on(async {
        for (case, refused, times, deadline, calls) in [
            ("then there is room", &no_room, 3, LONG, 4..=4),
            (
                "the deadline has passed",
                &no_room,
                9,
                Duration::ZERO,
                1..=1,
            ),
            ("never room", &no_room, 1_000, short, 2..=30),
            ("perhaps written", &maybe_written, 1, LONG, 1..=1),
            ("another refusal", &other, 1, LONG, 1..=1),
            ("room after the deadline", &much_later, 1, LONG, 1..=1),
        ] {
            let made = AtomicUsize::new(0);
            let call = || async {
                if made.fetch_add(1, Ordering::Relaxed) < times {
                    Err(refused.clone())
                } else {
                    Ok(())
                }
            };
            let answer = Clock::start(deadline).admitted(call).await;
            let made = made.into_inner();
            assert!(calls.contains(&made), "{case}: {made} calls");
            let want = if made > times {
                Ok(())
            } else {
                Err(refused.clone())
            };
            assert_eq!(answer, want, "{case}");
        }
    });
    // A push that never had room says so as `Busy`: its caller did not read anything.
    let refused = |error| PushError::from(ScopedPutError { error, sent: None });
    assert!(matches!(refused(no_room), PushError::Busy));
    assert!(matches!(refused(much_later), PushError::Rdb(_)));
}

/// A push of a new text reads no text by itself, also when texts with near ids are stored: the one
/// list says that it is new. Integration (~1 s): one database of three nodes.
#[retcd_test]
fn a_push_of_a_new_text_reads_none_by_itself() {
    let world = World::open(1, LIMITS);
    let t = world.tenant("app");
    let events = Events::default();
    let collecting = tracing_subscriber::registry().with(events.clone());
    let _collecting = tracing::subscriber::set_default(collecting);
    world.on(async {
        for n in 50..60 {
            t.push(G, &[document(&n.to_string(), "x")])
                .await
                .expect("a push");
            let listed = events.take("group_texts_listed");
            assert_eq!(listed.len(), 1, "{listed:?}");
            assert!(listed[0].contains(" texts=1 to_read=0 "), "{n}: {listed:?}");
        }
        t.push(G, &[document("57", "y")]).await.expect("an edit");
        let listed = events.take("group_texts_listed");
        assert!(listed[0].contains(" texts=1 to_read=1 "), "{listed:?}");
    });
}

/// Two pushes of one document at the same moment: at least one lands, the text that stays is one
/// that said `ok`, and the other push says that another writer was there. Two pushes of two
/// documents to a new group both land. Integration (~1 s): one database of three nodes.
#[retcd_test]
fn two_pushes_at_once_never_lose_a_text_that_said_ok() {
    let world = World::open(1, LIMITS);
    let t = world.tenant("app");
    world.on(async {
        let mut changed = 0;
        for round in 0..20_u8 {
            let group = [round; 16];
            let both = |rests: [&str; 2], texts: [&str; 2]| {
                let left = [document(rests[0], texts[0])];
                let right = [document(rests[1], texts[1])];
                let (t, u) = (t.clone(), t.clone());
                let left = tokio::spawn(async move { t.push(group, &left).await });
                let right = tokio::spawn(async move { u.push(group, &right).await });
                async move { [left.await.expect("left"), right.await.expect("right")] }
            };
            for pushed in both(["a", "b"], ["alpha"; 2]).await {
                assert!(pushed.is_ok(), "two documents, round {round}: {pushed:?}");
            }

            let texts = ["left", "right"];
            let mut said_ok = Vec::new();
            for (text, pushed) in texts.into_iter().zip(both(["one"; 2], texts).await) {
                match pushed {
                    Ok(()) => said_ok.push(text),
                    Err(PushError::Changed(_)) => changed += 1,
                    Err(other) => panic!("round {round}: {other:?}"),
                }
            }
            let id = text_key(&[&group[..], b"one"].concat());
            let stored = Record::of_text(&t.stored(id).await.expect("one text"));
            assert!(
                matches!(&stored, Record::Live { text, .. } if said_ok.contains(&&text[..])),
                "round {round}: {stored:?}, ok: {said_ok:?}"
            );
        }
        assert!(changed > 0, "no two pushes met");
    });
}

/// Eight other pushes to the group come between a write and its look at the facts, one a try. The
/// write is tried again until it is alone: the deadline is far. For a push and for a delete.
/// Integration (~2 s): one database of three nodes.
#[retcd_test]
fn a_write_that_loses_eight_races_is_tried_until_it_lands() {
    let world = World::open(1, LIMITS);
    let t = world.tenant("app");
    world.on(async {
        t.push(G, &[document("a", "alpha")]).await.expect("a push");
        let races = |write: char| {
            let (faster, rt) = (t.clone(), tokio::runtime::Handle::current());
            let mut race = 0;
            at("group_facts_read", 8, move || {
                race += 1;
                let other = [document(&format!("{write}{race}"), "beta")];
                let pushed = rt.block_on(faster.push(G, &other));
                pushed.expect("the faster one");
            })
        };
        let documents = [document("b", "alpha")];
        let pushed = t.push(G, &documents).with_subscriber(races('p')).await;
        assert!(pushed.is_ok(), "{pushed:?}");
        assert_eq!(t.found("alpha").await.0, "a b");
        assert_eq!(t.found("beta").await.1.matched, 8);
        let deleted = t.delete_group(G).with_subscriber(races('d')).await;
        assert!(matches!(deleted, Ok(Deleted::Cleared)), "{deleted:?}");
        assert_eq!(did(&t.found("alpha").await.1).2, 0);
    });
}

/// Another push of the same document comes after this one read the facts and before it reads the
/// text, also as the one that makes the group. This one is not written, and says so.
/// Integration (~1 s): one database of three nodes.
#[retcd_test]
fn a_push_between_the_two_reads_of_another_is_not_lost() {
    let world = World::open(1, LIMITS);
    let t = world.tenant("app");
    world.on(async {
        for case in ["a new group", "a group that is there"] {
            let (faster, rt) = (t.clone(), tokio::runtime::Handle::current());
            let between = at("group_facts_read", 1, move || {
                let pushed = rt.block_on(faster.push(G, &[document("a", case)]));
                pushed.expect("the faster one");
            });
            let slower = [document("a", "slower")];
            let pushed = t.push(G, &slower).with_subscriber(between).await;
            assert!(
                matches!(&pushed, Err(PushError::Changed(rests)) if rests[..] == ["a"]),
                "{case}: {pushed:?}"
            );
            let stored = Record::of_text(&t.stored(text_key(&id("a"))).await.expect("a text"));
            assert!(
                matches!(&stored, Record::Live { text, .. } if text == case),
                "{stored:?}"
            );
        }
    });
}

/// A write that cannot end in time is not started, and the answer says that nothing was written.
/// Too little is left before the call, after the look at the facts, and after the hiding.
/// Integration (~2 s): one database of three nodes.
#[retcd_test]
fn a_write_that_would_end_after_the_deadline_is_not_started() {
    let world = World::open(1, LIMITS);
    let t = world.tenant("app");
    let (soon, too_soon) = (Duration::from_millis(400), Duration::from_millis(50));
    let late = |message| at(message, 1, move || std::thread::sleep(soon));
    world.on(async {
        let documents = [document("a", "alpha")];
        let pushed = push(&t.db, 1, G, &[], &documents, too_soon).await;
        assert!(matches!(pushed, Err(PushError::Busy)), "{pushed:?}");
        let pushed = push(&t.db, 1, G, &[], &documents, soon);
        let pushed = pushed.with_subscriber(late("group_facts_read")).await;
        assert!(matches!(pushed, Err(PushError::Busy)), "{pushed:?}");
        for id in [facts_key(&G), text_key(&id("a"))] {
            assert_eq!(t.stored(id).await, None);
        }

        t.push(G, &documents).await.expect("a push");
        let deleted = delete_group(&t.db, 1, G, too_soon).await;
        assert!(matches!(deleted, Err(PushError::Busy)), "{deleted:?}");
        assert_eq!(t.found("alpha").await.0, "a");
        let deleted = delete_group(&t.db, 1, G, soon);
        let deleted = deleted.with_subscriber(late("group_hidden")).await;
        // `Hidden` when the last look at the group got its answer at the very end.
        assert!(
            matches!(deleted, Ok(Deleted::Hidden | Deleted::Unsure)),
            "{deleted:?}"
        );
        assert!(t.stored(text_key(&id("a"))).await.is_some(), "not cleared");
        assert_eq!(t.found("alpha").await.0, "");

        // Somebody restores the group meanwhile: the answer never says to call again.
        let group = [b'r'; 16];
        t.push(group, &documents).await.expect("a push");
        let facts = t.stored(facts_key(&group)).await.expect("facts");
        let (restorer, rt) = (t.clone(), tokio::runtime::Handle::current());
        let restored = at("group_hidden", 1, move || {
            rt.block_on(restorer.raw(facts_key(&group), &facts));
            std::thread::sleep(soon);
        });
        let deleted = delete_group(&t.db, 1, group, soon);
        let deleted = deleted.with_subscriber(restored).await;
        assert!(
            matches!(deleted, Ok(Deleted::Restored | Deleted::Unsure)),
            "{deleted:?}"
        );
    });
}

/// A first push that is wrong or too large leaves nothing, so the next one still gives the group
/// its tags. The largest one of each kind is taken: the limits here are rDB's own.
/// Integration (~1 s): one database of three nodes, texts of 1 MiB.
#[retcd_test]
fn a_refused_first_push_leaves_no_group() {
    let world = World::open(1, LIMITS);
    let t = world.tenant("app");
    let sized = |rest: &str, len: usize| document(rest, &"x".repeat(len));
    let many = |count: usize| -> Vec<_> { (0..count).map(|n| sized(&n.to_string(), 1)).collect() };
    // What two texts of one-byte rests may hold together, by the sum in embed.md. The scope and
    // the space are in each id; the group `G` has no zero byte.
    let scope = t.db.scope().prefix(1);
    let zeros = scope.iter().filter(|byte| **byte == 0).count();
    let puts = 4 * (scope.len() + zeros + 71) + 2 * (5 + 17) + (5 + 16) + 5;
    // The heads of the texts, the facts and the marker.
    let both = rdb_api::MAX_WRITE - 265 - puts - 2 * 13 - 9 - 2;
    let halves = |all: usize| vec![sized("a", all / 2), sized("b", all - all / 2)];
    let id = |len: usize| vec![sized(&"r".repeat(len), 1)];
    let tags = [Bytes::from("ws:home")];
    let no_tag = vec![Document {
        tags: vec![Bytes::new()],
        ..document("a", "alpha")
    }];
    world.on(async {
        for (case, refused) in [
            ("documents", many(254)),
            ("one id", id(865)),
            ("one document", vec![sized("a", rdb_api::MAX_VALUE - 12)]),
            ("in all", halves(both + 1)),
            ("a tag", no_tag),
            ("no document", Vec::new()),
            ("one id twice", vec![document("a", "x"), document("a", "y")]),
        ] {
            let pushed = push(&t.db, 1, G, &tags, &refused, LONG).await;
            match pushed.expect_err(case) {
                PushError::Rdb(e) => {
                    assert_eq!(e.error.kind, ErrorKind::TooLarge, "{case}: {e}");
                    assert!(e.error.detail.starts_with("push wrote nothing: "), "{e}");
                }
                other => assert!(matches!(other, PushError::Invalid(_)), "{case}: {other:?}"),
            }
            assert_eq!(t.stored(facts_key(&G)).await, None, "{case}");
        }
        for (group, largest) in [
            (1, many(253)),
            (2, id(864)),
            (3, vec![sized("a", rdb_api::MAX_VALUE - 13)]),
            (4, halves(both)),
        ] {
            let pushed = t.push([group; 16], &largest).await;
            assert!(pushed.is_ok(), "{group}: {pushed:?}");
        }
    });
}

/// A deleted group: hidden in one step, before a text is deleted; a late push is refused; the next
/// delete clears it. The same for a group nobody pushed to yet. A clearing that meets something it
/// cannot delete says `Hidden`, because the group is, and goes on once that is gone.
/// Integration (~1 s): one database of three nodes.
#[retcd_test]
fn a_deleted_group_is_hidden_at_once_and_takes_no_late_push() {
    let world = World::open(1, LIMITS);
    let t = world.tenant("app");
    world.on(async {
        t.push(G, &[document("a", "alpha"), document("b", "alpha")])
            .await
            .expect("a push");
        assert_eq!(t.found("alpha").await.0, "a b");
        t.hide(G).await;
        assert!(t.stored(text_key(&id("a"))).await.is_some(), "not cleared");
        assert_eq!(t.found("alpha").await.0, "");
        assert_eq!(t.recalled("alpha").await, "");
        let new = [*b"nobody pushed it", G];
        let never = t.delete_group(new[0]).await;
        assert!(matches!(never, Ok(Deleted::Cleared)), "{never:?}");
        for group in new {
            let late = t.push(group, &[document("c", "alpha")]).await;
            assert!(matches!(late, Err(PushError::GroupDeleted)), "{late:?}");
        }
        for again in 1..=2 {
            let deleted = t.delete_group(G).await;
            assert!(
                matches!(deleted, Ok(Deleted::Cleared)),
                "{again}: {deleted:?}"
            );
        }
        for gone in ["a", "b", "c"] {
            assert_eq!(t.stored(text_key(&id(gone))).await, None, "{gone}");
        }
        // The clearing hides nothing more, so nothing is listed for it.
        assert_eq!(did(&t.found("alpha").await.1), (0, 0, 0, false));

        // A map does not fit one record, so the clearing of its group is refused.
        let group = [b'm'; 16];
        t.push(group, &[document("a", "alpha")])
            .await
            .expect("a push");
        let map = text_key(&[&group[..], b"map"].concat());
        let entry = ElemOp::Put(Value::Text("k".into()), Value::Text("v".into()));
        t.db.write(1, map.clone(), Change::Map(vec![entry]), None)
            .await
            .expect("a map");
        let refused = t.delete_group(group).await;
        assert!(matches!(refused, Ok(Deleted::Hidden)), "{refused:?}");
        assert_eq!(t.recalled("alpha").await, "");
        t.db.write(1, map, Change::Delete, None)
            .await
            .expect("delete the map");
        let deleted = t.delete_group(group).await;
        assert!(matches!(deleted, Ok(Deleted::Cleared)), "{deleted:?}");
    });
}

/// A removed document is gone from every answer at once, and its neighbour is not. A late push of
/// removed ones is refused whole and names all of them, also one that was never stored; the message
/// names none. What is left can be pushed. A remove that is first makes the group, with its tags.
/// Integration (~1 s): one database of three nodes.
#[retcd_test]
fn a_removed_document_stays_away_and_a_late_push_names_it() {
    let world = World::open(1, LIMITS);
    let t = world.tenant("app");
    world.on(async {
        let documents = ["a", "b", "c", "d"].map(|rest| document(rest, "alpha"));
        t.push(G, &documents[..3]).await.expect("a push");
        assert_eq!(t.found("alpha").await.0, "a b c");
        for again in 1..=2 {
            t.remove(G, &["d", "a", "c"]).await.expect("a remove");
            assert_eq!(t.found("alpha").await.0, "b", "{again}");
            assert_eq!(t.recalled("alpha").await, "tb", "{again}");
        }
        let late = t.push(G, &documents).await.expect_err("removed ones");
        assert!(
            matches!(&late, PushError::DocumentDeleted(rests) if rests[..] == ["a", "c", "d"]),
            "{late:?}"
        );
        let said = "3 of the documents were removed; nothing was written";
        assert_eq!(late.to_string(), said);
        t.push(G, &documents[1..2]).await.expect("the one left");
        assert_eq!(t.found("alpha").await.0, "b");

        // A mark does not go over a map, and then none of the call is removed.
        let entry = ElemOp::Put(Value::Text("k".into()), Value::Text("v".into()));
        let map = Change::Map(vec![entry]);
        t.db.write(1, text_key(&id("map")), map, None)
            .await
            .expect("a map");
        let refused = t.remove(G, &["b", "map"]).await;
        assert!(
            matches!(&refused, Err(PushError::Rdb(refused))
                if refused.error.kind == ErrorKind::InvalidArgument),
            "{refused:?}"
        );
        assert_eq!(t.recalled("alpha").await, "tb");

        let (group, home) = ([b'n'; 16], [Bytes::from("ws:home")]);
        let gone = [Bytes::from("a")];
        let removed = remove_documents(&t.db, 1, group, &home, &gone, LONG).await;
        assert!(removed.is_ok(), "{removed:?}");
        t.push(group, &documents[1..2]).await.expect("a push");
        let facts = Record::of_facts(&t.stored(facts_key(&group)).await.expect("facts"));
        assert!(
            matches!(&facts, Record::Live { tags, .. } if tags[..] == home),
            "{facts:?}"
        );
    });
}

/// A push and a remove of one document meet, each between the other's look and its write. The
/// remove holds both times, and a push that was not written says why.
/// Integration (~1 s): one database of three nodes.
#[retcd_test]
fn a_remove_that_meets_a_push_holds() {
    let world = World::open(1, LIMITS);
    let t = world.tenant("app");
    world.on(async {
        let documents = [document("a", "alpha"), document("b", "alpha")];
        t.push(G, &documents).await.expect("a push");
        let (other, rt) = (t.clone(), tokio::runtime::Handle::current());
        let between = at("group_texts_listed", 1, move || {
            let removed = rt.block_on(other.remove(G, &["a"]));
            removed.expect("the faster one");
        });
        let pushed = t.push(G, &documents).with_subscriber(between).await;
        assert!(
            matches!(&pushed, Err(PushError::DocumentDeleted(rests)) if rests[..] == ["a"]),
            "{pushed:?}"
        );
        assert_eq!(t.found("alpha").await.0, "b");

        let (other, rt) = (t.clone(), tokio::runtime::Handle::current());
        let between = at("group_live", 1, move || {
            let pushed = rt.block_on(other.push(G, &[document("b", "alpha beta")]));
            pushed.expect("the faster one");
        });
        let removed = t.remove(G, &["b"]).with_subscriber(between).await;
        assert!(removed.is_ok(), "{removed:?}");
        assert_eq!(t.found("alpha").await.0, "");
    });
}

/// A group that moved is at once gone from under its old tags, also in an answer that does not
/// wait, and found under the new ones after a catch-up. A later push with the old tags does not
/// move it back. A field this program does not know stays. No group, or a deleted one: an error.
/// Integration (~1 s): one database of three nodes.
#[retcd_test]
fn a_moved_group_goes_by_its_new_tags_only() {
    let limits = Limits {
        wait: Duration::ZERO,
        ..LIMITS
    };
    let world = World::open(1, limits);
    let t = world.tenant("app");
    let [old, new] = ["ws:old", "ws:new"].map(Bytes::from);
    let under = |tag: &Bytes| Filter {
        tags: vec![vec![tag.clone()]],
        ..Filter::default()
    };
    let not_new = Filter {
        not_tags: vec![new.clone()],
        ..Filter::default()
    };
    let move_to = async |group, tag: &Bytes| {
        set_group_tags(&t.db, 1, group, std::slice::from_ref(tag), LONG).await
    };
    world.on(async {
        // A map of `n: 1` and the old tag.
        let facts = [&hex("FF 01 A2 61 6E 01 64 74 61 67 73 81 46")[..], &old].concat();
        t.raw(facts_key(&G), &facts).await;
        let alpha = [document("a", "alpha")];
        t.push(G, &alpha).await.expect("a push");
        assert_eq!(t.passes(&under(&old), Fresh::Now).await, (1, false));

        move_to(G, &new).await.expect("a move");
        assert_eq!(t.passes(&under(&old), Fresh::Held).await, (0, true));
        for filter in [&under(&old), &not_new] {
            assert_eq!(t.passes(filter, Fresh::Held).await.0, 0);
            assert_eq!(t.passes(filter, Fresh::Now).await, (0, false));
        }
        assert_eq!(t.passes(&under(&new), Fresh::Now).await, (1, false));

        let late = push(&t.db, 1, G, std::slice::from_ref(&old), &alpha, LONG).await;
        late.expect("a late push");
        assert_eq!(t.passes(&under(&old), Fresh::Now).await, (0, false));
        assert_eq!(t.passes(&under(&new), Fresh::Now).await, (1, false));
        let facts = [&hex("FF 01 A2 61 6E 01 64 74 61 67 73 81 46")[..], &new].concat();
        assert_eq!(t.stored(facts_key(&G)).await.expect("facts"), facts);

        // The filter does not name the tag that is new, so the hit stays.
        let both = [new.clone(), Bytes::from("x:y")];
        let moved = set_group_tags(&t.db, 1, G, &both, LONG).await;
        moved.expect("a move");
        assert_eq!(t.passes(&under(&new), Fresh::Held).await.0, 1);

        let none = move_to([b'n'; 16], &new).await;
        assert!(matches!(none, Err(PushError::NoGroup)), "{none:?}");
        t.delete_group(G).await.expect("deleted");
        let deleted = move_to(G, &new).await;
        assert!(
            matches!(deleted, Err(PushError::GroupDeleted)),
            "{deleted:?}"
        );
    });
}

/// After a move every text of the group is read again. Recalls with no time for it say `Behind`
/// and each leaves less to do: in the end all texts are found under the new tag, none by the old.
/// Integration (~1 s): one database of three nodes, 300 short texts.
#[retcd_test]
fn a_move_is_caught_up_with_however_short_the_deadlines_are() {
    let world = World::open(1, LIMITS);
    let t = world.tenant("app");
    let [old, new] = ["ws:old", "ws:new"].map(Bytes::from);
    let recall = async |said: &str, tag: &Bytes, deadline| {
        let filter = Filter {
            tags: vec![vec![tag.clone()]],
            ..Filter::default()
        };
        let ask = Ask {
            said,
            pasted: "",
            filter: &filter,
            now: 0,
            limit: 10,
            fresh: Fresh::Now,
        };
        t.search.recall(&t.db, 1, &ask, deadline).await
    };
    world.on(async {
        for batch in 0..3 {
            let documents = (0..100).map(|n| document(&format!("{batch}{n:02}"), "alpha"));
            let mut documents: Vec<_> = documents.collect();
            documents[99].text = format!("last{batch}");
            let pushed = push(&t.db, 1, G, std::slice::from_ref(&old), &documents, LONG).await;
            pushed.expect("100 texts");
        }
        let found = recall("last2", &old, LONG).await.expect("an answer");
        assert_eq!(found.hits.len(), 1);
        let moved = set_group_tags(&t.db, 1, G, std::slice::from_ref(&new), LONG).await;
        moved.expect("a move");
        let mut behind = 0;
        let caught_up = async {
            while let Err(error) = recall("last2", &new, Duration::ZERO).await {
                assert!(matches!(error, SearchError::Behind { .. }), "{error:?}");
                behind += 1;
            }
        };
        let caught_up = tokio::time::timeout(LONG, caught_up).await;
        caught_up.expect("each recall gets further");
        assert!(behind > 0, "no deadline passed");
        for last in ["last0", "last1", "last2"] {
            for (tag, hits) in [(&old, 0), (&new, 1)] {
                let recalled = recall(last, tag, LONG).await.expect("an answer");
                assert_eq!(recalled.hits.len(), hits, "{last} under {tag:?}");
            }
        }
    });
}

/// A group is deleted and restored between the look of a call at it and the write of that call. The
/// call is for the group as it was: it changes nothing in the restored one, and says so. The same
/// when there was no group at its first look. And a restore does not open a group that was
/// restored and deleted again while it ran.
/// Integration (~1 s): one database of three nodes.
#[retcd_test]
fn a_call_that_runs_across_a_restore_changes_nothing() {
    let world = World::open(1, LIMITS);
    let t = world.tenant("app");
    let [old, new] = ["ws:old", "ws:new"].map(|tag| [Bytes::from(tag)]);
    world.on(async {
        let calls = ["push", "first push", "remove", "move", "delete"];
        for (call, group) in calls.into_iter().zip(1..) {
            let group = [group; 16];
            let text = text_key(&[&group[..], b"a"].concat());
            if call != "first push" {
                let pushed = t.push(group, &[document("a", "old")]).await;
                pushed.expect("a push");
            }
            let (other, rt, tags) = (t.clone(), tokio::runtime::Handle::current(), new.clone());
            let between = at("group_facts_read", 1, move || {
                rt.block_on(async {
                    let first = other.push(group, &[document("b", "old")]).await;
                    first.expect("a push");
                    other.delete_group(group).await.expect("deleted");
                    let restored = restore_group(&other.db, 1, group, &tags, LONG).await;
                    restored.expect("restored");
                    let again = other.push(group, &[document("a", "new")]).await;
                    again.expect("a push");
                });
            });
            let late = [document("c", "late")];
            let said = match call {
                "remove" => t.remove(group, &["a"]).with_subscriber(between).await,
                "move" => {
                    let moved = set_group_tags(&t.db, 1, group, &old, LONG);
                    moved.with_subscriber(between).await
                }
                "delete" => {
                    let deleted = t.delete_group(group).with_subscriber(between).await;
                    assert!(matches!(deleted, Ok(Deleted::Restored)), "{deleted:?}");
                    Err(PushError::GroupDeleted)
                }
                _ => t.push(group, &late).with_subscriber(between).await,
            };
            assert!(
                matches!(said, Err(PushError::GroupDeleted)),
                "{call}: {said:?}"
            );
            let facts = Record::of_facts(&t.stored(facts_key(&group)).await.expect("facts"));
            assert!(
                matches!(&facts, Record::Live { tags, life: Some(_), .. } if tags[..] == new),
                "{call}: {facts:?}"
            );
            let kept = Record::of_text(&t.stored(text).await.expect("its text"));
            assert!(
                matches!(&kept, Record::Live { text, .. } if text == "new"),
                "{call}: {kept:?}"
            );
            let late = text_key(&[&group[..], b"c"].concat());
            assert_eq!(t.stored(late).await, None, "{call}");
        }

        t.delete_group(G).await.expect("deleted");
        for life in 1..=2 {
            let (other, rt) = (t.clone(), tokio::runtime::Handle::current());
            let between = at("group_cleared", 1, move || {
                rt.block_on(async {
                    let restored = restore_group(&other.db, 1, G, &[], LONG).await;
                    restored.expect("restored");
                    other.delete_group(G).await.expect("deleted again");
                });
            });
            let late = restore_group(&t.db, 1, G, &old, LONG);
            let late = late.with_subscriber(between).await;
            assert!(
                matches!(late, Err(PushError::GroupDeleted)),
                "{life}: {late:?}"
            );
            let facts = Record::of_facts(&t.stored(facts_key(&G)).await.expect("a mark"));
            assert!(
                matches!(facts, Record::Deleted { life: Some(_) }),
                "{life}: {facts:?}"
            );
        }
        let restored = restore_group(&t.db, 1, G, &old, LONG).await;
        assert!(restored.is_ok(), "{restored:?}");
    });
}

/// A delete of a group that is hidden already, while a restore runs: after its first look, and
/// after its clearing. The delete wins: the restore opens nothing, and says so. Of two deletes at
/// once, of a live group and of a hidden one, both end, and neither says `Restored`.
/// Integration (~1 s): one database of three nodes.
#[retcd_test]
fn a_delete_wins_over_a_running_restore_and_two_deletes_both_end() {
    let world = World::open(1, LIMITS);
    let t = world.tenant("app");
    let is_marked = async |group| {
        let facts = Record::of_facts(&t.stored(facts_key(&group)).await.expect("a mark"));
        matches!(facts, Record::Deleted { .. })
    };
    world.on(async {
        for after in ["group_facts_read", "group_cleared"] {
            t.push(G, &[document("a", "alpha")]).await.expect("a push");
            t.hide(G).await;
            let (other, rt) = (t.clone(), tokio::runtime::Handle::current());
            let between = at(after, 1, move || {
                let deleted = rt.block_on(other.delete_group(G));
                assert!(matches!(deleted, Ok(Deleted::Cleared)), "{deleted:?}");
            });
            let opened = restore_group(&t.db, 1, G, &[], LONG);
            let opened = opened.with_subscriber(between).await;
            assert!(
                matches!(opened, Err(PushError::GroupDeleted)),
                "{after}: {opened:?}"
            );
            assert!(is_marked(G).await, "{after}");
            let opened = restore_group(&t.db, 1, G, &[], LONG).await;
            assert!(opened.is_ok(), "{after}: {opened:?}");
        }

        for (after, hidden) in [
            ("group_facts_read", false),
            ("group_facts_read", true),
            ("group_hidden", false),
        ] {
            t.push(G, &[document("a", "alpha")]).await.expect("a push");
            if hidden {
                t.hide(G).await;
            }
            let (other, rt) = (t.clone(), tokio::runtime::Handle::current());
            let between = at(after, 1, move || {
                let deleted = rt.block_on(other.delete_group(G));
                assert!(matches!(deleted, Ok(Deleted::Cleared)), "{deleted:?}");
            });
            let deleted = t.delete_group(G).with_subscriber(between).await;
            assert!(
                matches!(deleted, Ok(Deleted::Unsure)),
                "{after}, {hidden}: {deleted:?}"
            );
            assert!(is_marked(G).await, "{after}, {hidden}");
            assert_eq!(t.stored(text_key(&id("a"))).await, None);
            let opened = restore_group(&t.db, 1, G, &[], LONG).await;
            assert!(opened.is_ok(), "{after}, {hidden}: {opened:?}");
        }

        for _ in 0..20 {
            t.push(G, &[document("a", "alpha")]).await.expect("a push");
            let both = tokio::join!(t.delete_group(G), t.delete_group(G));
            let said = [both.0, both.1].map(|deleted| deleted.expect("hidden"));
            let fits = |deleted| matches!(deleted, Deleted::Cleared | Deleted::Unsure);
            assert!(said.into_iter().all(fits), "{said:?}");
            assert!(said.contains(&Deleted::Cleared), "{said:?}");
            assert_eq!(t.stored(text_key(&id("a"))).await, None);
            let opened = restore_group(&t.db, 1, G, &[], LONG).await;
            assert!(opened.is_ok(), "{opened:?}");
        }
    });
}

/// A restore that is stopped halfway: the group stays hidden and the answer says so, never that
/// nothing was written. The same call then goes on and opens it, empty, with its own tags, and a
/// removed document is taken again. Of two restores at once one opens the group.
/// Integration (~1 s): one database of three nodes, 260 short texts.
#[retcd_test]
fn a_restore_that_stopped_leaves_the_group_hidden_and_goes_on() {
    let world = World::open(1, LIMITS);
    let t = world.tenant("app");
    let [mine, theirs] = ["ws:mine", "ws:theirs"].map(|tag| [Bytes::from(tag)]);
    let tags_now = async || match Record::of_facts(&t.stored(facts_key(&G)).await.expect("facts")) {
        Record::Live { tags, .. } => Some(tags),
        _ => None,
    };
    world.on(async {
        for batch in 0..2 {
            let documents = (0..130).map(|n| document(&format!("{batch}{n:03}"), "alpha"));
            let documents: Vec<_> = documents.collect();
            t.push(G, &documents).await.expect("130 texts");
        }
        t.remove(G, &["0000"]).await.expect("a remove");
        // A map in the second batch: it does not fit one record, so the clearing ends there.
        let map = text_key(&id("zmap"));
        let entry = ElemOp::Put(Value::Text("k".into()), Value::Text("v".into()));
        let put = t.db.write(1, map.clone(), Change::Map(vec![entry]), None);
        put.await.expect("a map");
        t.hide(G).await;

        let stopped = restore_group(&t.db, 1, G, &mine, LONG).await;
        let Err(PushError::Rdb(refused)) = stopped else {
            panic!("{stopped:?}")
        };
        for said in [refused.to_string(), PushError::Busy.to_string()] {
            assert!(said.contains("it goes on where it stopped"), "{said}");
        }
        assert!(refused.to_string().contains("still hidden"), "{refused}");
        assert!(!refused.to_string().contains("wrote nothing"), "{refused}");
        assert_eq!(t.stored(text_key(&id("0001"))).await, None, "one batch");
        assert!(t.stored(text_key(&id("1129"))).await.is_some(), "not all");
        assert_eq!(tags_now().await, None);
        assert_eq!(t.recalled("alpha").await, "");
        let late = t.push(G, &[document("a", "alpha")]).await;
        assert!(matches!(late, Err(PushError::GroupDeleted)), "{late:?}");

        let gone = t.db.write(1, map, Change::Delete, None).await;
        gone.expect("delete the map");
        let again = restore_group(&t.db, 1, G, &mine, LONG).await;
        assert!(again.is_ok(), "{again:?}");
        assert_eq!(tags_now().await.as_deref(), Some(&mine[..]));
        assert_eq!(t.found("alpha").await.1.documents, 0);
        t.push(G, &[document("0000", "alpha")])
            .await
            .expect("again");
        assert_eq!(t.found("alpha").await.0, "0000");

        t.delete_group(G).await.expect("deleted");
        let (other, rt, tags) = (t.clone(), tokio::runtime::Handle::current(), theirs.clone());
        let between = at("group_cleared", 1, move || {
            let first = rt.block_on(restore_group(&other.db, 1, G, &tags, LONG));
            first.expect("the faster one");
        });
        let second = restore_group(&t.db, 1, G, &mine, LONG);
        let second = second.with_subscriber(between).await;
        assert!(matches!(second, Err(PushError::NotDeleted)), "{second:?}");
        assert_eq!(tags_now().await.as_deref(), Some(&theirs[..]));
    });
}

/// A group is restored and filled again while the delete before that still clears: the delete takes
/// none of the new texts, and says that the group was restored.
/// Integration (~1 s): one database of three nodes, 300 short texts.
#[retcd_test]
fn a_delete_that_still_clears_takes_no_text_of_the_restored_group() {
    let world = World::open(1, LIMITS);
    let t = world.tenant("app");
    world.on(async {
        for batch in 0..2 {
            let documents = (0..150).map(|n| document(&format!("{batch}{n:03}"), "old"));
            let documents: Vec<_> = documents.collect();
            t.push(G, &documents).await.expect("150 texts");
        }
        let (other, rt) = (t.clone(), tokio::runtime::Handle::current());
        let between = at("group_cleared_batch", 1, move || {
            rt.block_on(async {
                let restored = restore_group(&other.db, 1, G, &[], LONG).await;
                restored.expect("restored");
                let new = ["0000", "1149"].map(|rest| document(rest, "new"));
                other.push(G, &new).await.expect("a push");
            });
        });
        let deleted = t.delete_group(G).with_subscriber(between).await;
        assert!(matches!(deleted, Ok(Deleted::Restored)), "{deleted:?}");
        assert_eq!(t.found("new").await.0, "0000 1149");
        assert_eq!(t.found("old").await.0, "");

        // Restored after the clearing found nothing more, and before the delete answers.
        let (other, rt) = (t.clone(), tokio::runtime::Handle::current());
        let between = at("group_cleared", 1, move || {
            let restored = rt.block_on(restore_group(&other.db, 1, G, &[], LONG));
            restored.expect("restored");
        });
        let deleted = t.delete_group(G).with_subscriber(between).await;
        assert!(matches!(deleted, Ok(Deleted::Restored)), "{deleted:?}");
    });
}

/// The generation of the partition changes between the look of a call at its group and its write,
/// so the version it read may stand for another write by now. Every call notices, starts again in
/// the new generation, and does what it was asked to.
/// Integration (~1 s): one database of three nodes, and one restarts.
#[retcd_test]
fn a_call_that_runs_across_a_new_generation_starts_again() {
    let world = World::open(1, LIMITS);
    let t = world.tenant("app");
    let tag = [Bytes::from("ws:new")];
    // The call, and its last event before the write.
    let calls = [
        ("push", "group_facts_read"),
        ("remove", "group_facts_read"),
        ("move", "group_facts_read"),
        ("delete", "group_facts_read"),
        ("clear", "group_batch_listed"),
        ("restore", "group_cleared"),
    ];
    world.on(async {
        for (call, group) in calls.iter().zip(1..) {
            let pushed = t.push([group; 16], &[document("a", "alpha")]).await;
            pushed.expect("a push");
            if call.0 == "restore" {
                t.delete_group([group; 16]).await.expect("deleted");
            }
        }
        // Once when every call has looked, and once when they may go on.
        let meet = Arc::new(std::sync::Barrier::new(calls.len() + 1));
        let mut running = tokio::task::JoinSet::new();
        for ((call, last), group) in calls.into_iter().zip(1..) {
            let (t, group, tag, meet) = (t.clone(), [group; 16], tag.clone(), Arc::clone(&meet));
            let events = Events::default();
            let waiting = at(last, 1, move || {
                meet.wait();
                meet.wait();
            });
            let waiting = waiting.with(events.clone());
            running.spawn(async move {
                let run = async {
                    match call {
                        "push" => t.push(group, &[document("b", "alpha")]).await,
                        "remove" => t.remove(group, &["a"]).await,
                        "move" => set_group_tags(&t.db, 1, group, &tag, LONG).await,
                        "restore" => restore_group(&t.db, 1, group, &tag, LONG).await,
                        _ => t.delete_group(group).await.map(|deleted| {
                            assert!(matches!(deleted, Deleted::Cleared), "{call}: {deleted:?}");
                        }),
                    }
                };
                let said = run.with_subscriber(waiting).await;
                assert!(said.is_ok(), "{call}: {said:?}");
                let noticed = events.take("generation_changed").len();
                assert!(noticed > 0, "{call} wrote under a version of before");
            });
        }
        let db = t.search.db.clone();
        let restarted = tokio::task::spawn_blocking(move || {
            meet.wait();
            let write = || db.db().put(b"row", b"x", None).map(|ok| ok.generation.0);
            let before = write().expect("a write");
            db.db().restart_node(NodeId(3)).expect("restarted");
            let started = Instant::now();
            // One without node 3, and one with it again.
            while !write().is_ok_and(|now| now >= before + 2) {
                assert!(started.elapsed() < LONG, "no new generation");
                std::thread::sleep(Duration::from_millis(20));
            }
            meet.wait();
        });
        restarted.await.expect("the restart");
        while let Some(call) = running.join_next().await {
            call.expect("every call");
        }
        t.query("alpha", LONG).await.expect("an answer");
        let found = t.fitting("alpha").into_iter().map(|id| (id[0], id[16]));
        let found: BTreeSet<_> = found.collect();
        assert_eq!(found, BTreeSet::from([(1, b'a'), (1, b'b'), (3, b'a')]));
    });
}

/// Somebody restores the group between two batches of its clearing: the clearing stops, says so,
/// and the texts it had not reached are found again.
/// Integration (~1 s): one database of three nodes, 300 short texts.
#[retcd_test]
fn a_group_restored_during_its_clearing_keeps_the_rest_of_its_texts() {
    let world = World::open(1, LIMITS);
    let t = world.tenant("app");
    world.on(async {
        for batch in 0..2 {
            let documents: Vec<_> = (0..150)
                .map(|n| document(&format!("{batch}{n:03}"), "alpha"))
                .collect();
            t.push(G, &documents).await.expect("150 texts");
        }
        let facts = t.stored(facts_key(&G)).await.expect("facts");
        let (restorer, rt) = (t.clone(), tokio::runtime::Handle::current());
        let restored = at("group_cleared_batch", 1, move || {
            rt.block_on(restorer.raw(facts_key(&G), &facts));
        });
        let deleted = t.delete_group(G).with_subscriber(restored).await;
        assert!(matches!(deleted, Ok(Deleted::Restored)), "{deleted:?}");
        assert_eq!(t.found("alpha").await.1.matched, 300 - 254);
    });
}

/// What other programs may have stored. A record of a newer form, a broken one, a text without a
/// head and a text of a group with no facts match nothing and are counted; no push writes over the
/// first two. Fields this program does not know are kept, and change nothing.
/// Integration (~1 s): one database of three nodes.
#[retcd_test]
fn records_of_other_programs_are_never_answered_wrongly_nor_written_over() {
    let world = World::open(1, LIMITS);
    let t = world.tenant("app");
    // A map of `n: 1` and no tags; then the same with a text's head around it.
    let (extra, no_tags) = ("A2 61 6E 01 64 74 61 67 73 80", "A1 64 74 61 67 73 80");
    let live_facts = hex(&format!("FF 01 {no_tags}"));
    let extra_facts = hex(&format!("FF 01 {extra}"));
    let extra_text = [hex(&format!("FF 01 00 00 00 0A {extra}")), b"alpha".into()].concat();
    let mark = hex("FF 01 00 00 00 0A A1 67 64 65 6C 65 74 65 64 F5");
    let newer_text = [
        hex(&format!("FF 02 00 00 00 07 {no_tags}")),
        b"alpha".into(),
    ]
    .concat();
    let broken_text = hex("FF 01 00 00 00 FF A1");
    world.on(async {
        t.raw(facts_key(&G), &extra_facts).await;
        for (rest, value) in [
            ("broken", &broken_text[..]),
            ("extra", &extra_text),
            ("mark", &mark),
            ("newer", &newer_text),
            ("plain", b"alpha"),
        ] {
            t.raw(text_key(&id(rest)), value).await;
        }
        let (newer, none) = ([b'n'; 16], [b'o'; 16]);
        t.raw(facts_key(&newer), hex(&format!("FF 02 {no_tags}")))
            .await;
        let alpha = [
            hex(&format!("FF 01 00 00 00 07 {no_tags}")),
            b"alpha".into(),
        ]
        .concat();
        for group in [newer, none] {
            t.raw(text_key(&[&group[..], b"t"].concat()), &alpha).await;
        }
        let (ids, answer) = t.found("alpha").await;
        // The broken, the newer and the plain one, and the two whose group cannot be read.
        assert_eq!((ids.as_str(), answer.unreadable), ("extra", 5));
        assert_eq!(answer.documents, 1);

        for (rest, group) in [("broken", G), ("newer", G), ("t", newer)] {
            let id = text_key(&[&group[..], rest.as_bytes()].concat());
            let before = t.stored(id.clone()).await;
            let refused = t.push(group, &[document(rest, "beta")]).await;
            assert!(
                matches!(refused, Err(PushError::Unreadable)),
                "{rest}: {refused:?}"
            );
            assert_eq!(t.stored(id).await, before, "{rest}");
        }
        let removed = t.push(G, &[document("mark", "beta")]).await;
        assert!(
            matches!(removed, Err(PushError::DocumentDeleted(_))),
            "{removed:?}"
        );
        for rest in ["plain", "extra"] {
            t.push(G, &[document(rest, "beta")]).await.expect(rest);
        }
        assert_eq!(t.stored(facts_key(&G)).await.expect("facts"), extra_facts);
        // The first push to a group gives it facts, and so its text can be found.
        t.push(none, &[document("u", "beta")]).await.expect("facts");
        assert_eq!(t.stored(facts_key(&none)).await.expect("facts"), live_facts);
        assert_eq!(t.recalled("alpha").await, "ot");
        let unreadable = t.found("nothing").await.1.unreadable;
        assert_eq!(unreadable, 3, "the broken and the newer ones");
        // Nor does a restore open a group whose facts nobody can read, or delete its text.
        let before = t.stored(facts_key(&newer)).await;
        let refused = restore_group(&t.db, 1, newer, &[], LONG).await;
        assert!(matches!(refused, Err(PushError::Unreadable)), "{refused:?}");
        assert_eq!(t.stored(facts_key(&newer)).await, before);
        let text = text_key(&[&newer[..], b"t"].concat());
        assert!(t.stored(text).await.is_some(), "its text");
        // It can still be deleted.
        let deleted = t.delete_group(newer).await;
        assert!(matches!(deleted, Ok(Deleted::Cleared)), "{deleted:?}");
        assert_eq!(t.found("nothing").await.1.unreadable, 2);
    });
}

/// Between the search and the look at the store that follows it, texts and groups change. What is
/// gone or edited is not answered, the group's next best document takes its place, and a group
/// that only got another text is answered. One read serves all; only the facts that changed are
/// read again. Integration (~1 s): one database of three nodes.
#[retcd_test]
fn a_recall_answers_nothing_that_went_before_its_last_look() {
    let world = World::open(1, LIMITS);
    let t = world.tenant("app");
    let events = Events::default();
    let collecting = tracing_subscriber::registry().with(events.clone());
    let _collecting = tracing::subscriber::set_default(collecting);
    world.on(async {
        for group in *b"edghsx" {
            // `a` is the better one of each group.
            let documents = [document("a", "alpha"), document("b", "alpha and more")];
            t.push([group; 16], &documents).await.expect("a push");
        }
        assert_eq!(t.recalled("alpha").await.len(), "da ea ga ha sa xa".len());
        events.take("");
        t.recalled("alpha").await;
        let checks = events.take("hits_checked");
        assert_eq!(checks.len(), 1, "{checks:?}");
        assert!(
            checks[0].contains("texts=12 groups=6 facts_read=0 "),
            "{checks:?}"
        );

        // A push to one group: only its texts are listed again.
        let beta = [document("a", "beta")];
        t.push([b'q'; 16], &beta).await.expect("a push");
        events.take("");
        t.recalled("alpha").await;
        let pages = events.take("search_page");
        assert_eq!(pages.len(), 1, "{pages:?}");
        assert!(pages[0].contains(" listed=1 "), "{pages:?}");

        let (changer, rt) = (t.clone(), tokio::runtime::Handle::current());
        *lock(&t.search.before_answer) = Some(Box::new(move || {
            let change = async {
                let edited = [document("a", "beta")];
                changer.push([b'e'; 16], &edited).await.expect("an edit");
                let more = [document("c", "beta")];
                changer.push([b's'; 16], &more).await.expect("another");
                changer.hide([b'g'; 16]).await;
                changer.delete_group([b'h'; 16]).await.expect("cleared");
                let gone = [b"a", b"b"].map(|rest| text_key(&[&[b'd'; 16][..], rest].concat()));
                for id in gone.into_iter().chain([facts_key(&[b'x'; 16])]) {
                    let deleted = changer.db.write(1, id, Change::Delete, None).await;
                    deleted.expect("a delete past the helpers");
                }
            };
            tokio::task::block_in_place(|| rt.block_on(change));
        }));
        assert_eq!(t.recalled("alpha").await, "sa eb");
        // One hit at a time, from what was loaded before all this: it looks until one is still there.
        events.take("");
        let ask = Ask {
            said: "alpha",
            pasted: "",
            filter: &Filter::default(),
            now: 0,
            limit: 1,
            fresh: Fresh::Held,
        };
        let one = t.search.recall(&t.db, 1, &ask, LONG).await;
        let one = one.expect("an answer");
        assert!(one.behind);
        assert_eq!(one.hits.len(), 1);
        assert_eq!(&one.hits[0].id[..], b"ssssssssssssssssa");
        assert!(events.take("hits_checked").len() > 1);
    });
}

/// The same for a typed search, with a filter: what was edited, hidden, deleted, moved or removed
/// between the search and its last look is not shown, the next best text of its group is, and the
/// answer says `behind`. `matched` and `groups` still count them; the next search counts right.
/// Integration (~1 s): one database of three nodes.
#[retcd_test]
fn a_typed_search_answers_nothing_that_went_before_its_last_look() {
    let world = World::open(1, LIMITS);
    let t = world.tenant("app");
    let tag = [Bytes::from("ws:a")];
    let filter = Filter {
        tags: vec![tag.to_vec()],
        ..Filter::default()
    };
    // The hits, `matched`, `groups` and `behind`.
    let search = || async {
        let answer = t.search.query(&t.db, 1, "alpha beta", &filter, 100, LONG);
        let answer = answer.await.expect("an answer");
        let hits = answer.hits.iter().map(|hit| {
            assert_eq!(hit.fit, Fit::All);
            format!("{}{}", char::from(hit.id[0]), char::from(hit.id[16]))
        });
        let hits: BTreeSet<_> = hits.collect();
        let hits = Vec::from_iter(hits).join(" ");
        (hits, answer.matched, answer.groups, answer.behind)
    };
    world.on(async {
        for group in *b"eghkmrs" {
            // `a` is the better one of each group.
            let documents = [
                document("a", "alpha beta"),
                document("b", "alpha beta more"),
            ];
            let pushed = push(&t.db, 1, [group; 16], &tag, &documents, LONG).await;
            pushed.expect("a push");
        }
        let before = search().await;
        assert_eq!(before, ("ea ga ha ka ma ra sa".to_owned(), 14, 7, false));

        let (changer, rt) = (t.clone(), tokio::runtime::Handle::current());
        *lock(&t.search.before_answer) = Some(Box::new(move || {
            let change = async {
                let edited = [document("a", "gamma")];
                changer.push([b'e'; 16], &edited).await.expect("an edit");
                let more = [document("c", "gamma")];
                changer.push([b's'; 16], &more).await.expect("another");
                changer.hide([b'g'; 16]).await;
                changer.delete_group([b'h'; 16]).await.expect("cleared");
                let away = [Bytes::from("ws:b")];
                let moved = set_group_tags(&changer.db, 1, [b'm'; 16], &away, LONG).await;
                moved.expect("a move");
                for (group, gone) in [(b'r', &["a", "b"][..]), (b'k', &["a"])] {
                    let removed = changer.remove([group; 16], gone).await;
                    removed.expect("a removal");
                }
            };
            tokio::task::block_in_place(|| rt.block_on(change));
        }));
        assert_eq!(search().await, ("eb kb sa".to_owned(), 14, 7, true));
        assert_eq!(search().await, ("eb kb sa".to_owned(), 4, 3, false));
    });
}

/// An answer says that it guessed, and whether a limit left out a guess, and so does the log line.
/// No event names a word, typed or stored. What was removed is no guess any more, and does not
/// count for the limit. Nothing shown counts nothing. While somebody types, the last word may be
/// the beginning of one, which is no guess; once they are done, it is a whole word.
/// Cuts: one of the two calls reads the words as the other does; `guesses_cut` left out of the
/// answer, and of the log line; removed texts counted.
/// Integration (~1 s): one database of three nodes.
#[retcd_test]
fn an_answer_says_that_it_guessed_and_names_no_word() {
    let world = World::open(1, LIMITS);
    let t = world.tenant("app");
    let events = Events::default();
    let logged = tracing_subscriber::registry().with(events.clone());
    let logged = tracing::Dispatch::new(logged);
    // The hits that fit by a guess, `matched`, `groups` and `guesses_cut`.
    let search = |words: &'static str, typing: bool| {
        let (t, events, logged) = (&t, &events, logged.clone());
        async move {
            let all = Filter::default();
            let answer = if typing {
                let answer = t
                    .search
                    .query_while_typing(&t.db, 1, words, &all, 100, LONG);
                answer.with_subscriber(logged).await
            } else {
                t.query(words, LONG).with_subscriber(logged).await
            };
            let answer = answer.expect("an answer");
            let all = lock(&events.0).join("\n");
            for word in [words, "receipt", "fence", "zorka"] {
                assert!(!all.contains(word), "{word} in {all}");
            }
            let line = events.take("search_answered");
            let said = format!("guesses_cut={} ", answer.guesses_cut);
            assert!(line.len() == 1 && line[0].contains(&said), "{line:?}");
            let guessed = answer.hits.iter().filter(|hit| hit.fit == Fit::Guessed);
            (
                guessed.count(),
                answer.matched,
                answer.groups,
                answer.guesses_cut,
            )
        }
    };
    world.on(async {
        let zorks = "abcdfghjklmnopqrtuvwx".chars();
        let zorks = zorks.map(|letter| document(&format!("{letter}"), &format!("zork{letter}")));
        let others = [
            document("paid", "the receipt of anna"),
            document("wire", "a wire fence for anna"),
        ];
        let documents: Vec<_> = zorks.chain(others).collect();
        t.push(G, &documents).await.expect("a push");
        assert_eq!(search("recipt", false).await, (1, 1, 1, false));
        assert_eq!(search("fire quartz", false).await, (0, 0, 0, false));
        // The fence, too, holds one word as typed.
        assert_eq!(search("anna recipt", false).await, (1, 2, 1, false));
        assert_eq!(search("receip", true).await, (0, 1, 1, false));
        assert_eq!(search("receip", false).await, (1, 1, 1, false));
        // 21 close words, in texts of one group.
        assert_eq!(search("zork", false).await, (1, 20, 1, true));
        t.remove(G, &["a", "paid"]).await.expect("a removal");
        assert_eq!(search("zork", false).await, (1, 20, 1, false));
        assert_eq!(search("recipt", false).await, (0, 0, 0, false));
    });
}

/// A whole group can be missing from a search beside a change, also when it has a text that fits
/// and that nobody touched: it moves from one tag that passes to another, or its better text goes.
/// The answer says `behind`, and the next one has the group. So it is with a typed search and a
/// recall. Integration (~1 s): one database of three nodes.
#[retcd_test]
fn a_group_missed_beside_a_change_is_told_and_found_next() {
    let world = World::open(1, LIMITS);
    let app = world.tenant("app");
    let [a, b] = ["ws:a", "ws:b"].map(Bytes::from);
    let filter = Filter {
        tags: vec![vec![a.clone(), b.clone()]],
        ..Filter::default()
    };
    let words = "lamp kettle garden";
    // The text found, and `behind`.
    let search = async |t: &Tenant, typed: bool| {
        let (ids, behind) = if typed {
            let answer = t.search.query(&t.db, t.workspace, words, &filter, 10, LONG);
            let answer = answer.await.expect("an answer");
            let ids = answer.hits.into_iter().map(|hit| hit.id);
            (ids.collect::<Vec<_>>(), answer.behind)
        } else {
            let ask = Ask {
                said: words,
                pasted: "",
                filter: &filter,
                now: 0,
                limit: 10,
                fresh: Fresh::Now,
            };
            let recalled = t.search.recall(&t.db, t.workspace, &ask, LONG).await;
            let recalled = recalled.expect("an answer");
            let ids = recalled.hits.into_iter().map(|hit| hit.id);
            (ids.collect(), recalled.behind)
        };
        let rests = ids.iter().map(|id| char::from(id[16]));
        (rests.collect::<String>(), behind)
    };
    world.on(async {
        let mut workspace = 0;
        for (change, next) in [("move", "a"), ("remove", "b"), ("push again", "b")] {
            for typed in [true, false] {
                workspace += 1;
                let t = Tenant {
                    workspace,
                    ..app.clone()
                };
                let documents = [
                    document("a", "best lamp kettle garden"),
                    document("b", "old lamp on a shelf"),
                ];
                let from = std::slice::from_ref(&a);
                let pushed = push(&t.db, workspace, G, from, &documents, LONG).await;
                pushed.expect("a push");
                assert_eq!(search(&t, typed).await, ("a".to_owned(), false));

                let (changer, to) = (t.clone(), [b.clone()]);
                let rt = tokio::runtime::Handle::current();
                *lock(&t.search.before_answer) = Some(Box::new(move || {
                    let changing = async {
                        match change {
                            "move" => set_group_tags(&changer.db, workspace, G, &to, LONG).await,
                            "remove" => changer.remove(G, &["a"]).await,
                            _ => changer.push(G, &[document("a", "gone")]).await,
                        }
                    };
                    tokio::task::block_in_place(|| rt.block_on(changing)).expect("a change");
                }));
                let case = format!("{change}, typed: {typed}");
                assert_eq!(search(&t, typed).await, (String::new(), true), "{case}");
                assert_eq!(search(&t, typed).await, (next.to_owned(), false), "{case}");
            }
        }
    });
}

/// The look at the store takes the best text of each group first, so the many texts of one group do
/// not hide the next group, and cost no second look. What went without a word to the index takes
/// more looks, and the answer is as if it had never been there: the next best of its group counts
/// at its own place, before or after the other groups. And a push between two looks drops a hit
/// that the first did not reach: the answer says `behind`.
/// One cut each: the next 100 texts, whatever their groups; only the best of each group; hits in
/// the order in which the looks found them; a look past the best of a group that has to wait;
/// `behind` of the first look only.
/// Integration (~1 s): one database of three nodes, 127 short texts.
#[retcd_test]
fn a_push_between_two_looks_is_told_too() {
    let world = World::open(1, LIMITS);
    let (t, other) = (world.tenant("app"), world.tenant("other"));
    let events = Events::default();
    let logged = tracing_subscriber::registry().with(events.clone());
    let logged = tracing::Dispatch::new(logged);
    // The groups found, in order, and `behind`.
    let find = async |t: &Tenant, texts: usize, typed: bool, limit: usize| {
        let filter = Filter::default();
        let (ids, behind): (Vec<_>, _) = if typed {
            let answer = t.search.query(&t.db, 1, "alpha", &filter, limit, LONG);
            let answer = answer.await.expect("an answer");
            assert_eq!((answer.matched, answer.groups), (texts, 3));
            let ids = answer.hits.into_iter().map(|hit| hit.id);
            (ids.collect(), answer.behind)
        } else {
            let ask = Ask {
                said: "alpha",
                pasted: "",
                filter: &filter,
                now: 0,
                limit,
                fresh: Fresh::Now,
            };
            let recalled = t.search.recall(&t.db, 1, &ask, LONG).await;
            let recalled = recalled.expect("an answer");
            let ids = recalled.hits.into_iter().map(|hit| hit.id);
            (ids.collect(), recalled.behind)
        };
        let groups = ids.iter().map(|id| char::from(id[0]));
        (groups.collect::<String>(), behind)
    };
    // Deleted past the helpers: no search is told.
    let lose = async |t: &Tenant, id: Bytes| {
        let deleted = t.db.write(1, id, Change::Delete, None).await;
        deleted.expect("a delete past the helpers");
    };
    let key = |group: u8, rest: &str| text_key(&[&[group; 16][..], rest.as_bytes()].concat());
    world.on(async {
        let many: Vec<_> = (0..120)
            .map(|n| document(&format!("{n:03}"), "alpha"))
            .collect();
        t.push([b'm'; 16], &many).await.expect("a push");
        t.push([b'k'; 16], &many[..1]).await.expect("a push");
        let one = [document("a", "alpha and more")];
        t.push([b'o'; 16], &one).await.expect("a push");
        let between = || {
            let (pusher, one, rt) = (t.clone(), one.clone(), tokio::runtime::Handle::current());
            at("hits_checked", 1, move || {
                let pushed = rt.block_on(pusher.push([b'o'; 16], &one));
                pushed.expect("the same text again");
            })
        };
        // The answer, and what each look asked for.
        let looks = async |typed: bool, limit: usize| {
            let found = find(&t, 122, typed, limit)
                .with_subscriber(logged.clone())
                .await;
            let looks = events.take("hits_checked").into_iter().map(|line| {
                let texts = line.split_once("texts=").expect("a count").1;
                texts.split(" facts").next().expect("a count").to_owned()
            });
            (found.0, found.1, looks.collect::<Vec<_>>().join(", "))
        };
        let answer = |groups: &str, looks: &str| (groups.to_owned(), false, looks.to_owned());
        for typed in [true, false] {
            assert_eq!(looks(typed, 100).await, answer("kmo", "100 groups=3"));
        }
        lose(&t, key(b'k', "000")).await;
        for typed in [true, false] {
            let two = find(&t, 122, typed, 2).await;
            assert_eq!(two, ("mo".to_owned(), false));
            let missed = find(&t, 122, typed, 2).with_subscriber(between()).await;
            assert_eq!(missed, ("m".to_owned(), true));
            let two = looks(typed, 2).await;
            assert_eq!(two, answer("mo", "100 groups=2, 1 groups=1"));
        }
        // The first look finds the other group, the second the 111th text of this one.
        for document in &many[..110] {
            let rest = std::str::from_utf8(&document.rest).expect("a number");
            lose(&t, key(b'm', rest)).await;
        }
        for typed in [true, false] {
            let all = looks(typed, 100).await;
            assert_eq!(all, answer("mo", "100 groups=3, 22 groups=1"));
        }

        // In this order: a, b, c, a.
        let first = [
            document("1", "alpha"),
            document("2", "alpha red wire fence"),
        ];
        other.push([b'a'; 16], &first).await.expect("a push");
        for (group, said) in [(b'b', "alpha red"), (b'c', "alpha red wire")] {
            let pushed = other.push([group; 16], &[document("1", said)]).await;
            pushed.expect("a push");
        }
        for typed in [true, false] {
            assert_eq!(find(&other, 4, typed, 2).await, ("ab".to_owned(), false));
        }
        for (lost, limits) in [
            (key(b'a', "1"), [(1, "b"), (2, "bc"), (3, "bca")]),
            (facts_key(&[b'b'; 16]), [(1, "c"), (2, "ca"), (3, "ca")]),
        ] {
            lose(&other, lost).await;
            for (limit, want) in limits {
                for typed in [true, false] {
                    let found = find(&other, 4, typed, limit).await;
                    assert_eq!(found, (want.to_owned(), false), "{limit}, typed: {typed}");
                }
            }
        }

        // Nothing fits what is loaded, and it is still told.
        let new = [document("a", "omega")];
        t.push([b'n'; 16], &new).await.expect("a push");
        let held = t.recall_with("omega", Fresh::Held, LONG).await;
        let held = held.map(|held| (held.hits.len(), held.behind));
        assert_eq!(held, Ok((0, true)));
    });
}

/// The many texts of a group are all gone, and a recall that does not wait finds them in what is
/// loaded. Of a deleted group it reads the facts, and looks at no more of its texts. A group that
/// is still there can have one left, so it looks at all; but it reads the facts once, and each id
/// once from the index. A group with one text is not asked for its facts: there is nothing to save.
/// What was read holds until the facts move again: a group hidden between two looks is not shown.
/// One cut each: the facts not read for a group with no text left; read again in each look; read
/// also when no text waits; held when they moved; ids read again in each look.
/// Integration (~1 s): one database of three nodes, 755 short texts.
#[retcd_test]
fn a_long_group_that_is_gone_costs_one_look_and_no_id_is_read_twice() {
    let world = World::open(1, LIMITS);
    let many: Vec<_> = (0..300)
        .map(|n| document(&format!("{n}"), "alpha"))
        .collect();
    let one = [document("a", "alpha and more")];
    // The groups found in what is loaded, in order, and `behind`.
    let held = async |t: &Tenant, limit: usize| {
        let ask = Ask {
            said: "alpha",
            pasted: "",
            filter: &Filter::default(),
            now: 0,
            limit,
            fresh: Fresh::Held,
        };
        let held = t.search.recall(&t.db, 1, &ask, LONG).await;
        let held = held.expect("an answer");
        let groups = held.hits.iter().map(|hit| char::from(hit.id[0]));
        (groups.collect::<String>(), held.behind)
    };
    world.on(async {
        for (app, deleted, looks) in [
            ("deleted", true, [(10, 1), (1, 2)]),
            ("again", false, [(10, 4), (1, 4)]),
        ] {
            let t = world.tenant(app);
            let push_many = async || {
                for some in many.chunks(150) {
                    t.push([b'm'; 16], some).await.expect("150 texts");
                }
            };
            push_many().await;
            for group in *b"op" {
                t.push([group; 16], &one).await.expect("a push");
            }
            assert_eq!(t.recalled("alpha").await.len(), "m0 oa pa".len());
            if deleted {
                t.delete_group([b'm'; 16]).await.expect("cleared");
            } else {
                push_many().await;
            }
            t.push([b'p'; 16], &one).await.expect("the same again");

            for (limit, looks) in looks {
                let events = Events::default();
                let logged = tracing_subscriber::registry().with(events.clone());
                let held = held(&t, limit).with_subscriber(logged).await;
                assert_eq!(held, ("o".to_owned(), true), "{app}");
                let checks = events.take("hits_checked");
                let count = |field: &str| {
                    let counts = checks.iter().map(|line| {
                        let count = line.split_once(field).expect("a count").1;
                        let count = count.split(' ').next().expect("a number");
                        count.parse::<usize>().expect("a number")
                    });
                    counts.collect::<Vec<_>>()
                };
                assert_eq!(checks.len(), looks, "{app}: {checks:?}");
                assert_eq!(count("facts_read=").iter().sum::<usize>(), 1, "{checks:?}");
                assert_eq!(count("ids_read=").last(), Some(&302), "{checks:?}");
            }
        }

        // The first look sees that the group is there, and the second one of its texts.
        let t = world.tenant("hidden");
        t.push([b'm'; 16], &many[..150]).await.expect("150 texts");
        t.push([b'o'; 16], &one).await.expect("a push");
        t.recalled("alpha").await;
        let first = t.recall_with("alpha", Fresh::Held, LONG).await;
        let first = first.expect("an answer").hits[0].id.clone();
        let mut again = many[..150].to_vec();
        again.sort_by(|a, b| a.rest.cmp(&b.rest));
        assert_eq!(&first[16..], &again[0].rest[..], "in this order");
        t.push([b'm'; 16], &again[..120]).await.expect("the same");
        assert_eq!(held(&t, 10).await, ("mo".to_owned(), true));
        // What `delete_group` writes first.
        let deleted = hex("FF 01 A1 67 64 65 6C 65 74 65 64 F5");
        let (hider, rt) = (t.clone(), tokio::runtime::Handle::current());
        let between = at("hits_checked", 1, move || {
            rt.block_on(hider.raw(facts_key(&[b'm'; 16]), &deleted));
        });
        let hidden = held(&t, 10).with_subscriber(between).await;
        assert_eq!(hidden, ("o".to_owned(), true));
    });
}

/// A write whose answer is lost is sent again, the same one, for as long as it takes, and lands
/// once. With no answer until the deadline the push says that it does not know, and never that
/// nothing was written.
/// Integration (~9 s): rDB takes that long to accept writes after its links were cut.
#[retcd_test]
fn a_push_with_no_answer_is_sent_again_and_lands_once_or_says_unsettled() {
    let world = World::open(4, LIMITS);
    let t = world.tenant("app");
    // On another partition, where no read waits for a write of `t` that has no answer yet.
    let partition = |t: &Tenant| world.db.db().partition_of(t.db.affinity(1));
    let mut others = (0..64).map(|n| world.tenant(&format!("other-{n}")));
    let other = others.find(|other| partition(other) != partition(&t));
    let other = other.expect("a tenant on another partition");
    world.on(async {
        t.push(G, &[document("a", "first")]).await.expect("a push");
        let links = [(1, 2), (1, 3), (2, 3)];
        let cut = || {
            for (a, b) in links {
                world.db.db().links().hold(NodeId(a), NodeId(b));
            }
        };
        let heal = move |db: &AsyncDb| {
            for (a, b) in links {
                db.db().links().heal(NodeId(a), NodeId(b));
            }
        };
        cut();
        // Once the links are back, writes are refused at once for a few seconds more: about 30
        // resends.
        let healer = world.db.clone();
        let healing = at("text_write_resent", 1, move || heal(&healer));
        let second = [document("a", "second")];
        let pushed = t.push(G, &second).with_subscriber(healing).await;
        assert!(pushed.is_ok(), "{pushed:?}");
        // When it landed before that starts, the next push has to wait for the end of it.
        let mut calm = Instant::now();
        while calm.elapsed() < Duration::from_secs(1) {
            let row = t.db.put(1, Bytes::from("row"), Bytes::from("x"), None);
            if row.await.is_err() {
                calm = Instant::now();
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let version = t.put("b", "x").await;
        let row = t.db.get(1, text_key(&id("a"))).await.expect("a read");
        let (at, value) = row.value.expect("stored");
        assert!(
            at < version,
            "it landed before the push after it, and not again"
        );
        assert!(matches!(Record::of_text(&value), Record::Live { text, .. } if text == "second"));

        cut();
        let deadline = Duration::from_secs(1);
        let (started, third) = (Instant::now(), [document("a", "third")]);
        let third = |db, group| push(db, 1, group, &[], &third, deadline);
        // The second one waits for the group it makes.
        let (text, facts) = tokio::join!(third(&t.db, G), third(&other.db, G));
        let took = started.elapsed();
        for unknown in [text, facts] {
            assert!(matches!(unknown, Err(PushError::Unsettled)), "{unknown:?}");
        }
        assert!(took < deadline * 5 / 4, "{took:?}");

        // A read after a write with no answer is refused as that write is, `UNKNOWN_OUTCOME`. But
        // the push whose read it is wrote nothing, and says so.
        for _ in 0..20 {
            let Err(PushError::Rdb(refused)) = push(&t.db, 1, G, &[], &second, LONG).await else {
                panic!("the links are cut")
            };
            assert!(refused.error.no_mutation, "{refused}");
            assert_eq!(refused.error.kind, ErrorKind::Unavailable, "{refused}");
        }
        // No live case is known for the other kind that tells only of a write.
        let other = ApiError::new(ErrorKind::GenerationChanged, "the read was refused");
        let PushError::Rdb(refused) = refused_read(&t.db, other) else {
            panic!("another error")
        };
        assert!(refused.error.no_mutation, "{refused}");
        assert_eq!(refused.error.kind, ErrorKind::Unavailable, "{refused}");
        heal(&world.db);
    });
}

/// One workspace through a search's whole life: the refused questions, edits, a write that
/// changes no text, values that are not text, page edges in the order of the hands-on row S21,
/// a deadline of nothing, and both size limits.
/// Integration (~1 s): one database of three nodes.
#[retcd_test]
fn a_search_finds_exactly_what_is_stored() {
    let limits = Limits { page: 3, ..LIMITS };
    let world = World::open(1, limits);
    let t = world.tenant("app");
    world.on(async {
        let all = Filter::default();
        let filter = Filter {
            not_tags: vec![Bytes::from("ws:none")],
            ..Filter::default()
        };
        let backwards = Filter {
            from: Some(2),
            before: Some(2),
            ..Filter::default()
        };
        for (words, filter, limit, says) in [
            ("a".repeat(1_025), &all, 1, "over 1024 bytes"),
            ("a".to_owned(), &all, 0, "limit is not 1 to 100"),
            ("a".to_owned(), &all, 101, "limit is not 1 to 100"),
            ("!? -".to_owned(), &all, 1, "has no word"),
            ("!? -".to_owned(), &filter, 1, "has no word"),
            (" ".to_owned(), &all, 1, "a filter alone"),
            ("a".to_owned(), &backwards, 1, "is not before"),
        ] {
            let refused = t.search.query(&t.db, 1, &words, filter, limit, LONG).await;
            assert!(
                matches!(refused, Err(SearchError::Query(why)) if why.contains(says)),
                "{says}: {refused:?}"
            );
        }
        let edge = "a".repeat(1_024);
        assert_eq!(did(&t.found(&edge).await.1), (0, 0, 0, true));

        // Edits: one hit, at the last version, and the old words are gone.
        t.put("a", "red one").await;
        t.put("b", "red").await;
        assert_eq!(did(&t.found("red").await.1), (2, 0, 2, true));
        // Nothing typed, and a filter: all that pass.
        let every = t.search.query(&t.db, 1, " ", &filter, 1, LONG).await;
        assert_eq!(every.map(|every| every.matched), Ok(2));
        let mut last = 0;
        for round in 0..3 {
            last = t.put("a", &format!("green round{round}")).await;
        }
        let (ids, answer) = t.found("green").await;
        assert_eq!((ids.as_str(), answer.hits[0].version), ("a", last));
        assert_eq!(did(&answer), (1, 0, 2, false), "one read for three edits");
        assert_eq!(t.found("round1").await.0, "");
        assert_eq!(t.found("red").await.0, "b");

        // A write of the partition that changes no text: listed again, nothing read.
        t.db.put(1, Bytes::from("row"), Bytes::from("red"), None)
            .await
            .expect("a row");
        let (ids, answer) = t.found("red").await;
        assert_eq!((ids.as_str(), did(&answer)), ("b", (0, 0, 2, false)));

        // Values that are not text drop the old words, and are read once.
        let bytes = Bytes::from_static(b"red \xFF");
        t.db.put(1, text_key(&id("a")), bytes, None)
            .await
            .expect("bytes that are not UTF-8");
        t.db.txn_with_deletes(1, None, Vec::new(), vec![unmarked("b")], LONG)
            .await
            .expect("make room for the map");
        t.db.write(1, text_key(&id("b")), Change::Map(Vec::new()), None)
            .await
            .expect("a map");
        t.touch().await;
        let (ids, answer) = t.found("red").await;
        assert_eq!((ids.as_str(), answer.unreadable), ("", 2));
        assert_eq!(did(&answer), (2, 0, 0, false));
        assert_eq!(t.found("green").await.0, "");
        t.db.put(1, Bytes::from("row"), Bytes::from("again"), None)
            .await
            .expect("a row");
        let answer = t.found("red").await.1;
        assert_eq!(
            (answer.fetched, answer.unreadable),
            (0, 2),
            "not read again"
        );
        // A document, but not a byte string.
        let replace = Op::Replace(Value::Text("red".to_owned()));
        t.db.write(
            1,
            text_key(&id("a")),
            Change::Doc(Delta(vec![replace])),
            None,
        )
        .await
        .expect("a document that is a string");
        t.touch().await;
        let (ids, answer) = t.found("red").await;
        assert_eq!(
            (ids.as_str(), answer.fetched, answer.unreadable),
            ("", 1, 2)
        );
        // The facts of a group too: nobody can read them, so its text counts as one without facts. A
        // first load, which reads values in bulk, counts the same.
        let other = [b'f'; 16];
        t.push(other, &[document("t", "red")])
            .await
            .expect("a push");
        let replace = Op::Replace(Value::Text("facts".to_owned()));
        let facts = Change::Doc(Delta(vec![replace]));
        let written = t.db.write(1, facts_key(&other), facts, None).await;
        written.expect("facts that are a string");
        t.touch().await;
        let counts = |answer: &Answer| (answer.matched, answer.documents, answer.unreadable);
        assert_eq!(counts(&t.found("red").await.1), (0, 0, 3));
        let first = Search::new(world.db.clone());
        let all = Filter::default();
        let answer = first.query(&t.db, 1, "red", &all, 100, LONG).await;
        assert_eq!(counts(&answer.expect("an answer")), (0, 0, 3));
        let gone = t.db.write(1, facts_key(&other), Change::Delete, None).await;
        gone.expect("its facts deleted");
        t.db.write(
            1,
            text_key(&[&other[..], b"t"].concat()),
            Change::Delete,
            None,
        )
        .await
        .expect("its text deleted");
        t.touch().await;
        assert_eq!(t.found("red").await.1.removed, 1);
        t.db.write(1, text_key(&id("b")), Change::Delete, None)
            .await
            .expect("delete the map");
        t.delete("a").await;
        let answer = t.found("red").await.1;
        assert_eq!((answer.removed, answer.unreadable), (2, 0));

        // Pages of three ids: remove the last, the first of page 2, the last of page 1 (then the
        // only page is full, and an empty one follows), and the first.
        for id in ["p1", "p2", "p3", "p4", "p5"] {
            t.put(id, "page").await;
        }
        assert_eq!(t.found("page").await.0, "p1 p2 p3 p4 p5");
        for (gone, left) in [
            ("p5", "p1 p2 p3 p4"),
            ("p4", "p1 p2 p3"),
            ("p3", "p1 p2"),
            ("p1", "p2"),
        ] {
            t.delete(gone).await;
            let (ids, answer) = t.found("page").await;
            assert_eq!((ids.as_str(), answer.fetched, answer.removed), (left, 0, 1));
        }
        // Before the first, between and after the last, all at once.
        for id in ["p0", "p22", "p9"] {
            t.put(id, "page").await;
        }
        assert_eq!(t.found("page").await.0, "p0 p2 p22 p9");
    });
}

/// A deadline that has passed still lets each call read 100 texts, and the next call goes on from
/// there, so any deadline gets to the answer. It never answers from part of the workspace.
/// Integration (~1 s): one database of three nodes.
#[retcd_test]
fn a_call_that_runs_out_of_time_keeps_its_progress() {
    let world = World::open(1, LIMITS);
    let t = world.tenant("app");
    world.on(async {
        for batch in 0..6 {
            let documents: Vec<_> = (0..50)
                .map(|n| document(&format!("{batch}-{n:02}"), "x"))
                .collect();
            push(&t.db, 1, G, &[], &documents, LONG)
                .await
                .expect("50 texts");
        }
        for documents in [100, 200] {
            let behind = tokio::time::timeout(LONG, t.query("x", Duration::ZERO)).await;
            let behind = behind.expect("it stops");
            assert_eq!(behind, Err(SearchError::Behind { documents }));
        }
        // Nothing is left to read after these, so the call is done, not late.
        let answer = t.query("x", Duration::ZERO).await.expect("the last 100");
        assert_eq!((answer.matched, answer.hits.len()), (300, 1));
        assert_eq!(did(&answer), (100, 0, 300, false));

        // While another call has the work, or the workspace, a passed deadline says so at once.
        let soon = Duration::from_secs(2) * config_testkit::poll::deadline_scale();
        let at_once = || tokio::time::timeout(soon, t.query("x", Duration::ZERO));
        t.put("new", "x").await;
        let all = u32::try_from(WORKERS).expect("a few");
        let permit = Arc::clone(&t.search.work).acquire_many_owned(all).await;
        let behind = at_once().await.expect("it does not wait for the work");
        assert_eq!(behind, Err(SearchError::Behind { documents: 300 }));
        let key = t.db.scope().prefix(1);
        let (slot, _) = lock(&t.search.open).open(&key, KEPT);
        let held = Arc::clone(&slot).lock_owned().await;
        let behind = at_once().await.expect("nor for the workspace");
        assert_eq!(behind, Err(SearchError::Behind { documents: 0 }));
        drop((permit, held));
        assert_eq!(did(&t.found("new").await.1), (1, 0, 301, false));

        // A search that has waited for the workspace finds what was pushed meanwhile.
        let held = Arc::clone(&slot).lock_owned().await;
        let mut waiting = Box::pin(t.found("late"));
        let waits = tokio::time::timeout(Duration::from_millis(50), waiting.as_mut()).await;
        assert!(waits.is_err(), "the row holds the workspace");
        t.put("late", "late").await;
        drop(held);
        assert_eq!(waiting.await.0, "late");

        // Over the text limit, calling again does not help, and a short deadline does not hide it.
        let mut small = Search::new(world.db.clone());
        small.limits.text_bytes = 99;
        let all = Filter::default();
        let refused = small.query(&t.db, 1, "x", &all, 100, Duration::ZERO).await;
        assert!(
            matches!(
                refused,
                Err(SearchError::WorkspaceTooLarge {
                    text_bytes: 100,
                    ..
                })
            ),
            "{refused:?}"
        );
        // Nor for a user whose index was loaded before the texts came.
        let t = world.tenant("loaded");
        t.put("first", "x").await;
        let answer = small.query(&t.db, 1, "x", &all, 100, LONG).await;
        assert_eq!(answer.expect("an answer").matched, 1);
        for batch in 0..3 {
            let texts: Vec<_> = (0..50)
                .map(|n| document(&format!("{batch}-{n:02}"), "x"))
                .collect();
            t.push(G, &texts).await.expect("50 texts");
        }
        let refused = small.query(&t.db, 1, "x", &all, 100, Duration::ZERO).await;
        assert!(
            matches!(
                refused,
                Err(SearchError::WorkspaceTooLarge {
                    text_bytes: 101,
                    ..
                })
            ),
            "{refused:?}"
        );
    });
}

/// A first load that ran out of time goes on after the texts it holds. What was changed meanwhile
/// before that place is found by their versions, and what came after it is read with the rest.
/// The walk for the versions ends at that place.
/// Cut: no walk over the texts held, red: `t005` is still found.
/// Integration (~1 s): one database of three nodes.
#[retcd_test]
fn a_load_that_goes_on_sees_what_changed_before_and_after_its_place() {
    let world = World::open(1, Limits { page: 50, ..LIMITS });
    let t = world.tenant("app");
    // Every query below is polled on this thread, so this one sees all of its events.
    let events = Events::default();
    let collecting = tracing_subscriber::registry().with(events.clone());
    let _collecting = tracing::subscriber::set_default(collecting);
    world.on(async {
        for batch in 0..5 {
            let documents = (0..50).map(|n| document(&format!("t{:03}", batch * 50 + n), "old"));
            t.push(G, &documents.collect::<Vec<_>>())
                .await
                .expect("50 texts");
        }
        let behind = t.query("old", Duration::ZERO).await;
        assert_eq!(behind, Err(SearchError::Behind { documents: 100 }));

        // Its place is `t099`.
        for id in ["t005", "t0055", "t150", "t1505"] {
            t.put(id, "new").await;
        }
        t.delete("t010").await;
        t.delete("t160").await;
        events.take("");
        let (ids, answer) = t.found("new").await;
        let pages = events.take("search_page");
        let of_versions = pages.iter().filter(|page| page.contains(" stale="));
        assert_eq!(of_versions.count(), 2, "{pages:?}");
        assert_eq!(ids, "t005 t0055 t150 t1505");
        // Two before its place, one gone there, and the rest: 150 texts, one more and one less.
        assert_eq!(did(&answer), (2 + 150, 1, 250, false));
        let (ids, _) = t.found("old").await;
        let old = (0..250).filter(|n| ![5, 10, 150, 160].contains(n));
        let old: Vec<_> = old.map(|n| format!("t{n:03}")).collect();
        assert_eq!(ids, old.join(" "));
    });
}

/// A first load reads pages until the next text may not fit into its batch any more, then indexes
/// them: here the first page has two of the three texts, and the batch is full.
/// Integration (~1 s): one database of three nodes.
#[retcd_test]
fn a_first_load_indexes_its_texts_in_batches_of_a_bounded_size() {
    let limits = Limits {
        batch_bytes: MAX_VALUE,
        ..LIMITS
    };
    let world = World::open(1, limits);
    let t = world.tenant("app");
    let events = Events::default();
    let collecting = tracing_subscriber::registry().with(events.clone());
    let _collecting = tracing::subscriber::set_default(collecting);
    world.on(async {
        for id in ["a", "b", "c"] {
            t.put(id, &"lamp ".repeat(40_000)).await;
        }
        assert_eq!(t.found("lamp").await.0, "a b c");
        let batches = events.take("search_batch");
        let sizes = batches
            .iter()
            .map(|batch| (batch.contains("fetched=2 "), batch.contains("fetched=1 ")));
        let sizes: Vec<_> = sizes.collect();
        assert_eq!(sizes, [(true, false), (false, true)], "{batches:?}");
    });
}

/// Texts change while a first load is under way: between the page of facts and the texts, and
/// between two pages of texts. That answer names nothing that is gone, and the next one is as
/// stored. Cuts: the marker read at the end of the load, red: the next one reads nothing; no look at
/// the version of a hit, red: the answer names the deleted `a`.
/// Integration (~1 s): one database of three nodes.
#[retcd_test]
fn a_write_during_a_first_load_is_read_or_found_by_the_next_search() {
    let limits = Limits { page: 2, ..LIMITS };
    let world = World::open(1, limits);
    world.on(async {
        for (place, first) in [
            // The new text of `G` is read with the rest; that of the new group waits for its facts.
            ("search_facts", "a0 c d"),
            // `a` and `b` are read: they are still as they were.
            ("search_page", "a b d"),
        ] {
            let t = world.tenant(place);
            let texts = ["a", "b", "c", "d"].map(|id| document(id, "old"));
            t.push(G, &texts).await.expect("four texts");
            let (writer, rt) = (t.clone(), tokio::runtime::Handle::current());
            let changes = at(place, 1, move || {
                rt.block_on(async {
                    if place == "search_facts" {
                        writer.put("a", "new").await;
                        writer.delete("b").await;
                    } else {
                        writer.put("c", "new").await;
                        // The best hit of this answer, so it must be dropped at the last look.
                        writer.delete("a").await;
                    }
                    writer.put("a0", "old").await;
                    let other = [document("t", "old")];
                    writer.push([b'n'; 16], &other).await.expect("a new group");
                });
            });
            let answer = t.query("old", LONG).with_subscriber(changes).await;
            let answer = answer.expect("an answer");
            let ids = |t: &Tenant| {
                let ids = t.fitting("old").into_iter().map(|id| {
                    let rest = String::from_utf8_lossy(&id[16..]).into_owned();
                    (id[0], rest)
                });
                let (mut of_g, mut others) = (Vec::new(), 0);
                for (group, rest) in ids {
                    if group == G[0] {
                        of_g.push(rest);
                    } else {
                        others += 1;
                    }
                }
                of_g.sort();
                (of_g.join(" "), others)
            };
            assert_eq!(ids(&t), (first.to_owned(), 0), "{place}");
            for hit in &answer.hits {
                let stored = t.stored(text_key(&hit.id)).await.expect("it is stored");
                assert!(stored.ends_with(b"old"), "{place}: {:?}", hit.id);
            }
            let answer = t.query("old", LONG).await.expect("an answer");
            let left = if place == "search_facts" {
                "a0 c d"
            } else {
                "a0 b d"
            };
            assert_eq!(ids(&t), (left.to_owned(), 1), "{place}");
            assert_eq!((answer.groups, answer.documents), (2, 5), "{place}");
        }
    });
}

/// Damage the stored text of `id` in the owner's copy. A write after it takes a view that has it.
#[cfg(debug_assertions)]
async fn damage(t: &Tenant, db: &AsyncDb, id: &[u8]) {
    let affinity = t.db.affinity(t.workspace);
    let object = [&t.db.scope().prefix(t.workspace)[..], &text_key(id)].concat();
    let key = rdb_value::keys::root_key(rdb_api::TENANT, affinity, &object);
    let (owner, db) = (db.route(affinity).await.expect("a route").owner, db.clone());
    let damaged = tokio::task::spawn_blocking(move || {
        let mut nodes = db.db().node_status().into_iter();
        let node = nodes.find(|status| status.node == owner);
        let held = node.and_then(|status| status.holds).expect("a lineage");
        let space = rdb_core::contracts::storage::Namespace::User;
        let damage = db.db();
        damage.damage_record(owner, held.generation, space, key.as_bytes())
    });
    damaged.await.expect("no panic").expect("it is stored");
    t.touch().await;
}

/// A damaged text refuses the whole first load, as it refuses a catch-up: an answer without it would
/// not say that it misses one. In a group without facts it only counts as unreadable, and in a
/// deleted group as nothing. Another tenant is not touched.
/// Cut: a damaged text as unreadable, red: an answer where a refusal is due.
/// Integration (~1 s): one database of three nodes.
#[cfg(debug_assertions)]
#[retcd_test]
fn a_damaged_text_refuses_a_first_load_unless_nobody_could_find_it() {
    let world = World::open(1, LIMITS);
    let (live, none) = ([b'l'; 16], [b'n'; 16]);
    world.on(async {
        let t = world.tenant("app");
        for (group, id) in [(G, "a"), (G, "b"), (live, "t"), (live, "u"), (none, "t")] {
            t.push(group, &[document(id, "alpha")])
                .await
                .expect("a push");
        }
        let other = world.tenant("other");
        other.put("a", "alpha").await;
        let unfacted = vec![ScopedDelete {
            id: facts_key(&none),
            if_version: None,
        }];
        let sent = t.db.txn_with_deletes(1, None, Vec::new(), unfacted, LONG);
        sent.await.expect("facts deleted");
        // A new `Search` each time, so each one loads.
        let asked = || async {
            let search = Search::new(world.db.clone());
            let all = Filter::default();
            search.query(&t.db, 1, "alpha", &all, 100, LONG).await
        };
        damage(&t, &world.db, &[&none[..], b"t"].concat()).await;
        let answer = asked().await.expect("an answer");
        let counts = (answer.groups, answer.documents, answer.unreadable);
        assert_eq!(counts, (2, 4, 1));

        damage(&t, &world.db, &[&live[..], b"t"].concat()).await;
        let refused = asked().await;
        let Err(SearchError::Rdb(error)) = &refused else {
            panic!("{refused:?}");
        };
        assert_eq!(error.kind, ErrorKind::CorruptHistory, "{error}");
        assert_eq!(other.found("alpha").await.0, "a");

        t.hide(live).await;
        let answer = asked().await.expect("an answer");
        let counts = (answer.groups, answer.documents, answer.unreadable);
        assert_eq!(counts, (1, 2, 1));
    });
}

/// Every event this crate logs while installed on this thread, as its `name=value` fields.
#[derive(Clone, Default)]
struct Events(Arc<Mutex<Vec<String>>>);

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Events {
    fn on_event(
        &self,
        event: &tracing::Event<'_>,
        _ctx: tracing_subscriber::layer::Context<'_, S>,
    ) {
        if event.metadata().target().starts_with("rdb_search") {
            lock(&self.0).push(fields(event));
        }
    }
}

/// `name=value` for each field of `event`, each with a space after it.
fn fields(event: &tracing::Event<'_>) -> String {
    struct Fields(String);
    impl tracing::field::Visit for Fields {
        fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
            self.0 += &format!("{}={value:?} ", field.name());
        }
    }
    let mut fields = Fields(String::new());
    event.record(&mut fields);
    fields.0
}

/// Takes the search's turn when it logs its first `search_page`: it has just given it back, and
/// asks for the next one only after the event.
struct TurnAfterPage {
    work: Arc<Semaphore>,
    taken: Mutex<Option<tokio::sync::oneshot::Sender<(String, OwnedSemaphorePermit)>>>,
}

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for TurnAfterPage {
    fn on_event(
        &self,
        event: &tracing::Event<'_>,
        _ctx: tracing_subscriber::layer::Context<'_, S>,
    ) {
        let listed = fields(event);
        if !listed.contains("message=search_page ") {
            return;
        }
        if let Some(taken) = lock(&self.taken).take() {
            let turn = Arc::clone(&self.work).try_acquire_owned().expect("free");
            taken.send((listed, turn)).expect("the row waits");
        }
    }
}

impl Events {
    /// Take the events logged so far that are named `message`.
    fn take(&self, message: &str) -> Vec<String> {
        let mut all = std::mem::take(&mut *lock(&self.0));
        all.retain(|event| event.contains(&format!("message={message} ")));
        all
    }
}

/// The limits a workspace is refused at, and what a refused one keeps: with one text fewer it is
/// searchable again. Texts are read in batches of a bounded size, and open indexes together stay
/// under theirs. No event names an id, a text or a word of the query.
/// Integration (~1 s): one database of three nodes.
#[retcd_test]
fn a_workspace_over_a_limit_is_refused_and_memory_is_bounded() {
    let limits = Limits {
        documents: 3,
        text_bytes: 20,
        // Two indexes of a few short texts, and no third.
        open_bytes: 2 * MIN_CHARGE + 4 * 1024,
        // One more text of any size fits only while under 8 bytes are read.
        batch_bytes: MAX_VALUE + 7,
        page: 2,
        ..LIMITS
    };
    let world = World::open(1, limits);
    let t = world.tenant("app");
    // Every query below is polled on this thread, so this one sees all of its events.
    let events = Events::default();
    let collecting = tracing_subscriber::registry().with(events.clone());
    let _collecting = tracing::subscriber::set_default(collecting);
    world.on(async {
        for id in ["a", "b", "zebra"] {
            t.put(id, "four").await;
        }
        assert_eq!(did(&t.found("four").await.1), (3, 0, 3, true));
        t.put("d", "four").await;
        let documents = 4;
        let refused = t.query("four", LONG).await;
        assert!(
            matches!(refused, Err(SearchError::WorkspaceTooLarge { documents: d, .. }) if d == documents),
            "{refused:?}"
        );
        // A recall that does not wait must not answer from what was loaded before.
        let held = || t.recall_with("four", Fresh::Held, LONG);
        assert_eq!(held().await.map(|held| held.hits.len()), refused.map(|_| 0));
        t.delete("a").await;
        assert_eq!(held().await.map(|held| held.hits.len()), Ok(1));
        assert_eq!(t.found("four").await.0, "b d zebra");

        // 4 + 4 bytes are known, so 12 more fit and 13 do not.
        t.put("b", "twelve bytes").await;
        assert_eq!(t.found("bytes").await.0, "b");
        t.put("b", "thirteen byte").await;
        let refused = t.query("four", LONG).await;
        assert!(
            matches!(
                refused,
                Err(SearchError::WorkspaceTooLarge { text_bytes: 21, .. })
            ),
            "{refused:?}"
        );

        // The same total, with the text that breaks the limit on the last page.
        t.put("b", "four").await;
        t.put("zebra", "thirteen byte").await;
        let refused = t.query("four", LONG).await;
        assert!(
            matches!(
                refused,
                Err(SearchError::WorkspaceTooLarge { text_bytes: 21, .. })
            ),
            "{refused:?}"
        );

        let private = [
            "zebra", "four", "twelve", "thirteen", "fts1", "the group",
        ];
        let logged = lock(&events.0).clone();
        assert!(logged.len() > 20, "{logged:?}");
        for word in private {
            assert!(!logged.iter().any(|event| event.contains(word)), "{word}: {logged:?}");
        }

        // A page of two texts of 4 bytes is one batch; of 8 bytes, a batch for each.
        events.take("");
        for name in ["e", "f"] {
            let other = world.tenant(name);
            for (text, batches) in [("four", 1), ("eightish", 2)] {
                for id in ["a", "b"] {
                    other.put(id, text).await;
                }
                events.take("");
                assert_eq!(other.found(text).await.0, "a b");
                assert_eq!(events.take("search_batch").len(), batches, "{text}");
                // No write since, so nothing is listed.
                other.found(text).await;
                assert_eq!(events.take("search_page").len(), 0, "{text}");
            }
        }

        assert_eq!(lock(&t.search.open).indexes.len(), 2);
        // The oldest went: `app`, which begins again from nothing.
        t.delete("b").await;
        assert!(t.found("four").await.1.rebuilt);
    });
}

/// A refusal rests on what is stored, wherever the ids sort: a walk meets a new text before or after
/// one that is gone or got shorter. A catch-up that is far too large stops early. The texts of a
/// deleted group count from no moment on, so no refusal outlives its clearing.
/// Integration (~1 s): one database of three nodes.
#[retcd_test]
fn a_user_who_deletes_enough_is_answered_again_whatever_the_order() {
    let limits = Limits {
        documents: 4,
        text_bytes: 20,
        batch_bytes: MAX_VALUE + 7,
        page: 2,
        ..LIMITS
    };
    let world = World::open(1, limits);
    let events = Events::default();
    let collecting = tracing_subscriber::registry().with(events.clone());
    let _collecting = tracing::subscriber::set_default(collecting);
    world.on(async {
        let small = "alpha";
        for (new, gone) in [("a", "z"), ("z", "a")] {
            let t = world.tenant(&format!("documents-{new}"));
            for id in ["b", "c", "d", gone] {
                t.put(id, "x").await;
            }
            assert_eq!(t.found("x").await.1.matched, 4);
            t.put(new, "x").await;
            let refused = t.query("x", LONG).await;
            assert!(
                matches!(
                    refused,
                    Err(SearchError::WorkspaceTooLarge { documents: 5, .. })
                ),
                "{refused:?}"
            );
            t.delete(gone).await;
            assert_eq!(t.found("x").await.1.matched, 4, "{new} came, {gone} went");

            // 16 bytes go, and 16 come, the last 8 of them while the index still holds those that go.
            let t = world.tenant(&format!("bytes-{new}"));
            t.put(gone, "eightish eightis").await;
            assert_eq!(t.found("eightish").await.1.matched, 1);
            for more in ["1", "2"] {
                t.put(&format!("{new}{more}"), "beta").await;
            }
            let refused = t.query("beta", LONG).await;
            assert!(
                matches!(
                    refused,
                    Err(SearchError::WorkspaceTooLarge { text_bytes: 24, .. })
                ),
                "{refused:?}"
            );
            for more in ["3", "4"] {
                t.put(&format!("{new}{more}"), "beta").await;
            }
            t.delete(gone).await;
            assert_eq!(
                t.found("beta").await.1.matched,
                4,
                "{new} came, {gone} went"
            );

            // Two edits: one text grows, and another gets shorter by more.
            let t = world.tenant(&format!("edits-{new}"));
            t.put(new, "beta").await;
            t.put(gone, "eightish eightis").await;
            assert_eq!(t.found("beta").await.1.matched, 1);
            t.put(new, "beta betas").await;
            t.put(gone, "beta").await;
            assert_eq!(
                t.found("beta").await.1.matched,
                2,
                "{new} grew, {gone} shrank"
            );
        }

        // Also for a user whose index was loaded before the many texts came.
        for loaded in [false, true] {
            let t = world.tenant(&format!("large-{loaded}"));
            t.put("0", "x").await;
            if loaded {
                assert_eq!(t.found("x").await.1.matched, 1);
            }
            for id in 1..9 {
                t.put(&format!("{id}"), "x").await;
            }
            events.take("");
            let refused = t.query("x", LONG).await;
            assert!(
                matches!(
                    refused,
                    Err(SearchError::WorkspaceTooLarge { documents: 6, .. })
                ),
                "{loaded}: {refused:?}"
            );
            let pages = events.take("search_page").len();
            assert_eq!(pages, 3, "{loaded}: it lists no more");
        }

        // One text is too much. It stops after the page of two, before it has listed the third: a
        // first load reads as it lists, so that one with a short deadline gets on.
        for way in ["deleted", "shorter"] {
            let t = world.tenant(way);
            for id in 0..4 {
                t.put(&format!("{id}"), "twenty-one bytes long").await;
            }
            events.take("");
            let too_large = |refused: &Result<Answer, SearchError>, held: usize| {
                matches!(
                    refused,
                    Err(SearchError::WorkspaceTooLarge { text_bytes, .. }) if *text_bytes == held
                )
            };
            let refused = t.query("twenty", LONG).await;
            assert!(too_large(&refused, 42), "{refused:?}");
            assert_eq!(events.take("search_page").len(), 1);

            // Another push: refused for what is held, and nothing more is read.
            t.delete("1").await;
            t.put("9", "beta").await;
            events.take("");
            let refused = t.query("twenty", LONG).await;
            assert!(too_large(&refused, 21), "{refused:?}");
            assert_eq!(events.take("search_batch").len(), 0, "{way}");

            // The one text left goes or gets shorter, and new ones come, for one search to find.
            match way {
                "deleted" => t.delete("0").await,
                _ => drop(t.put("0", "beta").await),
            }
            t.delete("2").await;
            t.put("3", "beta").await;
            let found = t.query("beta", LONG).await.map(|answer| answer.matched);
            assert_eq!(found, Ok(if way == "deleted" { 2 } else { 3 }), "{way}");
        }

        // The facts of the group of the one text held can no longer be read, so it has no text.
        let t = world.tenant("no facts");
        t.put("0", "twenty-one bytes long").await;
        let refused = t.query("twenty", LONG).await;
        assert!(refused.is_err(), "{refused:?}");
        t.raw(facts_key(&G), b"\xFF\x02").await;
        let beta = [document("1", "beta")];
        t.push([b'b'; 16], &beta).await.expect("a push");
        let found = t.query("beta", LONG).await.map(|answer| answer.matched);
        assert_eq!(found, Ok(1));

        // A batch has as many texts as a page, however small they are.
        let t = world.tenant("tiny");
        t.put("0", "x").await;
        t.found("x").await;
        events.take("");
        let three_tiny = ["1", "2", "3"].map(|id| document(id, "x"));
        t.push(G, &three_tiny).await.expect("a push");
        assert_eq!(t.found("x").await.1.matched, 4);
        assert_eq!(events.take("search_batch").len(), 2);

        // One conversation of the two goes. A recall comes between its hiding and its clearing.
        let t = world.tenant("clearing");
        let three = ["1", "2", "3"].map(|id| document(id, small));
        for group in *b"ab" {
            t.push([group; 16], &three[..]).await.expect("a push");
        }
        let refused = t.recall(small).await;
        assert!(
            matches!(refused, Err(SearchError::WorkspaceTooLarge { .. })),
            "{refused:?}"
        );
        t.hide([b'a'; 16]).await;
        let between = t.recall(small).await.expect("the hidden ones do not count");
        assert_eq!((between.documents, between.unreadable), (3, 0));
        let cleared = t.delete_group([b'a'; 16]).await;
        assert!(matches!(cleared, Ok(Deleted::Cleared)), "{cleared:?}");
        let found = t.recalled(small).await;
        assert!(found.starts_with('b'), "{found}");
        // A push to one group counts with the texts of the others.
        let two = ["1", "2"].map(|id| document(id, "x"));
        t.push([b'c'; 16], &two).await.expect("a push");
        let refused = t.recall(small).await;
        assert!(
            matches!(
                refused,
                Err(SearchError::WorkspaceTooLarge { documents: 5, .. })
            ),
            "{refused:?}"
        );

        // The same for texts that the index holds already.
        let t = world.tenant("held");
        let two = ["1", "2"].map(|id| document(id, small));
        for group in *b"ab" {
            t.push([group; 16], &two).await.expect("a push");
        }
        assert_eq!(t.recall(small).await.expect("an answer").documents, 4);
        let one = [document("1", "x")];
        t.push([b'c'; 16], &one).await.expect("a push");
        let refused = t.query(small, LONG).await;
        assert!(
            matches!(
                refused,
                Err(SearchError::WorkspaceTooLarge { documents: 5, .. })
            ),
            "{refused:?}"
        );
        t.hide([b'a'; 16]).await;
        let found = t.query(small, LONG).await;
        let found = found.expect("the hidden ones do not count");
        assert_eq!((found.matched, found.documents), (2, 3));
    });
}

/// Warm-ups that wait longer than a minute for their turn: none is dropped before its load has
/// ended, and each index then stays a minute, also after a refused load. One that a search used
/// stays longer. The row holds every turn, and tells `close_idle` the time.
/// Integration (~1 s): one database of three nodes.
#[retcd_test]
fn a_warmed_index_stays_a_minute_from_the_end_of_its_load() {
    let limits = Limits {
        documents: 3,
        page: 2,
        ..LIMITS
    };
    let world = World::open(1, limits);
    let search = &world.search;
    let dropped_at = |now: Instant| lock(&search.open).close_idle(now).len();
    world.on(async {
        let users = ["loads", "refused", "searched"].map(|app| world.tenant(app));
        let [loads, refused, searched] = &users;
        for id in ["a", "b", "c", "d"] {
            refused.put(id, "alpha").await;
        }
        loads.put("a", "alpha").await;
        searched.put("a", "alpha").await;
        searched.found("alpha").await;

        let turns = u32::try_from(WARMERS).expect("a few");
        let all = Arc::clone(&search.warming).acquire_many_owned(turns).await;
        let all = all.expect("never closed");
        let shared = users.each_ref().map(|t| {
            search.warm(&t.db, 1);
            search.warm(&t.db, 1);
            let open = lock(&search.open);
            Arc::clone(&open.indexes[&t.db.scope().prefix(1)].shared)
        });
        for shared in &shared {
            // The index, this row, and one task.
            assert_eq!(Arc::strong_count(shared), 3, "two warm-ups share one load");
        }
        let waited = Instant::now() + KEPT_WARM;
        assert_eq!(dropped_at(waited), 0, "they still wait for a turn");

        let begun = Instant::now();
        drop(all);
        let ended = async {
            while shared
                .iter()
                .any(|shared| shared.warming.load(Ordering::Relaxed))
            {
                tokio::task::yield_now().await;
            }
            drop(search.warming.acquire_many(turns).await);
        };
        tokio::time::timeout(LONG, ended).await.expect("the loads");
        let loaded = shared.map(|shared| lock(&shared.view).is_some());
        assert_eq!(loaded, [true, false, true]);
        assert_eq!(dropped_at(begun + KEPT_WARM), 0, "from the end of the load");
        assert_eq!(dropped_at(Instant::now() + KEPT_WARM), 2);
        assert_eq!(searched.found("alpha").await.1.fetched, 0, "it stayed");
        assert_eq!(dropped_at(Instant::now() + KEPT), 1);
    });
}

/// Closing a [`Search`] while warm-ups wait: the loads that run end, no other begins, also not by a
/// later `warm`, and then the database shuts down.
/// Integration (~1 s): one database of three nodes.
#[retcd_test]
fn closing_starts_no_queued_load_and_lets_the_database_shut_down() {
    let world = World::open(1, LIMITS);
    let World {
        rt,
        db,
        search,
        _dir,
    } = world;
    rt.block_on(async {
        let users: Vec<_> = (0..5)
            .map(|n| db.scoped(Scope::new(format!("user{n}").as_bytes(), None).expect("a scope")))
            .collect();
        for user in &users {
            let pushed = push(user, 1, G, &[], &[document("a", "alpha")], LONG).await;
            pushed.expect("a push");
        }
        // The loads that begin stop at their first piece of work, and hold the `Search`.
        let all = u32::try_from(WORKERS).expect("a few");
        let work = Arc::clone(&search.work).acquire_many_owned(all).await;
        for user in &users {
            search.warm(user, 1);
        }
        // A load that has begun has its index locked.
        let begun = |index: &&OpenIndex| index.slot.try_lock().is_err();
        while lock(&search.open).indexes.values().filter(begun).count() < WARMERS {
            tokio::task::yield_now().await;
        }
        search.close();
        search.warm(&users[0], 1);
        drop(work);
        while Arc::strong_count(&search) > 1 {
            tokio::task::yield_now().await;
        }
        let loaded = |index: &OpenIndex| lock(&index.shared.view).is_some();
        let loaded = lock(&search.open)
            .indexes
            .values()
            .filter(|index| loaded(index))
            .count();
        assert_eq!(loaded, WARMERS);
        drop((search, users));
        assert!(db.shutdown().await.is_ok(), "nothing else holds it");
    });
}

/// Unloading at the moment an index is due. One that a recall is loading stays. One that a recall
/// has searched goes, and the recall still answers in full, as does the next, which loads it again.
/// Integration (~1 s): one database of three nodes.
#[retcd_test]
fn unloading_beside_a_recall_costs_it_no_hit() {
    let world = World::open(1, LIMITS);
    let t = world.tenant("app");
    let dropped = Arc::new(AtomicUsize::new(usize::MAX));
    let unload = || {
        let (search, dropped) = (Arc::clone(&t.search), Arc::clone(&dropped));
        move || {
            for index in lock(&search.open).indexes.values_mut() {
                index.keep = Instant::now();
            }
            dropped.store(search.unload_idle(), Ordering::Relaxed);
        }
    };
    world.on(async {
        for group in *b"ab" {
            let documents = [document("t", "alpha")];
            t.push([group; 16], &documents).await.expect("a push");
        }
        let loading = at("search_batch", 1, unload());
        let found = t.recalled("alpha").with_subscriber(loading).await;
        assert_eq!(found, "at bt");
        assert_eq!(dropped.load(Ordering::Relaxed), 0, "it was loading");
        assert_eq!(t.search.open_indexes(), 1);

        for (fresh, fetched) in [(Fresh::Held, 0), (Fresh::Now, 2)] {
            *lock(&t.search.before_answer) = Some(Box::new(unload()));
            let recalled = t.recall_with("alpha", fresh, LONG).await;
            let recalled = recalled.expect("an answer");
            assert_eq!((recalled.hits.len(), recalled.fetched), (2, fetched));
            assert_eq!(dropped.load(Ordering::Relaxed), 1, "{fresh:?}");
        }
    });
}

/// A recall that does not wait answers from what is loaded: without a new text, saying that it is
/// behind, and never with one that was deleted. It starts the catch-up that a later one answers
/// from. Integration (~1 s): one database of three nodes.
#[retcd_test]
fn a_recall_that_does_not_wait_says_it_is_behind_and_shows_nothing_deleted() {
    let limits = Limits {
        wait: Duration::ZERO,
        ..LIMITS
    };
    let world = World::open(1, limits);
    let t = world.tenant("app");
    world.on(async {
        let alpha = [document("t", "alpha")];
        let held = || async {
            let recalled = t.recall_with("alpha", Fresh::Held, LONG).await;
            let recalled = recalled.expect("an answer");
            let groups = recalled.hits.iter().map(|hit| char::from(hit.id[0]));
            (
                groups.collect::<String>(),
                recalled.behind,
                recalled.fetched,
            )
        };
        for group in *b"ab" {
            t.push([group; 16], &alpha).await.expect("a push");
        }
        assert_eq!(held().await, ("ab".to_owned(), false, 2), "it loads");
        // A warm-up that waits for its turn does not hold the catch-up back.
        let turns = u32::try_from(WARMERS).expect("a few");
        let _all = t.search.warming.acquire_many(turns).await;
        t.search.warm(&t.db, 1);
        t.push([b'c'; 16], &alpha).await.expect("a push");
        t.delete_group([b'b'; 16]).await.expect("deleted");
        assert_eq!(held().await, ("a".to_owned(), true, 0));
        let caught_up = async {
            loop {
                let (groups, behind, _) = held().await;
                assert!(!groups.contains('b'), "deleted: {groups}");
                if !behind {
                    return groups;
                }
            }
        };
        let groups = tokio::time::timeout(LONG, caught_up).await;
        assert_eq!(groups.expect("it catches up by itself"), "ac");
    });
}

/// A recall whose deadline passes while it loads an index leaves the rest to one load that nobody
/// waits for, however often the user asks meanwhile. The later answer comes from that load.
/// Integration (~2 s): one database of three nodes.
#[retcd_test]
fn a_first_load_goes_on_after_the_deadline_of_its_recall() {
    let world = World::open(1, LIMITS);
    let search = &world.search;
    world.on(async {
        for (app, fresh) in [("now", Fresh::Now), ("held", Fresh::Held)] {
            let t = world.tenant(app);
            for batch in 0..3 {
                let documents = (0..50).map(|n| document(&format!("{batch}-{n}"), "alpha"));
                let documents: Vec<_> = documents.collect();
                t.push(G, &documents).await.expect("50 texts");
            }
            let t = &t;
            let recall = |documents| async move {
                let behind = t.recall_with("alpha", fresh, Duration::ZERO).await;
                assert_eq!(behind.err(), Some(SearchError::Behind { documents }));
            };
            let turns = u32::try_from(WARMERS).expect("a few");
            let waits = search.warming.acquire_many(turns).await.expect("open");
            recall(100).await;
            // The load takes its turn, and then waits for the work.
            let all = u32::try_from(WORKERS).expect("a few");
            let work = search.work.acquire_many(all).await.expect("open");
            drop(waits);
            let begun = async {
                let slot = Arc::clone(&lock(&search.open).indexes[&t.db.scope().prefix(1)].slot);
                while slot.try_lock().is_ok() {
                    tokio::task::yield_now().await;
                }
                for _ in 0..3 {
                    recall(0).await;
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            };
            tokio::time::timeout(LONG, begun).await.expect("a load");
            assert_eq!(search.warming.available_permits(), WARMERS - 1, "one load");
            drop(work);
            drop(search.warming.acquire_many(turns).await);
            let recalled = world.tenant(app).recall_with("alpha", fresh, LONG).await;
            let recalled = recalled.expect("an answer");
            assert_eq!((recalled.documents, recalled.fetched), (150, 0), "{app}");
        }
    });
}

/// Texts are changed while a search walks them. The steps are forced by the work permit, which
/// goes to whoever asked first: this row asks for the turn after the search's.
/// Integration (~1 s): one database of three nodes.
#[retcd_test]
fn a_write_during_the_walk_is_read_or_found_by_the_next_search() {
    let limits = Limits { page: 2, ..LIMITS };
    let world = World::open(1, limits);
    let t = world.tenant("app");
    // One turn at a time.
    t.search.work.forget_permits(WORKERS - 1);
    world.on(async {
        for id in ["a", "b", "c"] {
            t.put(id, "old").await;
        }
        assert_eq!(t.found("old").await.0, "a b c");

        // Start a search, and take the next turn at the moment it has listed page 1. The page's
        // own event comes with the turn.
        let after_page_1 = |words: &'static str| {
            let (taken, turn) = tokio::sync::oneshot::channel();
            let collecting = tracing_subscriber::registry().with(TurnAfterPage {
                work: Arc::clone(&t.search.work),
                taken: Mutex::new(Some(taken)),
            });
            let t = t.clone();
            let search = async move { t.found(words).await };
            let search = tokio::spawn(search.with_subscriber(collecting));
            async move { (turn.await.expect("it lists a page"), search) }
        };

        // `a` is edited, so it is on page 1 as the one text to read, and gone before it is read.
        t.put("a", "new").await;
        let ((listed, turn), search) = after_page_1("new").await;
        assert!(
            listed.contains("page=1 listed=2 stale=1 gone=0 last=false"),
            "{listed}"
        );
        t.delete("a").await;
        drop(turn);
        let (ids, answer) = search.await.expect("the search");
        assert_eq!((ids.as_str(), did(&answer)), ("", (0, 1, 2, false)));
        assert_eq!(t.found("old").await.0, "b c");

        // Written behind the walk: this search may miss it, the next one must not.
        t.put("row", "x").await;
        let ((listed, turn), search) = after_page_1("old").await;
        assert!(
            listed.contains("page=1 listed=2 stale=0 gone=0 last=false"),
            "{listed}"
        );
        t.put("a0", "old").await;
        drop(turn);
        search.await.expect("the search");
        assert_eq!(t.found("old").await.0, "a0 b c");
    });
}

/// Two tenants with the same workspace number, document id and text version read only their own
/// text, and a handle of another database is refused: its versions say nothing here.
/// Integration (~1 s): two databases of three nodes.
#[retcd_test]
fn a_tenant_finds_only_its_own_text() {
    let other = std::thread::spawn(|| World::open(1, LIMITS));
    let world = World::open(4, LIMITS);
    let other = other.join().expect("the other database");
    let partition = |t: &Tenant| world.db.db().partition_of(t.db.affinity(1));
    let one = world.tenant("app");
    let two = (0..)
        .map(|n| world.tenant(&format!("app{n}")))
        .find(|two| partition(two) != partition(&one))
        .expect("a tenant on another partition");
    world.on(async {
        // Versions count per partition: write until the two are the same.
        let (mut first, mut second) = (one.put("a", "red").await, two.put("a", "blue").await);
        while first != second {
            if first < second {
                first = one.put("a", "red").await;
            } else {
                second = two.put("a", "blue").await;
            }
        }
        for (t, own, not_own) in [(&one, "red", "blue"), (&two, "blue", "red")] {
            let (ids, answer) = t.found(own).await;
            assert_eq!((ids.as_str(), answer.hits[0].version), ("a", first));
            assert_eq!(t.found(not_own).await.0, "");
        }
        // Another workspace of the same tenant, with a document of the same id.
        let beside = Tenant {
            workspace: 2,
            ..one.clone()
        };
        assert_eq!(beside.found("red").await.0, "");
        beside.put("a", "green").await;
        for (t, green, red) in [(&beside, "a", ""), (&one, "", "a")] {
            assert_eq!(t.found("green").await.0, green, "{}", t.workspace);
            assert_eq!(t.found("red").await.0, red, "{}", t.workspace);
        }

        let foreign = other.tenant("app");
        let all = Filter::default();
        let refused = world.search.query(&foreign.db, 1, "red", &all, 1, LONG).await;
        assert!(
            matches!(&refused, Err(SearchError::Rdb(error))
                if error.kind == ErrorKind::InvalidArgument && error.detail.contains("another AsyncDb")),
            "{refused:?}"
        );
    });
}

/// The owner changes. A version names a text only under one owner token, so an index of an older
/// token is not used, even where every id and version in it is stored. A node that stops leading
/// during a search gives no answer and keeps no index, and one that does not lead refuses.
/// Integration (~1 s): one database of three nodes.
#[retcd_test]
fn an_index_is_used_only_under_the_owner_token_it_was_built_for() {
    let world = World::open(1, LIMITS);
    let t = world.tenant("app");
    world.on(async {
        let version = t.put("a", "red").await;
        assert_eq!(t.found("red").await.0, "a");
        // As an owner that lost this write left it: the same id and version, another text.
        let leave = || async {
            let mut old = WorkspaceIndex::new(TOKEN).expect("an empty index");
            old.token.owner_epoch = OwnerEpoch(u64::MAX);
            old.apply(&[], vec![text("a", version, "blue")])
                .expect("the lost text");
            let key = t.db.scope().prefix(1);
            let (slot, shared) = lock(&t.search.open).open(&key, KEPT);
            let marker = lock(&shared.view).as_ref().expect("a view").marker;
            *lock(&shared.view) = Some(Arc::new(old.view(marker, false)));
            *slot.lock().await = Some(old);
        };
        leave().await;
        // This process leads, so a recall that does not wait loads the index under its own token.
        let held = t.recall_with("red", Fresh::Held, LONG).await;
        let held = held.map(|held| (held.hits.len(), held.fetched));
        assert_eq!(held, Ok((1, 1)));
        leave().await;
        let (ids, answer) = t.found("blue").await;
        assert_eq!((ids.as_str(), did(&answer)), ("", (1, 0, 1, true)));
        assert_eq!(t.found("red").await.0, "a");

        // Node 1 leads. Restarted, it stays out until it is given the partition again.
        let db = t.search.db.clone();
        *lock(&t.search.before_answer) = Some(Box::new(move || {
            tokio::task::block_in_place(|| db.db().restart_node(NodeId(1))).expect("restart");
        }));
        for case in ["during the search", "before it"] {
            let refused = t.query("red", LONG).await;
            assert!(
                matches!(refused, Err(SearchError::NotOwner { .. })),
                "{case}: {refused:?}"
            );
            assert_eq!(lock(&t.search.open).indexes.len(), 0, "{case}");
        }
        assert!(lock(&t.search.before_answer).is_none(), "the restart ran");

        // The writes name themselves, and say what to do.
        let pushed = t.push(G, &[document("a", "red")]).await;
        let deleted = t.delete_group(G).await.map(|_| ());
        for (call, refused) in [("push", pushed), ("delete_group", deleted)] {
            let refused = refused.expect_err("nobody leads").to_string();
            assert!(
                refused.contains(&format!("{call} wrote nothing")),
                "{refused}"
            );
            assert!(!refused.contains("the read was refused"), "{refused}");
        }
    });
}

/// Two promotes, and the second leaves one copy: the partition is read-only. A search still
/// answers, and says so. Before that it does not.
/// Integration (~7 s): three nodes, and the first promote waits for the old owner's grant to end.
#[retcd_test]
fn a_search_of_a_read_only_recovery_copy_says_so() {
    let world = World::open(1, LIMITS);
    let t = world.tenant("app");
    world.on(async {
        t.put("a", "red").await;
        let (ids, answer) = t.found("red").await;
        assert_eq!((ids.as_str(), answer.recovery_mode), ("a", false));
        let recalled = t.recall("red").await.expect("an answer");
        assert_eq!((recalled.hits.len(), recalled.recovery_mode), (1, false));

        // A recovery that ends in place changes neither the owner nor the marker. The next recall
        // that catches up says so, with nothing to read.
        let (_, shared) = lock(&t.search.open).open(&t.db.scope().prefix(1), KEPT);
        let view = lock(&shared.view).take().expect("loaded");
        let mut view = Arc::into_inner(view).expect("nobody else has it");
        view.recovery_mode = true;
        *lock(&shared.view) = Some(Arc::new(view));
        let recalled = t.recall("red").await.expect("an answer");
        assert_eq!((recalled.fetched, recalled.recovery_mode), (0, false));
        for node in [2, 3] {
            let db = t.search.db.clone();
            let promoted = tokio::task::spawn_blocking(move || {
                db.db()
                    .promote_partition(PartitionId(1), NodeId(node), None)
            });
            promoted.await.expect("no panic").expect("promoted");
        }
        let started = Instant::now();
        let answer = loop {
            match t.query("red", LONG).await {
                Ok(answer) => break answer,
                Err(refused) => {
                    let opening = matches!(refused, SearchError::NotOwner { .. });
                    assert!(opening && started.elapsed() < LONG, "{refused}");
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            }
        };
        assert!(answer.recovery_mode, "{answer:?}");
        assert_eq!(answer.matched, 1);
        let recalled = t.recall("red").await.expect("an answer");
        assert_eq!((recalled.hits.len(), recalled.recovery_mode), (1, true));
    });
}

/// What a read from a read-only recovery saw lately, of the whole partition.
async fn recovering(t: &Tenant) -> bool {
    let marker = t.db.read(1, Bytes::from_static(MARKER_ID), Look::Doc).await;
    marker.is_ok_and(|read| read.recovery_mode)
}

/// Node 3 misses what was done last, and then is the owner that can only read. Its copy says of
/// every group something else than what was acknowledged. Each of the five calls answers `Busy`
/// there, whatever its group, and says nothing of the group. Once the links are back, everything
/// acknowledged is still there.
/// Integration (~8 s): three nodes, and the promote waits for the old owner's grant to end.
#[retcd_test]
fn no_call_goes_by_what_a_read_only_recovery_copy_says() {
    let world = World::open(1, LIMITS);
    let t = world.tenant("app");
    let [restored, deleted, new, mended] = (*b"rdnm").map(|name| [name; 16]);
    let old = [document("a", "beta"), document("b", "beta")];
    world.on(async {
        for group in [restored, deleted] {
            t.push(group, &old).await.expect("a push");
        }
        t.remove(restored, &["a"]).await.expect("a remove");
        t.delete_group(restored).await.expect("deleted");
        t.raw(facts_key(&mended), hex("FF 02 A0")).await;

        for node in [1, 2] {
            t.search.db.db().links().hold(NodeId(node), NodeId(3));
        }
        t.delete_group(mended).await.expect("deleted");
        for group in [restored, mended] {
            let opened = restore_group(&t.db, 1, group, &[], LONG).await;
            opened.expect("restored");
        }
        for group in [restored, mended, new] {
            t.push(group, &[document("a", "alpha")])
                .await
                .expect("a push");
        }
        t.delete_group(deleted).await.expect("deleted");

        let db = t.search.db.clone();
        let promoted = tokio::task::spawn_blocking(move || {
            db.db().promote_partition(PartitionId(1), NodeId(3), None)
        });
        promoted.await.expect("no panic").expect("promoted");
        let started = Instant::now();
        while !recovering(&t).await {
            assert!(started.elapsed() < LONG, "node 3 does not serve");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let mut calls = tokio::task::JoinSet::new();
        for group in [restored, deleted, new, mended] {
            for call in ["push", "remove", "move", "delete", "restore"] {
                let (t, wait) = (t.clone(), Duration::from_millis(500));
                calls.spawn(async move {
                    let a = [Bytes::from("a")];
                    let said = match call {
                        "push" => push(&t.db, 1, group, &[], &[document("a", "late")], wait).await,
                        "remove" => remove_documents(&t.db, 1, group, &[], &a, wait).await,
                        "move" => set_group_tags(&t.db, 1, group, &[], wait).await,
                        "restore" => restore_group(&t.db, 1, group, &[], wait).await,
                        _ => match delete_group(&t.db, 1, group, wait).await {
                            Ok(deleted) => panic!("{}: {deleted:?}", char::from(group[0])),
                            Err(refused) => Err(refused),
                        },
                    };
                    (char::from(group[0]), call, said)
                });
            }
        }
        let mut wrong = Vec::new();
        while let Some(said) = calls.join_next().await {
            let (group, call, said) = said.expect("no panic");
            if !matches!(said, Err(PushError::Busy)) {
                wrong.push(format!("{call} {group}: {said:?}"));
            }
        }
        assert!(recovering(&t).await, "it could write meanwhile");
        assert!(wrong.is_empty(), "{wrong:#?}");
        let said = PushError::Busy.to_string();
        assert!(!said.contains("still hidden"), "{said}");

        for node in [1, 2] {
            t.search.db.db().links().heal(NodeId(node), NodeId(3));
        }
        // It takes writes again a little later.
        while let Err(refused) = t.push([b'z'; 16], &[document("z", "alpha")]).await {
            assert!(started.elapsed() < LONG, "{refused:?}");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let recalled = t.recalled("alpha").await;
        let found: BTreeSet<_> = recalled.split(' ').collect();
        assert_eq!(found, BTreeSet::from(["ma", "na", "ra", "zz"]));
        assert_eq!(t.recalled("beta").await, "");
    });
}

/// The mark of a delete lands, and then a copy that misses it, and the texts, answers the list.
/// Nothing is there, but the texts are on the other nodes. The delete does not say `Cleared` while
/// one is stored.
/// Integration (~8 s): three nodes, and the promote waits for the old owner's grant to end.
#[retcd_test]
fn a_delete_does_not_go_by_a_list_without_its_mark() {
    let world = World::open(1, LIMITS);
    let t = world.tenant("app");
    world.on(async {
        t.push([b'o'; 16], &[document("o", "beta")])
            .await
            .expect("a push");
        for node in [1, 2] {
            t.search.db.db().links().hold(NodeId(node), NodeId(3));
        }
        t.push(G, &[document("a", "beta")]).await.expect("a push");
        let (other, rt) = (t.clone(), tokio::runtime::Handle::current());
        let events = Events::default();
        let lost = at("group_hidden", 1, move || {
            let db = other.search.db.db();
            let promoted = db.promote_partition(PartitionId(1), NodeId(3), None);
            promoted.expect("promoted");
            while !rt.block_on(recovering(&other)) {
                std::thread::sleep(Duration::from_millis(20));
            }
            // Long enough for the list.
            let healer = other.clone();
            std::thread::spawn(move || {
                std::thread::sleep(Duration::from_millis(500));
                for node in [1, 2] {
                    healer.search.db.db().links().heal(NodeId(node), NodeId(3));
                }
            });
        });
        let lost = lost.with(events.clone());
        let deleted = t.delete_group(G).with_subscriber(lost).await;
        let old = lock(&events.0)
            .iter()
            .filter(|e| e.contains("list_without_the_mark"))
            .count();
        // Reads are refused for a moment while node 3 takes the others in again.
        let started = Instant::now();
        let left = loop {
            match t.db.get(1, text_key(&id("a"))).await {
                Ok(read) => break read.value,
                Err(refused) => assert!(started.elapsed() < LONG, "{refused}"),
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        };
        // It may say `Unsure`: the partition takes writes again a little after the links are back.
        let deleted = deleted.expect("hidden");
        assert!(
            deleted != Deleted::Cleared || left.is_none(),
            "`Cleared`, and its text is stored"
        );
        assert!(
            old > 0,
            "the list came from a copy with the mark: {deleted:?} {left:?} {:#?}",
            lock(&events.0)
        );
    });
}

/// Gives partition 1 to node 2, whose process is `there`, and waits until a read of `group` from
/// `here` crosses to it.
fn move_away(here: &Db, there: &Db, group: rdb_api::AffinityId) {
    let moved = there.promote_partition(PartitionId(1), NodeId(2), None);
    moved.expect("promoted");
    let started = Instant::now();
    while let Err(refused) = here.get_in(group, b"nothing") {
        assert!(started.elapsed() < LONG, "{refused}");
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// The partition moves to a node of another process before the facts are listed, between two pages
/// of the texts, or before a recall looks at the store again. Reads still answer, over the link; the
/// reads of versions do not travel, and say so as `NotOwner`. While this process leads the
/// partition the store's own refusal is passed on: it is not about who the owner is.
/// Integration (~13 s): one formation, then three processes' worth of `Db` and `Net`, and the
/// promote waits for the old owner's grant to end.
#[retcd_test]
fn a_partition_that_moves_to_another_process_during_a_call_is_not_owner() {
    use rdb_api::net::{certs, faults::Faults, wire::Label, Net, NetConfig, PROTOCOL_VERSION};

    let nodes = rdb_api::db::ALL_NODES;
    // Three workers stop at the same time.
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(6)
        .enable_all()
        .build()
        .expect("runtime");
    let (dir, cert_dir) = (
        config_testkit::fs::temp_dir(),
        config_testkit::fs::temp_dir(),
    );
    let store = Arc::new(config_testkit::MemStore::new());
    let open = |config| rt.block_on(Db::open(config, store.clone(), rt.handle().clone()));
    let mut formed = open(config(dir.path(), 1)).expect("formed");
    formed.wait_ready(LONG).expect("ready");
    formed.shutdown();
    drop(formed);

    certs::generate(cert_dir.path(), &nodes.map(Label::Node)).expect("certs");
    let listeners = nodes.map(|_| rt.block_on(config_testkit::ports::ephemeral_listener()).0);
    let addrs: BTreeMap<NodeId, String> = nodes
        .into_iter()
        .zip(&listeners)
        .map(|(node, on)| (node, on.local_addr().expect("bound").to_string()))
        .collect();
    let (mut nets, mut dbs) = (Vec::new(), Vec::new());
    for (node, listener) in nodes.into_iter().zip(listeners) {
        let _entered = rt.enter();
        let label = Label::Node(node);
        let boot = rdb_api::db::next_boot(dir.path()).expect("a boot");
        let links = rdb_api::transport::Links::new();
        let net = NetConfig {
            tls: certs::load(cert_dir.path(), &label).expect("certs"),
            label,
            boot,
            peers: nodes.into_iter().filter(|peer| *peer != node).collect(),
            dial: NetConfig::dial_lower(node, &addrs),
            protocol_version: PROTOCOL_VERSION,
            admin_apps: BTreeSet::new(),
            faults: Faults::new(),
        };
        nets.push(Net::start(net, &links, Some(listener)).expect("a net"));
        let own = DbConfig {
            local: vec![node],
            links: Some(links),
            boot: Some(boot),
            ..config(dir.path(), 1)
        };
        dbs.push(Arc::new(open(own).expect("open")));
    }
    for db in &dbs {
        db.wait_ready(LONG).expect("ready");
    }

    let here = AsyncDb::new(Arc::clone(&dbs[0]));
    let mut search = Search::new(here.clone());
    search.limits = Limits { page: 2, ..LIMITS };
    let search = Arc::new(search);
    let on = |workspace| Tenant {
        db: here.scoped(Scope::new(b"app", None).expect("a scope")),
        workspace,
        search: Arc::clone(&search),
    };
    rt.block_on(async {
        let (partition, search) = (PartitionId(1), Arc::clone(&search));
        for t in [1, 2, 3].map(on) {
            for id in ["a", "b", "c"] {
                t.put(id, "red").await;
            }
            assert_eq!(t.found("red").await.0, "a b c");
        }
        // These two have something to catch up with.
        for t in [1, 2].map(on) {
            t.put("d", "red").await;
        }

        let t = on(1);
        let led = Workspace {
            tenant: &t.db,
            space: 1,
            partition,
            clock: Clock::start(LONG),
        };
        let token = dbs[0].ownership(partition).expect("led here").token;
        let refused = ApiError::from_kernel(&rdb_api::RdbError::NotPrimary {
            partition,
            hint: None,
        });
        let passed_on = search.not_led_here(&led, token, refused.clone());
        assert_eq!(passed_on, SearchError::Rdb(refused));

        // Three calls stop at their place, one of them moves the partition, and all go on.
        let all = Arc::new(std::sync::Barrier::new(3));
        let stop = || {
            let all = Arc::clone(&all);
            move || {
                all.wait();
                all.wait();
            }
        };
        let mover = {
            let (all, there) = (Arc::clone(&all), Arc::clone(&dbs[1]));
            let (here, group) = (here.clone(), t.db.affinity(1));
            move || {
                all.wait();
                move_away(here.db(), &there, group);
                all.wait();
            }
        };
        let query = |workspace| {
            let t = on(workspace);
            async move { t.query("red", LONG).await.map(|_| ()) }
        };
        *lock(&search.before_answer) = Some(Box::new(stop()));
        let recall = {
            let t = on(3);
            async move { t.recall("red").await.map(|_| ()) }
        };
        for (before, call) in [
            (
                "the facts are listed",
                tokio::spawn(query(1).with_subscriber(at("search_catch_up", 1, mover))),
            ),
            (
                "the second page",
                tokio::spawn(query(2).with_subscriber(at("search_page", 1, stop()))),
            ),
            ("the last look", tokio::spawn(recall)),
        ] {
            let refused = call.await.expect("no panic");
            assert_eq!(
                refused,
                Err(SearchError::NotOwner { partition }),
                "{before}"
            );
        }
        let read = t.db.get(1, text_key(&id("a"))).await;
        assert!(read.expect("over the link").value.is_some());
    });
}

/// What was pushed is what a filter sees: the tags of the group and of the text, and the date, also
/// after a second push of the same text with others. What a recall cannot take is refused.
/// Integration (~1 s): one database of three nodes.
#[retcd_test]
fn a_recall_filters_by_what_was_pushed_last_and_refuses_what_it_cannot_take() {
    let world = World::open(1, LIMITS);
    let t = world.tenant("app");
    let tag = Bytes::from_static;
    let with = |tags: &[&'static [u8]]| Filter {
        tags: tags.iter().map(|one| vec![tag(one)]).collect(),
        ..Filter::default()
    };
    let recall = async |said: &str, pasted: &str, filter: &Filter| {
        let ask = Ask {
            said,
            pasted,
            filter,
            now: 0,
            limit: 10,
            fresh: Fresh::Now,
        };
        let recalled = t.search.recall(&t.db, 1, &ask, LONG).await;
        recalled.map(|recalled| recalled.hits.len())
    };
    world.on(async {
        let mut invoice = document("a", "invoice");
        invoice.when = Some(10);
        invoice.tags = vec![tag(b"draft")];
        let pushed = push(&t.db, 1, G, &[tag(b"ws:a")], &[invoice.clone()], LONG).await;
        pushed.expect("a push");
        let early = Filter {
            before: Some(11),
            ..Filter::default()
        };
        assert_eq!(
            recall("invoice", "", &with(&[b"ws:a", b"draft"])).await,
            Ok(1)
        );
        assert_eq!(recall("", "invoice", &early).await, Ok(1), "pasted");

        invoice.when = Some(20);
        invoice.tags = vec![tag(b"sent")];
        t.push(G, &[invoice]).await.expect("a second push");
        assert_eq!(
            recall("invoice", "", &with(&[b"ws:a", b"sent"])).await,
            Ok(1)
        );
        assert_eq!(recall("invoice", "", &with(&[b"draft"])).await, Ok(0));
        assert_eq!(recall("invoice", "", &early).await, Ok(0));

        // The date counts as of `now`. Were it not passed on, both would be new, and `a` come first:
        // it is shorter, so it fits better.
        const DAY: i64 = 86_400_000;
        let (a, b) = ("my parking place", "my parking place again");
        for (group, day, said) in [([b'a'; 16], 1, a), ([b'b'; 16], 60, b)] {
            let mut place = document("p", said);
            place.when = Some(day * DAY);
            t.push(group, &[place]).await.expect("a push");
        }
        let ask = Ask {
            said: "parking",
            pasted: "",
            filter: &Filter::default(),
            now: 90 * DAY,
            limit: 10,
            fresh: Fresh::Now,
        };
        let recalled = t.search.recall(&t.db, 1, &ask, LONG).await;
        let groups = recalled.expect("an answer").hits;
        let groups: Vec<_> = groups.iter().map(|hit| hit.id[0]).collect();
        assert_eq!(groups, b"ba");

        let refused = |answer| matches!(answer, Err(SearchError::Query(_)));
        let nothing = Filter {
            tags: vec![Vec::new()],
            ..Filter::default()
        };
        let backwards = Filter {
            from: Some(11),
            ..early
        };
        assert!(refused(recall("invoice", "", &nothing).await));
        assert!(refused(recall("invoice", "", &backwards).await));
        let most = "x".repeat(MAX_MESSAGE_BYTES);
        let over = format!("{most}x");
        let all = Filter::default();
        assert_eq!(recall(&most, &most, &all).await, Ok(0));
        assert!(refused(recall(&over, "", &all).await));
        assert!(refused(recall("", &over, &all).await));
    });
}
