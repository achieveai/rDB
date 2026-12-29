//! [`Search`] rows. The first ones have no database. The others run three real nodes in this
//! process, on an in-memory rEtcd, with small [`Limits`] so that a page edge or an eviction needs
//! a handful of documents.

use std::future::Future;
use std::sync::mpsc;

use config_log::retcd_test;
use rdb_api::{
    Change, Db, DbConfig, Delta, Generation, NodeId, Op, OwnerEpoch, OwnerToken, Scope, ScopedOk,
    Timeouts, Value,
};

use tracing::instrument::WithSubscriber as _;
use tracing_subscriber::layer::SubscriberExt as _;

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

fn text(id: &str, version: u64, text: &str) -> Changed {
    Changed {
        id: Bytes::copy_from_slice(id.as_bytes()),
        version,
        text: Some(text.to_owned()),
    }
}

/// An index that holds document `a`.
fn one_document() -> WorkspaceIndex {
    let mut index = WorkspaceIndex::new(TOKEN).expect("an empty index");
    index.apply(&[], vec![text("a", 1, "alpha")]).expect("a");
    index
}

/// The least recently used indexes go, only until the rest fit, and never one in use. An index
/// that holds nothing goes at once.
#[retcd_test]
fn eviction_is_by_bytes_and_age_and_spares_an_index_in_use() {
    let mut open = OpenIndexes::default();
    let fill = |open: &mut OpenIndexes, key: &str, bytes: usize| {
        let (slot, charge) = open.open(key.as_bytes());
        *slot.try_lock().expect("free") = Some(one_document());
        charge.store(bytes, Ordering::Relaxed);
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
    drop(open.open(b"a"));
    assert_eq!(open.close_unused(b"a", 399).len(), 1);
    assert_eq!(keys(&open), "acd");
    // `c` is the oldest, and a call holds it: `d` goes instead.
    let held = Arc::clone(&open.indexes[b"c".as_slice()].slot);
    assert_eq!(open.close_unused(b"a", 200).len(), 1);
    assert_eq!(keys(&open), "ac");
    // With every index in use nothing goes, however far over.
    let also = open.open(b"a");
    assert_eq!(open.close_unused(b"a", 0).len(), 0);
    assert_eq!(keys(&open), "ac");
    drop((held, also));
    assert_eq!(open.close_unused(b"a", 0).len(), 2);
    assert_eq!(keys(&open), "");

    // Nothing in it: an index of no document, and a slot whose index was dropped.
    fill(&mut open, "keep", 1);
    let (slot, _) = open.open(b"none");
    *slot.try_lock().expect("free") = Some(WorkspaceIndex::new(TOKEN).expect("an empty index"));
    assert_eq!(open.close_unused(b"none", 1_000_000).len(), 0, "in use");
    drop(slot);
    assert_eq!(open.close_unused(b"none", 1_000_000).len(), 1);
    drop(open.open(b"none"));
    assert_eq!(open.close_unused(b"none", 1_000_000).len(), 1);
    assert_eq!(keys(&open), "keep");
}

/// Texts of a few bytes cost memory for each document, not for their text. They count for it, so
/// a workspace of many short texts pushes others out, until its texts are gone.
#[retcd_test]
fn many_short_texts_count_for_their_documents_and_push_others_out() {
    runtime().block_on(async {
        let mut open = OpenIndexes::default();
        drop(open.open(b"old"));
        let (slot, charge) = open.open(b"many");
        let mut slot = slot.lock_owned().await;
        *slot = Some(WorkspaceIndex::new(TOKEN).expect("an empty index"));
        let held = Held { slot, charge };
        let ids: Vec<_> = (0..1_000).map(|n| format!("{n:04}")).collect();
        let new = ids.iter().map(|id| text(id, 1, "x")).collect();
        let (held, _) = held
            .run(None, |index| index.apply(&[], new))
            .await
            .expect("a thousand");
        // Each: one byte of text, two of its four-byte id, and 256.
        let counted = MIN_CHARGE + 1_000 * (1 + 8 + 256);
        assert_eq!(held.charge.load(Ordering::Relaxed), counted);
        assert_eq!(open.close_unused(b"many", MIN_CHARGE + counted).len(), 0);
        assert_eq!(
            open.close_unused(b"many", MIN_CHARGE + counted - 1).len(),
            1
        );
        assert!(!open.indexes.contains_key(b"old".as_slice()));

        let gone: Vec<_> = ids.into_iter().map(Bytes::from).collect();
        let (held, _) = held
            .run(None, move |index| index.apply(&gone, Vec::new()))
            .await
            .expect("all gone");
        assert_eq!(held.charge.load(Ordering::Relaxed), MIN_CHARGE);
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
            let charge = Arc::new(AtomicUsize::new(0));
            let mut slot = Arc::clone(&slot).lock_owned().await;
            slot.get_or_insert_with(one_document);
            Held { slot, charge }
        };

        let failed = hold().await.run(None, |index| {
            index.apply(&[Bytes::from("a")], Vec::new())?;
            Err::<(), _>(SearchError::Index("test".to_owned()))
        });
        let failed = failed.await.map(|_| ());
        assert_eq!(failed, Err(SearchError::Index("test".to_owned())));
        assert!(slot.lock().await.is_none(), "dropped after an error");

        let panicked = hold()
            .await
            .run(None, |_| -> Result<(), _> { panic!("test") });
        let panicked = panicked.await.map(|_| ());
        assert!(
            matches!(panicked, Err(SearchError::Index(_))),
            "{panicked:?}"
        );
        assert!(slot.lock().await.is_none(), "dropped after a panic");

        let (started, running) = mpsc::channel();
        let (release, released) = mpsc::channel::<()>();
        let permit = Arc::clone(&work).acquire_owned().await.expect("open");
        let mut call = Box::pin(hold().await.run(Some(permit), move |index| {
            index.apply(&[Bytes::from("a")], Vec::new())?;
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
        assert_eq!(index.len_at(b"b", 2), Some(4), "both halves of the work");
        assert_eq!(index.documents(), 1);
    });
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
        let config = DbConfig {
            failover: None,
            partitions: Some(partitions),
            ack_floor: true,
            dir: dir.path().to_path_buf(),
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
        };
        let store = Arc::new(config_testkit::MemStore::new());
        let handle = rt.handle().clone();
        let db = rt.block_on(async {
            let db = AsyncDb::new(Arc::new(
                Db::open(config, store, handle).await.expect("open"),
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

/// One scope, and one workspace of it.
#[derive(Clone)]
struct Tenant {
    db: ScopedDb,
    workspace: u64,
    search: Arc<Search>,
}

impl Tenant {
    async fn put(&self, id: &str, text: &str) -> u64 {
        let puts = vec![text_put(id.as_bytes(), text, None)];
        self.db
            .txn(self.workspace, puts, LONG)
            .await
            .expect("put")
            .ok
            .seq
            .0
    }

    async fn delete(&self, id: &str) {
        let deletes = vec![text_delete(id.as_bytes(), None)];
        let sent: Option<ScopedOk> = self
            .db
            .txn_with_deletes(self.workspace, Vec::new(), deletes, LONG)
            .await
            .expect("delete");
        assert!(sent.is_some(), "{id} was there");
    }

    async fn query(&self, words: &str, deadline: Duration) -> Result<Answer, SearchError> {
        self.search
            .query(&self.db, self.workspace, words, 100, deadline)
            .await
    }

    /// The answer to `words`, and its ids in order.
    async fn found(&self, words: &str) -> (String, Answer) {
        let answer = self.query(words, LONG).await.expect("an answer");
        let mut ids: Vec<_> = answer
            .hits
            .iter()
            .map(|hit| String::from_utf8(hit.id.to_vec()).expect("a text id"))
            .collect();
        ids.sort();
        assert_eq!(answer.hits.len(), answer.matched);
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
        for (words, limit, says) in [
            ("a".repeat(1_025), 1, "over 1024 bytes"),
            ("a".to_owned(), 0, "limit is not 1 to 100"),
            ("a".to_owned(), 101, "limit is not 1 to 100"),
            ("!? -".to_owned(), 1, "has no word"),
        ] {
            let refused = t.search.query(&t.db, 1, &words, limit, LONG).await;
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
        t.db.put(1, text_key(b"a"), bytes, None)
            .await
            .expect("bytes that are not UTF-8");
        t.db.txn_with_deletes(1, Vec::new(), vec![text_delete(b"b", None)], LONG)
            .await
            .expect("make room for the map");
        t.db.write(1, text_key(b"b"), Change::Map(Vec::new()), None)
            .await
            .expect("a map");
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
        t.db.write(1, text_key(b"a"), Change::Doc(Delta(vec![replace])), None)
            .await
            .expect("a document that is a string");
        let (ids, answer) = t.found("red").await;
        assert_eq!(
            (ids.as_str(), answer.fetched, answer.unreadable),
            ("", 1, 2)
        );
        t.db.write(1, text_key(b"b"), Change::Delete, None)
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
            let puts = (0..50).map(|n| text_put(format!("{batch}-{n:02}").as_bytes(), "x", None));
            t.db.txn(1, puts.collect(), LONG).await.expect("50 texts");
        }
        for documents in [100, 200] {
            let behind = tokio::time::timeout(LONG, t.query("x", Duration::ZERO)).await;
            let behind = behind.expect("it stops");
            assert_eq!(behind, Err(SearchError::Behind { documents }));
        }
        // Nothing is left to read after these, so the call is done, not late.
        let answer = t.query("x", Duration::ZERO).await.expect("the last 100");
        assert_eq!((answer.matched, answer.hits.len()), (300, 100));
        assert_eq!(did(&answer), (100, 0, 300, false));

        // While another call has the work, or the workspace, a passed deadline says so at once.
        let soon = Duration::from_secs(2) * config_testkit::poll::deadline_scale();
        let at_once = || tokio::time::timeout(soon, t.query("x", Duration::ZERO));
        t.put("new", "x").await;
        let permit = Arc::clone(&t.search.work).acquire_owned().await;
        let behind = at_once().await.expect("it does not wait for the work");
        assert_eq!(behind, Err(SearchError::Behind { documents: 300 }));
        let key = t.db.scope().prefix(1);
        let (slot, _) = lock(&t.search.open).open(&key);
        let held = slot.lock_owned().await;
        let behind = at_once().await.expect("nor for the workspace");
        assert_eq!(behind, Err(SearchError::Behind { documents: 0 }));
        drop((permit, held));
        assert_eq!(did(&t.found("new").await.1), (1, 0, 301, false));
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
        t.delete("a").await;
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

        let private = ["zebra", "four", "twelve", "thirteen", "fts1"];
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

/// Texts are changed while a search walks them. The steps are forced by the work permit, which
/// goes to whoever asked first: this row asks for the turn after the search's.
/// Integration (~1 s): one database of three nodes.
#[retcd_test]
fn a_write_during_the_walk_is_read_or_found_by_the_next_search() {
    let limits = Limits { page: 2, ..LIMITS };
    let world = World::open(1, limits);
    let t = world.tenant("app");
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
        let refused = world.search.query(&foreign.db, 1, "red", 1, LONG).await;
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
        let mut old = WorkspaceIndex::new(TOKEN).expect("an empty index");
        old.token.owner_epoch = OwnerEpoch(u64::MAX);
        old.apply(&[], vec![text("a", version, "blue")])
            .expect("the lost text");
        let key = t.db.scope().prefix(1);
        let (slot, _) = lock(&t.search.open).open(&key);
        old.caught_up = slot.lock().await.as_ref().expect("an index").caught_up;
        *slot.lock().await = Some(old);
        drop(slot);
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
    });
}
