//! ADR-rdb-0030: a page of [`Db::list_values_in`] is walked by its caller, on a view the owner lent
//! it ([`crate::host::LentView`]). What the node does meanwhile, against three real nodes on
//! wall-clock time. Debug builds: the damage is [`Db::damage_record_as`].

use super::reopen_tests::{config, fast, runtime};
use super::*;
use rdb_core::contracts::storage::Namespace;
use std::thread::JoinHandle;

const G: AffinityId = DEFAULT_GROUP;

fn opened(rt: &tokio::runtime::Runtime, dir: &Path) -> Arc<Db> {
    opened_with(rt, dir, fast())
}

fn opened_with(rt: &tokio::runtime::Runtime, dir: &Path, budgets: Budgets) -> Arc<Db> {
    let store: Arc<dyn ConfigStore> = Arc::new(config_testkit::MemStore::new());
    let open = Db::open_with(config(dir), store, rt.handle().clone(), budgets);
    let db = rt.block_on(open).expect("the open");
    db.wait_ready(patience()).expect("ready");
    Arc::new(db)
}

fn patience() -> Duration {
    crate::host::test_patience(Duration::from_secs(10))
}

/// Break the stored frame of `object` in the owner's copy, so that every walk over it is a storage
/// fault. The write after it gives the owner a view that has it.
fn break_frame(db: &Db, object: &[u8]) {
    let mut nodes = db.node_status().into_iter();
    let owner = nodes.find(|status| status.node == OWNER);
    let held = owner.and_then(|status| status.holds).expect("a lineage");
    let key = rdb_value::keys::root_key(TENANT, G, object);
    let frame = rdb_storage::RecordDamage::Frame;
    db.damage_record_as(
        OWNER,
        held.generation,
        Namespace::User,
        key.as_bytes(),
        frame,
    )
    .expect("the object is stored");
    db.put(b"z", b"a new view", None).expect("the write after");
}

type Page = Result<ValuePage, ApiError>;

/// A page of `db` that has its view and waits before the walk, and what lets it go on.
fn lent(db: &Arc<Db>) -> (mpsc::Receiver<Page>, mpsc::Sender<()>) {
    let (held, release) = db.hold_restart(RestartStage::Lent);
    let page = on_thread(db, |db| db.list_values_in(G, b"", None, 10));
    held.recv_timeout(patience()).expect("a view is lent");
    (page, release)
}

/// `call` on a thread of its own. The receiver lets a row that hangs fail instead.
fn on_thread<T: Send + 'static>(
    db: &Arc<Db>,
    call: impl FnOnce(&Db) -> T + Send + 'static,
) -> mpsc::Receiver<T> {
    let (done, answer) = mpsc::channel();
    let db = Arc::clone(db);
    let _: JoinHandle<()> = std::thread::spawn(move || drop(done.send(call(&db))));
    answer
}

/// Wait until the node that `restarted` stops says in the log that it waits for a view.
fn waits_for_a_view<T: std::fmt::Debug>(method: &str, restarted: &mpsc::Receiver<T>) {
    let started = Instant::now();
    let said = || config_testkit::logs::lines_for_current_test(module_path!(), method);
    while !said()
        .iter()
        .any(|line| line["@m"] == "node_waits_for_lent_views" && line["node"] == OWNER.0)
    {
        if let Ok(ended) = restarted.try_recv() {
            panic!("it does not wait: {ended:?}");
        }
        assert!(started.elapsed() < patience(), "it does not say so");
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// The node is removed while a page that will fail has its view. The removal holds the lock of the
/// nodes and waits for that view, and a refusal is explained under the same lock: both end only
/// when the view goes first.
/// Cut: the view dropped after `explained`, red: neither ends.
/// Integration (~1 s): three nodes.
#[config_log::retcd_test]
fn a_page_that_fails_while_its_node_is_removed_ends_and_so_does_the_removal() {
    let (rt, dir) = (runtime(), config_testkit::fs::temp_dir());
    let db = opened(&rt, dir.path());
    db.put(b"a", b"1", None).expect("a put");
    break_frame(&db, b"a");

    let (page, release) = lent(&db);
    db.opened.removed.set(OWNER).expect("the first removal");
    let removed = on_thread(&db, Db::removed);
    let started = Instant::now();
    while !db.opened.removed_stopped.load(Ordering::Acquire) || db.nodes.try_lock().is_ok() {
        assert!(started.elapsed() < patience(), "the removal has the lock");
        std::thread::sleep(Duration::from_millis(1));
    }
    drop(release);
    let refused = page.recv_timeout(patience()).expect("the page ends");
    refused.expect_err("the frame is broken");
    assert!(removed.recv_timeout(patience()).expect("the removal ends"));
}

/// The owner restarts while a page that will fail has its view. The restart waits for that view, and
/// a question to the owner waits for the restart: both end only when the view goes first.
/// Cut: the view dropped after the owner is asked again, red: neither ends.
/// Integration (~1 s): three nodes.
#[config_log::retcd_test]
fn a_page_that_fails_while_its_owner_restarts_ends_and_so_does_the_restart() {
    const METHOD: &str = "a_page_that_fails_while_its_owner_restarts_ends_and_so_does_the_restart";
    let (rt, dir) = (runtime(), config_testkit::fs::temp_dir());
    let db = opened(&rt, dir.path());
    db.put(b"a", b"1", None).expect("a put");
    break_frame(&db, b"a");

    let (page, release) = lent(&db);
    let restarted = on_thread(&db, |db| db.restart_node(OWNER));
    waits_for_a_view(METHOD, &restarted);
    drop(release);
    let page = page.recv_timeout(patience()).expect("the page ends");
    page.expect_err("the frame is broken");
    let boot = restarted.recv_timeout(patience());
    boot.expect("the restart ends").expect("a folder opens");
}

/// The owner restarts while a view is lent, and writes came after the view. The restart waits for
/// it, since a view keeps the folder's claim, says so in the log once that takes long, and then
/// succeeds. The page is as the view was.
/// Cut: the node's thread does not wait for what it lent, red: `CLAIM is held by another open`.
/// Integration (~1 s): three nodes.
#[config_log::retcd_test]
fn a_restart_waits_for_a_lent_view_and_the_page_is_as_the_view_was() {
    const METHOD: &str = "a_restart_waits_for_a_lent_view_and_the_page_is_as_the_view_was";
    let (rt, dir) = (runtime(), config_testkit::fs::temp_dir());
    let db = opened(&rt, dir.path());
    let a = db.put(b"a", b"1", None).expect("a put").seq.0;
    let b = db.put(b"b", b"2", None).expect("a put").seq.0;

    let (page, release) = lent(&db);
    db.put(b"a", b"later", None).expect("a put after it");
    db.put(b"c", b"later", None).expect("a put after it");
    let restarted = on_thread(&db, |db| db.restart_node(OWNER));
    waits_for_a_view(METHOD, &restarted);
    drop(release);
    let page = page.recv_timeout(patience()).expect("the page ends");
    let entry = |id, version, value| {
        let (id, value) = (Bytes::from_static(id), Bytes::from_static(value));
        (id, version, ListedValue::Bytes(value))
    };
    let page = page.expect("a page");
    assert_eq!(page.entries, [entry(b"a", a, b"1"), entry(b"b", b, b"2")]);
    assert_eq!((page.next, page.at.0), (None, b));
    let boot = restarted.recv_timeout(patience()).expect("it ends");
    boot.expect("the folder opens again");
}

/// A walk that meets a storage fault refuses, and the owner fails too, so that another copy can take
/// over. Also when a write gave the owner a newer view meanwhile, which knows nothing of the fault.
/// Cut: the owner does not look for itself, red for the write between: it goes on taking writes.
/// Integration (~2 s): three nodes, twice.
#[config_log::retcd_test]
fn a_fault_that_a_page_meets_fails_the_owner_too() {
    for write_between in [false, true] {
        let (rt, dir) = (runtime(), config_testkit::fs::temp_dir());
        let db = opened(&rt, dir.path());
        db.put(b"a", b"1", None).expect("a put");
        break_frame(&db, b"a");

        let (page, release) = lent(&db);
        if write_between {
            db.put(b"b", b"2", None).expect("the owner goes on so far");
        }
        drop(release);
        let page = page.recv_timeout(patience()).expect("the page ends");
        let refused = page.expect_err("the frame is broken");
        assert_eq!(refused.kind, ErrorKind::CorruptHistory, "{refused:?}");
        let after = db.put(b"c", b"3", None);
        assert!(after.is_err(), "write between: {write_between}: {after:?}");
    }
}

/// Where a page ends: with the value that takes it over 256 KiB, however large that one is, or with
/// its limit. Also when nothing follows; then the next page is empty. What does not open ends no
/// page. Cut: no end by size, red; the end before that value, red: a page of nothing.
/// Integration (~1 s): three nodes.
#[config_log::retcd_test]
fn a_page_of_values_ends_over_its_size_or_at_its_limit() {
    let (rt, dir) = (runtime(), config_testkit::fs::temp_dir());
    let db = opened(&rt, dir.path());
    for (object, bytes) in [
        ("a", 200_000),
        ("b", 100_000),
        ("c", 1_000_000),
        ("d", 1),
        ("e", 1),
        ("f", 300_000),
    ] {
        let value = vec![object.as_bytes()[0]; bytes];
        db.put(object.as_bytes(), &value, None).expect("a put");
    }
    let number = Change::Doc(Delta(vec![Op::Replace(Value::Null)]));
    db.write(b"e", number, None).expect("another document");
    let pages = |prefix: &[u8], limit| {
        let (mut after, mut pages) = (None, Vec::new());
        loop {
            let page = db.list_values_in(G, prefix, after.as_deref(), limit);
            let page = page.expect("a page");
            let of_it = page.entries.iter().map(|(id, _, value)| {
                let id = std::str::from_utf8(id).expect("a text id");
                match value {
                    ListedValue::Bytes(bytes) => format!("{id}{}", bytes.len()),
                    other => format!("{id} {other:?}"),
                }
            });
            pages.push(of_it.collect::<Vec<_>>().join(", "));
            after = page.next;
            if after.is_none() {
                return pages;
            }
        }
    };
    let all = ["a200000, b100000", "c1000000", "d1, e Other, f300000", ""];
    assert_eq!(pages(b"", 10), all);
    assert_eq!(pages(b"d", 10), ["d1"]);
    assert_eq!(pages(b"d", 1), ["d1", ""]);
    assert_eq!(pages(b"", 1).len(), 7);

    // The last byte of `d`, in the owner's copy: the page goes on.
    let owner = db.node_status().into_iter().find(|n| n.node == OWNER);
    let held = owner.and_then(|n| n.holds).expect("a lineage");
    let key = rdb_value::keys::root_key(TENANT, G, b"d");
    db.damage_record(OWNER, held.generation, Namespace::User, key.as_bytes())
        .expect("the object is stored");
    db.put(b"z", b"a new view", None).expect("the write after");
    assert_eq!(pages(b"", 10)[2], "d Damaged, e Other, f300000");
}

/// A node that is not the owner lends no view: not one that never was, nor one that another has
/// replaced. Cut: lend before the check whether the read may be answered, red.
/// Integration (~2 s): three nodes.
#[config_log::retcd_test]
fn a_node_that_is_not_the_owner_lends_no_view() {
    let (rt, dir) = (runtime(), config_testkit::fs::temp_dir());
    // A promote waits for the grant of the old owner to end.
    let short = Budgets {
        grant_millis: 1_500,
        renew_millis: 250,
        ..fast()
    };
    let db = opened_with(&rt, dir.path(), short);
    db.put(b"a", b"1", None).expect("a put");
    let asked = |node| {
        let call = ClientCall::Get {
            identity: db.identity(),
            group: G,
            object: Bytes::new(),
            look: Look::Values {
                after: None,
                limit: 1,
            },
        };
        let answer = db.send_call(node, PARTITION, call).expect("it runs here");
        answer.recv_timeout(patience()).expect("an answer")
    };
    assert!(matches!(asked(OWNER), Answer::View(_)));
    let other = asked(NodeId(2));
    assert!(!matches!(other, Answer::View(_)), "{other:?}");
    db.promote(NodeId(2), None).expect("the promote commits");
    let old = asked(OWNER);
    assert!(!matches!(old, Answer::View(_)), "{old:?}");
}
