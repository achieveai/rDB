//! ADR-rdb-0030: [`Db::txn_with_deletes`], against three real nodes on wall-clock time. What was
//! sent is read from the partition's sequence: it moves by one for each transaction the owner
//! applies, and by nothing for one refused before the send.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use super::reopen_tests::{config, fast, runtime};
use super::tests::unanswered;
use super::*;
use rdb_core::contracts::errors::RetryRule;
use rdb_value::collection::ElemOp;
use rdb_value::value::Int;

const G: AffinityId = DEFAULT_GROUP;
const WAIT: Duration = Duration::from_secs(5);

fn opened(rt: &tokio::runtime::Runtime, dir: &Path) -> Db {
    let store: Arc<dyn ConfigStore> = Arc::new(config_testkit::MemStore::new());
    let db = rt
        .block_on(Db::open_with(
            config(dir),
            store,
            rt.handle().clone(),
            fast(),
        ))
        .expect("the open");
    db.wait_ready(crate::host::test_patience(Duration::from_secs(10)))
        .expect("ready");
    db
}

const fn put<'a>(object: &'a [u8], value: &'a [u8], if_version: Option<u64>) -> TxnPut<'a> {
    TxnPut {
        group: G,
        object,
        value,
        if_version,
    }
}

const fn delete(object: &[u8], if_version: Option<u64>) -> TxnDelete<'_> {
    TxnDelete {
        group: G,
        object,
        if_version,
    }
}

/// The version and value stored at `object`.
fn stored(db: &Db, object: &[u8]) -> Option<(u64, Bytes)> {
    db.get(object).expect("get").value
}

/// The partition's position: every transaction the owner applied moved it by one.
fn at(db: &Db) -> u64 {
    db.read(b"no such object", Look::Doc).expect("read").at.0
}

/// Store a document whose bytes do not match their digest at `corrupt`, and one that a newer build
/// wrote at `newer`.
fn put_damaged(db: &Db, corrupt: &[u8], newer: &[u8]) {
    use rdb_value::envelope::{digest, seal, Kind, HEADER_LEN};
    let mut flipped = seal(Kind::Document, &[0xf6]).expect("a null fits").to_vec();
    let mut later = flipped.clone();
    flipped[HEADER_LEN] ^= 1;
    later[2] = 0x02;
    let head: [u8; 8] = later[..8].try_into().expect("a header is 40 bytes");
    let sum = digest(&head, &later[HEADER_LEN..]);
    later[8..HEADER_LEN].copy_from_slice(&sum);
    let raw = TxnRequest {
        api_version: rdb_core::contracts::version::API_VERSION,
        identity: RequestIdentity {
            tenant: TENANT,
            client: ClientId(2),
            request: RequestId(1),
        },
        affinity: G,
        expected_generation: None,
        remaining_millis: 5_000,
        conditions: Vec::new(),
        mutations: [(corrupt, flipped), (newer, later)]
            .map(|(object, value)| Mutation::Put {
                key: rdb_value::keys::root_key(TENANT, G, object).to_bytes(),
                value: Bytes::from(value),
                expected_version: None,
            })
            .to_vec(),
        acked_below: None,
        pinned: Vec::new(),
    };
    db.resend(raw).expect("the damaged documents");
    let kind = |object| db.get(object).expect_err("damaged").kind;
    assert_eq!(kind(corrupt), ErrorKind::CorruptHistory);
    assert_eq!(kind(newer), ErrorKind::IncompatibleVersion);
}

/// No earlier write is in flight or a pin: the next one's floor is its own id.
#[track_caller]
fn all_finished(db: &Db) {
    let next = db.write_identity().expect("an id").request;
    let carried = lock(&db.ack_floor).carried(next.0, Instant::now());
    lock(&db.ack_floor).finish(next.0, true, Instant::now());
    let carried = carried.expect("in flight");
    assert_eq!((carried.acked_below, carried.pinned), (next.0, vec![]));
}

/// `error` refused the whole transaction with nothing sent: no request to resend, and it says so.
#[track_caller]
fn unsent(error: &PutError, kind: ErrorKind, says: &str) {
    assert_eq!(error.error.kind, kind, "{error:?}");
    assert!(
        error.request.is_none() && error.error.no_mutation,
        "{error:?}"
    );
    assert!(error.error.detail.contains(says), "{error:?}");
}

/// A row and its text move as one: both written, both replaced, both removed, each time under
/// one version; and either one stale refuses the other too, whichever is the put. The transaction
/// may put one object and delete another.
/// Integration (~1 s): three nodes.
#[config_log::retcd_test]
fn a_row_and_its_text_are_written_and_removed_together_or_not_at_all() {
    let (rt, dir) = (runtime(), config_testkit::fs::temp_dir());
    let mut db = opened(&rt, dir.path());
    let both = |row, text| {
        db.txn_with_deletes(
            &[put(b"row", b"r", row), put(b"text", b"t", text)],
            &[],
            WAIT,
        )
    };
    let made = both(None, None).expect("create both").expect("sent");
    let v1 = made.seq.0;
    assert_eq!(stored(&db, b"row"), Some((v1, Bytes::from("r"))));
    assert_eq!(stored(&db, b"text"), Some((v1, Bytes::from("t"))));
    let v2 = both(Some(v1), Some(v1)).expect("edit both").expect("sent");
    let v2 = v2.seq.0;

    let stale = [
        both(Some(v2), Some(v1)),
        db.txn_with_deletes(
            &[],
            &[delete(b"row", Some(v2)), delete(b"text", Some(v1))],
            WAIT,
        ),
        db.txn_with_deletes(
            &[],
            &[delete(b"row", Some(v1)), delete(b"text", None)],
            WAIT,
        ),
        db.txn_with_deletes(
            &[put(b"row", b"no", Some(v1))],
            &[delete(b"text", Some(v2))],
            WAIT,
        ),
        db.txn_with_deletes(
            &[put(b"row", b"no", Some(v2))],
            &[delete(b"text", Some(v1))],
            WAIT,
        ),
    ];
    for (case, answer) in stale.into_iter().enumerate() {
        let error = answer.expect_err("stale").error;
        assert_eq!(error.kind, ErrorKind::ConditionFailed, "{case}: {error:?}");
        assert!(error.no_mutation, "{case}: {error:?}");
    }
    let whole = |object| stored(&db, object).map(|(version, _)| version);
    assert_eq!((whole(b"row"), whole(b"text")), (Some(v2), Some(v2)));

    db.txn_with_deletes(
        &[],
        &[delete(b"row", Some(v2)), delete(b"text", Some(v2))],
        WAIT,
    )
    .expect("remove both")
    .expect("sent");
    assert_eq!((whole(b"row"), whole(b"text")), (None, None));

    both(None, None).expect("again").expect("sent");
    let mixed = db
        .txn_with_deletes(
            &[put(b"row", b"kept", None)],
            &[delete(b"text", None)],
            WAIT,
        )
        .expect("one of each")
        .expect("sent");
    assert_eq!(
        stored(&db, b"row"),
        Some((mixed.seq.0, Bytes::from("kept")))
    );
    assert_eq!(stored(&db, b"text"), None);
    db.shutdown();
}

/// Everything refused before the send, each with nothing sent: the partition's position does not
/// move, and no refusal holds the ack floor. Deleting what is already gone: an error under a
/// version, `Ok(None)` without one, and no obstacle to the rest.
/// Integration (~1 s): three nodes.
#[config_log::retcd_test]
fn what_is_refused_sends_nothing_and_deleting_what_is_gone_is_safe() {
    let (rt, dir) = (runtime(), config_testkit::fs::temp_dir());
    let mut db = opened(&rt, dir.path());
    let entries = |n: u64| {
        let entry = |i| ElemOp::Put(Value::Integer(Int::from(i)), Value::Null);
        Change::Map((0..n).map(entry).collect())
    };
    let chunk = |index| Change::Chunk {
        upload: [7; 16],
        index,
        bytes: Bytes::from_static(b"chunk"),
    };
    db.write(b"map", entries(3), None).expect("a map");
    db.write(b"empty", entries(1), None).expect("a map of one");
    // One record under the object, and it is not a root.
    db.write(b"orphan", chunk(0), None).expect("a chunk alone");
    db.put(b"under", b"d", None).expect("a document");
    db.write(b"under", chunk(0), None)
        .expect("a chunk under it");
    let kept = db.put(b"kept", b"k", None).expect("a document").seq.0;
    let before = at(&db);
    let deletes = |deletes: &[TxnDelete<'_>]| db.txn_with_deletes(&[], deletes, WAIT);

    for object in [b"map".as_slice(), b"empty", b"orphan", b"under"] {
        // The good delete beside it is refused too, and the refusal names the bad one.
        let refused = deletes(&[delete(b"kept", None), delete(object, None)]);
        let error = refused.expect_err("not one record");
        unsent(
            &error,
            ErrorKind::InvalidArgument,
            "delete 1: the object is not one record",
        );
    }

    let error = deletes(&[]).expect_err("nothing named");
    unsent(&error, ErrorKind::InvalidArgument, "no puts and no deletes");
    for twice in [
        db.txn_with_deletes(&[put(b"kept", b"x", None)], &[delete(b"kept", None)], WAIT),
        deletes(&[delete(b"kept", None), delete(b"kept", Some(kept))]),
        db.txn_with_deletes(&[put(b"n", b"1", None), put(b"n", b"2", None)], &[], WAIT),
    ] {
        let error = twice.expect_err("named twice");
        unsent(
            &error,
            ErrorKind::InvalidArgument,
            "op 1: its object is named twice",
        );
    }
    let elsewhere = TxnDelete {
        group: AffinityId(G.0 + 1),
        ..delete(b"kept", None)
    };
    let error = deletes(&[delete(b"gone", None), elsewhere]).expect_err("two groups");
    unsent(&error, ErrorKind::CrossAffinity, "op 1: ");

    let ids: Vec<_> = (0..=MAX_OPS).map(|n| n.to_string()).collect();
    let mut many: Vec<_> = ids.iter().map(|id| delete(id.as_bytes(), None)).collect();
    // One put and MAX_OPS deletes: the two are counted together.
    let first = put(ids[0].as_bytes(), b"", None);
    let error = db
        .txn_with_deletes(&[first], &many[1..], WAIT)
        .expect_err("over the op limit");
    unsent(&error, ErrorKind::TooLarge, "puts and deletes, over the");
    many.pop();
    assert_eq!(deletes(&many).expect("at the op limit"), None);
    // MAX_WRITE is reached by the deletes' ids, on top of a put that fits alone.
    let value = vec![0; MAX_VALUE];
    let long: Vec<_> = (0..4_u8).map(|n| [n + 1; MAX_OBJECT_ID]).collect();
    let gone: Vec<_> = long.iter().map(|id| delete(id, None)).collect();
    let error = db
        .txn_with_deletes(&[put(b"big", &value, None)], &gone, WAIT)
        .expect_err("over the write limit");
    unsent(&error, ErrorKind::TooLarge, "by the upper-bound sum");
    let late = MAX_TXN_DEADLINE + Duration::from_millis(1);
    let error = db
        .txn_with_deletes(&[], &[delete(b"kept", None)], late)
        .expect_err("over the deadline limit");
    unsent(&error, ErrorKind::InvalidArgument, "deadline: ");

    let error = deletes(&[delete(b"gone", Some(3))]).expect_err("nothing to be at version 3");
    unsent(
        &error,
        ErrorKind::ConditionFailed,
        "expected version 3, and nothing is stored",
    );
    assert_eq!(
        deletes(&[delete(b"gone", None)]).expect("already gone"),
        None
    );
    assert_eq!(at(&db), before, "nothing was sent");
    assert_eq!(stored(&db, b"kept"), Some((kept, Bytes::from("k"))));
    all_finished(&db);

    // Beside something to delete, what is already gone does not matter.
    deletes(&[delete(b"gone", None), delete(b"kept", None)])
        .expect("half gone")
        .expect("sent");
    assert_eq!(stored(&db, b"kept"), None);
    assert_eq!(at(&db), before + 1);
    // Also with as many deletes as fit beside a put, each with its own condition.
    db.txn_with_deletes(&[first], &many[1..], WAIT)
        .expect("under the condition limit")
        .expect("sent");
    assert_eq!(
        stored(&db, ids[0].as_bytes()),
        Some((before + 2, Bytes::new()))
    );

    db.opened.removed.set(NodeId(1)).expect("the first removal");
    let error = deletes(&[delete(b"map", None)]).expect_err("removed");
    unsent(&error, ErrorKind::InvalidArgument, "node 1 was removed");
    db.shutdown();
}

/// "Already gone" holds until the transaction applies: an object created after the compile saw
/// nothing there refuses the whole transaction, so no caller is told a document was removed
/// while half of it is stored.
/// Integration (~1 s): three nodes.
#[config_log::retcd_test]
fn a_create_between_the_compile_and_the_send_refuses_the_transaction() {
    let (rt, dir) = (runtime(), config_testkit::fs::temp_dir());
    let mut db = opened(&rt, dir.path());
    let row = db.put(b"row", b"r", None).expect("a row alone").seq.0;
    let text = rdb_value::keys::root_key(TENANT, G, b"text").to_bytes();
    on_send(
        text,
        0,
        Box::new(|db| {
            db.put(b"text", b"late", None).expect("the racing create");
        }),
    );
    let refused = db
        .txn_with_deletes(
            &[],
            &[delete(b"row", Some(row)), delete(b"text", None)],
            WAIT,
        )
        .expect_err("the text is there again");
    assert_eq!(
        refused.error.kind,
        ErrorKind::ConditionFailed,
        "{refused:?}"
    );
    assert!(refused.error.no_mutation, "{refused:?}");
    assert_eq!(stored(&db, b"row"), Some((row, Bytes::from("r"))));
    let late = stored(&db, b"text").expect("the racing create").1;
    assert_eq!(late, Bytes::from("late"));
    db.shutdown();
}

/// The owner cannot say "nothing is there" while another write is unpublished. Then the call
/// waits and compiles again: it succeeds once that write publishes, and at its deadline it is
/// UNAVAILABLE, says it changed nothing, and pins nothing, so the caller may simply call again.
/// Integration (~1 s): three nodes, their links held.
#[config_log::retcd_test]
fn a_half_gone_document_waits_for_the_writes_in_flight() {
    let (rt, dir) = (runtime(), config_testkit::fs::temp_dir());
    let mut db = opened(&rt, dir.path());
    let row = db.put(b"row", b"r", None).expect("a row alone").seq.0;
    // The damaged ones are stored: a delete takes them, as on a quiet partition.
    put_damaged(&db, b"corrupt", b"newer");
    let gone = [delete(b"text", None)];
    let half_gone = [
        delete(b"row", Some(row)),
        gone[0],
        delete(b"corrupt", None),
        delete(b"newer", None),
    ];
    // The deadline bounds the wait, not the time one read may take.
    let read = std::mem::replace(&mut db.timeouts.read, Duration::from_millis(1));
    db.links().hold(NodeId(1), NodeId(2));
    db.links().hold(NodeId(1), NodeId(3));
    std::thread::scope(|scope| {
        let busy = scope.spawn(|| db.txn(&[put(b"other", b"o", None)], WAIT));
        let patience = Instant::now() + crate::host::test_patience(Duration::from_secs(5));
        let refused = loop {
            // Before the other write applies, the owner still answers for the published view.
            let short = Duration::from_millis(100);
            match db.txn_with_deletes(&[], &gone, short) {
                Err(refused) => break refused,
                answer => assert_eq!(answer.expect("nothing there"), None),
            }
            assert!(Instant::now() < patience, "the other write never applied");
        };
        unsent(
            &refused,
            ErrorKind::Unavailable,
            "nothing was sent, call again",
        );
        assert_ne!(refused.error.retry, RetryRule::Definitive, "{refused:?}");

        // Held long enough that the first compile is refused, and the read waits.
        let removal = scope.spawn(|| db.txn_with_deletes(&[], &half_gone, WAIT));
        std::thread::sleep(Duration::from_millis(100));
        assert!(!removal.is_finished(), "it waits");
        db.links().heal_all();
        busy.join().expect("the other write").expect("published");
        let removed = removal.join().expect("the removal").expect("published");
        assert!(removed.is_some(), "it sent the row's delete");
    });
    db.timeouts.read = read;
    for object in [b"row".as_slice(), b"corrupt", b"newer"] {
        assert_eq!(stored(&db, object), None);
    }
    all_finished(&db);

    // Behind a write whose outcome is not known, nor is any read's. This one still sent nothing.
    db.links().hold(NodeId(1), NodeId(2));
    db.links().hold(NodeId(1), NodeId(3));
    let unknown = db.txn(&[put(b"other", b"p", None)], Duration::from_millis(50));
    let unknown = unknown.expect_err("no second copy");
    assert_eq!(unknown.error.kind, ErrorKind::UnknownOutcome, "{unknown:?}");
    let refused = db.txn_with_deletes(&[], &gone, WAIT);
    unsent(
        &refused.expect_err("not confirmed"),
        ErrorKind::Unavailable,
        "already gone was not confirmed: the read was refused",
    );
    db.links().heal_all();
    db.shutdown();
}

/// Eight writers that never stop keep a write in flight at every moment the owner compiles. A
/// transaction that deletes what is already gone still finishes: it waits for the writes before
/// it, never for the partition to go quiet.
/// Integration (~1 s): three nodes.
#[config_log::retcd_test]
fn what_is_already_gone_is_confirmed_while_others_never_stop_writing() {
    let (rt, dir) = (runtime(), config_testkit::fs::temp_dir());
    let mut db = opened(&rt, dir.path());
    let entry = ElemOp::Put(Value::Integer(Int::from(1_u64)), Value::Null);
    db.write(b"map", Change::Map(vec![entry]), None)
        .expect("a map");
    let kept = db.put(b"kept", b"k", None).expect("a document").seq.0;
    let (stop, written) = (AtomicBool::new(false), AtomicU64::new(0));
    let results = std::thread::scope(|scope| {
        for writer in 0..8_u8 {
            let (db, stop, written) = (&db, &stop, &written);
            scope.spawn(move || {
                while !stop.load(Ordering::Relaxed) {
                    db.put(&[b'w', writer], b"busy", None).expect("a write");
                    written.fetch_add(1, Ordering::Relaxed);
                }
            });
        }
        while written.load(Ordering::Relaxed) < 100 {
            std::thread::yield_now();
        }
        let all_gone: Vec<_> = (0..10_u8)
            .map(|n| db.txn_with_deletes(&[], &[delete(&[b'n', n], None)], WAIT))
            .collect();
        // One read for each, so many of them finish too.
        let ids: Vec<_> = (0..100).map(|n| format!("m{n}")).collect();
        let many: Vec<_> = ids.iter().map(|id| delete(id.as_bytes(), None)).collect();
        let many = db.txn_with_deletes(&[], &many, WAIT);
        let before = written.load(Ordering::Relaxed);
        let half_gone = db.txn_with_deletes(
            &[put(b"row", b"r", None)],
            &[delete(b"n1", None), delete(b"n2", None)],
            WAIT,
        );
        // Each beside a put and one that is gone: the refusal still counts from the first.
        let refused = [
            delete(b"n1", Some(3)),
            delete(b"map", None),
            delete(b"kept", Some(kept + 1)),
            TxnDelete {
                group: AffinityId(G.0 + 1),
                ..delete(b"n1", None)
            },
        ]
        .map(|second| {
            let put = put(b"row", b"never", None);
            db.txn_with_deletes(&[put], &[delete(b"n2", None), second], WAIT)
        });
        while written.load(Ordering::Relaxed) == before {
            std::thread::yield_now();
        }
        stop.store(true, Ordering::Relaxed);
        (all_gone, many, half_gone, refused)
    });
    let (all_gone, many, half_gone, refused) = results;
    for answer in all_gone.into_iter().chain([many]) {
        assert_eq!(answer.expect("already gone"), None);
    }
    let sent = half_gone.expect("half gone").expect("sent").seq.0;
    let [gone, map, moved, elsewhere] = refused.map(|refused| refused.expect_err("refused"));
    unsent(
        &gone,
        ErrorKind::ConditionFailed,
        "delete 1: expected version 3, and nothing is stored",
    );
    unsent(
        &map,
        ErrorKind::InvalidArgument,
        "delete 1: the object is not one record",
    );
    unsent(&moved, ErrorKind::ConditionFailed, "op 2: expected version");
    unsent(&elsewhere, ErrorKind::CrossAffinity, "op 2: ");
    assert_eq!(stored(&db, b"kept"), Some((kept, Bytes::from("k"))));
    assert_eq!(stored(&db, b"row"), Some((sent, Bytes::from("r"))));
    all_finished(&db);
    db.shutdown();
}

/// This node is removed while the owner, busy in another process, still cannot say that nothing is
/// there. A read is then refused at once with the same kind as an object that is no document, so
/// the call would turn until the partition went quiet. It ends with the removal, and in any case
/// once no time is left.
/// Unit (~10 ms): no node thread; the owner's compiles are answered by hand.
#[config_log::retcd_test]
fn a_node_removed_during_the_call_ends_it() {
    let (db, mailbox, _rt) = unanswered(WAIT);
    let gone = delete(b"text", None);
    let deadline = Duration::from_millis(100);
    // The removal stops this process's nodes. This owner stands for one in another process.
    db.opened.removed_stopped.store(true, Ordering::Release);
    let removed = Arc::clone(&db.opened.removed);
    let started = Instant::now();
    let owner = std::thread::spawn(move || {
        while let Ok(Msg::Client(client)) = mailbox.recv() {
            assert!(matches!(client.call, ClientCall::Compile { .. }));
            let _ = removed.set(NodeId(2));
            // Quiet at last, so that a call past its deadline fails this row and does not hang it.
            let answer = if started.elapsed() > 3 * deadline {
                Answer::Unchanged
            } else {
                Answer::Error {
                    error: ApiError::new(ErrorKind::UnknownOutcome, "busy"),
                    request: None,
                }
            };
            client.reply.send(answer).expect("the call waits");
        }
    });
    let refused = db.txn_with_deletes(&[], &[gone], deadline);
    unsent(
        &refused.expect_err("removed"),
        ErrorKind::InvalidArgument,
        "node 2 was removed",
    );
    let late = db.is_stored(&gone, Duration::ZERO);
    unsent(
        &late.expect_err("no time is left"),
        ErrorKind::Unavailable,
        "no time is left",
    );
    drop(db);
    owner.join().expect("only compiles reached the owner");
}

/// A transaction that names the generation its versions were read in lands only there. In a later
/// one it is refused with nothing sent, though the version still fits, until the caller has read
/// again. With nothing to send there is nothing to refuse, and without a generation nothing is
/// asked.
/// Integration (~1 s): three nodes, and one restarts.
#[config_log::retcd_test]
fn a_transaction_lands_only_in_the_generation_it_was_read_in() {
    let (rt, dir) = (runtime(), config_testkit::fs::temp_dir());
    let db = Arc::new(opened(&rt, dir.path()));
    let scoped = AsyncDb::new(Arc::clone(&db));
    let scoped = scoped.scoped(rdb_value::keys::Scope::new(b"app", None).expect("a scope"));
    let id = |id: &'static str| Bytes::from_static(id.as_bytes());
    let put = |at: &'static str, if_version| ScopedWrite {
        id: id(at),
        value: id(at),
        if_version,
    };
    let gone = |at| ScopedDelete {
        id: id(at),
        if_version: None,
    };
    rt.block_on(async {
        let txn = async |read_in, puts, deletes| {
            scoped
                .txn_with_deletes(1, read_in, puts, deletes, WAIT)
                .await
        };
        let read = async || {
            let read = scoped.read(1, id("row"), Look::Doc).await.expect("a read");
            let Seen::Doc(row) = read.seen else {
                panic!("not stored")
            };
            (read.generation, Some(row.version))
        };
        let first = txn(None, vec![put("row", None), put("text", None)], vec![]).await;
        first.expect("a first write");
        let (old, version) = read().await;
        let same = txn(Some(old), vec![put("row", version)], vec![]).await;
        same.expect("the generation it was read in");
        let (_, version) = read().await;

        let restarted = Arc::clone(&db);
        let restarted = tokio::task::spawn_blocking(move || restarted.restart_node(NodeId(3)));
        restarted.await.expect("no panic").expect("restarted");
        let started = Instant::now();
        let new = loop {
            if let Ok(Some(sent)) = txn(None, vec![put("other", None)], vec![]).await {
                // One without node 3, and one with it again.
                if sent.ok.generation.0 >= old.0 + 2 {
                    break sent.ok.generation;
                }
            }
            assert!(started.elapsed() < 4 * WAIT, "no new generation");
            tokio::time::sleep(Duration::from_millis(20)).await;
        };
        let before = at(&db);
        for deletes in [vec![], vec![gone("text")], vec![gone("never")]] {
            let refused = txn(Some(old), vec![put("row", version)], deletes).await;
            let refused = refused.expect_err("another generation");
            assert_eq!(refused.error.kind, ErrorKind::GenerationChanged);
            let unsent = refused.sent.is_none() && refused.error.no_mutation;
            assert!(unsent, "{refused:?}");
        }
        let nothing = txn(Some(old), vec![], vec![gone("never")]).await;
        assert_eq!(nothing.expect("nothing to send"), None);
        assert_eq!(at(&db), before, "nothing was sent");
        assert_eq!(read().await, (new, version));
        let landed = txn(Some(new), vec![put("row", version)], vec![gone("text")]).await;
        assert!(matches!(landed, Ok(Some(_))), "{landed:?}");
    });
}
