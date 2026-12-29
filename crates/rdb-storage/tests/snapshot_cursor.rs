//! [`rdb_storage::RocksSnapshot::cursor`]: the same answers and the same recorded faults as the
//! view it reads, without new iterators for each scan. The count of what a list page costs is
//! pinned where the host uses it (`rdb-api`, `a_list_page_seeks_once_per_level_not_once_per_id`).
//!
//! Records are put straight into RocksDB, around the engine, so one test can place any value or
//! tombstone at any level of the chain.

use std::path::{Path, PathBuf};

use config_log::retcd_test;
use rdb_core::contracts::authority::Lineage;
use rdb_core::contracts::digest::Digest;
use rdb_core::contracts::ids::{
    AffinityId, ConfigVersion, Generation, OwnerEpoch, PartitionId, Seq, SnapshotHandle, TenantId,
};
use rdb_core::contracts::storage::{Namespace, SnapshotRead, StorageFault};
use rdb_sim::storage::history::canonical_history_from;
use rdb_storage::keys::{cf_for, encode_key, COLUMN_FAMILIES};
use rdb_storage::{RocksEngine, RocksSnapshot};
use rdb_value::envelope::{seal, Kind};
use rdb_value::keys::{chunk_key, element_key, list_objects, root_key, Listed, RootKey};
use rdb_value::value::{Int, Value};

const P: PartitionId = PartitionId(1);
const T: TenantId = TenantId(1);
/// Not affinity 1: the canonical records of the chain write there.
const A: AffinityId = AffinityId(2);
const LEVELS: u64 = 4;

/// One record to store: level, logical key, version, and the value, or `None` for a tombstone.
type Stored = (u64, Vec<u8>, u64, Option<Vec<u8>>);

/// A chain of [`LEVELS`] generations in a new database, holding `records`.
fn chain(dir: &Path, records: &[Stored]) -> RocksEngine {
    let db: PathBuf = dir.join("db");
    {
        let mut engine = RocksEngine::open(&db).expect("open");
        let lineage = Lineage {
            partition: P,
            generation: Generation(1),
            owner_epoch: OwnerEpoch(1),
        };
        let history =
            canonical_history_from(lineage, ConfigVersion(1), (Seq::ZERO, Digest::ROOT), 3)
                .expect("canonical history");
        for batch in &history.batches {
            engine.commit(batch.clone()).expect("commit");
        }
        for to in 2..=LEVELS {
            engine
                .inherit(P, Generation(to - 1), Generation(to), Seq(3))
                .expect("inherit");
        }
    }
    {
        let raw = rocksdb::DB::open_cf(&rocksdb::Options::default(), &db, COLUMN_FAMILIES)
            .expect("raw open");
        let cf = raw.cf_handle(cf_for(Namespace::User)).expect("cf");
        for (level, key, version, value) in records {
            // Frame: kind (0 value, 1 tombstone) | version u64 BE | bytes.
            let mut framed = vec![u8::from(value.is_none())];
            framed.extend_from_slice(&version.to_be_bytes());
            framed.extend_from_slice(value.as_deref().unwrap_or_default());
            let stored = encode_key(P, Generation(*level), Namespace::User, key);
            raw.put_cf(cf, stored, framed).expect("raw put");
        }
    }
    RocksEngine::open(&db).expect("reopen")
}

fn view(engine: &RocksEngine) -> RocksSnapshot {
    let view = engine
        .snapshot(P, Generation(LEVELS), SnapshotHandle(1))
        .expect("view");
    assert_eq!(view.depth() as u64, LEVELS);
    view
}

fn root(id: &[u8]) -> RootKey {
    root_key(T, A, id)
}

fn doc(level: u64, id: &[u8], version: u64) -> Stored {
    let value = seal(Kind::Document, b"x").expect("a small payload");
    (
        level,
        root(id).as_bytes().to_vec(),
        version,
        Some(value.to_vec()),
    )
}

fn gone(level: u64, id: &[u8], version: u64) -> Stored {
    (level, root(id).as_bytes().to_vec(), version, None)
}

/// Every shape of object at more than one level. A view reads the highest level first.
fn records() -> Vec<Stored> {
    let mut all = vec![
        doc(1, b"p/old", 1),
        doc(4, b"p/new", 2),
        // The newest level holding a key wins, whichever levels hold it.
        doc(1, b"p/twice", 3),
        doc(3, b"p/twice", 4),
        // Deleted, and deleted then written again.
        doc(1, b"p/dead", 5),
        gone(2, b"p/dead", 6),
        doc(1, b"p/back", 7),
        gone(2, b"p/back", 8),
        doc(4, b"p/back", 9),
        // Two deletes in a row.
        doc(2, b"p/dead2", 10),
        gone(4, b"p/dead2", 11),
        // An id that holds the byte the key format escapes.
        doc(3, b"p/z\x00z", 12),
        doc(2, b"p/z", 13),
        // Outside the prefix, on both sides.
        doc(2, b"a", 14),
        doc(3, b"q", 15),
    ];
    // Many records, spread over every level, some of them deleted.
    let map = root(b"p/map");
    all.push((
        2,
        map.as_bytes().to_vec(),
        16,
        Some(seal(Kind::Map, b"x").expect("a small payload").to_vec()),
    ));
    for n in 0..60_u64 {
        let key = element_key(&map, &Value::Integer(Int::from(n))).expect("an int key");
        let value = (n % 7 != 0).then(|| b"entry".to_vec());
        all.push((1 + n % LEVELS, key.to_vec(), 20 + n, value));
    }
    // Chunks with no root, and a root deleted above its chunks.
    for (id, level) in [(b"p/orphan".as_slice(), 1), (b"p/cut", 2)] {
        for index in 0..5 {
            let key = chunk_key(&root(id), &[3; 16], index);
            all.push((level, key.to_vec(), 90, Some(b"chunk".to_vec())));
        }
    }
    all.push(doc(2, b"p/cut", 90));
    all.push(gone(3, b"p/cut", 91));
    all
}

/// Every list through the cursor is the list through the view, over every prefix, start, limit
/// and `rootless`, and the full list is what the stored records say.
#[retcd_test]
fn a_cursor_lists_what_the_view_lists() {
    let dir = config_testkit::fs::temp_dir();
    let engine = chain(dir.path(), &records());
    let view = view(&engine);
    let whole = |listed: &[Listed]| -> Vec<(Vec<u8>, Option<u64>)> {
        listed
            .iter()
            .map(|one| (one.id.clone(), one.root.map(|(version, _)| version)))
            .collect()
    };
    let (all, full) =
        list_objects(&view.cursor(), T, A, b"p/", None, 1_000, true).expect("whole list");
    assert_eq!(
        whole(&all),
        [
            (b"p/back".to_vec(), Some(9)),
            (b"p/cut".to_vec(), None),
            (b"p/map".to_vec(), Some(16)),
            (b"p/new".to_vec(), Some(2)),
            (b"p/old".to_vec(), Some(1)),
            (b"p/orphan".to_vec(), None),
            (b"p/twice".to_vec(), Some(4)),
            (b"p/z".to_vec(), Some(13)),
            (b"p/z\x00z".to_vec(), Some(12)),
        ]
    );
    assert!(!full);

    let mut starts: Vec<Option<Vec<u8>>> = all.iter().map(|one| Some(one.id.clone())).collect();
    // From the start, from an id that is not there, from below and from past the prefix.
    starts.extend([
        None,
        Some(b"p/dead".to_vec()),
        Some(b"a".to_vec()),
        Some(b"q".to_vec()),
    ]);
    for prefix in [b"".as_slice(), b"p/", b"p/z", b"p/map", b"zz"] {
        for after in &starts {
            for limit in [1, 2, 3, 1_000] {
                for rootless in [false, true] {
                    let list = |from: &dyn SnapshotRead| {
                        list_objects(from, T, A, prefix, after.as_deref(), limit, rootless)
                            .expect("a list")
                    };
                    assert_eq!(
                        list(&view.cursor()),
                        list(&view),
                        "{prefix:?} after {after:?} limit {limit} rootless {rootless}"
                    );
                }
            }
        }
    }
    assert_eq!(view.fault(), None);
}

/// One cursor asked anything, in any order: scans that go back, stay, cross to another namespace
/// or take several records, and point reads of records it did not just return, answer as the
/// view does.
#[retcd_test]
fn a_cursor_reads_in_any_order_what_the_view_reads() {
    let dir = config_testkit::fs::temp_dir();
    let engine = chain(dir.path(), &records());
    let view = view(&engine);
    let mut keys: Vec<Vec<u8>> = records().into_iter().map(|(_, key, _, _)| key).collect();
    // Just past a record, before the first and past the last.
    keys.extend(keys.clone().into_iter().map(|key| [key, vec![0]].concat()));
    keys.extend([vec![], vec![0xFF; 40]]);

    let cursor = view.cursor();
    // A fixed linear congruential sequence, so a failure is the same on every run.
    let mut state = 7_usize;
    let mut draw = |below: usize| {
        state = (state * 1_103_515_245 + 12_345) % (1 << 31);
        (state >> 8) % below
    };
    let (mut hits, mut backwards) = (0, 0);
    let mut last: Vec<u8> = Vec::new();
    for step in 0..3_000 {
        let key = keys[draw(keys.len())].clone();
        let ns = match draw(12) {
            0 => Namespace::Dedup,
            1 => Namespace::History,
            _ => Namespace::User,
        };
        let limit = draw(4);
        let page = cursor.scan(ns, &key, limit);
        assert_eq!(page, view.scan(ns, &key, limit), "step {step}: {ns:?} scan");
        backwards += usize::from(key < last);
        if let Some((found, value)) = page.last() {
            hits += 1;
            last = found.to_vec();
            // The record it just returned, in its own namespace and in another.
            for ns in [ns, Namespace::User, Namespace::Dedup] {
                assert_eq!(
                    cursor.version(ns, found),
                    view.version(ns, found),
                    "step {step}: {ns:?} version of the last record"
                );
            }
            assert_eq!(cursor.get(ns, found).as_ref(), Some(value), "step {step}");
        }
        let other = &keys[draw(keys.len())];
        assert_eq!(
            (cursor.version(ns, other), cursor.get(ns, other)),
            (view.version(ns, other), view.get(ns, other)),
            "step {step}: {ns:?} point reads"
        );
    }
    assert!(hits > 500 && backwards > 500, "{hits} hits, {backwards}");
    assert_eq!(
        (cursor.handle(), cursor.at(), cursor.generation()),
        (view.handle(), view.at(), view.generation())
    );
    assert_eq!(view.fault(), None);
}

/// A read fault reached through a cursor is recorded in the view it reads, where the host looks
/// before it answers, and that scan is empty. Records before the damage read as before, and a
/// damaged record a newer level shadows is no fault: both as the view itself answers.
#[retcd_test]
fn a_cursor_records_a_read_fault_in_the_view() {
    let dir = config_testkit::fs::temp_dir();
    let mut stored = vec![doc(1, b"p/1", 1), doc(1, b"p/2", 2), doc(3, b"p/2", 3)];
    stored.push(doc(1, b"p/3", 4));
    let engine = chain(dir.path(), &stored);
    drop(engine);
    let db = dir.path().join("db");
    {
        let raw = rocksdb::DB::open_cf(&rocksdb::Options::default(), &db, COLUMN_FAMILIES)
            .expect("raw open");
        let cf = raw.cf_handle(cf_for(Namespace::User)).expect("cf");
        for id in [b"p/2", b"p/3"] {
            let key = encode_key(P, Generation(1), Namespace::User, root(id).as_bytes());
            // 3 bytes: shorter than the 9-byte frame header.
            raw.put_cf(cf, key, [0, 0, 0]).expect("raw put");
        }
    }
    let engine = RocksEngine::open(&db).expect("reopen");
    let view = view(&engine);
    let cursor = view.cursor();

    let first = cursor.scan(Namespace::User, root(b"p/1").as_bytes(), 2);
    assert_eq!(first.len(), 2);
    assert_eq!(&first[1].0[..], root(b"p/2").as_bytes());
    assert_eq!(view.fault(), None, "the damaged record is shadowed");

    // The page that meets the damage is empty, not cut short.
    let whole = view.clone();
    assert_eq!(whole.cursor().scan(Namespace::User, &[], 100), []);
    let past = [first[1].0.as_ref(), &[0]].concat();
    for attempt in 0..2 {
        assert_eq!(cursor.scan(Namespace::User, &past, 1), []);
        assert_eq!(view.fault(), Some(StorageFault::Corrupt), "scan {attempt}");
    }
    let method = "a_cursor_records_a_read_fault_in_the_view";
    let recorded = config_testkit::logs::lines_for_current_test(module_path!(), method)
        .iter()
        .filter(|row| row["@m"] == "snapshot_fault_recorded")
        .count();
    assert_eq!(recorded, 3, "each faulted scan is recorded, as the view's");
}
