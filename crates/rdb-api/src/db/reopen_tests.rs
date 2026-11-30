//! dev-w2's reopen rows (`db.rs`'s own `tests` module is dev-w1's):
//! - M10 S1-8 (tester k151, A-R177): a refused reopen tells the app or operator the next step, and
//!   the `Db` logs the refusal as `db_open_refused` with its kind.
//! - M10 R3a case B (A-R171): a reopen whose grant record is gone heals with `NoGrantHeld` and
//!   serves what was written.
//! - M10 S1-5 (#45, A-R182): a reopen whose recovery CAS answers "unknown" settles it by
//!   read-then-CAS, and a reopened `Db` takes a fresh grant in the same boot after a control store
//!   outage (A-R96).

#[cfg(debug_assertions)]
use super::tests::stored_root;
use super::tests::{digest_at, owner_status, owner_when, put_through_pauses};
use super::*;

pub(crate) fn config(dir: &Path) -> DbConfig {
    DbConfig {
        partitions: None,
        ack_floor: true,
        dir: dir.to_path_buf(),
        hold: Vec::new(),
        timeouts: Timeouts::default(),
        dedup_cap: None,
        dedup_retention: None,
        history_keep: None,
        history_budget_bytes: None,
        local: ALL_NODES.to_vec(),
        links: None,
        client: DEFAULT_CLIENT,
        boot: None,
        storage: crate::StorageOptions::default(),
        failover: None,
        addresses: None,
    }
}

pub(crate) fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("runtime")
}

/// The budgets of `tests::fast` (`host::test_budgets`, A-R392): a fresh open is ready quickly.
///
/// Window kind: claims what is reported (A-R244, the A-R237 rule). Every row here claims an
/// outcome (what an open refuses, keeps or reads back), never how long F1's discovery window
/// is, so the window is the spec's 2 s times `deadline_scale()`. Unscaled, one 3.2 s mail step
/// on node 2 under gate load closed it and a reopen went `Blocked` (k435). The product default
/// stays the spec's.
pub(crate) fn fast() -> Budgets {
    Budgets {
        discovery_window_millis: Budgets::SPEC_DEFAULTS.discovery_window_millis
            * u64::from(config_testkit::poll::deadline_scale()),
        ..crate::host::test_budgets()
    }
}

fn open(
    rt: &tokio::runtime::Runtime,
    dir: &Path,
    store: &Arc<dyn ConfigStore>,
) -> Result<Db, OpenError> {
    rt.block_on(Db::open_with(
        config(dir),
        Arc::clone(store),
        rt.handle().clone(),
        fast(),
    ))
}

/// A fresh open, ready, with one write, then shut down: the copies hold generation 1.
pub(super) fn written_and_closed(
    rt: &tokio::runtime::Runtime,
    dir: &Path,
    store: &Arc<dyn ConfigStore>,
) {
    let mut db = open(rt, dir, store).expect("the fresh open");
    db.wait_ready(crate::host::test_patience(Duration::from_secs(10)))
        .expect("the fresh open is ready");
    db.put(b"a", b"1", None).expect("a put");
    db.shutdown();
}

/// The `db_open_refused` events this test logged, as `(level, kind)`.
fn refusals(method: &str) -> Vec<(String, String)> {
    config_testkit::logs::lines_for_current_test(module_path!(), method)
        .into_iter()
        .filter(|line| line["@m"] == "db_open_refused")
        .map(|line| {
            (
                line["@l"].as_str().unwrap_or_default().to_owned(),
                line["kind"].as_str().unwrap_or_default().to_owned(),
            )
        })
        .collect()
}

/// A copy deleted after a write: the reopen is `CopyMissing`, its text says to restore the
/// copy, and the `Db` logs one `db_open_refused` naming the kind.
/// Integration (~1 s): one fresh open until ready, then one refused reopen.
#[config_log::retcd_test]
fn m10_a_reopen_missing_a_copy_says_to_restore_it_and_logs_the_refusal() {
    const METHOD: &str = "m10_a_reopen_missing_a_copy_says_to_restore_it_and_logs_the_refusal";
    let rt = runtime();
    let store: Arc<dyn ConfigStore> = Arc::new(config_testkit::MemStore::new());
    let dir = config_testkit::fs::temp_dir();
    written_and_closed(&rt, dir.path(), &store);
    std::fs::remove_dir_all(dir.path().join("nodes").join("2")).expect("remove copy 2");

    let refused = match open(&rt, dir.path(), &store) {
        Err(error @ OpenError::CopyMissing(_)) => error,
        other => panic!(
            "a missing copy is CopyMissing, not {:?}",
            other.map(|_| "Db")
        ),
    };
    let text = refused.to_string();
    assert!(
        text.ends_with(
            "cannot be opened. Restore that copy from a backup of this directory, then open it again"
        ),
        "the text names the next step: {text}"
    );
    assert!(
        !(text.contains('/') && text.contains('\\')),
        "one separator style (A-R230): {text}"
    );
    assert_eq!(
        refusals(METHOD),
        vec![("Warning".to_owned(), "CopyMissing".to_owned())],
        "one db_open_refused naming the kind"
    );
}

/// `partitions/1` names a generation no copy holds (this folder is an older copy): the reopen
/// is `Stale`, and its text says the acknowledged writes are intact, not to delete the folder,
/// and to open the folder or restore the backup that holds that generation (A-R184). The `Db`
/// logs one `db_open_refused` naming the kind. With the record put back, a reopen reads the
/// write made before: the refusal changed no data.
/// Integration (~2 s): one fresh open until ready, a store edit, one refused reopen, the edit
/// undone, one reopen until ready.
#[config_log::retcd_test]
fn m10_a_reopen_of_an_older_copy_says_to_open_the_current_one_and_logs_the_refusal() {
    const METHOD: &str =
        "m10_a_reopen_of_an_older_copy_says_to_open_the_current_one_and_logs_the_refusal";
    let rt = runtime();
    let store: Arc<dyn ConfigStore> = Arc::new(config_testkit::MemStore::new());
    let dir = config_testkit::fs::temp_dir();
    written_and_closed(&rt, dir.path(), &store);

    // Another folder moved the database on: partitions/1 now names a later generation.
    let key = Bytes::from(ControlKey::Partition(PARTITION).encode());
    let found = rt
        .block_on(store.get(config_core::GetRequest { key: key.clone() }))
        .expect("read partitions/1")
        .record
        .expect("partitions/1 exists");
    let mut record = PartitionRecord::decode(&found.value).expect("a record");
    let root = PartitionRoot::decode(&found.value).expect("a layout-3 root");
    record.generation = Generation(record.generation.0 + 5);
    rt.block_on(store.put(config_core::PutRequest {
        key,
        value: record.encode_with(&root),
        expected_mod_revision: Some(found.mod_revision),
        dedup: None,
    }))
    .expect("move partitions/1 on");

    let refused = match open(&rt, dir.path(), &store) {
        Err(error @ OpenError::Stale { .. }) => error,
        other => panic!("an older copy is Stale, not {:?}", other.map(|_| "Db")),
    };
    let text = refused.to_string();
    let generation = record.generation.0;
    assert!(
        text.ends_with(&format!(
            ". This open changed no data, and the acknowledged writes these copies hold are \
             intact: do not delete this directory. If another folder, or a newer backup of this \
             one, holds generation {generation}, open that folder or restore those copies here"
        )),
        "the text says the data is intact, not to delete, and the next step: {text}"
    );
    // The refusal changed no data: the write made before still reads back once partitions/1
    // names the copies' generation again.
    let key = Bytes::from(ControlKey::Partition(PARTITION).encode());
    let moved = rt
        .block_on(store.get(config_core::GetRequest { key: key.clone() }))
        .expect("read partitions/1 again")
        .record
        .expect("partitions/1 still exists");
    rt.block_on(store.put(config_core::PutRequest {
        key,
        value: found.value.clone(),
        expected_mod_revision: Some(moved.mod_revision),
        dedup: None,
    }))
    .expect("put partitions/1 back");
    let mut db = open(&rt, dir.path(), &store).expect("the reopen after the record is back");
    db.wait_ready(crate::host::test_patience(Duration::from_secs(30)))
        .expect("the reopen is ready");
    let got = db.get(b"a").expect("read a back");
    assert_eq!(
        got.value.map(|(_, v)| v),
        Some(Bytes::from_static(b"1")),
        "the acknowledged write is intact after the refusal"
    );
    db.shutdown();
    assert_eq!(
        refusals(METHOD),
        vec![("Warning".to_owned(), "Stale".to_owned())],
        "one db_open_refused naming the kind"
    );
}

/// #80 S5n row 32, through `Db`: a restart of every node keeps a recovery's note. The reopen's
/// heal reads it from the record, F1 writes it back, the owner says `Known` with it and the
/// two others say `Unknown`. Cut: the heal plans with `PriorRecord::fresh()`: the note is gone, red.
/// Integration (~8 s): one fresh open, one reopen.
#[config_log::retcd_test]
fn s5n_32_a_note_on_the_record_survives_a_reopen_of_every_node() {
    use rdb_core::authority::partition::{committed_without_of, RecordMember};
    use rdb_core::contracts::membership::CopyId;
    use rdb_core::contracts::recovery::{CommittedWithout, NoteState, WithoutEntry};
    let rt = runtime();
    let store: Arc<dyn ConfigStore> = Arc::new(config_testkit::MemStore::new());
    let dir = config_testkit::fs::temp_dir();
    written_and_closed(&rt, dir.path(), &store);

    let key = Bytes::from(ControlKey::Partition(PartitionId(1)).encode());
    let found = rt
        .block_on(store.get(config_core::GetRequest { key: key.clone() }))
        .expect("get")
        .record
        .expect("partitions/1");
    let head = PartitionRecord::decode(&found.value).expect("a record");
    let note = CommittedWithout::default().with(WithoutEntry {
        generation: head.generation,
        cutoff: Seq(1),
        copies: vec![(CopyId(2), NodeId(3))],
    });
    let root = PartitionRoot::decode(&found.value).expect("a root");
    let members = RecordMember::decode_all(&found.value).expect("members");
    rt.block_on(store.put(config_core::PutRequest {
        key: key.clone(),
        value: head.encode_with_members(&root, &members, Some(&note), None),
        expected_mod_revision: Some(found.mod_revision),
        dedup: None,
    }))
    .expect("the noted record");

    let mut db = open(&rt, dir.path(), &store).expect("the reopen");
    db.wait_ready(crate::host::test_patience(Duration::from_secs(30)))
        .expect("the reopen is ready");
    for status in db.node_status() {
        match (status.role, &status.committed_without) {
            (
                "primary",
                NoteState::Known {
                    generation,
                    note: held,
                    ..
                },
            ) => {
                assert!(*generation > head.generation, "{status:?}");
                assert_eq!(held, &note, "the owner reads what the record held");
            }
            ("primary", NoteState::Unknown) => panic!("the healed owner does not know: {status:?}"),
            (_, NoteState::Unknown) => {}
            (role, known) => panic!("a {role} claims a note: {known:?}"),
        }
    }
    let after = rt
        .block_on(store.get(config_core::GetRequest { key }))
        .expect("get")
        .record
        .expect("partitions/1");
    assert_eq!(after.value[0], 6, "issue #105: the ledger, then the note");
    assert_eq!(committed_without_of(&after.value), Some(note));
    db.shutdown();
}

/// M10 R3a case B (A-R171), end to end through `Db`: node 1's grant record is gone when the
/// folder is reopened (an operator cleared it, or an earlier heal deleted it and stopped). The
/// heal reads it absent and hands node 1 a `NoGrantHeld` takeover, with nothing to wait out;
/// F1 commits the new generation `Active`, the write made before reads back, and a new one lands.
/// Integration (~2 s): one fresh open until ready, a store delete, one reopen until ready.
#[config_log::retcd_test]
fn m10_a_reopen_with_no_grant_record_heals_no_grant_held_and_reads_back() {
    let rt = runtime();
    let store: Arc<dyn ConfigStore> = Arc::new(config_testkit::MemStore::new());
    let dir = config_testkit::fs::temp_dir();
    written_and_closed(&rt, dir.path(), &store);

    let deleted = rt
        .block_on(store.delete(config_core::DeleteRequest {
            key: Bytes::from(ControlKey::Grant(OWNER).encode()),
            expected_mod_revision: None,
            dedup: None,
        }))
        .expect("delete grants/1");
    assert_eq!(
        deleted.outcome,
        config_core::MutationOutcome::Applied,
        "the first open left a grant record"
    );

    let mut db = open(&rt, dir.path(), &store).expect("the reopen");
    db.wait_ready(crate::host::test_patience(Duration::from_secs(30)))
        .expect("the reopen is ready");
    match db.heal_state() {
        HealState::Handed(admin::Healed {
            cleared: admin::GrantCleared::Absent(absent),
            ..
        }) => assert!(
            absent.0 >= deleted.revision,
            "absent read at {absent:?}, before the delete at {}",
            deleted.revision
        ),
        other => panic!("case B hands a NoGrantHeld takeover, not {other:?}"),
    }
    let got = db.get(b"a").expect("read a back");
    assert_eq!(got.value.map(|(_, v)| v), Some(Bytes::from_static(b"1")));
    let served = got.generation;
    assert!(served > Generation(1), "{served:?}");
    db.put(b"b", b"2", None).expect("a put after the heal");
    let got = db.get(b"b").expect("read b");
    assert_eq!(got.value.map(|(_, v)| v), Some(Bytes::from_static(b"2")));
    // F1 committed the reopen's generation fully protected (`PartitionMode::Active`: every copy
    // answered), not below it and rebuilding.
    let owner = owner_status(&db, "node 1 after the heal");
    assert_eq!(
        (owner.recovery.as_deref(), owner.recovered),
        (Some("Committed"), Some(served)),
        "{owner:?}"
    );
    db.shutdown();
}

// ---- S1-5: the reopen's recovery CAS answered "unknown" (#45, A-R182) ----

/// What [`CasFault`] does to the puts on `partitions/1` while it is armed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fault {
    /// The next put applies, and its reply is lost: `DeadlineExceededUnknownOutcome`.
    LoseOne,
    /// The next put is never applied, and answers `DeadlineExceededUnknownOutcome`.
    DropOne,
    /// Every put applies and loses its reply, until disarmed: a store that keeps answering
    /// "unknown".
    LoseAll,
}

/// A `MemStore` whose puts on `partitions/1` can answer "unknown". Only F1's recovery CAS puts
/// that key on a reopen, so an armed fault reaches that CAS and nothing else. A first open's
/// bootstrap creates the key first (`expected_mod_revision` 0); a create is never faulted, so an
/// armed fault reaches the bootstrap's recovery CAS there too (#45). Hand-written, as
/// `test_store.rs` is, because `async-trait` is not a dependency of this crate.
struct CasFault {
    inner: config_testkit::MemStore,
    fault: Mutex<Option<Fault>>,
    /// Puts on `partitions/1` so far, while armed or not.
    puts: AtomicU64,
}

type Reply<'b, T> = std::pin::Pin<
    Box<dyn std::future::Future<Output = Result<T, config_core::ConfigError>> + Send + 'b>,
>;

impl CasFault {
    fn new() -> Self {
        Self {
            inner: config_testkit::MemStore::new(),
            fault: Mutex::new(None),
            puts: AtomicU64::new(0),
        }
    }

    fn arm(&self, fault: Option<Fault>) {
        *lock(&self.fault) = fault;
    }

    fn partition_puts(&self) -> u64 {
        self.puts.load(Ordering::Relaxed)
    }

    /// The fault for this put on `partitions/1`; a one-shot fault disarms itself.
    fn take(&self) -> Option<Fault> {
        let mut fault = lock(&self.fault);
        let now = *fault;
        if matches!(now, Some(Fault::LoseOne | Fault::DropOne)) {
            *fault = None;
        }
        now
    }
}

impl ConfigStore for CasFault {
    fn get<'a, 'b>(
        &'a self,
        request: config_core::GetRequest,
    ) -> Reply<'b, config_core::GetResponse>
    where
        'a: 'b,
        Self: 'b,
    {
        self.inner.get(request)
    }

    fn list<'a, 'b>(
        &'a self,
        request: config_core::ListRequest,
    ) -> Reply<'b, config_core::ListResponse>
    where
        'a: 'b,
        Self: 'b,
    {
        self.inner.list(request)
    }

    fn put<'a, 'b>(
        &'a self,
        request: config_core::PutRequest,
    ) -> Reply<'b, config_core::MutationResponse>
    where
        'a: 'b,
        Self: 'b,
    {
        Box::pin(async move {
            if request.key.as_ref() != ControlKey::Partition(PARTITION).encode().as_bytes() {
                return self.inner.put(request).await;
            }
            self.puts.fetch_add(1, Ordering::Relaxed);
            if request.expected_mod_revision == Some(0) {
                return self.inner.put(request).await;
            }
            let fault = self.take();
            if fault == Some(Fault::DropOne) {
                return Err(config_core::ConfigError::DeadlineExceededUnknownOutcome);
            }
            let response = self.inner.put(request).await?;
            if fault.is_some() {
                return Err(config_core::ConfigError::DeadlineExceededUnknownOutcome);
            }
            Ok(response)
        })
    }

    fn delete<'a, 'b>(
        &'a self,
        request: config_core::DeleteRequest,
    ) -> Reply<'b, config_core::MutationResponse>
    where
        'a: 'b,
        Self: 'b,
    {
        self.inner.delete(request)
    }

    fn capabilities(&self) -> config_core::Capabilities {
        self.inner.capabilities()
    }

    fn watch<'a, 'b>(
        &'a self,
        request: config_core::WatchRequest,
    ) -> Reply<'b, config_core::WatchStream>
    where
        'a: 'b,
        Self: 'b,
    {
        self.inner.watch(request)
    }
}

// ---- #172 (PR #218 review, round 3): a failed re-plan's cause reaches `wait_ready` ----

/// Where a [`ReplanReadFault`] is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReplanStage {
    /// Every call passes.
    Off,
    /// The next recovery CAS on `partitions/1` meets a conflict.
    Armed,
    /// The CAS met it; the next read of `partitions/1` (F1's, after the conflict) passes.
    Conflicted,
    /// Every read of `partitions/1` is refused from now on.
    Refusing,
}

/// A `MemStore` that, once armed, makes the reopen's recovery CAS on `partitions/1` meet a
/// conflict: it writes the record again unchanged first, so its revision moves past the fence's
/// and nobody else owns it (`Blocked(CasContention)`). It lets F1's one read after that conflict
/// through, then refuses every later read of `partitions/1` with `PermissionDenied`, an error
/// no retry gets past: the first of them is the heal's re-plan's.
struct ReplanReadFault {
    inner: config_testkit::MemStore,
    stage: Mutex<ReplanStage>,
    /// Reads of `partitions/1` refused so far.
    refused: AtomicU64,
}

impl ReplanReadFault {
    fn new() -> Self {
        Self {
            inner: config_testkit::MemStore::new(),
            stage: Mutex::new(ReplanStage::Off),
            refused: AtomicU64::new(0),
        }
    }

    fn stage(&self) -> ReplanStage {
        *lock(&self.stage)
    }
}

impl ConfigStore for ReplanReadFault {
    fn get<'a, 'b>(
        &'a self,
        request: config_core::GetRequest,
    ) -> Reply<'b, config_core::GetResponse>
    where
        'a: 'b,
        Self: 'b,
    {
        if request.key.as_ref() == ControlKey::Partition(PARTITION).encode().as_bytes() {
            let mut stage = lock(&self.stage);
            match *stage {
                ReplanStage::Conflicted => *stage = ReplanStage::Refusing,
                ReplanStage::Refusing => {
                    self.refused.fetch_add(1, Ordering::Relaxed);
                    return Box::pin(std::future::ready(Err(
                        config_core::ConfigError::PermissionDenied {
                            detail: "scripted: the read was refused".to_owned(),
                        },
                    )));
                }
                ReplanStage::Off | ReplanStage::Armed => {}
            }
        }
        self.inner.get(request)
    }

    fn list<'a, 'b>(
        &'a self,
        request: config_core::ListRequest,
    ) -> Reply<'b, config_core::ListResponse>
    where
        'a: 'b,
        Self: 'b,
    {
        self.inner.list(request)
    }

    fn put<'a, 'b>(
        &'a self,
        request: config_core::PutRequest,
    ) -> Reply<'b, config_core::MutationResponse>
    where
        'a: 'b,
        Self: 'b,
    {
        Box::pin(async move {
            let cas = request.key.as_ref() == ControlKey::Partition(PARTITION).encode().as_bytes()
                && request.expected_mod_revision != Some(0);
            if cas && self.stage() == ReplanStage::Armed {
                let found = self
                    .inner
                    .get(config_core::GetRequest {
                        key: request.key.clone(),
                    })
                    .await?
                    .record
                    .expect("the reopen's CAS is over a record");
                self.inner
                    .put(config_core::PutRequest {
                        key: request.key.clone(),
                        value: found.value,
                        expected_mod_revision: Some(found.mod_revision),
                        dedup: None,
                    })
                    .await?;
                *lock(&self.stage) = ReplanStage::Conflicted;
            }
            self.inner.put(request).await
        })
    }

    fn delete<'a, 'b>(
        &'a self,
        request: config_core::DeleteRequest,
    ) -> Reply<'b, config_core::MutationResponse>
    where
        'a: 'b,
        Self: 'b,
    {
        self.inner.delete(request)
    }

    fn capabilities(&self) -> config_core::Capabilities {
        self.inner.capabilities()
    }

    fn watch<'a, 'b>(
        &'a self,
        request: config_core::WatchRequest,
    ) -> Reply<'b, config_core::WatchStream>
    where
        'a: 'b,
        Self: 'b,
    {
        self.inner.watch(request)
    }
}

/// PR #218 review, round 3 (thread kmMs): the reopen's heal hands node 1 its plan; the
/// recovery CAS then meets a conflict on a record nobody else owns, so F1 blocks
/// `CasContention` and the heal's watch plans it again. That re-plan's first read is refused
/// with an error no retry gets past. Public `wait_ready` then answers `ReadyError::Heal` with
/// that read's own words, not the block it left. `wait_ready` is called once the watch has
/// logged `heal_replan_failed`, so its own owner reads cannot take F1's read.
/// Cut, 2026-11-22, reverted and checked with `cmp`: the watch's `HealState::Failed` update
/// removed. Red: `Err(Blocked { owner: NodeId(1), reason: "CasContention" })`.
/// Integration (~4 s): one fresh open until ready, one reopen.
#[config_log::retcd_test]
fn i172_a_wait_ready_reports_the_failed_replan_cause() {
    const METHOD: &str = "i172_a_wait_ready_reports_the_failed_replan_cause";
    let rt = runtime();
    let faulty = Arc::new(ReplanReadFault::new());
    let store: Arc<dyn ConfigStore> = faulty.clone();
    let dir = config_testkit::fs::temp_dir();
    written_and_closed(&rt, dir.path(), &store);
    *lock(&faulty.stage) = ReplanStage::Armed;

    let mut db = open(&rt, dir.path(), &store).expect("the reopen");
    let patience = crate::host::test_patience(Duration::from_secs(30));
    let deadline = std::time::Instant::now() + patience;
    let logged = |message: &str| {
        config_testkit::logs::lines_for_current_test(module_path!(), METHOD)
            .into_iter()
            .filter(|line| line["@m"] == message)
            .count()
    };
    while logged("heal_replan_failed") == 0 {
        assert!(
            std::time::Instant::now() < deadline,
            "the re-plan did not fail within {patience:?}: stage {:?}, heal {:?}, node 1 {:?}",
            faulty.stage(),
            db.heal_state(),
            db.node_status().into_iter().next().map(|n| n.recovery)
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    assert_eq!(logged("heal_replan_after_conflict"), 1, "one re-plan");
    assert_eq!(
        faulty.refused.load(Ordering::Relaxed),
        1,
        "the re-plan's first read alone was refused, and not retried"
    );
    assert_eq!(
        db.wait_ready(patience),
        Err(ReadyError::Heal(admin::HealError::Control(
            "get partitions/1: permission denied: scripted: the read was refused".to_owned()
        )))
    );
    db.shutdown();
}

/// a=1 reads back, and a new write lands and reads back.
fn reads_back_and_writes(db: &Db, case: &str) {
    let got = db
        .get(b"a")
        .unwrap_or_else(|e| panic!("{case}: read a back: {e}"));
    assert_eq!(
        got.value.map(|(_, v)| v),
        Some(Bytes::from_static(b"1")),
        "{case}"
    );
    db.put(b"b", b"2", None)
        .unwrap_or_else(|e| panic!("{case}: a put after the heal: {e}"));
    let got = db
        .get(b"b")
        .unwrap_or_else(|e| panic!("{case}: read b: {e}"));
    assert_eq!(
        got.value.map(|(_, v)| v),
        Some(Bytes::from_static(b"2")),
        "{case}"
    );
}

/// S1-5 (#45): the store answers "unknown" to the reopen's recovery CAS. Whether it applied
/// (`LoseOne`) or not (`DropOne`), F1 reads `partitions/1` and sends the same CAS again at the
/// revision it read: its own bytes there, or the record it fenced, unchanged. That CAS lands,
/// the reopen is ready, the write made before reads back and a new one lands.
/// Integration (~4 s): per case, one fresh open until ready, one reopen until ready.
#[config_log::retcd_test]
fn m10_a_reopen_whose_recovery_cas_answers_unknown_settles_by_read_then_cas() {
    let rt = runtime();
    for (case, fault) in [
        ("applied, reply lost", Fault::LoseOne),
        ("never applied", Fault::DropOne),
    ] {
        let faulty = Arc::new(CasFault::new());
        let store: Arc<dyn ConfigStore> = faulty.clone();
        let dir = config_testkit::fs::temp_dir();
        written_and_closed(&rt, dir.path(), &store);
        let before = faulty.partition_puts();
        faulty.arm(Some(fault));

        let mut db = open(&rt, dir.path(), &store).expect("the reopen");
        db.wait_ready(crate::host::test_patience(Duration::from_secs(30)))
            .unwrap_or_else(|e| panic!("{case}: the reopen is ready: {e}"));
        assert_eq!(*lock(&faulty.fault), None, "{case}: the fault was used");
        assert!(
            faulty.partition_puts() >= before + 2,
            "{case}: the unknown CAS, then the settling one: {} puts",
            faulty.partition_puts() - before
        );
        reads_back_and_writes(&db, case);
        db.shutdown();
    }
}

/// #45 (bug bash B4), the first open: the store answers "unknown" to the bootstrap's recovery
/// CAS, the one that commits generation 1 over the created generation-0 record. Before M10 that
/// left F1 `Blocked(ControlUnknown)` and the `Db` never writable. Bound to its instance from the
/// first open, F1 resolves it as a reopen does: read `partitions/1`, the same CAS again, ready, and
/// a put lands. Whether the CAS applied (`LoseOne`) or not (`DropOne`).
/// Integration (~2 s): per case, one fresh open until ready.
#[config_log::retcd_test]
fn m10_bb_45_a_first_open_whose_recovery_cas_answers_unknown_is_ready_and_writes() {
    let rt = runtime();
    for (case, fault) in [
        ("applied, reply lost", Fault::LoseOne),
        ("never applied", Fault::DropOne),
    ] {
        let faulty = Arc::new(CasFault::new());
        let store: Arc<dyn ConfigStore> = faulty.clone();
        let dir = config_testkit::fs::temp_dir();
        faulty.arm(Some(fault));

        let mut db = open(&rt, dir.path(), &store).expect("the first open");
        db.wait_ready(crate::host::test_patience(Duration::from_secs(30)))
            .unwrap_or_else(|e| panic!("{case}: the first open is ready: {e}"));
        assert_eq!(*lock(&faulty.fault), None, "{case}: the fault was used");
        assert!(
            faulty.partition_puts() >= 3,
            "{case}: the create, the unknown CAS, then the settling one: {} puts",
            faulty.partition_puts()
        );
        let owner = owner_status(&db, case);
        assert_eq!(
            owner.recovery.as_deref(),
            Some("Committed"),
            "{case}: {owner:?}"
        );
        db.put(b"a", b"1", None)
            .unwrap_or_else(|e| panic!("{case}: a put after the first open: {e}"));
        let got = db
            .get(b"a")
            .unwrap_or_else(|e| panic!("{case}: read a: {e}"));
        assert_eq!(
            got.value.map(|(_, v)| v),
            Some(Bytes::from_static(b"1")),
            "{case}"
        );
        db.shutdown();
    }
}

/// S1-5 (#45), the store keeps answering "unknown": F1 cannot settle, and says so. `wait_ready`
/// times out naming `ProposalUnresolved`, never a block. Once the store answers again, the next
/// read-then-CAS lands and a retried `wait_ready` succeeds, with nothing reopened.
/// Integration (~6 s at scale 1): one fresh open, a reopen held ~2 s, then one discovery window.
#[config_log::retcd_test]
fn m10_a_reopen_whose_store_keeps_answering_unknown_is_ready_once_it_answers() {
    let rt = runtime();
    let faulty = Arc::new(CasFault::new());
    let store: Arc<dyn ConfigStore> = faulty.clone();
    let dir = config_testkit::fs::temp_dir();
    written_and_closed(&rt, dir.path(), &store);
    faulty.arm(Some(Fault::LoseAll));

    let mut db = open(&rt, dir.path(), &store).expect("the reopen");
    // The heal first waits out the old grant; then F1 proposes, hears "unknown", and resolves.
    let patience = crate::host::test_patience(Duration::from_secs(30));
    let deadline = std::time::Instant::now() + patience;
    let phase = loop {
        let phase = db.node_status().into_iter().next().and_then(|n| n.recovery);
        let before_the_answer = [
            "Idle",
            "Fenced",
            "Collecting",
            "Synchronizing",
            "Barrier",
            "Proposing",
        ];
        let answered = phase
            .as_deref()
            .is_some_and(|p| !before_the_answer.contains(&p));
        if answered || std::time::Instant::now() >= deadline {
            break phase;
        }
        std::thread::sleep(Duration::from_millis(20));
    };
    assert_eq!(
        phase.as_deref(),
        Some("ProposalUnresolved"),
        "F1 is resolving, not blocked"
    );
    let puts = faulty.partition_puts();
    // F1 retries once per discovery window, so the wait outlasts one window by 1 s (A-R244:
    // `fast()` scales the window, and a fixed 3 s saw no retry at scale 3).
    let one_window = Duration::from_millis(fast().discovery_window_millis);
    match db.wait_ready(one_window + Duration::from_secs(1)) {
        Err(ReadyError::TimedOut { phase, .. }) => {
            assert_eq!(phase, "ProposalUnresolved", "F1 is still resolving");
        }
        other => panic!("not ready while the store answers unknown: {other:?}"),
    }
    assert!(
        faulty.partition_puts() > puts,
        "F1 kept trying while unresolved: {} puts before, {} after",
        puts,
        faulty.partition_puts()
    );
    faulty.arm(None);
    db.wait_ready(crate::host::test_patience(Duration::from_secs(30)))
        .expect("ready once the store answers");
    reads_back_and_writes(&db, "after the outage");
    db.shutdown();
}

/// S1-5 regression (arch-m10 R8 "Control quorum loss", A-R96): a reopened `Db` whose control
/// store goes down loses its grant at expiry and fences; once the store is back, node 1 takes a
/// fresh grant in the same boot, with no restart, and a write lands. The reopen is the M10 path
/// (bound F1, layout-3 record), which M9's host row never ran.
/// Integration (~4 s): a fresh open and a reopen on a 600 ms grant, then one store outage.
#[config_log::retcd_test]
fn m10_a_reopened_db_after_a_control_store_outage_takes_a_fresh_grant_in_the_same_boot() {
    let rt = runtime();
    let mem = Arc::new(config_testkit::MemStore::new());
    let store: Arc<dyn ConfigStore> = mem.clone();
    let dir = config_testkit::fs::temp_dir();
    let budgets = Budgets {
        grant_millis: 600,
        renew_millis: 100,
        ..fast()
    };
    let open_short = || {
        rt.block_on(Db::open_with(
            config(dir.path()),
            Arc::clone(&store),
            rt.handle().clone(),
            budgets,
        ))
    };
    let mut db = open_short().expect("the fresh open");
    db.wait_ready(crate::host::test_patience(Duration::from_secs(10)))
        .expect("the fresh open is ready");
    db.put(b"a", b"1", None).expect("a put");
    db.shutdown();

    let mut db = open_short().expect("the reopen");
    db.wait_ready(crate::host::test_patience(Duration::from_secs(30)))
        .expect("the reopen is ready");
    let before = owner_status(&db, "node 1 after the reopen");
    assert_eq!(before.admits, Some(true), "{before:?}");

    let patience = crate::host::test_patience(Duration::from_secs(30));
    let until = |what: &str, done: &dyn Fn(&crate::host::NodeStatus) -> bool| {
        owner_when(&db, what, patience, done)
    };

    mem.failing_with(config_core::ConfigError::Unavailable {
        reason: "the control store is down".to_owned(),
    });
    let fenced = until("node 1 fenced", &|s| s.authority.starts_with("fenced"));
    assert_eq!(fenced.admits, Some(false), "{fenced:?}");
    mem.stop_failing();
    let after = until("node 1 admits again", &|s| s.admits == Some(true));

    assert_eq!(after.boot, before.boot, "the same boot: no restart");
    assert!(after.authority.starts_with("held("), "{after:?}");
    assert_ne!(
        after.authority, before.authority,
        "a fresh grant: {after:?}"
    );
    reads_back_and_writes(&db, "after the outage");
    db.shutdown();
}

// ---- S1-8, the tester's walk on 066ab6e: every refusal names a next step, under one event ----

/// A second open of a directory another open holds: `InUse`, whose text says to close that open
/// or stop its process, then open again; the `Db` logs one `db_open_refused` naming the kind. The
/// first open is untouched and still serves.
/// Integration (~1 s): one fresh open until ready, then one refused open beside it.
#[config_log::retcd_test]
fn m10_s1_8_a_second_open_of_a_held_directory_says_to_close_the_first() {
    const METHOD: &str = "m10_s1_8_a_second_open_of_a_held_directory_says_to_close_the_first";
    let rt = runtime();
    let store: Arc<dyn ConfigStore> = Arc::new(config_testkit::MemStore::new());
    let dir = config_testkit::fs::temp_dir();
    let mut first = open(&rt, dir.path(), &store).expect("the first open");
    first
        .wait_ready(crate::host::test_patience(Duration::from_secs(10)))
        .expect("the first open is ready");
    first.put(b"a", b"1", None).expect("a put");

    let path = match open(&rt, dir.path(), &store) {
        Err(OpenError::InUse(path)) => path,
        other => panic!("a held directory is InUse, not {:?}", other.map(|_| "Db")),
    };
    assert!(
        path.starts_with(dir.path().join("nodes")),
        "{}",
        path.display()
    );
    assert_eq!(
        OpenError::InUse(path.clone()).to_string(),
        format!(
            "{} is in use by another open. Close that open, or stop the process that holds it, \
             then open this directory again",
            path.display()
        ),
        "the text names the next step"
    );
    assert_eq!(
        refusals(METHOD),
        vec![("Warning".to_owned(), "InUse".to_owned())],
        "one db_open_refused naming the kind"
    );
    reads_back_and_writes(&first, "the first open, after the refusal");
    first.shutdown();
}

/// Copies that hold data but name no instance, as an M9 `rdb_dev --keep` folder does: `Unbound`,
/// whose text says to open it with the M9 build or start a new database in an empty folder, and
/// that this build does not migrate it; the `Db` logs one `db_open_refused` naming the kind.
/// Integration (~1 s): one fresh open until ready, the instance marker removed from every copy
/// with a raw RocksDB write, then one refused reopen.
#[config_log::retcd_test]
fn m10_s1_8_an_m9_directory_says_to_use_the_m9_build_or_a_new_folder() {
    const METHOD: &str = "m10_s1_8_an_m9_directory_says_to_use_the_m9_build_or_a_new_folder";
    let rt = runtime();
    let store: Arc<dyn ConfigStore> = Arc::new(config_testkit::MemStore::new());
    let dir = config_testkit::fs::temp_dir();
    written_and_closed(&rt, dir.path(), &store);
    for n in 1..=3 {
        let path = dir.path().join("nodes").join(n.to_string());
        let raw = rocksdb::DB::open_cf(
            &rocksdb::Options::default(),
            &path,
            rdb_storage::keys::COLUMN_FAMILIES,
        )
        .expect("raw open");
        let metadata = raw
            .cf_handle(rdb_storage::keys::CF_METADATA)
            .expect("the metadata family");
        // `rdb_storage`'s instance marker key (crate-private there): absent means unbound.
        raw.delete_cf(metadata, b"instance")
            .expect("remove the marker");
    }

    let refused = match open(&rt, dir.path(), &store) {
        Err(error @ OpenError::Unbound(_)) => error,
        other => panic!("an M9 directory is Unbound, not {:?}", other.map(|_| "Db")),
    };
    assert_eq!(
        refused.to_string(),
        "nodes/1 holds data but names no rDB instance; this build does not open it. If no copy in \
         this folder names one, an M9 build wrote the folder: open it with that build, or start a \
         new database in an empty folder, because this build does not migrate M9 data. If the \
         other copies name one, nodes/1 lost its binding: restore nodes/1 from a backup of this \
         folder, or, for a node process, empty nodes/1 and start that node again, and it rejoins \
         from the other copies",
        "the text names the next step"
    );
    assert_eq!(
        refusals(METHOD),
        vec![("Warning".to_owned(), "Unbound".to_owned())],
        "one db_open_refused naming the kind"
    );
}

/// `DbConfig::check`, which `rdb_dev` runs before it starts the control store, refuses a dedup cap
/// above the status cap and logs it as `db_open_refused` with `kind=DedupCap`, at the level of
/// every other refused open: one query finds them all. The text is pinned.
/// Unit (~1 ms): nothing starts.
#[config_log::retcd_test]
fn m10_s1_8_a_dedup_cap_refused_by_check_logs_db_open_refused() {
    const METHOD: &str = "m10_s1_8_a_dedup_cap_refused_by_check_logs_db_open_refused";
    let dir = config_testkit::fs::temp_dir();
    let above = DbConfig {
        dedup_cap: Some(RETENTION_CAP_ENTRIES + 1),
        ..config(dir.path())
    };
    let refused = above.check().expect_err("above the status cap");
    assert_eq!(
        refused.to_string(),
        format!(
            "dedup_cap {} is above the most P1's status index holds ({}); nothing was started. \
             Set DbConfig::dedup_cap to at most {}, or leave it unset for the default",
            RETENTION_CAP_ENTRIES + 1,
            RETENTION_CAP_ENTRIES,
            RETENTION_CAP_ENTRIES
        )
    );
    assert_eq!(
        refusals(METHOD),
        vec![("Warning".to_owned(), "DedupCap".to_owned())],
        "one db_open_refused naming the kind"
    );
    let lines = config_testkit::logs::lines_for_current_test(module_path!(), METHOD);
    assert!(
        lines.iter().all(|line| line["@m"] != "dedup_cap_refused"),
        "the old event name is gone: {lines:?}"
    );
}

/// M10 S1-6 (A-R183, critic-d6b candidate 3): a "not before" hint rides on the error as
/// `retry_after` and in its text, the seconds rounded up so the words never promise sooner than
/// the hint. The kind, the retry rule and the mutation proof are untouched, and an error built
/// without a hint carries none. Unit (~1 ms).
#[test]
fn m10_s1_6_an_api_error_carries_a_not_before_hint_in_its_field_and_its_text() {
    let plain = ApiError::new(ErrorKind::Overloaded, "dedup index full");
    assert_eq!(
        plain.retry_after(),
        None,
        "no hint unless the host sets one"
    );
    let hinted = plain.clone().with_retry_after(Duration::from_millis(1_500));
    assert_eq!(hinted.retry_after(), Some(Duration::from_millis(1_500)));
    assert_eq!(hinted.detail, "dedup index full; not before ~2s");
    assert_eq!(
        (hinted.kind, hinted.retry, hinted.no_mutation),
        (plain.kind, plain.retry, plain.no_mutation),
        "the hint changes nothing else"
    );
    assert_eq!(
        ApiError::new(ErrorKind::Overloaded, "x")
            .with_retry_after(Duration::from_secs(3))
            .detail,
        "x; not before ~3s",
        "a whole second is not rounded up past itself"
    );
}

// ---- Guard rows for the tester's surviving cuts at 066ab6e (lead, k-cuts) ----

/// Copy a closed copy's directory, file by file.
fn copy_dir(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).expect("create the copy's directory");
    for entry in std::fs::read_dir(from).expect("list the copy") {
        let entry = entry.expect("an entry");
        let target = to.join(entry.file_name());
        if entry.file_type().expect("its type").is_dir() {
            copy_dir(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), &target).expect("copy a file");
        }
    }
}

/// Set (`Some`) or remove (`None`) copy `node`'s instance marker with a raw RocksDB write.
fn set_marker(dir: &Path, node: u32, marker: Option<[u8; INSTANCE_LEN]>) {
    let path = dir.join("nodes").join(node.to_string());
    let raw = rocksdb::DB::open_cf(
        &rocksdb::Options::default(),
        &path,
        rdb_storage::keys::COLUMN_FAMILIES,
    )
    .expect("raw open");
    let metadata = raw
        .cf_handle(rdb_storage::keys::CF_METADATA)
        .expect("the metadata family");
    // `rdb_storage`'s instance marker key (crate-private there).
    match marker {
        Some(id) => raw
            .put_cf(metadata, b"instance", id)
            .expect("set the marker"),
        None => raw
            .delete_cf(metadata, b"instance")
            .expect("remove the marker"),
    }
}

/// The instance copy `node` names, read without taking it.
fn marker(dir: &Path, node: u32) -> Option<[u8; INSTANCE_LEN]> {
    RocksEngine::open_read_only(dir.join("nodes").join(node.to_string()))
        .expect("read-only open")
        .instance()
}

/// The open counter's record of `instance`, if any.
fn counter(
    rt: &tokio::runtime::Runtime,
    store: &Arc<dyn ConfigStore>,
    instance: &[u8; INSTANCE_LEN],
) -> Option<config_core::Record> {
    rt.block_on(store.get(config_core::GetRequest {
        key: Bytes::from(admin::instance_key(instance)),
    }))
    .expect("read the counter")
    .record
}

/// Survivor 1 (unwind needs `created`): a reopen refused while it holds node 1's lock never
/// removes a `nodes/` it did not create. Copy 2 is missing; the refusal keeps copies 1 and 3,
/// and once copy 2 is restored from a backup, as the text says, the reopen reads the write back.
/// Integration (~2 s): one fresh open until ready, one refused reopen, one reopen until ready.
#[config_log::retcd_test]
fn m10_cut_a_refused_reopen_keeps_the_nodes_it_did_not_create() {
    let rt = runtime();
    let store: Arc<dyn ConfigStore> = Arc::new(config_testkit::MemStore::new());
    let dir = config_testkit::fs::temp_dir();
    written_and_closed(&rt, dir.path(), &store);
    let nodes = dir.path().join("nodes");
    let backup = dir.path().join("backup-2");
    copy_dir(&nodes.join("2"), &backup);
    std::fs::remove_dir_all(nodes.join("2")).expect("remove copy 2");

    match open(&rt, dir.path(), &store) {
        Err(OpenError::CopyMissing(_)) => {}
        other => panic!("CopyMissing, not {:?}", other.map(|_| "Db")),
    }
    for n in [1, 3] {
        assert!(
            nodes.join(n.to_string()).join("CURRENT").exists(),
            "copy {n} survives a refused reopen that did not create nodes/"
        );
    }

    copy_dir(&backup, &nodes.join("2"));
    let mut db = open(&rt, dir.path(), &store).expect("the reopen with copy 2 restored");
    db.wait_ready(crate::host::test_patience(Duration::from_secs(30)))
        .expect("ready");
    let got = db.get(b"a").expect("read a back");
    assert_eq!(got.value.map(|(_, v)| v), Some(Bytes::from_static(b"1")));
    db.shutdown();
}

/// Survivor 2 (`bound.len() > 1`): copies that name two instances are `Mismatch`, naming both,
/// and the refusal rebinds neither copy. Copy 3 is made to name another instance.
/// Integration (~1 s): one fresh open until ready, a raw marker write, one refused reopen.
#[config_log::retcd_test]
fn m10_cut_copies_naming_two_instances_are_refused_and_left_as_they_were() {
    let rt = runtime();
    let store: Arc<dyn ConfigStore> = Arc::new(config_testkit::MemStore::new());
    let dir = config_testkit::fs::temp_dir();
    written_and_closed(&rt, dir.path(), &store);
    let ours = marker(dir.path(), 1).expect("the fresh open bound the copies");
    let other = [0x22; INSTANCE_LEN];
    assert_ne!(ours, other);
    set_marker(dir.path(), 3, Some(other));

    let refused = match open(&rt, dir.path(), &store) {
        Err(error @ OpenError::Mismatch(_)) => error,
        other => panic!("Mismatch, not {:?}", other.map(|_| "Db")),
    };
    let both: BTreeSet<[u8; INSTANCE_LEN]> = [ours, other].into_iter().collect();
    let named: Vec<String> = both.iter().map(admin::instance_hex).collect();
    assert_eq!(
        refused.to_string(),
        format!(
            "this directory and the control store do not belong together: the copies name \
             different instances: {}; next: the copies come from different folders, so restore \
             this folder's copies from one backup, then open it again",
            named.join(", ")
        )
    );
    assert_eq!(
        [1, 2, 3].map(|n| marker(dir.path(), n)),
        [Some(ours), Some(ours), Some(other)],
        "the refusal bound nothing"
    );
}

/// Survivor 3 (counter absent): a reopen whose open counter is gone is `Mismatch` naming the
/// instance and the key, never counted again from N = 1, and the counter stays absent.
/// Integration (~1 s): one fresh open until ready, a store delete, one refused reopen.
#[config_log::retcd_test]
fn m10_cut_a_reopen_whose_open_counter_is_gone_is_a_mismatch_and_counts_nothing() {
    let rt = runtime();
    let store: Arc<dyn ConfigStore> = Arc::new(config_testkit::MemStore::new());
    let dir = config_testkit::fs::temp_dir();
    written_and_closed(&rt, dir.path(), &store);
    let instance = marker(dir.path(), 1).expect("bound");
    let key = admin::instance_key(&instance);
    assert!(
        counter(&rt, &store, &instance).is_some(),
        "the first open counted"
    );
    rt.block_on(store.delete(config_core::DeleteRequest {
        key: Bytes::from(key.clone()),
        expected_mod_revision: None,
        dedup: None,
    }))
    .expect("delete the counter");

    let refused = match open(&rt, dir.path(), &store) {
        Err(error @ OpenError::Mismatch(_)) => error,
        other => panic!("Mismatch, not {:?}", other.map(|_| "Db")),
    };
    assert_eq!(
        refused.to_string(),
        format!(
            "this directory and the control store do not belong together: the copies name \
             instance {}, but {key} is absent; next: point `Db::open` at the rEtcd this folder \
             was made with; for a new database, start a separate rEtcd",
            admin::instance_hex(&instance)
        )
    );
    assert!(
        counter(&rt, &store, &instance).is_none(),
        "the refused reopen wrote no counter"
    );
}

/// Survivor 4 (Unbound's `holds_data` guard): one copy with data that names no instance, beside
/// two that do (copy 3 put back from an M9 backup), is `Unbound` naming that copy, and the
/// refusal does not bind it. Without the guard the open binds it and goes on.
/// Integration (~1 s): one fresh open until ready, a raw marker delete, one refused reopen.
#[config_log::retcd_test]
fn m10_cut_one_unbound_copy_with_data_is_refused_and_stays_unbound() {
    let rt = runtime();
    let store: Arc<dyn ConfigStore> = Arc::new(config_testkit::MemStore::new());
    let dir = config_testkit::fs::temp_dir();
    written_and_closed(&rt, dir.path(), &store);
    let ours = marker(dir.path(), 1).expect("bound");
    set_marker(dir.path(), 3, None);

    let refused = match open(&rt, dir.path(), &store) {
        Err(error @ OpenError::Unbound(_)) => error,
        other => panic!("Unbound, not {:?}", other.map(|_| "Db")),
    };
    // #59 item 11: beside bound copies it is not an M9 folder, and the text ends with the
    // step that works today for a copy that lost its binding (no admin rebuild verb exists).
    assert!(
        refused.to_string().ends_with(
            "If the other copies name one, nodes/3 lost its binding: restore nodes/3 from a \
             backup of this folder, or, for a node process, empty nodes/3 and start that node \
             again, and it rejoins from the other copies"
        ),
        "{refused}"
    );
    assert_eq!(
        [1, 2, 3].map(|n| marker(dir.path(), n)),
        [Some(ours), Some(ours), None],
        "the refusal bound nothing"
    );
}

/// PR #74 question (whole-open lineage guard, A-R466b): a copy that holds data and names no
/// instance is never an unfinished wipe, even beside an aside folder for its node and two copies
/// that name one instance. The whole-database open refuses `WipeUnfinished` and binds nothing;
/// the copy keeps its data. Only an empty unbound copy may finish a wipe.
/// Cut: drop `!engine.lineages().is_empty()` from the resume predicate in `Db::check`, red (the
/// open resumes the "wipe" of a copy that holds data).
/// Integration (~1 s): one fresh open until ready, a raw marker delete, one refused reopen.
#[config_log::retcd_test]
fn pr74_q8_an_unbound_copy_with_data_beside_an_aside_is_not_a_wipe_to_finish() {
    let rt = runtime();
    let store: Arc<dyn ConfigStore> = Arc::new(config_testkit::MemStore::new());
    let dir = config_testkit::fs::temp_dir();
    written_and_closed(&rt, dir.path(), &store);
    let ours = marker(dir.path(), 1).expect("bound");
    set_marker(dir.path(), 3, None);
    let aside = dir.path().join("aside").join("node-3-boot-1-1000");
    std::fs::create_dir_all(&aside).expect("an aside folder for node 3");

    let refused = match open(&rt, dir.path(), &store) {
        Err(error @ OpenError::WipeUnfinished { .. }) => error,
        other => panic!("WipeUnfinished, not {:?}", other.map(|_| "Db")),
    };
    assert!(
        refused.to_string().contains("node-3-boot-1-1000"),
        "{refused}"
    );
    assert_eq!(
        [1, 2, 3].map(|n| marker(dir.path(), n)),
        [Some(ours), Some(ours), None],
        "the refusal bound nothing"
    );
    assert!(aside.exists(), "the aside folder stays where it is");
}

/// A `MemStore` on which a second open counts in the gap between the first open's read of the
/// counter and its CAS: the first `get` of `key` reads, then runs [`admin::count_open`] for the
/// same instance on the inner store, then answers with what it read.
struct CountRace {
    inner: config_testkit::MemStore,
    key: Bytes,
    instance: [u8; INSTANCE_LEN],
    /// What the racing open was counted as, once it has run.
    raced: tokio::sync::Mutex<Option<u64>>,
}

impl ConfigStore for CountRace {
    fn get<'a, 'b>(
        &'a self,
        request: config_core::GetRequest,
    ) -> Reply<'b, config_core::GetResponse>
    where
        'a: 'b,
        Self: 'b,
    {
        Box::pin(async move {
            let racing = request.key == self.key;
            let read = self.inner.get(request).await?;
            let mut raced = self.raced.lock().await;
            if racing && raced.is_none() {
                let n = admin::count_open(
                    &self.inner,
                    &self.instance,
                    false,
                    crate::host::test_patience(admin::COUNT_WITHIN),
                )
                .await
                .expect("the racing open counts");
                *raced = Some(n);
            }
            Ok(read)
        })
    }

    fn list<'a, 'b>(
        &'a self,
        request: config_core::ListRequest,
    ) -> Reply<'b, config_core::ListResponse>
    where
        'a: 'b,
        Self: 'b,
    {
        self.inner.list(request)
    }

    fn put<'a, 'b>(
        &'a self,
        request: config_core::PutRequest,
    ) -> Reply<'b, config_core::MutationResponse>
    where
        'a: 'b,
        Self: 'b,
    {
        self.inner.put(request)
    }

    fn delete<'a, 'b>(
        &'a self,
        request: config_core::DeleteRequest,
    ) -> Reply<'b, config_core::MutationResponse>
    where
        'a: 'b,
        Self: 'b,
    {
        self.inner.delete(request)
    }

    fn capabilities(&self) -> config_core::Capabilities {
        self.inner.capabilities()
    }

    fn watch<'a, 'b>(
        &'a self,
        request: config_core::WatchRequest,
    ) -> Reply<'b, config_core::WatchStream>
    where
        'a: 'b,
        Self: 'b,
    {
        self.inner.watch(request)
    }
}

/// Survivor 5 (the counter's CAS): open A reads N, open B counts N + 1 before A writes, and A's
/// write is conditioned on what it read, so A conflicts, reads again and is counted N + 2. Two
/// opens never get one number, so never one boot range or request floor. An unconditioned write
/// hands A the number B already has.
/// Unit (~1 ms): `count_open` against a store that races it. `COUNT_WITHIN` is a wait here, not
/// the claim, so it is scaled: on a starved host A's first read, which runs all of B, and its
/// conflicted CAS outlasted 10 s, and A gave up before reading again (A-R307).
#[test]
fn m10_cut_two_opens_counting_at_once_never_get_one_number() {
    let rt = runtime();
    let within = crate::host::test_patience(admin::COUNT_WITHIN);
    let instance = [0x33; INSTANCE_LEN];
    let store = CountRace {
        inner: config_testkit::MemStore::new(),
        key: Bytes::from(admin::instance_key(&instance)),
        instance,
        raced: tokio::sync::Mutex::new(None),
    };
    let first = rt
        .block_on(admin::count_open(&store.inner, &instance, true, within))
        .expect("the first open");
    assert_eq!(first, 1);
    let a = rt
        .block_on(admin::count_open(&store, &instance, false, within))
        .expect("open A");
    let b = rt
        .block_on(store.raced.lock())
        .expect("open B ran in A's gap");
    assert_eq!(
        (b, a),
        (2, 3),
        "B counted in A's gap, so A is counted after it"
    );
    let next = rt
        .block_on(admin::count_open(&store.inner, &instance, false, within))
        .expect("the next open");
    assert_eq!(next, 4);
}

/// Survivor 6 (`MAX_OPENS`): the 2^23-th open is counted, and the one after it is refused
/// `Exhausted` with the counter left as it was. 2^23 is the cap because the last counted open
/// numbers its own writes below 2^63, the first id `app_request_id` builds (A-R195). The
/// counter is seeded with layout 1's bytes (`[1]` then N as a little-endian u64), which this
/// build reads.
/// Unit (~1 ms): `count_open` against a `MemStore`.
#[test]
fn m10_cut_the_open_after_max_opens_is_refused_and_counts_nothing() {
    let rt = runtime();
    let store = config_testkit::MemStore::new();
    let instance = [0x44; INSTANCE_LEN];
    let key = admin::instance_key(&instance);
    let mut value = vec![1_u8];
    value.extend_from_slice(&(admin::MAX_OPENS - 1).to_le_bytes());
    rt.block_on(store.put(config_core::PutRequest {
        key: Bytes::from(key.clone()),
        value: Bytes::from(value),
        expected_mod_revision: None,
        dedup: None,
    }))
    .expect("seed the counter");
    assert_eq!(
        rt.block_on(admin::count_open(
            &store,
            &instance,
            false,
            admin::COUNT_WITHIN
        )),
        Ok(admin::MAX_OPENS),
        "the last open in range is counted"
    );
    let read = || {
        rt.block_on(store.get(config_core::GetRequest {
            key: Bytes::from(key.clone()),
        }))
        .expect("read the counter")
        .record
        .expect("the counter")
    };
    let at_cap = read();
    let refused = rt.block_on(admin::count_open(
        &store,
        &instance,
        false,
        admin::COUNT_WITHIN,
    ));
    assert_eq!(
        refused,
        Err(admin::CounterError::Exhausted { key: key.clone() })
    );
    assert_eq!(
        refused.expect_err("refused").to_string(),
        format!(
            "{key} has counted 8388608 opens, the most one directory may have; next: start a \
             new folder"
        )
    );
    let after = read();
    assert_eq!(
        (after.mod_revision, after.value),
        (at_cap.mod_revision, at_cap.value),
        "the refused open wrote nothing"
    );
    assert!(
        request_floor(admin::MAX_OPENS) + (1 << 40) <= 1 << 63,
        "the last counted open numbers its writes below every app id"
    );
    assert_eq!(app_request_id(0), Some(RequestId(1 << 63)));
}

/// Survivor 7 (`MAX_RESTARTS`): one open restarts a node at most `MAX_RESTARTS` times, so its
/// boots never reach the next open's range. The node's boot is set one restart short of the
/// cap; that restart runs, and the next is `INVALID_ARGUMENT` saying to reopen, with the node
/// left at its boot.
/// Integration (~2 s): one fresh open until ready, two restarts of node 2.
#[config_log::retcd_test]
fn m10_cut_a_node_restarted_max_restarts_times_is_not_restarted_again() {
    let rt = runtime();
    let store: Arc<dyn ConfigStore> = Arc::new(config_testkit::MemStore::new());
    let dir = config_testkit::fs::temp_dir();
    let mut db = open(&rt, dir.path(), &store).expect("the fresh open");
    db.wait_ready(crate::host::test_patience(Duration::from_secs(10)))
        .expect("ready");
    let node = NodeId(2);
    let base = db.opened.base_boot;
    let short = BootId(base.0 + MAX_RESTARTS - 1);
    lock(&db.nodes)
        .iter_mut()
        .find(|handle| handle.node == node)
        .expect("node 2")
        .boot = short;

    let last = db.restart_node(node).expect("the last restart in range");
    assert_eq!(last, BootId(base.0 + MAX_RESTARTS));
    let refused = db.restart_node(node).expect_err("one restart past the cap");
    assert_eq!(
        (refused.kind, refused.detail.as_str()),
        (
            ErrorKind::InvalidArgument,
            "node 2 not restarted: it has restarted 65534 times, the most one open allows; \
             reopen the directory"
        )
    );
    assert_eq!(
        db.boot_of(node),
        Some(last),
        "the refused restart left the node as it was"
    );
    db.shutdown();
}

/// R5 row 6, the heal's clear guard: `clear_until` counts node 1's grant as gone only when it
/// was deleted or read absent. A record naming the boot this open runs node 1 at is the live
/// process's grant (`Clearance::Current`), so the heal keeps asking until its time runs out,
/// never reads `partitions/1`, and sends node 1 nothing. Without the guard it fences over a
/// grant a live process holds. Unit (~300 ms): `MemStore`, the heal's own bound.
#[test]
fn m10_cut_a_heal_over_a_grant_naming_this_opens_boot_clears_nothing_and_sends_nothing() {
    use config_core::{GetRequest, PutRequest};
    use rdb_core::authority::grant::GrantRecord;
    use rdb_core::authority::partition::{PartitionRecord, PartitionRoot, INSTANCE_LEN};
    use rdb_core::contracts::control::ControlKey;
    use rdb_core::contracts::digest::Digest;
    use rdb_core::contracts::ids::{
        AuthorityGeneration, BootId, Generation, GrantId, OwnerEpoch, Revision, Seq,
    };

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("runtime");
    let store: Arc<dyn ConfigStore> = Arc::new(config_testkit::MemStore::new());
    let open = BootId((1 << 16) + 1);
    let record = PartitionRecord {
        partition: crate::admin::PARTITION,
        owner: crate::admin::OWNER,
        generation: Generation(3),
        owner_epoch: OwnerEpoch(3),
        config_version: crate::admin::CONFIG_VERSION,
        lifecycle: rdb_core::authority::partition::PartitionLifecycle::Serving,
    };
    let root = PartitionRoot {
        mode: rdb_core::authority::partition::RecordMode::Active,
        owner_boot: BootId(5),
        base_seq: Seq(7),
        base_digest: Digest::ROOT,
        predecessor_generation: Generation(2),
        predecessor_cutoff: Seq(7),
        instance: [7; INSTANCE_LEN],
        run: Revision(1),
    };
    let partitions = Bytes::from(ControlKey::Partition(crate::admin::PARTITION).encode());
    rt.block_on(store.put(PutRequest {
        key: partitions.clone(),
        value: record.encode_with(&root),
        expected_mod_revision: Some(0),
        dedup: None,
    }))
    .expect("put partitions/1");
    let live = GrantRecord {
        grant: GrantId(4),
        node: crate::admin::OWNER,
        boot: open,
        authority_generation: AuthorityGeneration(0),
        expiry_utc_ms: 0,
        frozen: false,
    };
    let grants = Bytes::from(ControlKey::Grant(crate::admin::OWNER).encode());
    let granted = rt
        .block_on(store.put(PutRequest {
            key: grants.clone(),
            value: live.encode(),
            expected_mod_revision: Some(0),
            dedup: None,
        }))
        .expect("put grants/1")
        .revision;

    let (owner, mailbox) = std::sync::mpsc::channel();
    let healed = rt.block_on(crate::admin::heal(crate::admin::HealCtx {
        instance: root.instance,
        os_boot: crate::os_boot::OsBoot::Unknown,
        links_since: Default::default(),
        live_readd: false,
        waiting: Default::default(),
        partition_count: 1,
        nodes: crate::db::ALL_NODES.into(),
        store: Arc::clone(&store),
        boot: open,
        budgets: rdb_core::contracts::event::Budgets::SPEC_DEFAULTS,
        clock: crate::clock::HostClock::start(),
        owner,
        within: Duration::from_millis(300),
        member_boot: Arc::new(move |_| Some(open)),
        failover: false,
        owner_node: crate::admin::OWNER,
        partitions: vec![PARTITION],
        bootstrap: Vec::new(),
    }));
    let sent: Vec<_> = mailbox.try_iter().collect();

    match &healed {
        Err(crate::admin::HealError::NotCleared { node: 1, last, .. }) => {
            assert_eq!(
                last,
                "it names the boot this open runs node 1 at, so another open of this folder's \
                 data may be running now, for example a live copy of this folder: shut it down, \
                 then open again",
                "{healed:?}"
            );
        }
        other => panic!("expected NotCleared for node 1: {other:?}"),
    }
    assert!(sent.is_empty(), "{} messages sent to node 1", sent.len());
    let kept = rt
        .block_on(store.get(GetRequest { key: grants }))
        .expect("get grants/1")
        .record
        .expect("the live grant is still there");
    assert_eq!(kept.mod_revision, granted, "the live grant was not touched");
}

/// A-R191b (tester w3a03 `heal/walk.out` c1): a reopen whose heal meets the last run's grant
/// still in force, because a live copy of the folder renews it, fails in plain words. The text
/// gives the wait in seconds, the time of day the grant may stay in use until and how far off
/// that is, and the next step: shut the other open down, then open again. Before, it was Rust
/// Debug: `Refused { refusal: NotProvenExpired, until_utc_ms: .. }`. Cut: `clear_until` keeps
/// `format!("{clearance:?}")`. Unit (~300 ms): `MemStore`, the heal's own bound.
#[test]
fn m10_r191b_a_heal_over_a_grant_still_in_use_says_when_and_what_to_do_in_words() {
    use config_core::PutRequest;
    use rdb_core::authority::grant::GrantRecord;
    use rdb_core::authority::partition::{PartitionRecord, PartitionRoot, INSTANCE_LEN};
    use rdb_core::contracts::control::ControlKey;
    use rdb_core::contracts::digest::Digest;
    use rdb_core::contracts::ids::{
        AuthorityGeneration, BootId, Generation, GrantId, OwnerEpoch, Revision, Seq,
    };

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("runtime");
    let store: Arc<dyn ConfigStore> = Arc::new(config_testkit::MemStore::new());
    let record = PartitionRecord {
        partition: crate::admin::PARTITION,
        owner: crate::admin::OWNER,
        generation: Generation(3),
        owner_epoch: OwnerEpoch(3),
        config_version: crate::admin::CONFIG_VERSION,
        lifecycle: rdb_core::authority::partition::PartitionLifecycle::Serving,
    };
    let root = PartitionRoot {
        mode: rdb_core::authority::partition::RecordMode::Active,
        owner_boot: BootId(1),
        base_seq: Seq(7),
        base_digest: Digest::ROOT,
        predecessor_generation: Generation(2),
        predecessor_cutoff: Seq(7),
        instance: [7; INSTANCE_LEN],
        run: Revision(1),
    };
    rt.block_on(store.put(PutRequest {
        key: Bytes::from(ControlKey::Partition(crate::admin::PARTITION).encode()),
        value: record.encode_with(&root),
        expected_mod_revision: Some(0),
        dedup: None,
    }))
    .expect("put partitions/1");
    // The last run's grant, renewed a moment ago by the live copy: in force for 90 s more.
    let clock = crate::clock::HostClock::start();
    let expiry_utc_ms = i64::try_from(clock.now().0).expect("a UTC time") + 90_000;
    let held = GrantRecord {
        grant: GrantId(4),
        node: crate::admin::OWNER,
        boot: BootId(1),
        authority_generation: AuthorityGeneration(0),
        expiry_utc_ms,
        frozen: false,
    };
    rt.block_on(store.put(PutRequest {
        key: Bytes::from(ControlKey::Grant(crate::admin::OWNER).encode()),
        value: held.encode(),
        expected_mod_revision: Some(0),
        dedup: None,
    }))
    .expect("put grants/1");

    let budgets = rdb_core::contracts::event::Budgets::SPEC_DEFAULTS;
    let (owner, _mailbox) = std::sync::mpsc::channel();
    let healed = rt.block_on(crate::admin::heal(crate::admin::HealCtx {
        instance: root.instance,
        os_boot: crate::os_boot::OsBoot::Unknown,
        links_since: Default::default(),
        live_readd: false,
        waiting: Default::default(),
        partition_count: 1,
        nodes: crate::db::ALL_NODES.into(),
        store: Arc::clone(&store),
        boot: BootId((1 << 16) + 1),
        budgets,
        clock,
        owner,
        within: Duration::from_millis(300),
        member_boot: Arc::new(|_| Some(BootId((1 << 16) + 1))),
        failover: false,
        owner_node: crate::admin::OWNER,
        partitions: vec![PARTITION],
        bootstrap: Vec::new(),
    }));
    let error = healed.expect_err("a grant still in use is not cleared");
    assert!(
        matches!(error, crate::admin::HealError::NotCleared { node: 1, .. }),
        "{error:?}"
    );

    // The guard's until-time: the expiry plus clock error and dispatch margin, as a time of day.
    let until = expiry_utc_ms
        + i64::try_from(budgets.clock_error_millis + budgets.dispatch_margin_millis)
            .expect("a margin");
    let of_day = until.div_euclid(1000).rem_euclid(86_400);
    let at = format!(
        "{:02}:{:02}:{:02}",
        of_day / 3600,
        of_day / 60 % 60,
        of_day % 60
    );
    let text = error.to_string();
    let head = format!(
        "the last run's grant for node 1 (grants/1) was still held after 0.3 seconds of trying: \
         it may still be in use until {at} UTC (about "
    );
    let tail = " seconds from now), and later if its holder keeps renewing it; another open may \
                hold this folder's data, for example a live copy of this folder: shut it down, \
                then open again";
    let seconds = text
        .strip_prefix(&head)
        .and_then(|rest| rest.strip_suffix(tail))
        .unwrap_or_else(|| panic!("the text differs:\n{text}\nexpected:\n{head}<seconds>{tail}"));
    let seconds: f64 = seconds
        .parse()
        .unwrap_or_else(|_| panic!("{seconds:?} is not a number of seconds: {text}"));
    let margin_s = f64::from(
        u32::try_from(budgets.clock_error_millis + budgets.dispatch_margin_millis)
            .expect("a margin"),
    ) / 1000.0;
    assert!(
        (85.0 + margin_s..=90.0 + margin_s).contains(&seconds),
        "about {seconds} s from now, not about {} s: {text}",
        90.0 + margin_s
    );
}

/// A-R188 (tester r8 `nr`): once node 1 has restarted, the owner stays out until the folder is
/// opened again.
/// `wait_ready` answers at once with `Stopped`, whose text names the restart and says to shut
/// the `Db` down and open the folder again, rather than waiting out its bound; a put and a get
/// refused after it carry the same next step. Taking that step works: the reopen reads the write
/// made before the restart.
/// Integration (~3 s): one fresh open until ready, a put, a restart of node 1, a refused put and
/// get, one reopen until ready.
#[config_log::retcd_test]
fn m10_r188_after_node_1_restarts_wait_ready_put_and_get_say_to_open_the_folder_again() {
    let rt = runtime();
    let store: Arc<dyn ConfigStore> = Arc::new(config_testkit::MemStore::new());
    let dir = config_testkit::fs::temp_dir();
    let mut db = open(&rt, dir.path(), &store).expect("the fresh open");
    db.wait_ready(crate::host::test_patience(Duration::from_secs(10)))
        .expect("ready");
    db.put(b"a", b"1", None).expect("a put");
    assert_eq!(db.restart_node(OWNER).expect("node 1 restarts"), BootId(2));

    let note =
        "the owner, node 1, restarted (now boot 2); the owner stays out until the folder is \
         opened again";
    let step = "nothing is served again in this open: to read or write again, shut this Db down \
                and open the folder again";
    let asked = std::time::Instant::now();
    let stopped = db
        .wait_ready(Duration::from_secs(30))
        .expect_err("node 1 does not admit writes again in this open");
    assert!(
        asked.elapsed() < Duration::from_secs(5),
        "answered at once, not at the bound: {:?}",
        asked.elapsed()
    );
    assert_eq!(
        stopped,
        ReadyError::Stopped {
            note: note.to_owned()
        }
    );
    assert_eq!(stopped.to_string(), format!("{note}; {step}"));

    let put = db
        .put(b"b", b"2", None)
        .expect_err("the put is refused")
        .error;
    let get = db.get(b"a").expect_err("the get is refused");
    for (call, error) in [("put", put), ("get", get)] {
        assert!(
            error.kind == ErrorKind::Unavailable
                && error.detail.ends_with(&format!("; {note}; {step}")),
            "{call}: {error:?}"
        );
    }
    db.shutdown();

    let mut db = open(&rt, dir.path(), &store).expect("the folder opened again");
    db.wait_ready(crate::host::test_patience(Duration::from_secs(10)))
        .expect("the reopen is ready");
    assert_eq!(
        db.get(b"a")
            .expect("the write made before the restart")
            .value
            .map(|(_, value)| value),
        Some(Bytes::from_static(b"1"))
    );
    db.shutdown();
}

/// A-R189: a `GENERATION_CHANGED` refusal names the action. A request sent under generation 1
/// and refused after a reopen moved the partition on says which request, under which
/// generation, to look it up with `Db::status`, and not to resend it as a new request.
/// Integration (~3 s): one fresh open until ready, a put, one reopen until ready, one resend.
#[config_log::retcd_test]
fn m10_r189_a_generation_changed_refusal_says_to_look_the_request_up_with_status() {
    let rt = runtime();
    let store: Arc<dyn ConfigStore> = Arc::new(config_testkit::MemStore::new());
    let dir = config_testkit::fs::temp_dir();
    let mut db = open(&rt, dir.path(), &store).expect("the fresh open");
    db.wait_ready(crate::host::test_patience(Duration::from_secs(10)))
        .expect("ready");
    let sent = *db.put(b"a", b"1", None).expect("a put").sent;
    db.shutdown();

    let mut db = open(&rt, dir.path(), &store).expect("the reopen");
    db.wait_ready(crate::host::test_patience(Duration::from_secs(10)))
        .expect("the reopen is ready");
    let refused = db
        .resend(sent.clone())
        .expect_err("a request sent under generation 1 is refused under generation 2");
    assert_eq!(
        (refused.error.kind, refused.error.detail.as_str()),
        (
            ErrorKind::GenerationChanged,
            "generation changed: expected Generation(1), current Generation(2); request 1 was \
             sent under generation 1 and this send wrote nothing; if it was sent before, look \
             it up with Db::status to see whether an earlier send applied it, and do not resend \
             it as a new request"
        )
    );
    assert_eq!(
        refused.request.as_deref(),
        Some(&sent),
        "handed back unchanged"
    );
    db.shutdown();
}

/// `partitions/1`'s generation now, `None` with no record.
fn stored_generation(rt: &tokio::runtime::Runtime, store: &Arc<dyn ConfigStore>) -> Option<u64> {
    rt.block_on(store.get(config_core::GetRequest {
        key: Bytes::from(ControlKey::Partition(PARTITION).encode()),
    }))
    .expect("get partitions/1")
    .record
    .and_then(|found| PartitionRecord::decode(&found.value))
    .map(|record| record.generation.0)
}

/// review-r184 M1 (k220): a layout-1 open counter (`[1]` then N, written before A-R184) leaves
/// the activated generation unknown, and unknown never rolls forward. A reopen cut short right
/// after its commit leaves `partitions/1` at a generation no copy holds; with the counter put
/// back to layout-1 bytes, the next open is `Stale` naming the unknown mark, rolls nothing
/// forward, and counts nothing. Cut: both unknown arms (`roll_forward_copies`'s by-name guard and
/// `Count::may_have_admitted`'s) answer "never activated", and the open rolls forward.
/// Integration (~5 s): a fresh open, a reopen cut short at its commit, a refused open.
#[config_log::retcd_test]
fn m10_m1_a_layout_1_open_counter_never_rolls_forward() {
    const METHOD: &str = "m10_m1_a_layout_1_open_counter_never_rolls_forward";
    let rt = runtime();
    let store: Arc<dyn ConfigStore> = Arc::new(config_testkit::MemStore::new());
    let dir = config_testkit::fs::temp_dir();
    written_and_closed(&rt, dir.path(), &store);

    crate::host::set_after_commit(dir.path(), Some(crate::host::AfterCommit::Fault));
    let mut db = open(&rt, dir.path(), &store).expect("the reopen cut short");
    let patience = crate::host::test_patience(Duration::from_secs(30));
    let deadline = std::time::Instant::now() + patience;
    while stored_generation(&rt, &store) != Some(2) {
        assert!(
            std::time::Instant::now() < deadline,
            "partitions/1 never named generation 2: {:?}",
            stored_generation(&rt, &store)
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    db.shutdown();
    drop(db);
    crate::host::set_after_commit(dir.path(), None);

    let instance = marker(dir.path(), 1).expect("the copies are bound");
    let key = admin::instance_key(&instance);
    let (count, revision) = rt
        .block_on(admin::read_count(&*store, &instance))
        .expect("the counter");
    let mut layout_1 = vec![1_u8];
    layout_1.extend_from_slice(&count.n.to_le_bytes());
    rt.block_on(store.put(config_core::PutRequest {
        key: Bytes::from(key.clone()),
        value: Bytes::from(layout_1),
        expected_mod_revision: Some(revision),
        dedup: None,
    }))
    .expect("the counter as layout 1");
    let (seeded, seeded_at) = rt
        .block_on(admin::read_count(&*store, &instance))
        .expect("layout 1 reads");
    assert_eq!(
        (seeded.n, seeded.activated),
        (count.n, admin::ACTIVATED_UNKNOWN)
    );

    let refused = match open(&rt, dir.path(), &store) {
        Err(error @ OpenError::Stale { generation: 2, .. }) => error,
        other => panic!("a layout-1 counter is Stale, not {:?}", other.map(|_| "Db")),
    };
    assert!(
        refused
            .to_string()
            .contains("the open counter predates activation marks, so it may have admitted writes"),
        "{refused}"
    );
    let rolled: Vec<_> = config_testkit::logs::lines_for_current_test(module_path!(), METHOD)
        .into_iter()
        .filter(|line| line["@m"] == "db_open_rolled_forward")
        .collect();
    assert!(rolled.is_empty(), "{rolled:?}");
    assert_eq!(
        rt.block_on(admin::read_count(&*store, &instance))
            .expect("the counter"),
        (seeded, seeded_at),
        "the refused open counted nothing"
    );
}

/// review-r184 A3 (k220): open counter bytes this build does not write are `Unreadable`, never
/// a count. Layout 2 is exactly 17 bytes and layout 1 exactly 9; any other length, or any other
/// version byte, is refused by both the read a reopen decides on and the count an open makes,
/// and neither writes. An older build reads layout 2 by the same rule: its decoder knows only
/// version byte 1. Cuts: layout 2 accepts 16 or more bytes after its version byte; layout 1
/// accepts any version byte.
/// Unit (~1 ms): `MemStore`.
#[test]
fn m10_a3_open_counter_bytes_this_build_does_not_write_are_unreadable() {
    let rt = runtime();
    let n = 5_u64.to_le_bytes();
    let activated = 3_u64.to_le_bytes();
    let bytes = |version: u8, parts: &[&[u8]]| {
        let mut out = vec![version];
        for part in parts {
            out.extend_from_slice(part);
        }
        out
    };
    let cases = [
        ("layout 2, one byte short", bytes(2, &[&n, &activated[..7]])),
        ("layout 2, one byte long", bytes(2, &[&n, &activated, &[0]])),
        ("layout 2, N only", bytes(2, &[&n])),
        ("layout 1, one byte short", bytes(1, &[&n[..7]])),
        (
            "layout 1, with an activated generation",
            bytes(1, &[&n, &activated]),
        ),
        ("version 3, layout 2's length", bytes(3, &[&n, &activated])),
        ("version 3, layout 1's length", bytes(3, &[&n])),
        ("version 0", bytes(0, &[&n])),
        ("empty", Vec::new()),
    ];
    for (case, value) in cases {
        let store = config_testkit::MemStore::new();
        let instance = [0x55; INSTANCE_LEN];
        let key = admin::instance_key(&instance);
        let written = rt
            .block_on(store.put(config_core::PutRequest {
                key: Bytes::from(key.clone()),
                value: Bytes::from(value.clone()),
                expected_mod_revision: None,
                dedup: None,
            }))
            .expect("seed")
            .revision;
        let unreadable = admin::CounterError::Unreadable {
            key: key.clone(),
            revision: written,
        };
        assert_eq!(
            rt.block_on(admin::read_count(&store, &instance)),
            Err(unreadable.clone()),
            "{case}: read_count"
        );
        assert_eq!(
            rt.block_on(admin::count_open(
                &store,
                &instance,
                false,
                admin::COUNT_WITHIN
            )),
            Err(unreadable),
            "{case}: count_open"
        );
        let after = rt
            .block_on(store.get(config_core::GetRequest {
                key: Bytes::from(key),
            }))
            .expect("get")
            .record
            .expect("still there");
        assert_eq!(
            (after.mod_revision, after.value.to_vec()),
            (written, value),
            "{case}: nothing was written"
        );
    }
}

/// A fresh open, ready: the `Db` an `_as` row sends on.
fn ready_db(rt: &tokio::runtime::Runtime, dir: &Path, store: &Arc<dyn ConfigStore>) -> Db {
    let db = open(rt, dir, store).expect("the fresh open");
    db.wait_ready(crate::host::test_patience(Duration::from_secs(10)))
        .expect("ready");
    db
}

/// The id an app chose and kept before sending, built as an app builds it (A-R195).
const CHOSEN: RequestId = match app_request_id(0x00AB_CDEF) {
    Some(id) => id,
    None => panic!("below 2^63"),
};

/// A-R194: `txn_as` sends under the id the app chose, so the app can keep that id before it
/// sends and ask `status(id, gen)` afterwards, after a crash included. The answer names the
/// chosen id, status reports it applied at the same position, and both puts read back. Cut:
/// `txn_as` sends under `self.identity()`, and status of the chosen id is not `Resolved`.
/// Integration (~2 s): one fresh open until ready, one transaction.
#[config_log::retcd_test]
fn m10_r194_a_txn_sent_under_a_chosen_id_is_found_by_status_under_that_id() {
    let rt = runtime();
    let store: Arc<dyn ConfigStore> = Arc::new(config_testkit::MemStore::new());
    let dir = config_testkit::fs::temp_dir();
    let mut db = ready_db(&rt, dir.path(), &store);

    let puts = [
        TxnPut {
            group: GROUP,
            object: b"a",
            value: b"1",
            if_version: None,
        },
        TxnPut {
            group: GROUP,
            object: b"b",
            value: b"2",
            if_version: None,
        },
    ];
    let ok = db
        .txn_as(CHOSEN, &puts, Duration::from_secs(5))
        .expect("the txn");
    assert_eq!(ok.request, CHOSEN, "the answer names the chosen id");
    match db
        .status(CHOSEN, Some(ok.generation))
        .expect("status of the chosen id")
    {
        TxnStatus::Resolved(result) => assert_eq!(
            (result.generation, result.seq),
            (ok.generation, ok.seq),
            "{result:?}"
        ),
        other => panic!("status of the chosen id: {other:?}"),
    }
    for (object, value) in [(b"a", b"1"), (b"b", b"2")] {
        assert_eq!(
            db.get(object).expect("get").value.map(|(_, value)| value),
            Some(Bytes::copy_from_slice(value))
        );
    }
    db.shutdown();
}

/// A-R194: `write_as` sends under the id the app chose, as `txn_as` does. Cut: `write_as` sends
/// under `self.identity()`, and status of the chosen id is not `Resolved`.
/// Integration (~2 s): one fresh open until ready, one write.
#[config_log::retcd_test]
fn m10_r194_a_write_sent_under_a_chosen_id_is_found_by_status_under_that_id() {
    let rt = runtime();
    let store: Arc<dyn ConfigStore> = Arc::new(config_testkit::MemStore::new());
    let dir = config_testkit::fs::temp_dir();
    let mut db = ready_db(&rt, dir.path(), &store);

    let ok = db
        .write_as(CHOSEN, b"a", byte_doc(b"1"), Some(Expected::Absent))
        .expect("the write")
        .expect("a create is never unchanged");
    assert_eq!(ok.request, CHOSEN, "the answer names the chosen id");
    match db
        .status(CHOSEN, Some(ok.generation))
        .expect("status of the chosen id")
    {
        TxnStatus::Resolved(result) => assert_eq!(
            (result.generation, result.seq),
            (ok.generation, ok.seq),
            "{result:?}"
        ),
        other => panic!("status of the chosen id: {other:?}"),
    }
    assert_eq!(
        db.get(b"a").expect("get a").value.map(|(_, value)| value),
        Some(Bytes::from_static(b"1"))
    );
    db.shutdown();
}

/// Ruling A-R195 (D11): an app's id never names a write this `Db` numbered itself. A put draws
/// its own id k. `put_as` under the bare number k is refused `INVALID_ARGUMENT` with nothing
/// sent, its next step naming `app_request_id`; under `app_request_id(k)` it is a write of its
/// own, and status finds each id at its own position, with both values read back. Cut: the
/// `_as` check is dropped, and the bare k meets the put's own request (not `INVALID_ARGUMENT`).
/// Integration (~2 s): one fresh open until ready, three puts.
#[config_log::retcd_test]
fn m10_r195_an_app_id_never_names_a_write_this_db_numbered_itself() {
    let rt = runtime();
    let store: Arc<dyn ConfigStore> = Arc::new(config_testkit::MemStore::new());
    let dir = config_testkit::fs::temp_dir();
    let mut db = ready_db(&rt, dir.path(), &store);

    let auto = db.put(b"a", b"1", None).expect("put a=1");
    let k = auto.request.0;
    let bare = db
        .put_as(RequestId(k), b"b", b"2", None)
        .expect_err("the Db's own id");
    assert_eq!(
        (bare.error.kind, bare.request.is_none()),
        (ErrorKind::InvalidArgument, true),
        "{bare:?}"
    );
    assert!(
        bare.error
            .detail
            .ends_with("nothing was sent: build the id with rdb_api::app_request_id(n)"),
        "{bare:?}"
    );
    assert_eq!(db.get(b"b").expect("get b").value, None, "nothing was sent");

    let app = app_request_id(k).expect("k is below 2^63");
    assert_ne!(app, auto.request);
    let mine = db
        .put_as(app, b"b", b"2", None)
        .expect("put b=2 under the app's id");
    assert_eq!(mine.request, app);
    for (id, ok) in [(auto.request, &auto), (app, &mine)] {
        match db.status(id, Some(ok.generation)).expect("status") {
            TxnStatus::Resolved(result) => assert_eq!(
                (result.generation, result.seq),
                (ok.generation, ok.seq),
                "request {}: {result:?}",
                id.0
            ),
            other => panic!("status of request {}: {other:?}", id.0),
        }
    }
    assert_ne!(auto.seq, mine.seq, "two writes, not one replayed");
    for (object, value) in [(b"a", b"1"), (b"b", b"2")] {
        assert_eq!(
            db.get(object).expect("get").value.map(|(_, value)| value),
            Some(Bytes::copy_from_slice(value))
        );
    }
    db.shutdown();
}

// dev-w5's slice-2 rows (arch-s2 B1, rulings A-R226 h2, A-R231): a `Db` that runs no node, a
// node process that opens one copy, and an undecodable `partitions/1` (tester-s2).

/// An app-only config: no node of its own, `links` to reach them, and its own client.
fn app_config(dir: &Path, links: &Arc<Links>, client: ClientId) -> DbConfig {
    DbConfig {
        local: Vec::new(),
        links: Some(Arc::clone(links)),
        client,
        ..config(dir)
    }
}

pub(super) fn open_app(
    rt: &tokio::runtime::Runtime,
    store: &Arc<dyn ConfigStore>,
    links: &Arc<Links>,
    client: ClientId,
) -> Db {
    let dir = config_testkit::fs::temp_dir();
    rt.block_on(Db::open_with(
        app_config(dir.path(), links, client),
        Arc::clone(store),
        rt.handle().clone(),
        fast(),
    ))
    .expect("the app-only open")
}

/// A config that runs only `nodes` of the folder at `dir`: a node process (A-R231(a)).
fn node_config(dir: &Path, nodes: &[u32]) -> DbConfig {
    DbConfig {
        local: nodes.iter().map(|node| NodeId(*node)).collect(),
        links: Some(Arc::new(Links::default())),
        ..config(dir)
    }
}

fn open_node(
    rt: &tokio::runtime::Runtime,
    dir: &Path,
    store: &Arc<dyn ConfigStore>,
    nodes: &[u32],
) -> Result<Db, OpenError> {
    rt.block_on(Db::open_with(
        node_config(dir, nodes),
        Arc::clone(store),
        rt.handle().clone(),
        fast(),
    ))
}

/// The messages this test logged, in order.
fn messages(method: &str) -> Vec<String> {
    config_testkit::logs::lines_for_current_test(module_path!(), method)
        .into_iter()
        .filter_map(|line| line["@m"].as_str().map(str::to_owned))
        .collect()
}

/// A-R226 h2: a `Db` with `local = []` runs no node, takes the owner from `partitions/1`,
/// counts one open, and numbers its writes above that open's floor. Its put goes over the
/// links to node 1 of the `Db` that runs the nodes, which reads it back, as does the app.
/// Integration (~1 s): one fresh open until ready.
#[config_log::retcd_test]
fn m10_s2_h2_an_app_only_db_writes_over_the_links_and_the_node_db_reads_it() {
    const METHOD: &str = "m10_s2_h2_an_app_only_db_writes_over_the_links_and_the_node_db_reads_it";
    let rt = runtime();
    let store: Arc<dyn ConfigStore> = Arc::new(config_testkit::MemStore::new());
    let dir = config_testkit::fs::temp_dir();
    let mut nodes = open(&rt, dir.path(), &store).expect("the fresh open");
    nodes
        .wait_ready(crate::host::test_patience(Duration::from_secs(10)))
        .expect("the fresh open is ready");

    let mut app = open_app(&rt, &store, nodes.links(), ClientId(2));
    assert!(app.node_status().is_empty(), "the app runs no node");
    let put = app.put(b"a", b"1", None).expect("the app's put");
    assert_eq!(
        put.request,
        RequestId(request_floor(2) + 1),
        "the app's open is the folder's second, so its ids start above floor(2)"
    );
    for (who, db) in [("node db", &nodes), ("app", &app)] {
        assert_eq!(
            db.get(b"a").expect("get a").value.map(|(_, v)| v),
            Some(Bytes::from_static(b"1")),
            "{who} reads the app's write"
        );
    }
    app.shutdown();
    nodes.shutdown();
    let logged = messages(METHOD);
    assert!(logged.iter().any(|m| m == "db_open_app"), "{logged:?}");
}

/// A-R231(b): the pilot restarts under the same client id. Its second open counts again, so
/// its first put has a fresh request id: it lands as a new write, never `REQUEST_ID_REUSE`
/// against the first open's put. Integration (~1 s): one fresh open until ready.
#[config_log::retcd_test]
fn m10_s2_h2_an_app_reopened_under_the_same_client_writes_with_fresh_ids() {
    let rt = runtime();
    let store: Arc<dyn ConfigStore> = Arc::new(config_testkit::MemStore::new());
    let dir = config_testkit::fs::temp_dir();
    let mut nodes = open(&rt, dir.path(), &store).expect("the fresh open");
    nodes
        .wait_ready(crate::host::test_patience(Duration::from_secs(10)))
        .expect("the fresh open is ready");

    let mut first = open_app(&rt, &store, nodes.links(), ClientId(2));
    let one = first.put(b"a", b"1", None).expect("the first open's put");
    first.shutdown();
    drop(first);
    let mut second = open_app(&rt, &store, nodes.links(), ClientId(2));
    let two = second
        .put(b"a", b"2", None)
        .unwrap_or_else(|e| panic!("the restarted app's first put is fresh: {e}"));
    assert!(two.request > one.request, "{one:?} then {two:?}");
    assert!(
        two.seq > one.seq,
        "two writes, not one replayed: {one:?} {two:?}"
    );
    assert_eq!(
        nodes.get(b"a").expect("get a").value.map(|(_, v)| v),
        Some(Bytes::from_static(b"2"))
    );
    second.shutdown();
    nodes.shutdown();
}

/// A-R226 h2, A-R233: an app `Db` routed to node 2, a live secondary of the trio, is refused
/// `NOT_PRIMARY` (rule `RefreshRoute`, nothing sent), re-reads the owner from `partitions/1`,
/// and its retry lands on node 1. The `Db` does not retry by itself: the app does.
/// Integration (~1 s): one fresh open until ready.
#[config_log::retcd_test]
fn m10_s2_h2_not_primary_refreshes_the_app_route() {
    const METHOD: &str = "m10_s2_h2_not_primary_refreshes_the_app_route";
    let rt = runtime();
    let store: Arc<dyn ConfigStore> = Arc::new(config_testkit::MemStore::new());
    let dir = config_testkit::fs::temp_dir();
    let mut nodes = open(&rt, dir.path(), &store).expect("the fresh open");
    nodes
        .wait_ready(crate::host::test_patience(Duration::from_secs(10)))
        .expect("the fresh open is ready");

    let mut app = open_app(&rt, &store, nodes.links(), ClientId(2));
    app.route.owners[0].store(2, Ordering::Relaxed);
    let refused = app
        .put(b"a", b"1", None)
        .expect_err("node 2 is not the owner");
    assert_eq!(
        (
            refused.error.kind,
            refused.error.retry,
            refused.error.no_mutation
        ),
        (ErrorKind::NotPrimary, RetryRule::RefreshRoute, true),
        "{refused}"
    );
    assert_eq!(app.route.owner(), NodeId(1), "the route was refreshed");
    let landed = app
        .put(b"a", b"1", None)
        .expect("the retry lands on node 1");
    assert_eq!(
        nodes.get(b"a").expect("get a").value,
        Some((landed.seq.0, Bytes::from_static(b"1"))),
        "{landed:?}"
    );
    app.shutdown();
    nodes.shutdown();
    let logged = messages(METHOD);
    for event in ["client_compile_not_primary", "db_owner_refreshed"] {
        assert!(logged.iter().any(|m| m == event), "{event}: {logged:?}");
    }
}

/// Defect tester-s2: `partitions/1` holding bytes this build cannot decode is its own
/// refusal naming the key, never "the store has no partitions/1". Both a folder's reopen and
/// an app-only open say so; the reopen changed no data, so with the record put back the
/// write made before reads back. Integration (~4 s): one fresh open until ready, two refused
/// opens, one reopen until ready.
#[config_log::retcd_test]
fn m10_s2_an_undecodable_partition_record_is_refused_by_its_key_and_changes_nothing() {
    const METHOD: &str =
        "m10_s2_an_undecodable_partition_record_is_refused_by_its_key_and_changes_nothing";
    let rt = runtime();
    let store: Arc<dyn ConfigStore> = Arc::new(config_testkit::MemStore::new());
    let dir = config_testkit::fs::temp_dir();
    written_and_closed(&rt, dir.path(), &store);

    let key = Bytes::from(ControlKey::Partition(PARTITION).encode());
    let found = rt
        .block_on(store.get(config_core::GetRequest { key: key.clone() }))
        .expect("read partitions/1")
        .record
        .expect("partitions/1 exists");
    let damaged = rt
        .block_on(store.put(config_core::PutRequest {
            key: key.clone(),
            value: Bytes::from_static(b"not a record"),
            expected_mod_revision: Some(found.mod_revision),
            dedup: None,
        }))
        .expect("damage partitions/1");

    let reopen = match open(&rt, dir.path(), &store) {
        Err(error @ OpenError::Undecodable { .. }) => error,
        other => panic!(
            "damaged bytes are Undecodable, not {:?}",
            other.map(|_| "Db")
        ),
    };
    let links = Arc::new(Links::default());
    let app = match rt.block_on(Db::open_with(
        app_config(dir.path(), &links, ClientId(2)),
        Arc::clone(&store),
        rt.handle().clone(),
        fast(),
    )) {
        Err(error @ OpenError::Undecodable { .. }) => error,
        other => panic!(
            "damaged bytes are Undecodable, not {:?}",
            other.map(|_| "Db")
        ),
    };
    for (who, refused) in [("reopen", &reopen), ("app", &app)] {
        let text = refused.to_string();
        assert!(
            text.starts_with("partitions/1 in the control store does not decode: ")
                && text.contains("This open changed nothing"),
            "{who}: the text names the key and says nothing changed: {text}"
        );
        assert!(!text.contains("no partitions/1"), "{who}: {text}");
    }

    rt.block_on(store.put(config_core::PutRequest {
        key,
        value: found.value.clone(),
        expected_mod_revision: Some(damaged.revision),
        dedup: None,
    }))
    .expect("put partitions/1 back");
    let mut db = open(&rt, dir.path(), &store).expect("the reopen after the record is back");
    db.wait_ready(crate::host::test_patience(Duration::from_secs(30)))
        .expect("the reopen is ready");
    assert_eq!(
        db.get(b"a").expect("read a back").value.map(|(_, v)| v),
        Some(Bytes::from_static(b"1")),
        "the acknowledged write is intact after the refusal"
    );
    db.shutdown();
    assert_eq!(
        refusals(METHOD),
        vec![
            ("Warning".to_owned(), "Undecodable".to_owned()),
            ("Warning".to_owned(), "Undecodable".to_owned())
        ],
        "one db_open_refused per refused open, naming the kind"
    );
}

/// Bug bash #64, ruling A-R426 row (d): `partitions/1` stamped with a layout this build does not
/// know (7: a newer build's record; 5 then, before layouts 5 and 6 landed) is `Undecodable`,
/// never a forming or an empty store. The body is this build's own record (layout 6 since issue
/// #105) with only its first byte changed, so every other byte would decode. Cut:
/// `PartitionRecord::decode` takes any byte above 3 as layout 4, red.
/// Integration (~1 s): one fresh open until ready, one refused reopen.
#[config_log::retcd_test]
fn bb_64_an_unknown_partition_layout_is_undecodable() {
    let rt = runtime();
    let store: Arc<dyn ConfigStore> = Arc::new(config_testkit::MemStore::new());
    let dir = config_testkit::fs::temp_dir();
    written_and_closed(&rt, dir.path(), &store);
    let key = Bytes::from(ControlKey::Partition(PARTITION).encode());
    let found = rt
        .block_on(store.get(config_core::GetRequest { key: key.clone() }))
        .expect("read partitions/1")
        .record
        .expect("partitions/1 exists");
    assert_eq!(found.value[0], 6, "F1 wrote layout 6, the ledger's");
    let mut newer = found.value.to_vec();
    newer[0] = 7;
    rt.block_on(store.put(config_core::PutRequest {
        key,
        value: Bytes::from(newer),
        expected_mod_revision: Some(found.mod_revision),
        dedup: None,
    }))
    .expect("stamp partitions/1 layout 7");
    match open(&rt, dir.path(), &store) {
        Err(OpenError::Undecodable { .. }) => {}
        other => panic!("layout 7 is Undecodable, not {:?}", other.map(|_| "Db")),
    }
}

/// #59 (tester-s2), A-R230 Q3: a folder opened against a store that does not hold its records
/// is refused with what was found and the step: point the open at the rEtcd it was made with.
/// Folder A against an empty store finds no `partitions/1`; against folder B's store it finds
/// B's instance. Both leave every store as it was. Cut: `check` keeps the old texts, which end
/// at what was found. Integration (~3 s): two fresh opens until ready, two refused opens.
#[test]
fn m10_s2_a_folder_opened_against_another_store_says_to_open_it_against_its_own() {
    let rt = runtime();
    let ours: Arc<dyn ConfigStore> = Arc::new(config_testkit::MemStore::new());
    let theirs: Arc<dyn ConfigStore> = Arc::new(config_testkit::MemStore::new());
    let empty: Arc<dyn ConfigStore> = Arc::new(config_testkit::MemStore::new());
    let a = config_testkit::fs::temp_dir();
    let b = config_testkit::fs::temp_dir();
    written_and_closed(&rt, a.path(), &ours);
    written_and_closed(&rt, b.path(), &theirs);
    let instance_a = marker(a.path(), 1).expect("folder A names its instance");
    let instance_b = marker(b.path(), 1).expect("folder B names its instance");
    let step = "; next: point `Db::open` at the rEtcd this folder was made with; for a new \
                database, start a separate rEtcd";
    let prefix = "this directory and the control store do not belong together: ";

    for (store, found) in [
        (
            &empty,
            "the copies hold data, but the store has no partitions/1".to_owned(),
        ),
        (
            &theirs,
            format!(
                "the copies name instance {}, partitions/1 names {}",
                admin::instance_hex(&instance_a),
                admin::instance_hex(&instance_b)
            ),
        ),
    ] {
        let revision = rt
            .block_on(store.get(config_core::GetRequest {
                key: Bytes::from(ControlKey::Partition(PARTITION).encode()),
            }))
            .expect("read partitions/1")
            .read_revision;
        match open(&rt, a.path(), store) {
            Err(error @ OpenError::Mismatch(_)) => {
                assert_eq!(error.to_string(), format!("{prefix}{found}{step}"));
            }
            other => panic!("Mismatch, not {:?}", other.map(|_| "Db")),
        }
        let after = rt
            .block_on(store.get(config_core::GetRequest {
                key: Bytes::from(ControlKey::Partition(PARTITION).encode()),
            }))
            .expect("read partitions/1 again")
            .read_revision;
        assert_eq!(
            after, revision,
            "the refused open wrote nothing to the store: {found}"
        );
    }
    assert_eq!(
        marker(a.path(), 1),
        Some(instance_a),
        "folder A is as it was"
    );
}

/// A-R231(a), narrowed by A-R328: a node process started on a folder while the control store
/// holds no `partitions/1` is refused before it creates anything, and says the database is not
/// formed and to run lr up. Unit (~20 ms): nothing opens.
#[config_log::retcd_test]
fn m10_s2_a_node_process_on_an_unformed_folder_says_to_form_it_first() {
    let rt = runtime();
    let store: Arc<dyn ConfigStore> = Arc::new(config_testkit::MemStore::new());
    let dir = config_testkit::fs::temp_dir();
    let refused = match open_node(&rt, dir.path(), &store, &[2]) {
        Err(error @ OpenError::Config(_)) => error,
        other => panic!(
            "an unformed folder is Config, not {:?}",
            other.map(|_| "Db")
        ),
    };
    let text = refused.to_string();
    assert!(
        text.contains(
            "database not formed: the control store holds no partitions/1, so node 2 has no \
             database to rejoin. Run lr up to form it"
        ),
        "{text}"
    );
    assert!(
        !(text.contains('/') && text.contains('\\')),
        "one separator style (A-R230): {text}"
    );
    assert!(
        !dir.path().join("nodes").join("2").exists(),
        "no copy was created"
    );
}

/// A-R231(a), narrowed by A-R328: a node process whose copy exists but holds no data, while
/// the control store holds no `partitions/1`, is refused before it binds or bootstraps, and
/// says the database is not formed. Unit (~100 ms): one empty RocksDB copy.
#[config_log::retcd_test]
fn m10_s2_a_node_process_on_an_empty_copy_says_to_form_it_first() {
    let rt = runtime();
    let store: Arc<dyn ConfigStore> = Arc::new(config_testkit::MemStore::new());
    let dir = config_testkit::fs::temp_dir();
    let copy = dir.path().join("nodes").join("2");
    drop(RocksEngine::open(&copy).expect("an empty copy"));
    let refused = match open_node(&rt, dir.path(), &store, &[2]) {
        Err(error @ OpenError::Config(_)) => error,
        other => panic!("an empty copy is Config, not {:?}", other.map(|_| "Db")),
    };
    let text = refused.to_string();
    assert!(
        text.contains("database not formed: the control store holds no partitions/1, so node 2"),
        "{text}"
    );
    let partitions = rt
        .block_on(store.get(config_core::GetRequest {
            key: Bytes::from(ControlKey::Partition(PARTITION).encode()),
        }))
        .expect("read partitions/1");
    assert!(partitions.record.is_none(), "nothing was bootstrapped");
}

/// `partitions/1`'s raw record in `store`, with its revisions.
fn partitions_record(
    rt: &tokio::runtime::Runtime,
    store: &Arc<dyn ConfigStore>,
) -> Option<config_core::Record> {
    rt.block_on(store.get(config_core::GetRequest {
        key: Bytes::from(ControlKey::Partition(PARTITION).encode()),
    }))
    .expect("read partitions/1")
    .record
}

/// A-R328 (tester D6): after formation, node 2's copy is wiped (`lr start 2 --wipe`). Its
/// process creates an empty copy, binds the formed database's instance, and starts it as a
/// behind copy that holds no lineage until F1 rebuilds it. It never forms or bootstraps: the
/// open writes nothing to `partitions/1`, and starts no heal. Cut: the old A-R231(a) refusal
/// ("holds no copy of node 2: form the database first"), and this open is refused `Config`.
/// Integration (~1 s): one fresh open until ready, one node-process open.
#[config_log::retcd_test]
fn m10_s2_a_wiped_member_copy_rejoins_the_formed_database_as_a_behind_copy() {
    const METHOD: &str = "m10_s2_a_wiped_member_copy_rejoins_the_formed_database_as_a_behind_copy";
    let rt = runtime();
    let store: Arc<dyn ConfigStore> = Arc::new(config_testkit::MemStore::new());
    let dir = config_testkit::fs::temp_dir();
    written_and_closed(&rt, dir.path(), &store);
    let instance = marker(dir.path(), 1).expect("the formed database's instance");
    let before = partitions_record(&rt, &store).expect("partitions/1 after formation");
    std::fs::remove_dir_all(dir.path().join("nodes").join("2")).expect("wipe node 2's copy");

    let mut db = open_node(&rt, dir.path(), &store, &[2]).expect("node 2's process opens");
    let running: Vec<NodeId> = lock(&db.nodes).iter().map(|handle| handle.node).collect();
    assert_eq!(running, vec![NodeId(2)], "it runs node 2 only");
    let status = db.inspect(NodeId(2)).expect("node 2 answers");
    assert_eq!(
        status.holds, None,
        "the copy holds no lineage until F1 rebuilds it: {status:?}"
    );
    db.shutdown();
    assert_eq!(
        marker(dir.path(), 2),
        Some(instance),
        "the empty copy is bound to the formed database's instance"
    );
    let after = partitions_record(&rt, &store).expect("partitions/1 after the join");
    assert_eq!(
        (after.mod_revision, after.value),
        (before.mod_revision, before.value),
        "the join wrote nothing to partitions/1"
    );
    let logged = messages(METHOD);
    assert!(
        logged.iter().any(|m| m == "db_open_empty_copy_joining"),
        "{logged:?}"
    );
    assert!(
        !logged.iter().any(|m| m == "db_heal_started"),
        "node 2 is not the owner, so its process heals nothing: {logged:?}"
    );
}

/// A-R328: `partitions/1` exists but names no instance yet (the first open has not finished).
/// A node process on an empty folder is refused before it creates anything, and is told to wait
/// for that open. Unit (~20 ms): nothing opens.
#[config_log::retcd_test]
fn m10_s2_a_node_process_before_the_first_open_finishes_is_told_to_wait() {
    use rdb_core::contracts::ids::{Generation, OwnerEpoch};
    let rt = runtime();
    let store: Arc<dyn ConfigStore> = Arc::new(config_testkit::MemStore::new());
    let record = PartitionRecord {
        partition: PARTITION,
        owner: OWNER,
        generation: Generation(0),
        owner_epoch: OwnerEpoch(0),
        config_version: admin::CONFIG_VERSION,
        lifecycle: rdb_core::authority::partition::PartitionLifecycle::Serving,
    };
    rt.block_on(store.put(config_core::PutRequest {
        key: Bytes::from(ControlKey::Partition(PARTITION).encode()),
        value: record.encode(),
        expected_mod_revision: Some(0),
        dedup: None,
    }))
    .expect("put partitions/1 with no root");
    let dir = config_testkit::fs::temp_dir();
    let refused = match open_node(&rt, dir.path(), &store, &[3]) {
        Err(error @ OpenError::Config(_)) => error,
        other => panic!("Config, not {:?}", other.map(|_| "Db")),
    };
    assert!(
        refused.to_string().contains(
            "database not formed yet: partitions/1 names no instance. Wait for it to finish \
             forming (lr up, or the node processes of a declared database), then start node 3 \
             again"
        ),
        "{refused}"
    );
    assert!(
        !dir.path().join("nodes").join("3").exists(),
        "no copy was created"
    );
}

/// M11 WS A (was A-R328's refusal; ruling A-R450): a node past the formed members is a spare.
/// Its check returns the owner and the formed instance, as a member's does, and logs
/// `db_open_spare_copy` naming it; a member's check logs no spare. What a spare may and may not
/// do is A-R450's rows `m11_q2_a_*` and `m11_q2_b_*`. Cut: refuse the spare again (or drop the
/// log) and this goes red. Integration (~1 s): one fresh open until ready.
#[config_log::retcd_test]
fn m11_a_node_past_the_members_opens_as_a_spare() {
    const METHOD: &str = "m11_a_node_past_the_members_opens_as_a_spare";
    let rt = runtime();
    let store: Arc<dyn ConfigStore> = Arc::new(config_testkit::MemStore::new());
    let dir = config_testkit::fs::temp_dir();
    written_and_closed(&rt, dir.path(), &store);
    let (record, instance) = rt
        .block_on(formed_member(&store, &[NodeId(2)], false))
        .expect("node 2 is a member");
    assert!(
        !messages(METHOD).iter().any(|m| m == "db_open_spare_copy"),
        "a member is no spare"
    );
    let (spare_record, spare_instance) = rt
        .block_on(formed_member(&store, &[NodeId(4)], false))
        .expect("node 4 opens as a spare");
    assert_eq!(
        (record.owner, Some(instance)),
        (OWNER, marker(dir.path(), 1)),
        "a member's check returns the owner and the formed instance"
    );
    assert_eq!(
        (spare_record.owner, spare_instance),
        (record.owner, instance),
        "a spare's check returns the same owner and instance"
    );
    assert!(
        messages(METHOD).iter().any(|m| m == "db_open_spare_copy"),
        "the spare is logged"
    );
}

/// M11 ruling A-R450 (a): only a configured node id opens as a spare. Node 9 and node 0 are
/// refused before anything is created, naming the range. Cut: drop the range check in
/// `local_nodes`, red (node 9 opens as a spare). Integration (~1 s): one fresh open.
#[config_log::retcd_test]
fn m11_q2_a_an_unknown_node_id_is_refused_not_opened_as_a_spare() {
    let rt = runtime();
    let store: Arc<dyn ConfigStore> = Arc::new(config_testkit::MemStore::new());
    let dir = config_testkit::fs::temp_dir();
    written_and_closed(&rt, dir.path(), &store);
    for node in [9, 0] {
        match open_node(&rt, dir.path(), &store, &[node]) {
            Err(OpenError::Config(text)) => assert!(
                text.contains(&format!("each from 1 to {MAX_NODES}")),
                "node {node}: {text}"
            ),
            other => panic!("node {node}: Config, not {:?}", other.map(|_| "Db")),
        }
        assert!(
            !dir.path().join("nodes").join(node.to_string()).exists(),
            "node {node}: no copy was created"
        );
    }
}

/// M11 ruling A-R450 (b), (c): a spare holds no copy, has no vote and serves nothing until a
/// commit pins it. Node 4 opens beside a formed database: `partitions/1` is not written by the
/// open (same revision, nodes 1 to 3), and node 4 holds no lineage, recovered nothing and has
/// no R1 role, also after a put lands on the members. Membership changes only through the
/// commit's CAS on `partitions/1`: after `move 3 4` the record, at a later revision, pins
/// nodes 1, 2 and 4, and node 4 then holds the partition. Cut: `local_nodes` takes node 4's
/// process for a full open, red (it forms its own database and is refused `Mismatch`).
/// Integration (~6 s): a fresh open, the spare's open, the move's two re-plans.
#[config_log::retcd_test]
fn m11_q2_b_a_spare_holds_no_copy_and_takes_no_part_until_a_commit_pins_it() {
    let rt = runtime();
    let store: Arc<dyn ConfigStore> = Arc::new(config_testkit::MemStore::new());
    let dir = config_testkit::fs::temp_dir();
    let revision = || {
        rt.block_on(store.get(config_core::GetRequest {
            key: Bytes::from(ControlKey::Partition(PartitionId(1)).encode()),
        }))
        .expect("get partitions/1")
        .record
        .expect("partitions/1")
        .mod_revision
    };
    let links = Arc::new(Links::default());
    let mut db = rt
        .block_on(Db::open_with(
            DbConfig {
                links: Some(Arc::clone(&links)),
                ..config(dir.path())
            },
            Arc::clone(&store),
            rt.handle().clone(),
            fast(),
        ))
        .expect("the open of nodes 1 to 3");
    db.wait_ready(crate::host::test_patience(Duration::from_secs(10)))
        .expect("ready");
    let formed = revision();
    let mut spare = rt
        .block_on(Db::open_with(
            DbConfig {
                local: vec![NodeId(4)],
                links: Some(links),
                ..config(dir.path())
            },
            Arc::clone(&store),
            rt.handle().clone(),
            fast(),
        ))
        .expect("node 4's process");
    put_through_pauses(&db, b"a", b"1", "a put with node 4 a spare");
    assert_eq!(revision(), formed, "the spare's open wrote partitions/1");
    assert_eq!(pinned_nodes(&rt, &store), Some(vec![1, 2, 3]));
    let four = |spare: &Db| {
        spare
            .node_status()
            .into_iter()
            .find(|status| status.node == NodeId(4))
            .expect("node 4 answers a status look")
    };
    let idle = four(&spare);
    assert_eq!(
        (idle.holds.is_some(), idle.recovered, idle.role),
        (false, None, "none"),
        "a spare holds no copy and takes no part: {idle:?}"
    );

    let patience = crate::host::test_patience(Duration::from_secs(20));
    let deadline = std::time::Instant::now() + patience;
    while !db.move_copy(NodeId(3), NodeId(4)).expect("move 3 4").done {
        assert!(
            std::time::Instant::now() < deadline,
            "move 3 4 not done within {patience:?}"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    assert!(
        revision() > formed,
        "the move committed through partitions/1"
    );
    assert_eq!(pinned_nodes(&rt, &store), Some(vec![1, 2, 4]));
    let pinned = four(&spare);
    assert!(
        pinned.holds.is_some(),
        "node 4 holds the partition once pinned: {pinned:?}"
    );
    db.shutdown();
    spare.shutdown();
}

/// The nodes `partitions/1` pins, in record order, or `None` for a record that names none.
fn pinned_nodes(rt: &tokio::runtime::Runtime, store: &Arc<dyn ConfigStore>) -> Option<Vec<u32>> {
    let read = rt
        .block_on(store.get(config_core::GetRequest {
            key: Bytes::from(ControlKey::Partition(PartitionId(1)).encode()),
        }))
        .expect("get partitions/1")
        .record
        .expect("partitions/1");
    rdb_core::authority::partition::RecordMember::decode_all(&read.value)
        .map(|members| members.iter().map(|m| m.node.0).collect())
}

/// M11 defect T6 (tester walk, scenario 6): after `admin move 3 4`, a reopen pinned nodes 1, 2
/// and 3 again and dropped node 4, the member the record named. The heal built its plan from
/// the fixed rf3 set instead of the record's members. If node 1's copy had been lost, the
/// recovery would have read from node 3, which stopped at the move: acked writes gone. Here
/// four nodes run in one process, node 3's copy moves to node 4, and the database reopens:
/// the record still pins nodes 1, 2 and 4, and the write made after the move reads back.
/// Integration (~6 s): a fresh open, the move's two re-plans, a reopen until ready.
#[config_log::retcd_test]
fn m11_t6_a_reopen_pins_the_members_the_record_names_not_nodes_1_to_3() {
    let rt = runtime();
    let store: Arc<dyn ConfigStore> = Arc::new(config_testkit::MemStore::new());
    let dir = config_testkit::fs::temp_dir();
    // Nodes 1 to 3 form the database; node 4 runs as a node process on the same links.
    // On the fresh open node 4 starts once the database is formed; on the reopen it starts
    // with the rest, since the heal waits for every member the record pins.
    let opened = |rt: &tokio::runtime::Runtime, fresh: bool| {
        let links = Arc::new(Links::default());
        let db = rt
            .block_on(Db::open_with(
                DbConfig {
                    links: Some(Arc::clone(&links)),
                    ..config(dir.path())
                },
                Arc::clone(&store),
                rt.handle().clone(),
                fast(),
            ))
            .expect("the open of nodes 1 to 3");
        let ready = |db: &Db| {
            db.wait_ready(crate::host::test_patience(Duration::from_secs(10)))
                .expect("ready");
        };
        if fresh {
            ready(&db);
        }
        let spare = rt
            .block_on(Db::open_with(
                DbConfig {
                    local: vec![NodeId(4)],
                    links: Some(links),
                    ..config(dir.path())
                },
                Arc::clone(&store),
                rt.handle().clone(),
                fast(),
            ))
            .expect("node 4's process");
        if !fresh {
            ready(&db);
        }
        (db, spare)
    };
    let (mut db, mut spare) = opened(&rt, true);
    put_through_pauses(&db, b"before", b"1", "a put before the move");
    let patience = crate::host::test_patience(Duration::from_secs(20));
    let deadline = std::time::Instant::now() + patience;
    loop {
        let answer = db.move_copy(NodeId(3), NodeId(4)).expect("move 3 4");
        if answer.done {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "move 3 4 not done within {patience:?}: {answer:?}"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    assert_eq!(pinned_nodes(&rt, &store), Some(vec![1, 2, 4]), "the move");
    put_through_pauses(&db, b"after", b"2", "a put after the move");
    db.shutdown();
    spare.shutdown();

    let (db, _spare) = opened(&rt, false);
    assert_eq!(
        pinned_nodes(&rt, &store),
        Some(vec![1, 2, 4]),
        "the reopen pins the record's members"
    );
    assert_eq!(
        read_bytes(&db, b"after"),
        Some(b"2".to_vec()),
        "the write after the move reads back"
    );
    assert_eq!(
        read_bytes(&db, b"before"),
        Some(b"1".to_vec()),
        "the write before the move reads back"
    );
}

/// The bytes `object` reads back as, `None` when absent (critic M3: `is_ok` cannot tell). A read
/// that lands under a re-plan's commit is refused `GENERATION_CHANGED` (`Reconcile`, nothing
/// done), and an app reconciles by reading again: so does this, within the patience. Seen in
/// gate9 under the 4-CPU cap, `m11_q4`'s read straight after the resumed move's promote.
fn read_bytes(db: &Db, object: &[u8]) -> Option<Vec<u8>> {
    let deadline = std::time::Instant::now() + crate::host::test_patience(Duration::from_secs(10));
    loop {
        match db.get(object) {
            Ok(read) => return read.value.map(|(_, bytes)| bytes.to_vec()),
            Err(refused)
                if refused.kind == ErrorKind::GenerationChanged
                    && refused.no_mutation
                    && std::time::Instant::now() < deadline =>
            {
                std::thread::sleep(Duration::from_millis(20));
            }
            Err(refused) => panic!("the read is answered: {refused:?}"),
        }
    }
}

/// The role `partitions/1` pins `node` as, if it pins it.
fn pinned_role(
    rt: &tokio::runtime::Runtime,
    store: &Arc<dyn ConfigStore>,
    node: u32,
) -> Option<rdb_core::contracts::ids::ReplicaRole> {
    let read = rt
        .block_on(store.get(config_core::GetRequest {
            key: Bytes::from(ControlKey::Partition(PartitionId(1)).encode()),
        }))
        .expect("get partitions/1")
        .record?;
    rdb_core::authority::partition::RecordMember::decode_all(&read.value)?
        .into_iter()
        .find(|member| member.node.0 == node)
        .map(|member| member.role)
}

/// M11 defect T7 (tester walk, scenario 6): after `admin promote` with a move's shadow pinned,
/// writes stayed refused about 10 s more. The new owner promoted the shadow as soon as it had
/// recovered, before its A1 held a grant; A1 records a revocation persisted then but answers no
/// `DrainProof`, so the promote's re-plan waited for the revocation's retry. Here node 4's
/// frames to node 1 are lost, so `move 3 4` pins it as a shadow that never catches up there.
/// Node 1 stops and node 2 is promoted: node 2 promotes the shadow, and the record pins node 4
/// regular well inside the retry's 10 s.
/// Integration (~8 s): a fresh open, the move's re-plan, the promote's grant wait, the shadow's.
#[config_log::retcd_test]
fn m11_t7_a_shadow_left_by_a_promote_is_promoted_without_the_revoke_retry() {
    use rdb_core::contracts::ids::ReplicaRole;
    let rt = runtime();
    let store: Arc<dyn ConfigStore> = Arc::new(config_testkit::MemStore::new());
    let dir = config_testkit::fs::temp_dir();
    let links = Arc::new(Links::default());
    let mut db = rt
        .block_on(Db::open_with(
            DbConfig {
                links: Some(Arc::clone(&links)),
                ..config(dir.path())
            },
            Arc::clone(&store),
            rt.handle().clone(),
            fast(),
        ))
        .expect("the open of nodes 1 to 3");
    db.wait_ready(crate::host::test_patience(Duration::from_secs(10)))
        .expect("ready");
    let mut spare = rt
        .block_on(Db::open_with(
            DbConfig {
                local: vec![NodeId(4)],
                links: Some(Arc::clone(&links)),
                ..config(dir.path())
            },
            Arc::clone(&store),
            rt.handle().clone(),
            fast(),
        ))
        .expect("node 4's process");
    put_through_pauses(&db, b"before", b"1", "a put before the move");

    // Node 1 never hears node 4, so node 4 stays a shadow node 1 cannot promote.
    links.drop_direction(NodeId(4), NodeId(1));
    let answer = db.move_copy(NodeId(3), NodeId(4)).expect("move 3 4");
    assert!(!answer.done, "{answer:?}");
    let patience = crate::host::test_patience(Duration::from_secs(10));
    let deadline = std::time::Instant::now() + patience;
    while pinned_role(&rt, &store, 4) != Some(ReplicaRole::Shadow) {
        assert!(
            std::time::Instant::now() < deadline,
            "node 4 not pinned as a shadow within {patience:?}"
        );
        std::thread::sleep(Duration::from_millis(20));
    }

    lock(&db.nodes)
        .iter_mut()
        .find(|handle| handle.node == OWNER)
        .expect("node 1 runs here")
        .stop();
    let promoted = db.promote(NodeId(2), None).expect("promote 2");
    assert_eq!(promoted.dropped, OWNER, "{promoted:?}");
    let at = std::time::Instant::now();
    // Under the revoke retry's 10 s even at the gate's deadline scale of 3.
    let bound = crate::host::test_patience(Duration::from_millis(2_500));
    while pinned_role(&rt, &store, 4) != Some(ReplicaRole::RegularSecondary) {
        assert!(
            at.elapsed() < bound,
            "node 4 still not regular {bound:?} after the promote: {:?}",
            pinned_role(&rt, &store, 4)
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    tracing::info!(
        waited_ms = at.elapsed().as_millis(),
        "m11_t7_shadow_regular_after_promote"
    );
    // The new owner adopts its generation after the commit lands; a put sent before that is
    // refused "no generation adopted yet" and changes nothing (2 of 7 runs).
    let deadline = std::time::Instant::now() + crate::host::test_patience(Duration::from_secs(5));
    while !db
        .node_status()
        .iter()
        .any(|status| status.node == NodeId(2) && status.admits == Some(true))
    {
        assert!(
            std::time::Instant::now() < deadline,
            "node 2 does not admit writes after the promote: {:?}",
            db.node_status()
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    put_through_pauses(&db, b"after", b"2", "a put after the promote");
    db.shutdown();
    spare.shutdown();
}

/// M11 ruling A-R452 (D2): a move's intent is the shadow the commit pins, so it survives the
/// owner's restart. Node 4's frames to node 1 are lost, so `move 3 4` leaves node 4 pinned as a
/// shadow; then every node restarts. The restarted owner holds no move and does not promote the
/// shadow on its own (members stay nodes 1 to 3 regular, node 4 shadow); `move 3 4` asked again
/// resumes the pinned move and ends it: nodes 1, 2 and 4, and the writes read back.
/// Cut: `move_step` refuses a pinned-shadow target as `already` running, red.
/// Integration (~8 s): a fresh open, the move's first re-plan, a reopen, the promote.
#[config_log::retcd_test]
fn m11_q4_a_move_resumes_after_the_owner_restarts_with_its_shadow_pinned() {
    use rdb_core::contracts::ids::ReplicaRole;
    let rt = runtime();
    let store: Arc<dyn ConfigStore> = Arc::new(config_testkit::MemStore::new());
    let dir = config_testkit::fs::temp_dir();
    let opened = |rt: &tokio::runtime::Runtime, fresh: bool| {
        let links = Arc::new(Links::default());
        let open = |local: Vec<NodeId>, what: &str| {
            let mut db_config = DbConfig {
                links: Some(Arc::clone(&links)),
                ..config(dir.path())
            };
            if !local.is_empty() {
                db_config.local = local;
            }
            rt.block_on(Db::open_with(
                db_config,
                Arc::clone(&store),
                rt.handle().clone(),
                fast(),
            ))
            .expect(what)
        };
        let ready = |db: &Db| {
            db.wait_ready(crate::host::test_patience(Duration::from_secs(10)))
                .expect("ready");
        };
        // Critic A3: the reopen's heal leaves out a shadow whose node it does not know yet, so
        // on the restart node 4's process is up before nodes 1 to 3 open and heal.
        if fresh {
            let db = open(Vec::new(), "the open of nodes 1 to 3");
            ready(&db);
            let spare = open(vec![NodeId(4)], "node 4's process");
            (db, spare, links)
        } else {
            let spare = open(vec![NodeId(4)], "node 4's process");
            let db = open(Vec::new(), "the open of nodes 1 to 3");
            ready(&db);
            (db, spare, links)
        }
    };
    let (mut db, mut spare, links) = opened(&rt, true);
    put_through_pauses(&db, b"before", b"1", "a put before the move");
    links.drop_direction(NodeId(4), NodeId(1));
    let answer = db.move_copy(NodeId(3), NodeId(4)).expect("move 3 4");
    assert!(!answer.done, "{answer:?}");
    let patience = crate::host::test_patience(Duration::from_secs(10));
    let deadline = std::time::Instant::now() + patience;
    while pinned_role(&rt, &store, 4) != Some(ReplicaRole::Shadow) {
        assert!(
            std::time::Instant::now() < deadline,
            "node 4 not pinned as a shadow within {patience:?}"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    db.shutdown();
    spare.shutdown();

    let (db, _spare, _links) = opened(&rt, false);
    put_through_pauses(&db, b"after", b"2", "a put after the restart");
    assert_eq!(
        pinned_role(&rt, &store, 4),
        Some(ReplicaRole::Shadow),
        "the restarted owner kept the move's shadow and did not promote it unasked"
    );
    assert_eq!(
        pinned_role(&rt, &store, 3),
        Some(ReplicaRole::RegularSecondary)
    );
    let deadline = std::time::Instant::now() + crate::host::test_patience(Duration::from_secs(20));
    loop {
        let answer = db.move_copy(NodeId(3), NodeId(4)).expect("move 3 4 again");
        if answer.done {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the move did not resume: {answer:?}"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    assert_eq!(
        pinned_nodes(&rt, &store),
        Some(vec![1, 2, 4]),
        "the resumed move"
    );
    assert_eq!(
        read_bytes(&db, b"before"),
        Some(b"1".to_vec()),
        "before the move"
    );
    assert_eq!(
        read_bytes(&db, b"after"),
        Some(b"2".to_vec()),
        "after the restart"
    );
}

/// A-R328: an empty copy already bound to another database's instance does not join this one.
/// The open is refused `Mismatch` and the copy keeps its own binding. Integration (~1 s): one
/// fresh open until ready, one refused node-process open.
#[config_log::retcd_test]
fn m10_s2_an_empty_copy_bound_to_another_instance_is_refused() {
    let rt = runtime();
    let store: Arc<dyn ConfigStore> = Arc::new(config_testkit::MemStore::new());
    let dir = config_testkit::fs::temp_dir();
    written_and_closed(&rt, dir.path(), &store);
    let formed = marker(dir.path(), 1).expect("the formed database's instance");
    let copy = dir.path().join("nodes").join("2");
    std::fs::remove_dir_all(&copy).expect("wipe node 2's copy");
    let other = [9; INSTANCE_LEN];
    {
        let mut engine = RocksEngine::open(&copy).expect("an empty copy");
        engine.bind_instance(other).expect("bind another instance");
    }
    match open_node(&rt, dir.path(), &store, &[2]) {
        Err(OpenError::Mismatch(text)) => assert_eq!(
            text,
            another_database(
                &other,
                &format!("instance {}", admin::instance_hex(&formed))
            )
        ),
        other => panic!("Mismatch, not {:?}", other.map(|_| "Db")),
    }
    assert_eq!(
        marker(dir.path(), 2),
        Some(other),
        "the copy keeps its binding"
    );
}

/// A-R328: the owner's own copy, wiped, is not rejoined as a behind copy: nothing could rebuild
/// it while `partitions/1` names it owner. The refusal says to promote another node first, and
/// the empty copy stays unbound. Integration (~1 s): one fresh open until ready, one refused
/// node-process open.
#[config_log::retcd_test]
fn m10_s2_the_owners_wiped_copy_is_refused_with_a_promote_hint() {
    let rt = runtime();
    let store: Arc<dyn ConfigStore> = Arc::new(config_testkit::MemStore::new());
    let dir = config_testkit::fs::temp_dir();
    written_and_closed(&rt, dir.path(), &store);
    std::fs::remove_dir_all(dir.path().join("nodes").join("1")).expect("wipe node 1's copy");
    match open_node(&rt, dir.path(), &store, &[1]) {
        Err(OpenError::Config(text)) => assert_eq!(
            text,
            "the copy of node 1 holds no data, and partition 1 names it owner: promote another \
             node first (lr promote), then start node 1 again"
        ),
        other => panic!("Config, not {:?}", other.map(|_| "Db")),
    }
    assert_eq!(marker(dir.path(), 1), None, "the empty copy stays unbound");
}

/// A-R415 C-1, bug bash #64 (ruling A-R426 row (a)): after a full restart with node 1's copy
/// lost, nodes 2 and 3 open as node processes and land no configuration, since only the owner
/// heals. `partitions/1` is layout 4, so the promote of node 2 takes the members from the
/// record instead of node 2's empty status: it commits node 2 at a newer generation, the record
/// still pins three members, and a put through the app lands. Before #64 this was refused
/// `Unconfigured`. Cut: F1's commit writes no members (layout 3), red (`Unconfigured`); or
/// `promote_looked` ignores the record's members, red (`Unconfigured`). Integration (~3 s): one
/// fresh open until ready, one two-node open, one app open.
#[config_log::retcd_test]
fn m10_s2_c1_a_promote_after_a_full_restart_without_the_owner_takes_the_members_from_the_record() {
    let rt = runtime();
    let store: Arc<dyn ConfigStore> = Arc::new(config_testkit::MemStore::new());
    let dir = config_testkit::fs::temp_dir();
    written_and_closed(&rt, dir.path(), &store);
    let stored = || {
        let read = rt
            .block_on(store.get(config_core::GetRequest {
                key: Bytes::from(ControlKey::Partition(PartitionId(1)).encode()),
            }))
            .expect("get partitions/1")
            .record
            .expect("partitions/1");
        rdb_core::authority::partition::RecordMember::decode_all(&read.value)
    };
    let pinned = stored().expect("F1's commit wrote layout 4");
    assert_eq!(
        pinned.iter().map(|m| m.node.0).collect::<Vec<_>>(),
        vec![1, 2, 3],
        "{pinned:?}"
    );
    std::fs::remove_dir_all(dir.path().join("nodes").join("1")).expect("wipe node 1's copy");
    let mut nodes = open_node(&rt, dir.path(), &store, &[2, 3]).expect("nodes 2 and 3 open");

    let mut app = open_app(&rt, &store, nodes.links(), ClientId(2));
    let promoted = app
        .promote(NodeId(2), Some(NodeId(1)))
        .expect("the record pins the members");
    assert_eq!(
        (promoted.owner, promoted.prior_owner, promoted.dropped),
        (NodeId(2), NodeId(1), NodeId(1)),
        "{promoted:?}"
    );
    // Bug bash #64 leftover: the look the record overrides is not logged as a warning.
    let warned: Vec<_> = config_testkit::logs::lines_for_current_test(
        module_path!(),
        "m10_s2_c1_a_promote_after_a_full_restart_without_the_owner_takes_the_members_from_the_record",
    )
    .into_iter()
    .filter(|line| line["@m"] == "promote_members_unknown" && line["@l"] != "Debug")
    .collect();
    assert!(
        warned.is_empty(),
        "a promote that succeeds warns nothing: {warned:?}"
    );
    let after = stored().expect("the new owner's commit wrote layout 4 too");
    assert_eq!(
        after.iter().map(|m| m.node.0).collect::<Vec<_>>(),
        vec![2, 3],
        "the new configuration pins the two kept members: {after:?}"
    );
    // Node 2 adopts the new generation just after the commit; until then a put is refused
    // `UNAVAILABLE` with nothing sent, and its retry rule says to send again.
    let deadline = std::time::Instant::now() + crate::host::test_patience(Duration::from_secs(10));
    loop {
        match app.put(b"b", b"2", None) {
            Ok(_) => break,
            Err(refused)
                if refused.error.no_mutation
                    && matches!(
                        refused.error.kind,
                        ErrorKind::Unavailable | ErrorKind::ProtectionPaused
                    )
                    && std::time::Instant::now() < deadline =>
            {
                std::thread::sleep(Duration::from_millis(50));
            }
            Err(refused) => panic!("a put after the promote: {refused:?}"),
        }
    }
    // Bug bash #64 leftover: the node process that waited for node 1 since its open sees node 2
    // own the partition now, so its ready wait ends instead of asking node 1 forever.
    nodes
        .wait_ready(crate::host::test_patience(Duration::from_secs(5)))
        .expect("nodes 2 and 3 are ready once node 2 owns the partition");
    app.shutdown();
    nodes.shutdown();
}

/// Bug bash #64, ruling A-R426 M1 (row (b)): a promote that stops after its Fencing CAS keeps
/// the members in `partitions/1`. The first promote reaches nobody (`Unreachable`), so it stops
/// after it wrote `Fencing`; then node 1's copy is lost and nodes 2 and 3 restart with no
/// configuration. The re-run plans from the record's members and commits node 2. Cut: the
/// Fencing CAS writes layout 3 (`encode_with`), red (`Unconfigured`). Integration (~3 s): one
/// fresh open until ready, one stopped promote, one two-node open, one app open.
#[config_log::retcd_test]
fn bb_64_a_promote_stopped_after_fencing_keeps_the_members_for_the_re_run() {
    let rt = runtime();
    let store: Arc<dyn ConfigStore> = Arc::new(config_testkit::MemStore::new());
    let dir = config_testkit::fs::temp_dir();
    written_and_closed(&rt, dir.path(), &store);
    let before = partition_revision(&rt, &store);
    let ctx = admin::PromoteCtx {
        possible_loss: None,
        partition: PARTITION,
        owner_must_be_dead: false,
        look_within: Duration::from_secs(1),
        store: Arc::clone(&store),
        budgets: fast(),
        clock: crate::clock::HostClock::start(),
        to: NodeId(2),
        drop: Some(NodeId(1)),
        within: heal_within(&fast()),
        members: admin::members(),
        members_version: partition_version(&rt, &store),
        member_boot: Arc::new(|_| Some(BootId(1))),
        send: Arc::new(|node, _| Err(NodeStopped(node))),
    };
    let stopped = rt
        .block_on(admin::promote(ctx))
        .expect_err("node 2 is reached by nobody");
    assert!(
        matches!(stopped, admin::PromoteError::Unreachable { node: 2, .. }),
        "{stopped:?}"
    );
    assert!(
        partition_revision(&rt, &store) > before,
        "Fencing was written"
    );
    let read = rt
        .block_on(store.get(config_core::GetRequest {
            key: Bytes::from(ControlKey::Partition(PartitionId(1)).encode()),
        }))
        .expect("get partitions/1")
        .record
        .expect("partitions/1");
    let fencing = PartitionRecord::decode(&read.value).expect("a partition record");
    assert_eq!(
        fencing.lifecycle,
        rdb_core::authority::partition::PartitionLifecycle::Fencing
    );
    let kept = rdb_core::authority::partition::RecordMember::decode_all(&read.value)
        .expect("the Fencing CAS kept the members");
    assert_eq!(kept.len(), 3, "{kept:?}");

    std::fs::remove_dir_all(dir.path().join("nodes").join("1")).expect("wipe node 1's copy");
    let mut nodes = open_node(&rt, dir.path(), &store, &[2, 3]).expect("nodes 2 and 3 open");
    let mut app = open_app(&rt, &store, nodes.links(), ClientId(2));
    let promoted = app
        .promote(NodeId(2), Some(NodeId(1)))
        .expect("the re-run plans from the record");
    assert_eq!(
        (promoted.owner, promoted.dropped),
        (NodeId(2), NodeId(1)),
        "{promoted:?}"
    );
    app.shutdown();
    nodes.shutdown();
}

/// `partitions/1`'s `mod_revision`, read now.
fn partition_revision(rt: &tokio::runtime::Runtime, store: &Arc<dyn ConfigStore>) -> u64 {
    rt.block_on(store.get(config_core::GetRequest {
        key: Bytes::from(ControlKey::Partition(PartitionId(1)).encode()),
    }))
    .expect("get partitions/1")
    .record
    .expect("partitions/1")
    .mod_revision
}

/// A-R231(a), B1 case 1: after formation, node 2's process opens its own copy only. It is not
/// the owner `partitions/1` names, so it starts no heal; node 1's process heals.
/// Integration (~1 s): one fresh open until ready, one node-process open.
#[config_log::retcd_test]
fn m10_s2_a_non_owner_node_process_opens_its_copy_without_a_heal() {
    const METHOD: &str = "m10_s2_a_non_owner_node_process_opens_its_copy_without_a_heal";
    let rt = runtime();
    let store: Arc<dyn ConfigStore> = Arc::new(config_testkit::MemStore::new());
    let dir = config_testkit::fs::temp_dir();
    written_and_closed(&rt, dir.path(), &store);

    let mut db = open_node(&rt, dir.path(), &store, &[2]).expect("node 2's process opens");
    let running: Vec<NodeId> = lock(&db.nodes).iter().map(|handle| handle.node).collect();
    assert_eq!(running, vec![NodeId(2)], "it runs node 2 only");
    db.shutdown();
    let logged = messages(METHOD);
    assert!(
        logged.iter().any(|m| m == "db_open_not_owner"),
        "{logged:?}"
    );
    assert!(
        !logged.iter().any(|m| m == "db_heal_started"),
        "neither open heals: the first is fresh, the second is not the owner: {logged:?}"
    );
}

/// The lr up race (arch-s2 B1 case 2): node 3's process starts after the owner's reopen has
/// moved the database to generation 2 and the open counter marks it activated. Its copy still
/// holds only what came before, so it is behind, not stale: the open passes as joining, runs
/// node 3 without a heal, and logs `db_open_joining`. Cut: no joining branch, and this open is
/// refused `Stale` ("the open counter marks generation 2 activated").
/// Integration (~2 s): one fresh open until ready, one reopen until ready, one node-process
/// open.
#[config_log::retcd_test]
fn m10_s2_a_node_process_whose_copy_is_behind_an_activated_generation_joins() {
    const METHOD: &str = "m10_s2_a_node_process_whose_copy_is_behind_an_activated_generation_joins";
    let rt = runtime();
    let store: Arc<dyn ConfigStore> = Arc::new(config_testkit::MemStore::new());
    let dir = config_testkit::fs::temp_dir();
    written_and_closed(&rt, dir.path(), &store);
    let third = dir.path().join("nodes").join("3");
    let behind = config_testkit::fs::temp_dir();
    copy_dir(&third, behind.path());

    let mut db = open(&rt, dir.path(), &store).expect("the reopen");
    db.wait_ready(crate::host::test_patience(Duration::from_secs(10)))
        .expect("the reopen is ready");
    db.put(b"b", b"2", None).expect("a put at generation 2");
    db.shutdown();
    drop(db);
    let instance = marker(dir.path(), 1).expect("the copies are bound");
    let (count, _) = rt
        .block_on(admin::read_count(&*store, &instance))
        .expect("the counter");
    assert_eq!(
        (stored_generation(&rt, &store), count.activated),
        (Some(2), Generation(2)),
        "partitions/1 names generation 2 and the counter marks it activated"
    );

    std::fs::remove_dir_all(&third).expect("remove node 3's copy");
    copy_dir(behind.path(), &third);
    let mut db = open_node(&rt, dir.path(), &store, &[3]).expect("node 3's process joins");
    let running: Vec<NodeId> = lock(&db.nodes).iter().map(|handle| handle.node).collect();
    assert_eq!(running, vec![NodeId(3)], "it runs node 3 only");
    db.shutdown();
    let joined: Vec<_> = config_testkit::logs::lines_for_current_test(module_path!(), METHOD)
        .into_iter()
        .filter(|line| line["@m"] == "db_open_joining")
        .collect();
    assert_eq!(joined.len(), 1, "{joined:?}");
    assert_eq!(joined[0]["generation"], 2, "{joined:?}");
    let logged = messages(METHOD);
    assert!(
        !logged.iter().any(|m| m == "db_open_rolled_forward"),
        "a joining copy is not rolled forward: {logged:?}"
    );
}

/// #59 (A-R374, A-R418): the real-open twin of the simulator's
/// `m10_d3_a_copy_behind_two_writeless_reopens_catches_up` and the host's
/// `a_copy_that_missed_two_writeless_generations_links_the_newest_onto_its_own`. Node 3 is cut
/// off across two reopens that write nothing: its copy is kept as it was before them, as a
/// stopped process leaves it, and they move `partitions/1` to generation 3. It comes back
/// through a real open of its folder, three node processes on one `Links`, its own open
/// joining. Node 1 heals into generation 4. Node 3's inventory for generation 3 links 3 straight
/// onto the generation 1 it holds (`inventory_link_inherited from=1`, the host row's jump), and
/// it lands 4 on that. The write made before reads back, a new one lands, and node 3 holds it
/// durable in generation 4 with node 1's digest: nothing acknowledged is lost.
/// Integration (~10 s): one fresh open, two reopens until ready (~3 s each), three node opens
/// until ready.
#[config_log::retcd_test]
fn m10_s2_59_a_copy_behind_two_writeless_reopens_catches_up_through_a_real_open() {
    const METHOD: &str =
        "m10_s2_59_a_copy_behind_two_writeless_reopens_catches_up_through_a_real_open";
    let rt = runtime();
    let store: Arc<dyn ConfigStore> = Arc::new(config_testkit::MemStore::new());
    let dir = config_testkit::fs::temp_dir();
    let nodes_dir = dir.path().join("nodes");
    written_and_closed(&rt, dir.path(), &store);
    let third = nodes_dir.join("3");
    let cut_off = config_testkit::fs::temp_dir();
    copy_dir(&third, cut_off.path());

    for reopen in [2_u64, 3] {
        let mut db = open(&rt, dir.path(), &store).expect("a writeless reopen");
        db.wait_ready(crate::host::test_patience(Duration::from_secs(10)))
            .expect("the writeless reopen is ready");
        db.shutdown();
        drop(db);
        assert_eq!(
            stored_generation(&rt, &store),
            Some(reopen),
            "no write, one generation on"
        );
    }
    std::fs::remove_dir_all(&third).expect("remove node 3's copy");
    copy_dir(cut_off.path(), &third);

    let links = Links::new();
    let mut nodes: Vec<Db> = [1, 2, 3]
        .into_iter()
        .map(|node| {
            rt.block_on(Db::open_with(
                DbConfig {
                    links: Some(Arc::clone(&links)),
                    ..node_config(dir.path(), &[node])
                },
                Arc::clone(&store),
                rt.handle().clone(),
                fast(),
            ))
            .unwrap_or_else(|e| panic!("node {node}'s process opens: {e}"))
        })
        .collect();
    nodes[0]
        .wait_ready(crate::host::test_patience(Duration::from_secs(30)))
        .expect("node 1's process heals and is ready");
    reads_back_and_writes(&nodes[0], "node 1's process");
    let newest = Generation(stored_generation(&rt, &store).expect("partitions/1"));
    assert_eq!(newest, Generation(4), "the heal moved the database on once");
    let published = owner_status(&nodes[0], "node 1")
        .published
        .expect("node 1 publishes");
    assert_eq!(published.0, newest, "{published:?}");

    let deadline = std::time::Instant::now() + crate::host::test_patience(Duration::from_secs(10));
    loop {
        let held = nodes[2]
            .node_status()
            .into_iter()
            .find(|status| status.node == NodeId(3))
            .and_then(|status| status.holds);
        if held.is_some_and(|held| held.generation == newest && held.durable >= published.1 .0) {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "node 3 never caught up to {published:?}: {held:?}"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    for db in &mut nodes {
        db.shutdown();
    }
    drop(nodes);

    let joined: Vec<_> = config_testkit::logs::lines_for_current_test(module_path!(), METHOD)
        .into_iter()
        .filter(|line| line["@m"] == "db_open_joining")
        .collect();
    assert_eq!(joined.len(), 1, "node 3's open joins: {joined:?}");
    assert_eq!(joined[0]["generation"], 3, "{joined:?}");

    let owner = RocksEngine::open_existing(nodes_dir.join("1")).expect("node 1's copy");
    let caught = RocksEngine::open_existing(&third).expect("node 3's copy");
    assert_eq!(
        (
            caught
                .link(PARTITION, Generation(3))
                .map(|link| link.parent),
            caught.link(PARTITION, newest).map(|link| link.parent),
        ),
        (Some(Generation(1)), Some(Generation(3))),
        "node 3 links the newest generation it missed onto the generation 1 it held, skipping \
         2, and lands the heal's generation 4 on that"
    );
    assert_eq!(
        caught.durable(PARTITION, newest).0,
        published.1 .0,
        "node 3 holds the new write durable"
    );
    assert_eq!(
        digest_at(&caught, newest, published.1),
        digest_at(&owner, newest, published.1),
        "node 3 holds what node 1 holds"
    );
}

/// review-s2 F-009 (L3): a node process whose copy is staged into the generation `partitions/1`
/// names, and never switched in, does not hold that generation but is not behind it either: its
/// open never joins. It rolls the generation forward or is refused `Stale`, as the full open of
/// PR #60 F1 does. Node 2's copy is staged into generation 32 by a flatten cut short before its
/// switch (32 levels, built offline as that row builds them), and `partitions/1` names 32 with
/// node 1 as owner; node 2's process opens alone. Cut: the joining branch reads `behind`
/// through `serves()` (a staged copy left out), and the open logs `db_open_joining`, red.
/// Integration (~4 s): a fresh open, a reopen until ready, one node-process open.
#[cfg(debug_assertions)]
#[config_log::retcd_test]
fn m10_s2_f009_a_node_process_whose_copy_is_staged_into_the_generation_never_joins() {
    const METHOD: &str =
        "m10_s2_f009_a_node_process_whose_copy_is_staged_into_the_generation_never_joins";
    let rt = runtime();
    let store: Arc<dyn ConfigStore> = Arc::new(config_testkit::MemStore::new());
    let dir = config_testkit::fs::temp_dir();
    let nodes = dir.path().join("nodes");
    written_and_closed(&rt, dir.path(), &store);
    let mut db = open(&rt, dir.path(), &store).expect("the reopen to generation 2");
    db.wait_ready(crate::host::test_patience(Duration::from_secs(10)))
        .expect("generation 2 is ready");
    db.shutdown();
    drop(db);

    // Generations 3..=31 on every copy at generation 2's head; node 2 stages 32 and stops
    // before the switch.
    let (record, root, revision) = stored_root(&rt, &store);
    assert_eq!(record.generation, Generation(2), "{record:?}");
    let mut head = None;
    for n in 1..=3u32 {
        let mut engine =
            RocksEngine::open_existing(nodes.join(n.to_string())).expect("open a copy");
        let applied = Seq(engine.buffered_applied(PARTITION, Generation(2)).0);
        assert!(head.is_none_or(|head| head == applied), "copies differ");
        head = Some(applied);
        for to in 3..=31 {
            engine
                .inherit(PARTITION, Generation(to - 1), Generation(to), applied)
                .expect("link a level");
        }
        if n == 2 {
            engine.inject_fault(rdb_storage::InjectedFault::Switch);
            let cut = engine.inherit(PARTITION, Generation(31), Generation(32), applied);
            assert!(
                matches!(cut, Err(rdb_storage::InheritError::Storage(_))),
                "{cut:?}"
            );
            assert_eq!(
                engine.staging(PARTITION, Generation(32)),
                Some((Generation(31), applied))
            );
            assert!(engine.lineages().contains(&(PARTITION, Generation(32))));
        }
    }
    let head = head.expect("three copies");
    let digest = {
        let engine = RocksEngine::open_existing(nodes.join("1")).expect("node 1");
        digest_at(&engine, Generation(31), head)
    };
    let moved = PartitionRoot {
        base_seq: head,
        base_digest: digest,
        predecessor_generation: Generation(31),
        predecessor_cutoff: head,
        ..root
    };
    let record = PartitionRecord {
        generation: Generation(32),
        ..record
    };
    assert_eq!(
        record.owner,
        NodeId(1),
        "node 2 is not the owner: {record:?}"
    );
    rt.block_on(store.put(config_core::PutRequest {
        key: Bytes::from(ControlKey::Partition(PARTITION).encode()),
        value: record.encode_with(&moved),
        expected_mod_revision: Some(revision),
        dedup: None,
    }))
    .expect("move partitions/1 to generation 32");

    let opened = open_node(&rt, dir.path(), &store, &[2]);
    let answer = match opened {
        Ok(mut db) => {
            db.shutdown();
            "opened".to_owned()
        }
        Err(error @ OpenError::Stale { .. }) => error.to_string(),
        Err(other) => panic!("rolled forward or Stale, not: {other:?}"),
    };
    let logged = messages(METHOD);
    assert!(
        !logged.iter().any(|m| m == "db_open_joining"),
        "a staged copy is not behind: {answer}; {logged:?}"
    );
    assert!(
        answer != "opened" || logged.iter().any(|m| m == "db_open_rolled_forward"),
        "an open that passed rolled forward: {logged:?}"
    );
}

/// A-R231(a), M11: `DbConfig::local` names each node (1 to 8) at most once, and a `Db` that
/// runs no node needs `links`. Each is refused before anything opens. Unit (~10 ms).
#[config_log::retcd_test]
fn m10_s2_a_repeated_or_unknown_local_node_and_an_app_open_without_links_are_refused() {
    let rt = runtime();
    let store: Arc<dyn ConfigStore> = Arc::new(config_testkit::MemStore::new());
    let dir = config_testkit::fs::temp_dir();
    for nodes in [&[2, 2][..], &[9][..], &[0][..]] {
        match open_node(&rt, dir.path(), &store, nodes) {
            Err(OpenError::Config(text)) => assert!(
                text.contains("name each node at most once, each from 1 to 8"),
                "{nodes:?}: {text}"
            ),
            other => panic!("{nodes:?} is Config, not {:?}", other.map(|_| "Db")),
        }
    }
    let no_links = DbConfig {
        local: Vec::new(),
        ..config(dir.path())
    };
    match rt.block_on(Db::open_with(
        no_links,
        Arc::clone(&store),
        rt.handle().clone(),
        fast(),
    )) {
        Err(OpenError::Config(text)) => assert!(text.contains("set links"), "{text}"),
        other => panic!("no links is Config, not {:?}", other.map(|_| "Db")),
    }
    assert!(!dir.path().join("nodes").exists(), "nothing was created");
}

/// arch-s2 B1 case 1, A-R231(a), A-R232: after formation, three node processes, here three
/// `Db`s on one `Links`, each open only their own copy. Node 1's process is the owner and
/// heals; its heal pins nodes 2 and 3 at the boots their opens registered, so the trio is
/// ready, the write made before reads back, and new writes land, also from an app-only `Db`.
/// Integration (~2 s): one fresh open until ready, three node opens until ready.
#[config_log::retcd_test]
fn m10_s2_three_node_processes_on_one_folder_heal_and_serve() {
    const METHOD: &str = "m10_s2_three_node_processes_on_one_folder_heal_and_serve";
    let rt = runtime();
    let store: Arc<dyn ConfigStore> = Arc::new(config_testkit::MemStore::new());
    let dir = config_testkit::fs::temp_dir();
    written_and_closed(&rt, dir.path(), &store);

    let links = Links::new();
    let mut nodes: Vec<Db> = [1, 2, 3]
        .into_iter()
        .map(|node| {
            rt.block_on(Db::open_with(
                DbConfig {
                    links: Some(Arc::clone(&links)),
                    ..node_config(dir.path(), &[node])
                },
                Arc::clone(&store),
                rt.handle().clone(),
                fast(),
            ))
            .unwrap_or_else(|e| panic!("node {node}'s process opens: {e}"))
        })
        .collect();
    nodes[0]
        .wait_ready(crate::host::test_patience(Duration::from_secs(30)))
        .expect("node 1's process heals and is ready");
    reads_back_and_writes(&nodes[0], "node 1's process");

    // The boots node 1's heal pinned: each process registered its node at its own open's boot.
    for (at, db) in nodes.iter().enumerate() {
        let node = NodeId(u32::try_from(at + 1).expect("three"));
        assert_eq!(
            links.boot_of(node),
            Some(db.opened.base_boot),
            "node {}",
            node.0
        );
    }
    let mut app = open_app(&rt, &store, &links, ClientId(2));
    put_through_pauses(&app, b"c", b"3", "the app's put");
    assert_eq!(
        app.get(b"c").expect("get c").value.map(|(_, v)| v),
        Some(Bytes::from_static(b"3"))
    );
    app.shutdown();
    for db in &mut nodes {
        db.shutdown();
    }

    let heal = lock(&nodes[0].opened.heal).clone();
    assert!(
        matches!(heal, HealState::Handed(_)),
        "node 1's heal handed over: {heal:?}"
    );
    let started = messages(METHOD)
        .iter()
        .filter(|m| *m == "db_heal_started")
        .count();
    assert_eq!(started, 1, "one heal, by node 1's process");
    let logged = messages(METHOD);
    assert_eq!(
        logged.iter().filter(|m| *m == "db_open_not_owner").count(),
        2,
        "nodes 2 and 3 do not heal: {logged:?}"
    );
}

/// tester-s2 `lr up` race (ruling A-R271): node 1's process opens alone and its heal finds no
/// boot for nodes 2 and 3 within its window. It does not give up: it logs `heal_retry` and
/// tries again (that line is logged by the heal task, outside this row's log span), so when
/// nodes 2 and 3 open after the window, node 1 heals and is ready in the same open, with no
/// restart. Cut: one attempt only, and node 1's heal fails for good at the window.
/// Integration (~15 s): the heal's window is the grant budget plus a fixed 10 s
/// (`heal_within`), and the first attempt must run it out.
#[config_log::retcd_test]
fn m10_s2_a_node_whose_peers_start_after_the_heal_window_heals_without_a_restart() {
    const METHOD: &str =
        "m10_s2_a_node_whose_peers_start_after_the_heal_window_heals_without_a_restart";
    let rt = runtime();
    let store: Arc<dyn ConfigStore> = Arc::new(config_testkit::MemStore::new());
    let dir = config_testkit::fs::temp_dir();
    written_and_closed(&rt, dir.path(), &store);

    let links = Links::new();
    let open_one = |node: u32| {
        rt.block_on(Db::open_with(
            DbConfig {
                links: Some(Arc::clone(&links)),
                ..node_config(dir.path(), &[node])
            },
            Arc::clone(&store),
            rt.handle().clone(),
            fast(),
        ))
        .unwrap_or_else(|e| panic!("node {node}'s process opens: {e}"))
    };
    let mut one = open_one(1);
    // The heal starts at the end of the open, so the clock starts when the open returns. Past
    // the first attempt's window (the product's, not scaled) that attempt has found no boot
    // for nodes 2 and 3 and ended. The heal must still be running.
    let opened = std::time::Instant::now();
    let window = heal_within(&fast());
    while opened.elapsed() < window + Duration::from_secs(2) {
        let heal = lock(&one.opened.heal).clone();
        assert!(
            matches!(heal, HealState::Running),
            "node 1's heal gave up at {:?} (window {window:?}): {heal:?}",
            opened.elapsed()
        );
        std::thread::sleep(Duration::from_millis(100));
    }
    let mut late: Vec<Db> = [2, 3].into_iter().map(open_one).collect();
    one.wait_ready(crate::host::test_patience(Duration::from_secs(30)))
        .expect("node 1 heals once nodes 2 and 3 are up, without a restart");
    reads_back_and_writes(&one, "node 1's process");
    for db in &mut late {
        db.shutdown();
    }
    one.shutdown();

    let heal = lock(&one.opened.heal).clone();
    assert!(matches!(heal, HealState::Handed(_)), "{heal:?}");
    let logged = messages(METHOD);
    assert_eq!(
        logged.iter().filter(|m| *m == "db_open_not_owner").count(),
        2,
        "nodes 2 and 3 opened as copies: {logged:?}"
    );
}

/// R5 side fixes: node 1's process opens alone, so its heal waits for nodes 2 and 3 and logs
/// `heal_retry`. (1) That line lands in this row's own log file: the heal task runs in the span
/// of the open that started it, not untagged. (2) `wait_ready`'s time-out names what the heal
/// waits for, the `heal_retry` error, not only "none". Cuts: the heal task spawned without
/// `instrument`: no `heal_retry` in this row's file, red at the wait for it; `wait_ready`'s
/// `timed_out` leaves `heal_waiting` out: the text names no heal reason, red.
/// Integration (~16 s): the first attempt must run out the heal's window (`heal_within`).
#[config_log::retcd_test]
fn r5_a_waiting_heal_logs_in_its_open_and_wait_ready_names_why() {
    const METHOD: &str = "r5_a_waiting_heal_logs_in_its_open_and_wait_ready_names_why";
    let rt = runtime();
    let store: Arc<dyn ConfigStore> = Arc::new(config_testkit::MemStore::new());
    let dir = config_testkit::fs::temp_dir();
    written_and_closed(&rt, dir.path(), &store);
    let mut one = rt
        .block_on(Db::open_with(
            node_config(dir.path(), &[1]),
            Arc::clone(&store),
            rt.handle().clone(),
            fast(),
        ))
        .expect("node 1's process opens");
    let window = heal_within(&fast());
    let deadline =
        std::time::Instant::now() + crate::host::test_patience(window + Duration::from_secs(10));
    let retry = loop {
        let found = config_testkit::logs::lines_for_current_test(module_path!(), METHOD)
            .into_iter()
            .find(|line| line["@m"] == "heal_retry");
        if let Some(line) = found {
            break line;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "no heal_retry in this row's own log within {window:?} and patience"
        );
        std::thread::sleep(Duration::from_millis(100));
    };
    let reason = retry["error"].as_str().expect("heal_retry names its error");
    assert!(reason.contains("no link to node"), "{retry}");
    let timed_out = one
        .wait_ready(Duration::from_millis(300))
        .expect_err("node 1 cannot heal alone");
    assert!(
        matches!(timed_out, ReadyError::TimedOut { .. }),
        "{timed_out:?}"
    );
    let text = timed_out.to_string();
    assert!(
        text.contains(&format!("the reopen's heal is waiting: {reason}")),
        "{text}"
    );
    one.shutdown();
}

/// PR #181 review questions 1 and 2: node processes share one folder, each with its own
/// copy, so the OS boot marker is per copy (`nodes/<n>/os_boot`). After a reboot (copies on
/// `boot-a`, the OS on `boot-b`), owner node 1's process opens and dies before it is ready;
/// then node 3's process, which leads neither partition, is ready at once and records its own
/// copy's boot. Node 1's marker stays absent, so its next open is `Unknown` and waits for every
/// copy, never `Same`. Integration (~2 s): a fresh open, three node-process opens.
/// Cut: one marker for the whole folder, at `config.dir`: node 3's ready stamps it and node
/// 1's reopen reads `Same`, red.
#[config_log::retcd_test]
fn r5_o_a_node_that_leads_nothing_never_stamps_an_owners_os_boot() {
    let rt = runtime();
    let store: Arc<dyn ConfigStore> = Arc::new(config_testkit::MemStore::new());
    let dir = config_testkit::fs::temp_dir();
    let mut db = rt
        .block_on(Db::open_with(
            DbConfig {
                partitions: Some(2),
                ..config(dir.path())
            },
            Arc::clone(&store),
            rt.handle().clone(),
            fast(),
        ))
        .expect("the fresh open");
    db.wait_ready(crate::host::test_patience(Duration::from_secs(10)))
        .expect("the fresh open is ready");
    db.shutdown();
    drop(db);
    assert_eq!(admin::initial_owner(PartitionId(1)), NodeId(1));
    assert_eq!(admin::initial_owner(PartitionId(2)), NodeId(2));
    let copy = |node: u32| dir.path().join("nodes").join(node.to_string());
    let marker = |node: u32| copy(node).join(crate::os_boot::OS_BOOT_FILE);
    for node in 1..=3 {
        crate::os_boot::record(&copy(node), "boot-a").expect("the marker is written");
        crate::os_boot::inject(&copy(node), Ok("boot-b"));
    }

    let mut owner = open_node(&rt, dir.path(), &store, &[1]).expect("node 1's process opens");
    assert_eq!(
        owner.opened.os_boot.get(&NodeId(1)),
        Some(&crate::os_boot::OsBoot::Changed)
    );
    owner.shutdown();
    drop(owner);
    assert!(!marker(1).exists(), "a reboot removes node 1's marker");

    let mut third = open_node(&rt, dir.path(), &store, &[3]).expect("node 3's process opens");
    third
        .wait_ready(crate::host::test_patience(Duration::from_secs(5)))
        .expect("node 3 leads nothing, so it is ready at once");
    third.shutdown();
    drop(third);
    assert_eq!(
        std::fs::read_to_string(marker(3))
            .expect("node 3's marker")
            .trim(),
        "boot-b"
    );
    assert!(!marker(1).exists(), "node 3 never writes node 1's marker");
    assert!(
        !dir.path().join(crate::os_boot::OS_BOOT_FILE).exists(),
        "no folder-wide marker"
    );

    let mut owner = open_node(&rt, dir.path(), &store, &[1]).expect("node 1's process opens");
    assert_eq!(
        owner.opened.os_boot.get(&NodeId(1)),
        Some(&crate::os_boot::OsBoot::Unknown),
        "node 1 waits for every copy"
    );
    owner.shutdown();
}

// ---- S2-3 then a reopen (A-R256 follow-up, W5): the heal after a promote ----

/// A-R256 follow-up, arch-s2 B1/B2: after `admin promote 2`, the folder is closed and opened
/// again. `partitions/1` names node 2, so the reopen's heal clears node 2's grant alone, plans
/// node 2 primary and node 2 commits the next generation. Node 1's grant, frozen by the
/// promote, is left at the revision the promote wrote it: clearing it is refused (frozen), and
/// before this fix that refusal failed every reopen after a promote with `NotCleared` after
/// 13 s. The write made before the promote reads back and a new one lands.
/// Cuts: the heal clears node 1's grant first, as before: the reopen fails `NotCleared`. The plan
/// keeps node 1 primary: node 2 commits but never admits, and the reopen times out.
/// Integration (~5 s): a fresh open, a promote (waits out node 1's grant), one reopen.
#[config_log::retcd_test]
fn m10_s2_a_reopen_after_a_promote_heals_node_2_and_leaves_node_1s_grant_frozen() {
    let rt = runtime();
    let store: Arc<dyn ConfigStore> = Arc::new(config_testkit::MemStore::new());
    let dir = config_testkit::fs::temp_dir();
    let grant_1 = || {
        let found = rt
            .block_on(store.get(config_core::GetRequest {
                key: Bytes::from(ControlKey::Grant(crate::admin::OWNER).encode()),
            }))
            .expect("get grants/1")
            .record
            .expect("grants/1 is present");
        let record =
            rdb_core::authority::grant::GrantRecord::decode(&found.value).expect("a grant record");
        (found.mod_revision, record.frozen)
    };
    let mut db = open(&rt, dir.path(), &store).expect("the fresh open");
    db.wait_ready(crate::host::test_patience(Duration::from_secs(10)))
        .expect("the fresh open is ready");
    db.put(b"a", b"1", None).expect("a put");
    let promoted = db.promote(NodeId(2), None).expect("promote");
    let (frozen_at, frozen) = grant_1();
    assert!(frozen, "the promote froze grants/1");
    db.shutdown();

    let mut db = open(&rt, dir.path(), &store).expect("the reopen");
    db.wait_ready(crate::host::test_patience(Duration::from_secs(30)))
        .expect("the reopen after a promote is ready");
    assert!(
        matches!(db.heal_state(), HealState::Handed(_)),
        "{:?}",
        db.heal_state()
    );
    assert_eq!(
        db.route.owner(),
        NodeId(2),
        "the reopen's calls go to node 2"
    );
    let owner = db
        .node_status()
        .into_iter()
        .find(|status| status.node == NodeId(2))
        .expect("node 2 answers a status look");
    assert_eq!(owner.role, "primary", "{owner:?}");
    assert!(
        owner
            .recovered
            .is_some_and(|generation| generation > promoted.generation),
        "node 2 committed past the promote's {:?}: {owner:?}",
        promoted.generation
    );
    assert_eq!(
        grant_1(),
        (frozen_at, true),
        "the heal left node 1's frozen grant as the promote wrote it"
    );
    reads_back_and_writes(&db, "after the promote and a reopen");
    db.shutdown();
}

/// A-R253: a node that `Db::restart_node` starts again opens with the `DbConfig::storage` this
/// `Db` was opened with, not the engine's default. Each engine open logs the memtable budget it
/// asked RocksDB for, as `write_buffer_bytes_asked` on its `storage_open` line, so node 3's line
/// from the restart names the asked value, as its line from the first open did.
/// Integration (~1 s): one fresh open until ready, a put, one restart of node 3.
#[config_log::retcd_test]
fn m10_s2_a_restarted_node_keeps_the_write_buffer_this_db_was_opened_with() {
    const METHOD: &str = "m10_s2_a_restarted_node_keeps_the_write_buffer_this_db_was_opened_with";
    const ASKED: usize = 1 << 20;
    let node_3_opens = |dir: &Path| -> Vec<u64> {
        let node_3 = dir.join("nodes").join("3").display().to_string();
        config_testkit::logs::lines_for_current_test(module_path!(), METHOD)
            .into_iter()
            .filter(|line| line["@m"] == "storage_open" && line["path"] == node_3.as_str())
            .map(|line| {
                line["write_buffer_bytes_asked"]
                    .as_u64()
                    .expect("storage_open names the budget it asked for")
            })
            .collect()
    };
    let rt = runtime();
    let store: Arc<dyn ConfigStore> = Arc::new(config_testkit::MemStore::new());
    let dir = config_testkit::fs::temp_dir();
    let mut db = rt
        .block_on(Db::open_with(
            DbConfig {
                storage: crate::StorageOptions {
                    write_buffer_bytes: Some(ASKED),
                    memtable_budget_bytes: None,
                    block_cache_bytes: None,
                    ..StorageOptions::default()
                },
                ..config(dir.path())
            },
            Arc::clone(&store),
            rt.handle().clone(),
            fast(),
        ))
        .expect("the fresh open");
    db.wait_ready(crate::host::test_patience(Duration::from_secs(10)))
        .expect("ready");
    db.put(b"a", b"1", None).expect("a put");
    let before = node_3_opens(dir.path());
    assert_eq!(before, vec![ASKED as u64], "node 3's first open");

    assert_eq!(
        db.restart_node(NodeId(3)).expect("node 3 restarts"),
        BootId(2)
    );
    db.shutdown();
    assert_eq!(
        node_3_opens(dir.path()),
        vec![ASKED as u64, ASKED as u64],
        "node 3's restart asks for the budget this Db was opened with, not the 64 MiB default"
    );
}

/// A-R261 (scenario G, W7's walk `lr kill 1; lr promote 2`): an app-only `Db` promotes. Node 1
/// of the `Db` that runs the nodes is stopped; the app, which runs no node and reaches nodes 2
/// and 3 over the links, runs `promote 2`. It is answered: node 2 owns partition 1 at a newer
/// generation, node 1 is the one dropped, and the app's calls go to node 2.
/// Cut: `open_app` keeps no control store; the promote is refused before it starts.
/// Integration (~5 s): one fresh open until ready, a promote that waits node 1's grant out.
#[config_log::retcd_test]
fn m10_s2_g_an_app_only_db_promotes_node_2_while_node_1_is_stopped() {
    let rt = runtime();
    let store: Arc<dyn ConfigStore> = Arc::new(config_testkit::MemStore::new());
    let dir = config_testkit::fs::temp_dir();
    let mut nodes = open(&rt, dir.path(), &store).expect("the fresh open");
    nodes
        .wait_ready(crate::host::test_patience(Duration::from_secs(10)))
        .expect("the fresh open is ready");
    nodes.put(b"a", b"1", None).expect("a put");
    lock(&nodes.nodes)
        .iter_mut()
        .find(|handle| handle.node == crate::admin::OWNER)
        .expect("node 1 runs here")
        .stop();

    let mut app = open_app(&rt, &store, nodes.links(), ClientId(2));
    let promoted = app
        .promote(NodeId(2), None)
        .unwrap_or_else(|error| panic!("the app's promote is answered: {error}"));
    assert_eq!(
        (promoted.owner, promoted.prior_owner, promoted.dropped),
        (NodeId(2), crate::admin::OWNER, crate::admin::OWNER),
        "{promoted:?}"
    );
    assert!(promoted.generation > Generation(1), "{promoted:?}");
    assert_eq!(app.route.owner(), NodeId(2), "the app's calls go to node 2");
    app.shutdown();
    nodes.shutdown();
}

use rdb_core::contracts::event::KernelEvent;
use rdb_core::contracts::ids::{CorrelationId, PartitionId};

/// A promote's re-run, as the rows below drive it: `admin::promote` over `links` with this
/// `Db`'s budgets and clock, every `Routed` it sends kept in `sent` and posted on. Once the
/// fence has gone, both are posted again, as a re-run after a lost answer would send them.
fn promote_redelivering(
    rt: &tokio::runtime::Runtime,
    db: &Db,
    store: &Arc<dyn ConfigStore>,
    links: &Arc<Links>,
    sent: &Arc<Mutex<Vec<KernelEvent>>>,
) -> Result<admin::Promoted, admin::PromoteError> {
    let (send_links, boot_links, seen) = (Arc::clone(links), Arc::clone(links), Arc::clone(sent));
    let send = move |node: NodeId, msg: Msg| -> Result<(), NodeStopped> {
        let Msg::Routed {
            partition,
            correlation,
            kind,
        } = msg
        else {
            panic!("a promote sends Routed events only: {msg:?}");
        };
        let post = |kind: KernelEvent| {
            send_links
                .post(
                    node,
                    Msg::Routed {
                        partition,
                        correlation,
                        kind,
                    },
                )
                .map_err(|_| NodeStopped(node))
        };
        let mut seen = lock(&seen);
        seen.push(kind.clone());
        post(kind)?;
        if seen.len() == 2 {
            for kind in seen.clone() {
                post(kind)?;
            }
        }
        Ok(())
    };
    let ctx = admin::PromoteCtx {
        possible_loss: None,
        partition: PARTITION,
        owner_must_be_dead: false,
        look_within: Duration::from_secs(1),
        store: Arc::clone(store),
        budgets: fast(),
        clock: db.clock,
        to: NodeId(2),
        drop: None,
        within: heal_within(&fast()),
        members: admin::members(),
        // The fixed list is the live one here: nothing has reconfigured partition 1.
        members_version: partition_version(rt, store),
        member_boot: Arc::new(move |node| boot_links.boot_of(node)),
        send: Arc::new(send),
    };
    rt.block_on(admin::promote(ctx))
}

/// `partitions/1`'s `config_version`, read now.
fn partition_version(
    rt: &tokio::runtime::Runtime,
    store: &Arc<dyn ConfigStore>,
) -> rdb_core::contracts::ids::ConfigVersion {
    let read = rt
        .block_on(store.get(config_core::GetRequest {
            key: Bytes::from(ControlKey::Partition(PartitionId(1)).encode()),
        }))
        .expect("get partitions/1")
        .record
        .expect("partitions/1");
    PartitionRecord::decode(&read.value)
        .expect("a partition record")
        .config_version
}

/// `partitions/1`'s owner and generation, read now.
fn partition_owner(
    rt: &tokio::runtime::Runtime,
    store: &Arc<dyn ConfigStore>,
) -> (NodeId, Generation) {
    let read = rt
        .block_on(store.get(config_core::GetRequest {
            key: Bytes::from(ControlKey::Partition(PartitionId(1)).encode()),
        }))
        .expect("get partitions/1")
        .record
        .expect("partitions/1");
    let record = PartitionRecord::decode(&read.value).expect("a partition record");
    (record.owner, record.generation)
}

/// `partitions/1` and `grants/1` as a promote reads them: the record, its root, its revision,
/// and node 1's grant with its revision.
pub(super) fn partition_and_grant(
    rt: &tokio::runtime::Runtime,
    store: &Arc<dyn ConfigStore>,
) -> (
    PartitionRecord,
    PartitionRoot,
    u64,
    rdb_core::authority::grant::GrantRecord,
    u64,
) {
    let (record, root, _, revision, _, _) = rt
        .block_on(admin::read_partition(&**store, PARTITION))
        .expect("partitions/1");
    let grant = rt
        .block_on(store.get(config_core::GetRequest {
            key: Bytes::from(ControlKey::Grant(crate::admin::OWNER).encode()),
        }))
        .expect("get grants/1")
        .record
        .expect("grants/1");
    let held = rdb_core::authority::grant::GrantRecord::decode(&grant.value).expect("a grant");
    (record, root, revision, held, grant.mod_revision)
}

/// A plan over `record` and `root` for `members`, as a promote builds one: config version + 1,
/// node 2's boot in the authority view.
fn plan_over(
    db: &Db,
    (record, root): (&PartitionRecord, &PartitionRoot),
    members: Vec<rdb_core::contracts::membership::Member>,
) -> rdb_core::contracts::recovery::RecoveryPlan {
    use rdb_core::contracts::authority::Lineage;
    use rdb_core::contracts::recovery::LineageAnchor;
    let anchor = LineageAnchor {
        lineage: Lineage {
            partition: PARTITION,
            generation: record.generation,
            owner_epoch: record.owner_epoch,
        },
        base_seq: root.base_seq,
        base_digest: root.base_digest,
    };
    admin::recovery_plan(
        anchor,
        rdb_core::contracts::ids::ConfigVersion(record.config_version.0 + 1),
        members,
        db.links().boot_of(NodeId(2)).expect("node 2 runs"),
        rdb_core::contracts::ids::GrantId(1),
        rdb_core::contracts::ids::AuthorityGeneration(1),
        rdb_core::contracts::recovery::PriorRecord::fresh(),
    )
}

/// A-R447: store `plan` create-only where the promote that fenced at `revision` stores its own.
fn store_plan_at(
    rt: &tokio::runtime::Runtime,
    store: &Arc<dyn ConfigStore>,
    revision: u64,
    plan: &rdb_core::contracts::recovery::RecoveryPlan,
) {
    let key = admin::promote_operation(rdb_core::contracts::ids::Revision(revision))
        .expect("in range")
        .encode();
    let written = rt
        .block_on(store.put(config_core::PutRequest {
            key: Bytes::from(key),
            value: admin::encode_promote_plan(plan),
            expected_mod_revision: Some(0),
            dedup: None,
        }))
        .expect("put the stored plan");
    assert_eq!(written.outcome, config_core::MutationOutcome::Applied);
}

/// The plan stored for the promote that fenced at `revision`, read now.
fn stored_plan_at(
    rt: &tokio::runtime::Runtime,
    store: &Arc<dyn ConfigStore>,
    revision: u64,
) -> Option<rdb_core::contracts::recovery::RecoveryPlan> {
    let key = admin::promote_operation(rdb_core::contracts::ids::Revision(revision))
        .expect("in range")
        .encode();
    rt.block_on(store.get(config_core::GetRequest {
        key: Bytes::from(key),
    }))
    .expect("get the stored plan")
    .record
    .map(|found| admin::decode_promote_plan(&found.value).expect("a stored plan"))
}

/// A-R446 rows: route node 2 `plan` and `fence` as a promote sends them, then wait until node 2
/// logs `routed_fence_refused` or `partitions/1` leaves `revision`. Answers the reasons node 2
/// logged, and `partitions/1`'s revision and owner after.
fn route_fence_to_node_2(
    rt: &tokio::runtime::Runtime,
    db: &Db,
    store: &Arc<dyn ConfigStore>,
    method: &str,
    plan: rdb_core::contracts::recovery::RecoveryPlan,
    fence: rdb_core::contracts::authority::FencingProof,
) -> (Vec<String>, u64, NodeId) {
    use rdb_core::contracts::recovery::RecoveryEvent;
    let revision = fence.control_revision.0;
    for event in [
        RecoveryEvent::Plan(Box::new(plan)),
        RecoveryEvent::FenceProven(Box::new(fence)),
    ] {
        db.links()
            .post(
                NodeId(2),
                Msg::Routed {
                    partition: PARTITION,
                    correlation: CorrelationId(9),
                    kind: KernelEvent::Recovery(event),
                },
            )
            .expect("node 2 runs");
    }
    let refused = || -> Vec<String> {
        config_testkit::logs::lines_for_current_test(module_path!(), method)
            .into_iter()
            .filter(|line| line["@m"] == "routed_fence_refused" && line["node"] == 2)
            .map(|line| line["reason"].as_str().unwrap_or_default().to_owned())
            .collect()
    };
    let deadline = std::time::Instant::now() + crate::host::test_patience(Duration::from_secs(10));
    loop {
        let (now, _, at, ..) = partition_and_grant(rt, store);
        let reasons = refused();
        if !reasons.is_empty() || at != revision || std::time::Instant::now() >= deadline {
            return (reasons, at, now.owner);
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// A-R446 (PR #63 review, option (b)): a fence an app made up is refused by the node it is routed
/// to. `partitions/1` is `Serving` and node 1's grant is live and not frozen. A plan for node 2
/// and a `FenceProven` naming that grant, at `partitions/1`'s own revision, are routed to node 2
/// as a promote sends them. Node 2 logs `routed_fence_refused{reason=not_fencing}`, F1 never
/// sees the proof, and `partitions/1` keeps its revision and still names node 1: no CAS.
/// Cut: the `Routed` arm pushes a `FenceProven` without binding it: no refusal, red.
/// Integration (~2 s): one fresh open until ready, a put, the routed pair.
#[config_log::retcd_test]
fn m10_s2_r446_a_made_up_fence_over_a_live_grant_is_refused_and_nothing_is_written() {
    const METHOD: &str =
        "m10_s2_r446_a_made_up_fence_over_a_live_grant_is_refused_and_nothing_is_written";
    let rt = runtime();
    let store: Arc<dyn ConfigStore> = Arc::new(config_testkit::MemStore::new());
    let dir = config_testkit::fs::temp_dir();
    let mut db = open(&rt, dir.path(), &store).expect("the fresh open");
    db.wait_ready(crate::host::test_patience(Duration::from_secs(10)))
        .expect("ready");
    db.put(b"a", b"1", None).expect("a put");
    let (record, root, revision, grant, _) = partition_and_grant(&rt, &store);
    assert_eq!(
        (record.lifecycle, grant.frozen),
        (
            rdb_core::authority::partition::PartitionLifecycle::Serving,
            false
        ),
        "the setup: node 1 serves on a live grant"
    );
    let fence = rdb_core::contracts::authority::FencingProof {
        partition: PARTITION,
        prior_generation: record.generation,
        prior_owner_epoch: record.owner_epoch,
        prior_grant_id: grant.grant,
        prior_boot_id: root.owner_boot,
        revocation: rdb_core::contracts::authority::Revocation::ExpiryProven {
            frozen_expiry_utc_ms: grant.expiry_utc_ms,
            authority_utc_ms: grant.expiry_utc_ms + 1,
            authority_tick: db.clock.now(),
            epsilon_ms: 0,
            delta_ms: 0,
        },
        control_revision: rdb_core::contracts::ids::Revision(revision),
        decision_tick: db.clock.now(),
    };
    let (reasons, after, owner) = route_fence_to_node_2(
        &rt,
        &db,
        &store,
        METHOD,
        plan_over(&db, (&record, &root), admin::members()),
        fence,
    );
    assert_eq!(reasons, ["not_fencing"], "node 2 refused the made-up fence");
    assert_eq!(
        (after, owner),
        (revision, crate::admin::OWNER),
        "partitions/1 unchanged"
    );
    db.put(b"b", b"2", None).expect("node 1 still takes writes");
    db.shutdown();
}

/// A-R446 clause 2: a fence over a `Fencing` record and a frozen grant whose expiry is not yet
/// proven past is refused too. The row writes `Fencing` and freezes node 1's grant with an
/// expiry 10 minutes ahead, as a promote's steps 3 and 4 would on a slow clock, then routes the
/// pair at the `Fencing` revision. Node 2 logs `routed_fence_refused{reason=expiry_not_proven}`
/// and `partitions/1` keeps that revision.
/// Cut: `bind_routed_fence` skips the expiry check: node 2 binds it, red.
/// Integration (~2 s): one fresh open until ready, two CASes, the routed pair.
#[config_log::retcd_test]
fn m10_s2_r446_a_fence_before_the_frozen_grant_is_proven_expired_is_refused() {
    const METHOD: &str = "m10_s2_r446_a_fence_before_the_frozen_grant_is_proven_expired_is_refused";
    let rt = runtime();
    let store: Arc<dyn ConfigStore> = Arc::new(config_testkit::MemStore::new());
    let dir = config_testkit::fs::temp_dir();
    let mut db = open(&rt, dir.path(), &store).expect("the fresh open");
    db.wait_ready(crate::host::test_patience(Duration::from_secs(10)))
        .expect("ready");
    let put = |key: ControlKey, value: Bytes, revision: u64| {
        rt.block_on(store.put(config_core::PutRequest {
            key: Bytes::from(key.encode()),
            value,
            expected_mod_revision: Some(revision),
            dedup: None,
        }))
        .map(|answer| answer.outcome == config_core::MutationOutcome::Applied)
        .unwrap_or(false)
    };
    let (record, root, revision, ..) = partition_and_grant(&rt, &store);
    let fencing = PartitionRecord {
        lifecycle: rdb_core::authority::partition::PartitionLifecycle::Fencing,
        ..record
    };
    assert!(
        put(
            ControlKey::Partition(PARTITION),
            fencing.encode_with(&root),
            revision
        ),
        "the Fencing write"
    );
    // A renewal can land between the read and the freeze, as for a promote: read again.
    let ahead = i64::try_from(db.clock.now().0).expect("a tick fits") + 600_000;
    let frozen = (0..20).find_map(|_| {
        let (.., grant, at) = partition_and_grant(&rt, &store);
        let frozen = rdb_core::authority::grant::GrantRecord {
            frozen: true,
            expiry_utc_ms: ahead,
            ..grant
        };
        put(ControlKey::Grant(crate::admin::OWNER), frozen.encode(), at).then_some(frozen)
    });
    let frozen = frozen.expect("the freeze lands within 20 tries");
    let (record, root, revision, ..) = partition_and_grant(&rt, &store);
    let fence = rdb_core::contracts::authority::FencingProof {
        partition: PARTITION,
        prior_generation: record.generation,
        prior_owner_epoch: record.owner_epoch,
        prior_grant_id: frozen.grant,
        prior_boot_id: root.owner_boot,
        revocation: rdb_core::contracts::authority::Revocation::ExpiryProven {
            frozen_expiry_utc_ms: ahead,
            authority_utc_ms: ahead + 1,
            authority_tick: db.clock.now(),
            epsilon_ms: 0,
            delta_ms: 0,
        },
        control_revision: rdb_core::contracts::ids::Revision(revision),
        decision_tick: db.clock.now(),
    };
    let (reasons, after, owner) = route_fence_to_node_2(
        &rt,
        &db,
        &store,
        METHOD,
        plan_over(&db, (&record, &root), admin::members()),
        fence,
    );
    assert_eq!(
        reasons,
        ["expiry_not_proven"],
        "node 2 refused the early fence"
    );
    assert_eq!(
        (after, owner),
        (revision, crate::admin::OWNER),
        "partitions/1 unchanged"
    );
    db.shutdown();
}

/// A-R446b (critic-63 M2): a true fence that a node's clock proves only a little after the
/// promoter's did is bound and committed, through the host. The row writes `Fencing` and freezes
/// node 1's grant with an expiry that node 2's clock proves past about 190 ms after the freeze,
/// inside the 2ε (200 ms) a node may lag a promoter by, stores the plan at `operations/` as a
/// promote does (A-R447), then routes the pair. Node 2 refuses nothing, binds once and commits:
/// `partitions/1` moves one generation on (the helper's plan keeps node 1 primary, so the owner
/// it names stays node 1).
///
/// Outcome only, so no wall-clock luck is needed: whether node 2's first check lands inside
/// those 190 ms is up to scheduling. If it does, node 2 logs `routed_fence_recheck` and then
/// `routed_fence_bound{rechecked=true}`; if it is late, one `routed_fence_bound{rechecked=false}`.
/// Both pass. The re-check itself is pinned by the unit rows `routed_fence::m10_s2_r446b_*`,
/// which fix the shortfall.
/// Cuts: the `Routed` arm pushes the fence unbound: no `routed_fence_bound`, red on every run.
/// The re-check branch removed: `routed_fence_refused{expiry_not_proven}`, red whenever the first
/// check is early.
/// Integration (~2 s): one fresh open until ready, two CASes, the routed pair.
#[config_log::retcd_test]
fn m10_s2_r446b_a_fence_a_node_proves_within_two_epsilon_is_bound_and_committed() {
    const METHOD: &str =
        "m10_s2_r446b_a_fence_a_node_proves_within_two_epsilon_is_bound_and_committed";
    let rt = runtime();
    let store: Arc<dyn ConfigStore> = Arc::new(config_testkit::MemStore::new());
    let dir = config_testkit::fs::temp_dir();
    let mut db = open(&rt, dir.path(), &store).expect("the fresh open");
    db.wait_ready(crate::host::test_patience(Duration::from_secs(10)))
        .expect("ready");
    let put = |key: ControlKey, value: Bytes, revision: u64| {
        rt.block_on(store.put(config_core::PutRequest {
            key: Bytes::from(key.encode()),
            value,
            expected_mod_revision: Some(revision),
            dedup: None,
        }))
        .map(|answer| answer.outcome == config_core::MutationOutcome::Applied)
        .unwrap_or(false)
    };
    let (record, root, revision, ..) = partition_and_grant(&rt, &store);
    let fencing = PartitionRecord {
        lifecycle: rdb_core::authority::partition::PartitionLifecycle::Fencing,
        ..record
    };
    assert!(
        put(
            ControlKey::Partition(PARTITION),
            fencing.encode_with(&root),
            revision
        ),
        "the Fencing write"
    );
    let budgets = crate::host::test_budgets();
    let edge = i64::try_from(budgets.clock_error_millis + budgets.dispatch_margin_millis + 1)
        .expect("fits");
    let short_of_proven_now =
        |short: i64| i64::try_from(db.clock.now().0).expect("a tick fits") - edge + short;
    // A renewal can land between the read and the freeze, as for a promote: read again.
    let frozen = (0..20).find_map(|_| {
        let (.., grant, at) = partition_and_grant(&rt, &store);
        let frozen = rdb_core::authority::grant::GrantRecord {
            frozen: true,
            expiry_utc_ms: short_of_proven_now(190),
            ..grant
        };
        put(ControlKey::Grant(crate::admin::OWNER), frozen.encode(), at).then_some(frozen)
    });
    let frozen = frozen.expect("the freeze lands within 20 tries");
    let (record, root, revision, ..) = partition_and_grant(&rt, &store);
    let fence = rdb_core::contracts::authority::FencingProof {
        partition: PARTITION,
        prior_generation: record.generation,
        prior_owner_epoch: record.owner_epoch,
        prior_grant_id: frozen.grant,
        prior_boot_id: root.owner_boot,
        revocation: rdb_core::contracts::authority::Revocation::ExpiryProven {
            frozen_expiry_utc_ms: frozen.expiry_utc_ms,
            authority_utc_ms: frozen.expiry_utc_ms + edge,
            authority_tick: db.clock.now(),
            epsilon_ms: 100,
            delta_ms: 100,
        },
        control_revision: rdb_core::contracts::ids::Revision(revision),
        decision_tick: db.clock.now(),
    };
    // A-R447: the promote that fenced at `revision` stored its plan, as a real one does.
    let plan = plan_over(&db, (&record, &root), admin::members());
    store_plan_at(&rt, &store, revision, &plan);
    let (reasons, after, _) = route_fence_to_node_2(&rt, &db, &store, METHOD, plan, fence);
    assert!(reasons.is_empty(), "node 2 refused: {reasons:?}");
    let (_, generation) = partition_owner(&rt, &store);
    assert!(
        after != revision && generation.0 == record.generation.0 + 1,
        "node 2 committed: partitions/1 at {after}, generation {}",
        generation.0
    );
    let seen: Vec<(String, bool)> =
        config_testkit::logs::lines_for_current_test(module_path!(), METHOD)
            .into_iter()
            .filter(|line| line["node"] == 2)
            .filter(|line| {
                [
                    "routed_fence_recheck",
                    "routed_fence_bound",
                    "routed_fence_refused",
                ]
                .iter()
                .any(|message| line["@m"] == *message)
            })
            .map(|line| {
                (
                    line["@m"].as_str().unwrap_or_default().to_owned(),
                    line["rechecked"].as_bool().unwrap_or(false),
                )
            })
            .collect();
    let bound = |rechecked: bool| ("routed_fence_bound".to_owned(), rechecked);
    let recheck = ("routed_fence_recheck".to_owned(), false);
    assert!(
        seen == [bound(false)] || seen == [recheck, bound(true)],
        "one bind, after at most one re-check: {seen:?}"
    );
    db.shutdown();
}

/// Members as a promote keeps them: `kept` in order, the first primary, every node at the boot
/// it runs (or ran) at.
fn kept_members(
    kept: &[NodeId],
    boot: impl Fn(NodeId) -> BootId,
) -> Vec<rdb_core::contracts::membership::Member> {
    use rdb_core::contracts::ids::ReplicaRole;
    admin::members()
        .into_iter()
        .filter(|member| kept.contains(&member.node))
        .map(|member| rdb_core::contracts::membership::Member {
            role: if member.node == kept[0] {
                ReplicaRole::Primary
            } else {
                ReplicaRole::RegularSecondary
            },
            boot: boot(member.node),
            ..member
        })
        .collect()
}

/// The nodes node 2 holds partition 1's newest configuration over, sorted.
fn pinned_on_node_2(db: &Db) -> Vec<u32> {
    let mut nodes: Vec<u32> = db
        .node_status()
        .into_iter()
        .find(|status| status.node == NodeId(2))
        .expect("node 2 answers a look")
        .pinned
        .iter()
        .map(|member| member.node.0)
        .collect();
    nodes.sort_unstable();
    nodes
}

/// A-R447 (issue #70, Revobot r3 C-01), row R2: a stalled promote, finished by an app that
/// chooses its own members, commits the plan the promoter stored, not the app's. Built by hand
/// so node 2 has heard nothing from the promoter (critic-63 M1): node 1 is stopped,
/// `partitions/1` is `Fencing` and node 1's grant frozen and long expired, as a promote's steps
/// 3 to 5 leave them. A second app then routes node 2 its own plan (node 2 and node 1, so node
/// 3 is left out) with a fence that is true.
/// 1. No plan stored yet (the promote stalled before step 6): node 2 logs
///    `routed_fence_refused{plan_absent}`, and `partitions/1` keeps its revision and owner.
/// 2. The promoter's plan (node 2 and node 3, node 1 dropped) stored at that revision, and the
///    app's pair routed again: node 2 commits one generation on, owns partition 1, and holds
///    nodes 2 and 3, never 1 and 2.
/// Cut: the `Routed` arm pushes the routed plan and the bind pushes only the proof (as before
/// A-R447): node 2 holds the app's plan when (2)'s fence binds, and commits nodes 1 and 2,
/// red. The plan_absent refusal skipped (the proof pushed alone): (1) logs no refusal, red.
/// Integration (~4 s): one fresh open until ready, a put, two CASes, a stored plan, two routes.
#[config_log::retcd_test]
fn m10_s2_r447_a_stalled_promote_finished_by_another_app_commits_only_the_stored_plan() {
    const METHOD: &str =
        "m10_s2_r447_a_stalled_promote_finished_by_another_app_commits_only_the_stored_plan";
    let rt = runtime();
    let store: Arc<dyn ConfigStore> = Arc::new(config_testkit::MemStore::new());
    let dir = config_testkit::fs::temp_dir();
    let mut db = open(&rt, dir.path(), &store).expect("the fresh open");
    let patience = crate::host::test_patience(Duration::from_secs(10));
    db.wait_ready(patience).expect("ready");
    db.put(b"a", b"1", None).expect("a put");
    let boots: Vec<(NodeId, BootId)> = [crate::admin::OWNER, NodeId(2), NodeId(3)]
        .into_iter()
        .map(|node| (node, db.links().boot_of(node).expect("runs")))
        .collect();
    let boot = |node: NodeId| {
        boots
            .iter()
            .find(|(at, _)| *at == node)
            .map(|(_, boot)| *boot)
            .expect("a member")
    };
    lock(&db.nodes)
        .iter_mut()
        .find(|handle| handle.node == crate::admin::OWNER)
        .expect("node 1 runs here")
        .stop();
    let put = |key: ControlKey, value: Bytes, revision: u64| {
        rt.block_on(store.put(config_core::PutRequest {
            key: Bytes::from(key.encode()),
            value,
            expected_mod_revision: Some(revision),
            dedup: None,
        }))
        .map(|answer| answer.outcome == config_core::MutationOutcome::Applied)
        .unwrap_or(false)
    };
    let (record, root, revision, ..) = partition_and_grant(&rt, &store);
    let fencing = PartitionRecord {
        lifecycle: rdb_core::authority::partition::PartitionLifecycle::Fencing,
        ..record
    };
    assert!(
        put(
            ControlKey::Partition(PARTITION),
            fencing.encode_with(&root),
            revision
        ),
        "the Fencing write"
    );
    let budgets = crate::host::test_budgets();
    let edge = i64::try_from(budgets.clock_error_millis + budgets.dispatch_margin_millis + 1)
        .expect("fits");
    let expired = i64::try_from(db.clock.now().0).expect("a tick fits") - 60_000;
    let frozen = (0..20).find_map(|_| {
        let (.., grant, at) = partition_and_grant(&rt, &store);
        let frozen = rdb_core::authority::grant::GrantRecord {
            frozen: true,
            expiry_utc_ms: expired,
            ..grant
        };
        put(ControlKey::Grant(crate::admin::OWNER), frozen.encode(), at).then_some(frozen)
    });
    let frozen = frozen.expect("the freeze lands within 20 tries");
    let (record, root, revision, ..) = partition_and_grant(&rt, &store);
    let fence = rdb_core::contracts::authority::FencingProof {
        partition: PARTITION,
        prior_generation: record.generation,
        prior_owner_epoch: record.owner_epoch,
        prior_grant_id: frozen.grant,
        prior_boot_id: root.owner_boot,
        revocation: rdb_core::contracts::authority::Revocation::ExpiryProven {
            frozen_expiry_utc_ms: expired,
            authority_utc_ms: expired + edge,
            authority_tick: db.clock.now(),
            epsilon_ms: 100,
            delta_ms: 100,
        },
        control_revision: rdb_core::contracts::ids::Revision(revision),
        decision_tick: db.clock.now(),
    };
    let apps = plan_over(
        &db,
        (&record, &root),
        kept_members(&[NodeId(2), crate::admin::OWNER], boot),
    );

    // 1. Stalled before step 6: nothing stored.
    let (reasons, after, owner) =
        route_fence_to_node_2(&rt, &db, &store, METHOD, apps.clone(), fence.clone());
    assert_eq!(reasons, ["plan_absent"], "node 2 refused the fence");
    assert_eq!(
        (after, owner),
        (revision, crate::admin::OWNER),
        "partitions/1 unchanged"
    );

    // 2. The promoter's plan stored at its revision.
    let stored = plan_over(
        &db,
        (&record, &root),
        kept_members(&[NodeId(2), NodeId(3)], boot),
    );
    store_plan_at(&rt, &store, revision, &stored);
    route_fence_to_node_2(&rt, &db, &store, METHOD, apps, fence);
    let deadline = std::time::Instant::now() + patience;
    let generation = loop {
        let (owner, generation) = partition_owner(&rt, &store);
        if owner == NodeId(2) && generation.0 == record.generation.0 + 1 {
            break generation;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "node 2 did not commit within {patience:?}: owner {}, generation {}",
            owner.0,
            generation.0
        );
        std::thread::sleep(Duration::from_millis(50));
    };
    let deadline = std::time::Instant::now() + patience;
    while pinned_on_node_2(&db) != [2, 3] && std::time::Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(50));
    }
    assert_eq!(
        pinned_on_node_2(&db),
        [2, 3],
        "node 2 committed the stored plan at generation {}, not the app's",
        generation.0
    );
    db.shutdown();
}

/// A-R447 row R3: a promote that stopped after storing its plan, then `promote 2 --drop 3`. The
/// re-run fences again at a revision of its own, stores its own plan there, and commits it:
/// node 2 owns partition 1 over nodes 1 and 2. Each run's plan is at its own revision. This
/// is also #66's `admin promote N --drop M` path, and an app-only `Db` runs it (A-R261).
/// Cut: step 3 skips the CAS when `partitions/1` is already `Fencing` (as before A-R447): the
/// re-run's create meets the first run's plan at the old revision and is refused, red.
/// Integration (~10 s): one fresh open, a promote that waits node 1's grant out and cannot
/// reach node 2, and the re-run.
#[config_log::retcd_test]
fn m10_s2_r447_a_rerun_with_another_drop_fences_at_its_own_revision_and_commits_its_own_plan() {
    let rt = runtime();
    let store: Arc<dyn ConfigStore> = Arc::new(config_testkit::MemStore::new());
    let dir = config_testkit::fs::temp_dir();
    let mut nodes = open(&rt, dir.path(), &store).expect("the fresh open");
    nodes
        .wait_ready(crate::host::test_patience(Duration::from_secs(10)))
        .expect("the fresh open is ready");
    nodes.put(b"a", b"1", None).expect("a put");

    let boot_links = Arc::clone(nodes.links());
    let stopped = admin::PromoteCtx {
        possible_loss: None,
        partition: PARTITION,
        owner_must_be_dead: false,
        look_within: Duration::from_secs(1),
        store: Arc::clone(&store),
        budgets: fast(),
        clock: nodes.clock,
        to: NodeId(2),
        drop: None,
        within: heal_within(&fast()),
        members: admin::members(),
        members_version: partition_version(&rt, &store),
        member_boot: Arc::new(move |node| boot_links.boot_of(node)),
        send: Arc::new(|node, _| Err(NodeStopped(node))),
    };
    let refused = rt
        .block_on(admin::promote(stopped))
        .expect_err("node 2 is not reached");
    assert!(
        matches!(refused, admin::PromoteError::Unreachable { node: 2, .. }),
        "{refused:?}"
    );
    let (_, _, first, ..) = partition_and_grant(&rt, &store);
    let kept = |plan: Option<rdb_core::contracts::recovery::RecoveryPlan>| -> Vec<u32> {
        plan.expect("a stored plan")
            .config
            .members
            .iter()
            .map(|member| member.node.0)
            .collect()
    };
    assert_eq!(kept(stored_plan_at(&rt, &store, first)), [2, 3]);

    let mut app = open_app(&rt, &store, nodes.links(), ClientId(2));
    let promoted = app
        .promote(NodeId(2), Some(NodeId(3)))
        .unwrap_or_else(|error| panic!("the re-run is answered: {error}"));
    assert_eq!(
        (promoted.owner, promoted.dropped),
        (NodeId(2), NodeId(3)),
        "{promoted:?}"
    );
    // A-R448: the answer names the commit's revision, after this run's own `Fencing` write,
    // which keyed the newest stored plan.
    let plans = rt
        .block_on(store.list(config_core::ListRequest {
            prefix: Bytes::from_static(b"operations/"),
            max_items: 0,
            max_bytes: 0,
        }))
        .expect("list the stored plans")
        .records;
    let newest = plans.last().expect("the re-run's stored plan");
    assert!(
        plans.len() == 2 && promoted.control_revision.0 > newest.mod_revision,
        "the commit is after the re-run's own plan: {promoted:?}, {} plans",
        plans.len()
    );
    assert_eq!(
        kept(Some(
            admin::decode_promote_plan(&newest.value).expect("a stored plan")
        )),
        [1, 2]
    );
    assert_eq!(kept(stored_plan_at(&rt, &store, first)), [2, 3], "kept");
    let deadline = std::time::Instant::now() + crate::host::test_patience(Duration::from_secs(10));
    while pinned_on_node_2(&nodes) != [1, 2] && std::time::Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(50));
    }
    assert_eq!(pinned_on_node_2(&nodes), [1, 2], "node 3 dropped");
    app.shutdown();
    nodes.shutdown();
}

/// A-R265/A-R266 (W7's walk G, condition 3): a promote that cannot reach node 2 is refused
/// `UNAVAILABLE`, and says to promote again. Since review-s2 F-004 (A-R412) it is refused before
/// it writes: it reads node 2's roles first, and node 2 does not answer. The refusal after a
/// write is pinned in `admin`'s own rows. Node 2 then runs again, and the re-run
/// finishes: node 2 owns partition 1 one generation on. Its plan and fence reach node 2 twice in
/// the re-run, as a re-run after a lost answer sends them, and once more after the commit. Node 2
/// steps all six without a fault and commits one generation, not two, and a put lands on it.
/// Cut: the re-run posts each event once (no re-delivery); node 2 logs four, not six, red.
/// Integration (~19 s): one fresh open, two promotes that each wait node 1's grant out.
#[config_log::retcd_test]
fn m10_s2_a_promote_that_could_not_reach_node_2_finishes_when_run_again_and_redelivery_is_a_no_op()
{
    const METHOD: &str = "m10_s2_a_promote_that_could_not_reach_node_2_finishes_when_run_again_and_redelivery_is_a_no_op";
    let rt = runtime();
    let store: Arc<dyn ConfigStore> = Arc::new(config_testkit::MemStore::new());
    let dir = config_testkit::fs::temp_dir();
    let mut nodes = open(&rt, dir.path(), &store).expect("the fresh open");
    let patience = crate::host::test_patience(Duration::from_secs(10));
    nodes.wait_ready(patience).expect("the fresh open is ready");
    nodes.put(b"a", b"1", None).expect("a put");
    let (_, before) = partition_owner(&rt, &store);
    for node in [crate::admin::OWNER, NodeId(2)] {
        lock(&nodes.nodes)
            .iter_mut()
            .find(|handle| handle.node == node)
            .expect("runs here")
            .stop();
    }

    let mut app = open_app(&rt, &store, nodes.links(), ClientId(2));
    let refused = app.promote(NodeId(2), None).expect_err("node 2 is stopped");
    assert_eq!(
        (refused.kind, refused.retry, refused.no_mutation),
        (ErrorKind::Unavailable, RetryRule::BoundedJitter, true),
        "{refused:?}"
    );
    assert!(
        refused
            .detail
            .starts_with("no link to node 2 came up within")
            && refused.detail.ends_with("promote again"),
        "{refused:?}"
    );
    assert_eq!(partition_owner(&rt, &store), (crate::admin::OWNER, before));
    // Bug bash #64 leftover: the refusal's log line says nothing changed.
    let failed: Vec<_> = config_testkit::logs::lines_for_current_test(module_path!(), METHOD)
        .into_iter()
        .filter(|line| line["@m"] == "db_promote_failed")
        .map(|line| line["no_mutation"].as_bool())
        .collect();
    assert_eq!(
        failed,
        [Some(true)],
        "one db_promote_failed with no_mutation=true"
    );

    assert_eq!(
        nodes.restart_node(NodeId(2)).expect("node 2 runs again"),
        BootId(2)
    );
    let sent: Arc<Mutex<Vec<KernelEvent>>> = Arc::default();
    let promoted = promote_redelivering(&rt, &app, &store, nodes.links(), &sent)
        .unwrap_or_else(|error| panic!("the re-run finishes: {error}"));
    assert_eq!(
        (promoted.owner, promoted.generation),
        (NodeId(2), Generation(before.0 + 1)),
        "{promoted:?}"
    );
    for kind in lock(&sent).clone() {
        nodes
            .links()
            .post(
                NodeId(2),
                Msg::Routed {
                    partition: PartitionId(1),
                    correlation: CorrelationId(4),
                    kind,
                },
            )
            .expect("node 2 runs");
    }

    app.route.owners[0].store(2, Ordering::Relaxed);
    let deadline = std::time::Instant::now() + patience;
    let put = loop {
        match app.put(b"b", b"2", None) {
            Ok(put) => break put,
            Err(refused) => assert!(
                std::time::Instant::now() < deadline,
                "no put landed on node 2 within {patience:?}: {refused:?}"
            ),
        }
        std::thread::sleep(Duration::from_millis(50));
    };
    assert_eq!(put.generation, promoted.generation, "{put:?}");
    let events: Vec<String> = config_testkit::logs::lines_for_current_test(module_path!(), METHOD)
        .into_iter()
        .filter(|line| line["@m"] == "routed_admin_event" && line["node"] == 2)
        .map(|line| line["event"].as_str().unwrap_or_default().to_owned())
        .collect();
    assert_eq!(
        events,
        [
            "plan",
            "fence_proven",
            "plan",
            "fence_proven",
            "plan",
            "fence_proven"
        ],
        "node 2 took each, in order"
    );
    let two = nodes
        .node_status()
        .into_iter()
        .find(|status| status.node == NodeId(2))
        .expect("node 2 answers a look");
    assert_eq!(two.fault, None, "{two:?}");
    assert_eq!(
        partition_owner(&rt, &store),
        (NodeId(2), promoted.generation),
        "one generation, not two"
    );
    app.shutdown();
    nodes.shutdown();
}

/// A-R265/A-R266 (W7's walk G, condition 5): a promote over a real `Net`. Each node runs in its
/// own `Db` with its own links and a TLS link to the others, as three `rdb_node` processes do,
/// and node 1's is shut down. An app reaching nodes 2 and 3 only over its own `Net` runs
/// `promote 2` and is answered: node 2 owns partition 1, took the plan and then the fence over
/// the wire with no fault, and a put from the app lands on it.
/// Cut: the promote sends `Inject` again; `Net` refuses it (`net_send_refused`) and the promote
/// is `UNAVAILABLE`, red.
/// Integration (~8 s): one fresh open, three node opens until node 1 is ready, a promote that
/// waits node 1's grant out.
#[config_log::retcd_test]
fn m10_s2_a_promote_over_the_net_reaches_node_2_in_another_process_and_writes_land_on_it() {
    use crate::net::{certs, faults::Faults, wire::Label, Net, NetConfig, PROTOCOL_VERSION};
    const METHOD: &str =
        "m10_s2_a_promote_over_the_net_reaches_node_2_in_another_process_and_writes_land_on_it";
    let rt = runtime();
    let _entered = rt.enter();
    let store: Arc<dyn ConfigStore> = Arc::new(config_testkit::MemStore::new());
    let dir = config_testkit::fs::temp_dir();
    let cert_dir = config_testkit::fs::temp_dir();
    let app_label = Label::App("w5-promote".to_owned());
    let labels: Vec<Label> = ALL_NODES
        .iter()
        .map(|node| Label::Node(*node))
        .chain([app_label.clone()])
        .collect();
    certs::generate(cert_dir.path(), &labels).expect("certs");
    written_and_closed(&rt, dir.path(), &store);

    let listeners: Vec<tokio::net::TcpListener> = ALL_NODES
        .iter()
        .map(|_| rt.block_on(config_testkit::ports::ephemeral_listener()).0)
        .collect();
    let addrs: BTreeMap<NodeId, String> = ALL_NODES
        .iter()
        .zip(&listeners)
        .map(|(node, listener)| (*node, listener.local_addr().expect("bound").to_string()))
        .collect();
    let mut processes: Vec<(Db, Arc<Net>, Arc<Links>)> = ALL_NODES
        .iter()
        .zip(listeners)
        .map(|(node, listener)| {
            let node = *node;
            let boot = next_boot(dir.path()).expect("a boot");
            let label = Label::Node(node);
            let links = Links::new();
            let net = Net::start(
                NetConfig {
                    tls: certs::load(cert_dir.path(), &label).expect("node certs"),
                    label,
                    boot,
                    peers: ALL_NODES.iter().copied().filter(|n| *n != node).collect(),
                    dial: NetConfig::dial_lower(node, &addrs),
                    protocol_version: PROTOCOL_VERSION,
                    faults: Faults::new(),
                    admin_apps: std::collections::BTreeSet::new(),
                },
                &links,
                Some(listener),
            )
            .expect("the node's net starts");
            let db = rt
                .block_on(Db::open_with(
                    DbConfig {
                        local: vec![node],
                        links: Some(Arc::clone(&links)),
                        boot: Some(boot),
                        ..config(dir.path())
                    },
                    Arc::clone(&store),
                    rt.handle().clone(),
                    fast(),
                ))
                .unwrap_or_else(|e| panic!("node {}'s process opens: {e}", node.0));
            (db, net, links)
        })
        .collect();
    let patience = crate::host::test_patience(Duration::from_secs(30));
    processes[0]
        .0
        .wait_ready(patience)
        .expect("node 1's process heals over the net and is ready");
    processes[0]
        .0
        .put(b"b", b"2", None)
        .expect("a put on node 1");

    // `lr kill 1`: node 1's process goes, with its links.
    let (mut one, one_net, one_links) = processes.remove(0);
    one.shutdown();
    drop((one_net, one_links));

    let app_links = Links::new();
    let app_net = Net::start(
        NetConfig {
            tls: certs::load(cert_dir.path(), &app_label).expect("app certs"),
            label: app_label,
            boot: BootId(0),
            peers: ALL_NODES.iter().copied().collect(),
            dial: addrs.clone(),
            protocol_version: PROTOCOL_VERSION,
            faults: Faults::new(),
            admin_apps: std::collections::BTreeSet::new(),
        },
        &app_links,
        None,
    )
    .expect("the app's net starts");
    rt.block_on(app_net.wait_up(&[NodeId(2), NodeId(3)], patience))
        .expect("the app reaches nodes 2 and 3");
    let mut app = open_app(&rt, &store, &app_links, ClientId(2));
    let promoted = app
        .promote(NodeId(2), None)
        .unwrap_or_else(|error| panic!("the promote over the net is answered: {error}"));
    assert_eq!(
        (promoted.owner, promoted.prior_owner),
        (NodeId(2), crate::admin::OWNER),
        "{promoted:?}"
    );
    assert_eq!(app.route.owner(), NodeId(2), "the app's calls go to node 2");
    let deadline = std::time::Instant::now() + patience;
    let put = loop {
        match app.put(b"c", b"3", None) {
            Ok(put) => break put,
            Err(refused) => assert!(
                std::time::Instant::now() < deadline,
                "no put landed on node 2 within {patience:?}: {refused:?}"
            ),
        }
        std::thread::sleep(Duration::from_millis(50));
    };
    assert_eq!(put.generation, promoted.generation, "{put:?}");
    assert_eq!(
        app.get(b"a").expect("get a").value.map(|(_, v)| v),
        Some(Bytes::from_static(b"1")),
        "the write made before reads back from node 2"
    );

    let events: Vec<String> = config_testkit::logs::lines_for_current_test(module_path!(), METHOD)
        .into_iter()
        .filter(|line| line["@m"] == "routed_admin_event" && line["node"] == 2)
        .map(|line| line["event"].as_str().unwrap_or_default().to_owned())
        .collect();
    assert_eq!(
        events,
        ["plan", "fence_proven"],
        "node 2 took each over the wire, in order"
    );
    let two = processes[0]
        .0
        .node_status()
        .into_iter()
        .find(|status| status.node == NodeId(2))
        .expect("node 2 answers a look");
    assert_eq!(two.fault, None, "{two:?}");
    assert_eq!(
        partition_owner(&rt, &store),
        (NodeId(2), promoted.generation)
    );
    app.shutdown();
    drop((app_net, app_links));
    for (db, _, _) in &mut processes {
        db.shutdown();
    }
}

// dev-w5's A-R357 rows (tester tc1's G2, G3 and G6): what a resend after the ack floor dropped
// its answer says, an app restarted over the links, two app processes on one `dir`, and the
// guide's own code run against a real `Db`.

/// embed.md, read at build time: the guide's code blocks must be the code these rows run.
const GUIDE: &str = include_str!("../../../../docs/rdb/embed.md");

/// The marked span of an included source, as embed.md's code block for it must read.
fn embed_block(source: &str) -> String {
    let source = source.replace("\r\n", "\n");
    let begin = source.find("// embed.md begin\n").expect("begin marker") + 18;
    let end = source.find("// embed.md end\n").expect("end marker");
    format!("```rust\n{}```\n", &source[begin..end])
}

/// A fresh open of the folder at `dir`, ready: the `Db` that runs the three nodes.
fn ready_nodes(rt: &tokio::runtime::Runtime, dir: &Path, store: &Arc<dyn ConfigStore>) -> Db {
    let nodes = open(rt, dir, store).expect("the fresh open");
    nodes
        .wait_ready(crate::host::test_patience(Duration::from_secs(10)))
        .expect("the fresh open is ready");
    nodes
}

/// A-R357 G2: a request this open was answered for, resent once a later write raised the ack
/// floor past it, is `STATUS_EXPIRED`, and its text says which case it is: below this open's
/// floor, naming every way an answer is dropped there, an answer received among them (critic-w5g
/// M4: an owner restart or the retention also drops one no answer reached). The step says to
/// read the object, never to send it as new (A-R360). Nothing is applied. Integration (~1 s): one fresh open until ready.
#[config_log::retcd_test]
fn m10_r357_an_answered_write_resent_says_this_app_was_answered() {
    let rt = runtime();
    let store: Arc<dyn ConfigStore> = Arc::new(config_testkit::MemStore::new());
    let dir = config_testkit::fs::temp_dir();
    let mut db = ready_nodes(&rt, dir.path(), &store);
    let answered = db.put(b"a", b"1", None).expect("put a");
    db.put(b"b", b"1", None)
        .expect("a later put that acks past a");
    let refused = db
        .resend(*answered.sent)
        .expect_err("its answer was dropped");
    assert_eq!(refused.error.kind, ErrorKind::StatusExpired, "{refused:?}");
    let text = refused.error.to_string();
    assert!(
        text.contains(&format!(
            "request {}: it is below this open's ack floor: this app received an answer for it, \
             or it was one of more than 8 unsettled writes (`ack_floor_pin_evicted`), or the \
             owner restarted or the dedup retention passed while it was unsettled",
            answered.request.0
        )),
        "every case the floor drops an answer in is named (critic-w5g M4): {text}"
    );
    assert!(
        text.contains("next: the answer is no longer kept: read the object to see its value"),
        "{text}"
    );
    assert!(
        !text.contains("as new"),
        "never 'send it as new' (A-R360): {text}"
    );
    let (version, value) = db.get(b"a").expect("get a").value.expect("a is there");
    assert_eq!(
        (version, value.as_ref()),
        (answered.seq.0, &b"1"[..]),
        "applied once"
    );
    db.shutdown();
}

/// A-R357 G3: two app processes on one `dir`, both open at once under one client id. Each open
/// counts once in rEtcd, so each numbers its writes from its own base: no id is shared, both
/// writes land, and neither's floor touches the other's answers. Nothing is written to `dir`,
/// so no lock is needed. Integration (~1 s): one fresh open until ready.
#[config_log::retcd_test]
fn m10_r357_two_app_processes_on_one_dir_with_one_client_never_share_an_id() {
    let rt = runtime();
    let store: Arc<dyn ConfigStore> = Arc::new(config_testkit::MemStore::new());
    let dir = config_testkit::fs::temp_dir();
    let mut nodes = ready_nodes(&rt, dir.path(), &store);
    let app_dir = config_testkit::fs::temp_dir();
    let open_one = || {
        rt.block_on(Db::open_with(
            app_config(app_dir.path(), nodes.links(), ClientId(2)),
            Arc::clone(&store),
            rt.handle().clone(),
            fast(),
        ))
        .expect("an app-only open on the shared dir")
    };
    let (mut one, mut two) = (open_one(), open_one());
    let first = one.put(b"a", b"1", None).expect("the first app's put");
    let second = two
        .put(b"b", b"2", None)
        .unwrap_or_else(|refused| panic!("the second app's put is its own: {refused}"));
    let base = |id: RequestId| rdb_core::transaction::dedup::open_base(id);
    assert_ne!(
        base(first.request),
        base(second.request),
        "two opens, two bases: {first:?} {second:?}"
    );
    assert_ne!(first.seq, second.seq, "two writes, not one replayed");
    one.put(b"a", b"3", None)
        .expect("the first app writes past its floor");
    match two.status(second.request, None).expect("status") {
        TxnStatus::Resolved(result) => assert_eq!(result.seq, second.seq),
        other => panic!("the first app's floor touched the second's answer: {other:?}"),
    }
    for (object, value) in [(b"a", b"3"), (b"b", b"2")] {
        assert_eq!(
            nodes.get(object).expect("get").value.map(|(_, v)| v),
            Some(Bytes::copy_from_slice(value))
        );
    }
    one.shutdown();
    two.shutdown();
    nodes.shutdown();
}

/// embed.md's transaction and map sample (`guide_sample.rs`), compiled into this module.
#[allow(dead_code)]
mod guide_sample {
    use crate as rdb_api;
    include!("guide_sample.rs");

    use super::{embed_block, ready_nodes, runtime, GUIDE};
    use std::sync::Arc;

    /// A-R357 G6: embed.md's transaction and map block is the marked span of
    /// `guide_sample.rs`, so the guide's code is the code this module compiles and runs.
    #[test]
    fn the_txn_and_map_sample_in_embed_md_is_the_one_that_compiles() {
        let block = embed_block(include_str!("guide_sample.rs"));
        assert!(block.contains("fn transfer"), "{block}");
        assert!(
            GUIDE.replace("\r\n", "\n").contains(&block),
            "embed.md lacks, verbatim:\n{block}"
        );
    }

    /// A-R357 G6: the sample's transaction writes both objects, and its map write and paged
    /// read give back both entries, in key order. Integration (~1 s): one fresh open until
    /// ready.
    #[config_log::retcd_test]
    fn the_txn_and_map_sample_runs_against_a_db() {
        let rt = runtime();
        let store: Arc<dyn config_core::ConfigStore> = Arc::new(config_testkit::MemStore::new());
        let dir = config_testkit::fs::temp_dir();
        let mut db = ready_nodes(&rt, dir.path(), &store);
        transfer(&db).expect("the first transfer creates both");
        transfer(&db).expect("the second writes over the version it read");
        for (object, value) in [(&b"acct-a"[..], &b"90"[..]), (b"acct-b", b"10")] {
            let (_, got) = db.get(object).expect("get").value.expect("written");
            assert_eq!(got.as_ref(), value);
        }
        let text = |s: &str| Value::Text(s.to_owned());
        assert_eq!(
            profile(&db).expect("the map sample"),
            [(text("lang"), text("rust")), (text("name"), text("ada"))]
        );
        db.shutdown();
    }
}

/// embed.md's ownership events sample (`events_sample.rs`), compiled into this module.
#[allow(dead_code)]
mod events_sample {
    use crate as rdb_api;
    include!("events_sample.rs");

    use super::{embed_block, ready_nodes, runtime, GUIDE};
    use crate::host::Msg;
    use crate::ownership::OwnershipEvents;
    use crate::{NodeId, Timeouts};
    use rdb_core::contracts::ids::Generation;
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::sync::{Arc, Mutex};

    /// #83 B1: embed.md's ownership events block is the marked span of `events_sample.rs`, so
    /// the guide's code is the code this module compiles and runs. Unit.
    #[test]
    fn the_ownership_events_sample_in_embed_md_is_the_one_that_compiles() {
        let block = embed_block(include_str!("events_sample.rs"));
        assert!(block.contains("fn follow"), "{block}");
        assert!(
            GUIDE.replace("\r\n", "\n").contains(&block),
            "embed.md lacks, verbatim:\n{block}"
        );
    }

    /// What `follow` hands it, and a shutdown flag the row sets: or set by the first start.
    struct Started {
        started: Vec<(PartitionId, OwnerToken)>,
        shutdown: Arc<AtomicBool>,
    }

    impl OnOwnership for Started {
        fn start(&mut self, partition: PartitionId, token: OwnerToken) {
            self.started.push((partition, token));
        }
        fn wind_down(&mut self, partition: PartitionId, _: OwnerToken, _: Instant) {
            panic!("a quiet database warns nothing: {partition:?}");
        }
        fn stop(&mut self, partition: PartitionId, _: OwnerToken) {
            panic!("a quiet database stops nothing: {partition:?}");
        }
        fn shutting_down(&self) -> bool {
            self.shutdown.load(Ordering::SeqCst) || !self.started.is_empty()
        }
    }

    /// #83 B1, #123 review: on a ready database, `follow` hears the current state first:
    /// `Activated` for the partition, under the token `ownership` reports. Bounded: `follow`
    /// runs on a worker, and when nothing comes within the patience the row sets the app's
    /// shutdown flag, joins the worker (a quiet stream checks it every `CHECK_EVERY`), shuts the
    /// `Db` down and fails. Cut: no current state sent by `Host::subscribe`, red in ~10 s (x the
    /// deadline scale) instead of a hang. Integration (~1 s): one fresh open until ready.
    #[config_log::retcd_test]
    fn the_ownership_events_sample_runs_against_a_db() {
        let rt = runtime();
        let store: Arc<dyn config_core::ConfigStore> = Arc::new(config_testkit::MemStore::new());
        let dir = config_testkit::fs::temp_dir();
        let mut db = ready_nodes(&rt, dir.path(), &store);
        let partition = crate::admin::PARTITION;
        let held = db
            .ownership(partition)
            .expect("a ready partition is owned")
            .token;
        let patience = crate::host::test_patience(Duration::from_secs(10));
        let shutdown = Arc::new(AtomicBool::new(false));
        let (came, started) = std::thread::scope(|scope| {
            let (done, finished) = std::sync::mpsc::channel();
            let db = &db;
            let flag = Arc::clone(&shutdown);
            let worker = scope.spawn(move || {
                let mut app = Started {
                    started: Vec::new(),
                    shutdown: flag,
                };
                follow(db, &mut app);
                let _ = done.send(());
                app.started
            });
            let came = finished.recv_timeout(patience).is_ok();
            if !came {
                shutdown.store(true, Ordering::SeqCst);
            }
            (came, worker.join().expect("follow panicked"))
        });
        db.shutdown();
        assert!(came, "follow heard no Activated within {patience:?}");
        assert_eq!(started, [(partition, held)]);
    }

    /// What a [`Recorder`] heard, in order, and the flag that shuts it down.
    #[derive(Default)]
    struct Heard {
        calls: Mutex<Vec<(&'static str, PartitionId, OwnerToken)>>,
        shutdown: AtomicBool,
        /// How many times `follow` asked whether to shut down.
        checks: AtomicU64,
        /// Set to make the app panic in `start`, as a buggy app would.
        panic_on_start: AtomicBool,
        /// Set to make the app never answer that it shuts down, so `follow` never returns.
        ignore_shutdown: AtomicBool,
    }

    impl Heard {
        fn calls(&self) -> Vec<(&'static str, PartitionId, OwnerToken)> {
            self.calls.lock().expect("calls").clone()
        }

        /// Wait, bounded, until `count` calls are recorded.
        fn until(&self, count: usize) {
            let until = Instant::now() + Duration::from_secs(2);
            while self.calls().len() < count {
                assert!(Instant::now() < until, "{count} calls: {:?}", self.calls());
                std::thread::sleep(Duration::from_millis(2));
            }
        }
    }

    struct Recorder(Arc<Heard>);

    impl Recorder {
        fn note(&self, call: &'static str, partition: PartitionId, token: OwnerToken) {
            self.0
                .calls
                .lock()
                .expect("calls")
                .push((call, partition, token));
        }
    }

    impl OnOwnership for Recorder {
        fn start(&mut self, partition: PartitionId, token: OwnerToken) {
            assert!(
                !self.0.panic_on_start.load(Ordering::SeqCst),
                "the app panicked on start"
            );
            self.note("start", partition, token);
        }
        fn wind_down(&mut self, partition: PartitionId, token: OwnerToken, _: Instant) {
            self.note("wind_down", partition, token);
        }
        fn stop(&mut self, partition: PartitionId, token: OwnerToken) {
            self.note("stop", partition, token);
        }
        fn shutting_down(&self) -> bool {
            self.0.checks.fetch_add(1, Ordering::SeqCst);
            self.0.shutdown.load(Ordering::SeqCst) && !self.0.ignore_shutdown.load(Ordering::SeqCst)
        }
    }

    /// The next subscriber `follow` sends the scripted node, within a bound.
    fn next_subscriber(
        mailbox: &std::sync::mpsc::Receiver<Msg>,
    ) -> Arc<crate::ownership::Subscriber> {
        loop {
            match mailbox.recv_timeout(Duration::from_secs(2)) {
                Ok(Msg::Subscribe(subscriber)) => return subscriber,
                Ok(_) => {}
                Err(error) => panic!("no subscription reached the node: {error}"),
            }
        }
    }

    fn token(generation: u64) -> OwnerToken {
        OwnerToken {
            generation: Generation(generation),
            owner_epoch: rdb_core::contracts::ids::OwnerEpoch(generation),
        }
    }

    /// Run `follow` with a [`Recorder`] on `db` while `script` drives it, then shut it down while
    /// the subscriber `script` returns is still held (a quiet, live stream), and require `follow`
    /// to return within `CHECK_EVERY` and a margin. Bounded however `follow` or `script`
    /// behaves: the shutdown is asked even when `script` panics; every subscription that reaches
    /// `mailbox` from then on is dropped at once; a `follow` that panics fails the row at once
    /// with its own panic; and a `follow` still running 2 s after the shutdown fails the row
    /// then (with `script`'s panic, if it panicked). `follow` runs on a detached thread, so a
    /// `follow` that never returns cannot block the row from failing.
    fn follow_scripted(
        db: &Arc<Db>,
        heard: &Arc<Heard>,
        mailbox: Option<&std::sync::mpsc::Receiver<Msg>>,
        script: impl FnOnce() -> Option<Arc<crate::ownership::Subscriber>>,
    ) {
        let (done, finished) = std::sync::mpsc::channel();
        let worker = {
            let (db, app) = (Arc::clone(db), Arc::clone(heard));
            std::thread::spawn(move || {
                follow(&db, &mut Recorder(app));
                let _ = done.send(());
            })
        };
        let scripted = std::panic::catch_unwind(std::panic::AssertUnwindSafe(script));
        let asked = Instant::now();
        heard.shutdown.store(true, Ordering::SeqCst);
        let (live, panicked) = match scripted {
            Ok(live) => (live, None),
            Err(panic) => (None, Some(panic)),
        };
        let took = loop {
            for msg in mailbox
                .into_iter()
                .flat_map(std::sync::mpsc::Receiver::try_iter)
            {
                if let Msg::Subscribe(subscriber) = msg {
                    subscriber.drop_everywhere();
                }
            }
            match finished.recv_timeout(Duration::from_millis(10)) {
                Ok(()) => break Some(asked.elapsed()),
                Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                    // #123 review: past the bound, fail now. The worker is left detached, so a
                    // `follow` that never returns cannot hold the row up.
                    if asked.elapsed() > Duration::from_secs(2) {
                        drop(live);
                        if let Some(panic) = panicked {
                            std::panic::resume_unwind(panic);
                        }
                        panic!("follow did not return within 2 s of the shutdown");
                    }
                }
                // #123 review: the worker ended without saying so, so `follow` panicked.
                // Waiting longer cannot change that: fail now, with its panic.
                Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => break None,
            }
        };
        drop(live);
        if let Err(panic) = worker.join() {
            std::panic::resume_unwind(panic);
        }
        if let Some(panic) = panicked {
            std::panic::resume_unwind(panic);
        }
        let took = took.expect("follow returned");
        assert!(
            took < CHECK_EVERY + Duration::from_millis(300),
            "shutdown took {took:?}"
        );
    }

    /// #123 review: the sample's stop-and-reset rule, on scripted streams from a node that runs
    /// no thread (the row plays it). Stream 1 starts partition 1 and warns partition 2 (a term
    /// first heard as `Deactivating`), then is dropped as a full host drops it. Stream 2 starts
    /// partition 3, then ends as its last host lets go (a node stop). Before each next
    /// subscription, `follow` has stopped every term the ended stream held, and the next streams
    /// list nothing. Stream 3 starts partition 1 under a new token, sends its `Deactivated`, and
    /// is dropped: that term is stopped exactly once. Stream 4 then stays open and quiet: 300 ms
    /// of timeouts stop nothing, and a shutdown asked on that quiet stream returns within
    /// `CHECK_EVERY`. Cuts: no stop on the stream's end, red at "stream 1 ended"; no removal
    /// from `held` on `Deactivated`, red at "stream 3 ended"; `recv` with no timeout, red at
    /// "shutdown took". Unit (~2 s): three of the sample's half-second waits.
    #[config_log::retcd_test]
    fn the_ownership_events_sample_stops_and_resets_when_a_stream_ends() {
        let rt = runtime();
        let (node, mailbox) = crate::host::NodeHandle::unanswered(NodeId(1));
        let db = Arc::new(Db::by_hand(
            vec![node],
            Arc::new(config_testkit::MemStore::new()),
            rt.handle(),
            Timeouts::default(),
            None,
        ));
        let (p1, p2, p3) = (PartitionId(1), PartitionId(2), PartitionId(3));
        let heard = Arc::new(Heard::default());
        follow_scripted(&db, &heard, Some(&mailbox), || {
            let first = next_subscriber(&mailbox);
            let activated = |partition, token| OwnershipEvent::Activated {
                node: NodeId(1),
                partition,
                token,
            };
            first.send(activated(p1, token(2))).expect("sent");
            first
                .send(OwnershipEvent::Deactivating {
                    node: NodeId(1),
                    partition: p2,
                    token: token(3),
                    deadline: Instant::now() + Duration::from_secs(1),
                })
                .expect("sent");
            heard.until(2);
            first.drop_everywhere();
            drop(first);
            let second = next_subscriber(&mailbox);
            assert_eq!(
                heard.calls(),
                [
                    ("start", p1, token(2)),
                    ("wind_down", p2, token(3)),
                    ("stop", p1, token(2)),
                    ("stop", p2, token(3)),
                ],
                "stream 1 ended: both its terms are stopped before stream 2"
            );
            second.send(activated(p3, token(4))).expect("sent");
            heard.until(5);
            drop(second);
            let third = next_subscriber(&mailbox);
            assert_eq!(
                heard.calls()[4..],
                [("start", p3, token(4)), ("stop", p3, token(4))],
                "stream 2 ended: its term is stopped before stream 3"
            );
            third.send(activated(p1, token(5))).expect("sent");
            third
                .send(OwnershipEvent::Deactivated {
                    node: NodeId(1),
                    partition: p1,
                    token: token(5),
                })
                .expect("sent");
            heard.until(8);
            third.drop_everywhere();
            drop(third);
            let fourth = next_subscriber(&mailbox);
            assert_eq!(
                heard.calls()[6..],
                [("start", p1, token(5)), ("stop", p1, token(5))],
                "stream 3 ended: a term it already stopped is not stopped again"
            );
            std::thread::sleep(Duration::from_millis(300));
            assert_eq!(heard.calls().len(), 8, "a quiet stream stops nothing");
            Some(fourth)
        });
        let Ok(mut db) = Arc::try_unwrap(db) else {
            panic!("follow let go of the Db")
        };
        db.shutdown();
    }

    /// #123 review: `follow_scripted` fails at once, with `follow`'s own panic, when `follow`
    /// panics. The app panics on the first `Activated`; the harness must surface that panic well
    /// inside a second instead of waiting for a completion that can never come. The harness runs
    /// on its own thread, so a hang is a red row after 5 s, not a stuck binary. Cut:
    /// `follow_scripted` treating a disconnected completion as a timeout, red at "a panicked
    /// worker fails the row at once" (the harness spins). Unit (~0.1 s).
    #[config_log::retcd_test]
    fn follow_scripted_fails_at_once_with_the_panic_when_follow_panics() {
        let rt = runtime();
        let (node, mailbox) = crate::host::NodeHandle::unanswered(NodeId(1));
        let db = Arc::new(Db::by_hand(
            vec![node],
            Arc::new(config_testkit::MemStore::new()),
            rt.handle(),
            Timeouts::default(),
            None,
        ));
        let heard = Arc::new(Heard::default());
        heard.panic_on_start.store(true, Ordering::SeqCst);
        let (done, outcome) = std::sync::mpsc::channel();
        let began = Instant::now();
        let harness = {
            let (db, heard) = (Arc::clone(&db), Arc::clone(&heard));
            std::thread::spawn(move || {
                let caught = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    follow_scripted(&db, &heard, Some(&mailbox), || {
                        let first = next_subscriber(&mailbox);
                        first
                            .send(OwnershipEvent::Activated {
                                node: NodeId(1),
                                partition: PartitionId(1),
                                token: token(2),
                            })
                            .expect("sent");
                        Some(first)
                    });
                }));
                let _ = done.send(caught.err());
            })
        };
        let panic = outcome
            .recv_timeout(Duration::from_secs(5))
            .expect("a panicked worker fails the row at once: the harness is still waiting")
            .expect("follow_scripted panicked");
        let took = began.elapsed();
        harness.join().expect("the harness thread");
        let message = panic
            .downcast_ref::<&str>()
            .map(|text| (*text).to_owned())
            .or_else(|| panic.downcast_ref::<String>().cloned())
            .unwrap_or_default();
        assert!(
            message.contains("the app panicked on start"),
            "follow's own panic, not a wrapper: {message:?}"
        );
        assert!(took < Duration::from_secs(1), "at once: {took:?}");
        assert_eq!(heard.calls(), [], "the app recorded nothing");
    }

    /// #123 review: `follow_scripted` fails the row 2 s after the shutdown when `follow` never
    /// returns (the app never answers that it shuts down), instead of hanging the binary. The
    /// harness runs on its own thread, so a hang is a red row after 5 s. Once the app answers
    /// again, the detached `follow` returns and lets go of the `Db`. Cut: the expiry only
    /// dropping the held subscriber (the old harness), red at "a hung follow fails the row".
    /// Unit (~2.5 s): the harness's 2 s bound.
    #[config_log::retcd_test]
    fn follow_scripted_fails_after_the_bound_when_follow_never_returns() {
        let rt = runtime();
        let (node, mailbox) = crate::host::NodeHandle::unanswered(NodeId(1));
        let db = Arc::new(Db::by_hand(
            vec![node],
            Arc::new(config_testkit::MemStore::new()),
            rt.handle(),
            Timeouts::default(),
            None,
        ));
        let heard = Arc::new(Heard::default());
        heard.ignore_shutdown.store(true, Ordering::SeqCst);
        let (done, outcome) = std::sync::mpsc::channel();
        let harness = {
            let (db, heard) = (Arc::clone(&db), Arc::clone(&heard));
            std::thread::spawn(move || {
                let caught = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    follow_scripted(&db, &heard, Some(&mailbox), || {
                        Some(next_subscriber(&mailbox))
                    });
                }));
                let _ = done.send(caught.err());
            })
        };
        let panic = outcome
            .recv_timeout(Duration::from_secs(5))
            .expect("a hung follow fails the row: the harness is still waiting")
            .expect("follow_scripted panicked");
        harness.join().expect("the harness thread");
        let message = panic
            .downcast_ref::<&str>()
            .map(|text| (*text).to_owned())
            .or_else(|| panic.downcast_ref::<String>().cloned())
            .unwrap_or_default();
        assert!(
            message.contains("follow did not return within 2 s"),
            "the bound's own message: {message:?}"
        );

        heard.ignore_shutdown.store(false, Ordering::SeqCst);
        let until = Instant::now() + Duration::from_secs(2);
        while Arc::strong_count(&db) > 1 {
            assert!(Instant::now() < until, "the detached follow returns");
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    /// #123 review: a `Db` that runs no node ends every stream at once. `follow` waits
    /// `RESUBSCRIBE_AFTER` between streams, so in 1.2 s it asks for a few streams, not millions,
    /// and it returns promptly when shut down mid-wait. Cut: no wait after a stream ends, red at
    /// "bounded" (the loop spins). Unit (~1.2 s).
    #[config_log::retcd_test]
    fn the_ownership_events_sample_waits_between_streams_on_an_app_only_db() {
        let rt = runtime();
        let db = Arc::new(Db::by_hand(
            Vec::new(),
            Arc::new(config_testkit::MemStore::new()),
            rt.handle(),
            Timeouts::default(),
            None,
        ));
        let heard = Arc::new(Heard::default());
        follow_scripted(&db, &heard, None, || {
            std::thread::sleep(Duration::from_millis(1_200));
            None
        });
        let checks = heard.checks.load(Ordering::SeqCst);
        assert!(
            checks < 100,
            "bounded: {checks} shutdown checks in 1.2 s ({} per stream ended)",
            RESUBSCRIBE_AFTER.as_millis() / CHECK_EVERY.as_millis()
        );
        assert_eq!(heard.calls(), [], "nothing was ever held");
        let Ok(mut db) = Arc::try_unwrap(db) else {
            panic!("follow let go of the Db")
        };
        db.shutdown();
    }

    /// The events `events` hands out until it ends, within `patience`.
    fn until_ended(events: &OwnershipEvents, patience: Duration) -> Vec<OwnershipEvent> {
        let until = Instant::now() + patience;
        let mut heard = Vec::new();
        loop {
            match events.recv_timeout(until.saturating_duration_since(Instant::now())) {
                Ok(event) => heard.push(event),
                Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => return heard,
                Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                    panic!("the stream did not end within {patience:?}: heard {heard:?}")
                }
            }
        }
    }

    /// The first `Activated` `events` hands out, within the patience.
    fn first_activated(events: &OwnershipEvents) -> (NodeId, PartitionId, OwnerToken) {
        let patience = crate::host::test_patience(Duration::from_secs(5));
        match events.recv_timeout(patience) {
            Ok(OwnershipEvent::Activated {
                node,
                partition,
                token,
            }) => (node, partition, token),
            other => panic!("the current state first: {other:?}"),
        }
    }

    /// #123 review: a clean stop ends what a node held before its subscribers end. On a ready
    /// database, `Db::shutdown` stops node 1, which sends `Deactivating` with a passed deadline,
    /// then `Deactivated`, for the token it held, and only then does the stream end. Cut:
    /// `Host::ownership_stop` dropping the subscribers without sending, red: the stream ends
    /// after `Activated` alone. Integration (~1 s): one fresh open until ready.
    #[config_log::retcd_test]
    fn a_stopping_node_sends_deactivated_before_the_stream_ends() {
        let rt = runtime();
        let store: Arc<dyn config_core::ConfigStore> = Arc::new(config_testkit::MemStore::new());
        let dir = config_testkit::fs::temp_dir();
        let mut db = ready_nodes(&rt, dir.path(), &store);
        let events = db.ownership_events();
        let (node, partition, held) = first_activated(&events);
        db.shutdown();
        let stopped = Instant::now();
        let rest = until_ended(&events, Duration::from_secs(5));
        let ended: Vec<(&str, OwnerToken)> = rest
            .iter()
            .filter(|event| event.node() == node && event.partition() == partition)
            .map(|event| (event.state(), event.token()))
            .collect();
        assert_eq!(
            ended,
            [("deactivating", held), ("deactivated", held)],
            "{rest:?}"
        );
        match rest.first() {
            Some(OwnershipEvent::Deactivating { deadline, .. }) => {
                assert!(*deadline <= stopped, "a stop's deadline has passed");
            }
            other => panic!("Deactivating first: {other:?}"),
        }
    }

    /// #123 review: a node whose restart failed leaves a new stream waiting, not ended. Node 2's
    /// restart fails (its folder is pointed at a file), so it runs no process and holds nothing.
    /// A stream asked for then hears node 1's current state and stays open, rather than ending
    /// at once on every call while node 2 is down. When node 2 restarts, the same stream is
    /// handed to it and stays open: node 2's next stop ends it, as a node stop ends every
    /// subscriber that node holds. A stream asked for after that is whole and stays open.
    /// Cuts: `Db::ownership_events` dropping the subscriber for a down node (the old
    /// behaviour), red at "the current state first" (the stream ended before any event); no
    /// `Db::hand_waiting_subscribers` on a restart, red at "node 2 holds it". Integration
    /// (~2 s): one fresh open until ready, three restarts.
    #[config_log::retcd_test]
    fn a_stream_waits_for_a_node_whose_restart_failed_and_is_handed_to_it_on_restart() {
        let rt = runtime();
        let store: Arc<dyn config_core::ConfigStore> = Arc::new(config_testkit::MemStore::new());
        let dir = config_testkit::fs::temp_dir();
        let mut db = ready_nodes(&rt, dir.path(), &store);
        let blocker = dir.path().join("not-a-folder");
        std::fs::write(&blocker, b"a file where node 2's folder goes").expect("write");
        let respawn = db.respawn.as_mut().expect("an open restarts nodes");
        let nodes_dir = std::mem::replace(&mut respawn.nodes_dir, blocker);
        db.restart_node(NodeId(2))
            .expect_err("node 2 cannot open a file as its folder");
        assert!(db.restart_failed(NodeId(2)), "precondition");

        let waiting = db.ownership_events();
        let (node, partition, _) = first_activated(&waiting);
        assert_eq!((node, partition), (NodeId(1), crate::admin::PARTITION));
        std::thread::sleep(Duration::from_millis(300));
        assert!(
            !matches!(
                waiting.try_recv(),
                Err(std::sync::mpsc::TryRecvError::Disconnected)
            ),
            "a stream stays open while node 2 is down"
        );

        db.respawn.as_mut().expect("respawn").nodes_dir = nodes_dir;
        db.restart_node(NodeId(2)).expect("node 2 restarts");
        std::thread::sleep(Duration::from_millis(300));
        assert!(
            !matches!(
                waiting.try_recv(),
                Err(std::sync::mpsc::TryRecvError::Disconnected)
            ),
            "the stream stays open once node 2 runs again"
        );
        db.restart_node(NodeId(2)).expect("node 2 restarts again");
        let patience = crate::host::test_patience(Duration::from_secs(5));
        let until = Instant::now() + patience;
        let ended = loop {
            match waiting.recv_timeout(until.saturating_duration_since(Instant::now())) {
                Ok(_) => {}
                Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => break true,
                Err(std::sync::mpsc::RecvTimeoutError::Timeout) => break false,
            }
        };
        assert!(
            ended,
            "node 2 holds it: its next stop ends the stream within {patience:?}"
        );

        let whole = db.ownership_events();
        let (node, partition, _) = first_activated(&whole);
        assert_eq!((node, partition), (NodeId(1), crate::admin::PARTITION));
        std::thread::sleep(Duration::from_millis(300));
        assert!(
            !matches!(
                whole.try_recv(),
                Err(std::sync::mpsc::TryRecvError::Disconnected)
            ),
            "a stream that reaches every node stays open"
        );
        db.shutdown();
    }
}

/// local-cluster.md section 3's app, compiled here as the guide prints it (critic-w5g A4). Its
/// `main` needs a running `lr` cluster, so no row runs it (a gated multi-process walk is
/// achieveai/rDB#72); the compile and the byte check below are what keep the guide's code
/// buildable.
#[allow(dead_code)]
mod local_cluster_sample {
    use crate as rdb_api;
    include!("local_cluster_sample.rs");

    /// The sample in local-cluster.md section 3 is this file, byte for byte.
    #[test]
    fn the_app_in_local_cluster_md_is_the_one_that_compiles() {
        let guide = include_str!("../../../../docs/rdb/local-cluster.md").replace("\r\n", "\n");
        let block = format!(
            "```rust\n{}```\n",
            include_str!("local_cluster_sample.rs").replace("\r\n", "\n")
        );
        assert!(block.contains("local: Vec::new()"), "{block}");
        assert!(
            guide.contains(&block),
            "local-cluster.md lacks, verbatim:\n{block}"
        );
    }
}

/// The guide's `did_it_land` (`rdb-pilot/examples/did_it_land.rs`, ruling A-R359), compiled
/// into this module so a row runs the exact code embed.md shows.
#[allow(dead_code)]
mod guide_did_it_land {
    use crate as rdb_api;
    include!("../../../rdb-pilot/examples/did_it_land.rs");

    use super::{app_config, fast, ready_nodes, runtime, Budgets};
    use rdb_api::{ClientId, NodeId, TxnPut};
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    /// A-R357 G2, three-process mode: an app restart is a new open, not a new generation. The
    /// app saved two requests before it stopped: one answered `UNKNOWN_OUTCOME` (links to the
    /// secondaries held), and, against the guide's rule, one answered `Ok`. After the restart,
    /// the guide's `did_it_land` answers `Yes` for the first (its answer replays, same
    /// generation) and `ReadTheObject` for the second (`STATUS_EXPIRED`: an earlier open was
    /// answered for it), never an `Err`. Integration (~2 s): one fresh open until ready, a held
    /// link, two app opens.
    #[config_log::retcd_test]
    fn m10_r357_the_guide_s_did_it_land_answers_an_app_restarted_over_the_links() {
        let rt = runtime();
        let store: Arc<dyn config_core::ConfigStore> = Arc::new(config_testkit::MemStore::new());
        let dir = config_testkit::fs::temp_dir();
        let app_dir = config_testkit::fs::temp_dir();
        let mut nodes = ready_nodes(&rt, dir.path(), &store);
        let budgets = Budgets {
            warn_age_millis: 2_000,
            pause_age_millis: 4_000,
            ..fast()
        };
        let open_app = || {
            rt.block_on(Db::open_with(
                app_config(app_dir.path(), nodes.links(), ClientId(2)),
                Arc::clone(&store),
                rt.handle().clone(),
                budgets,
            ))
            .expect("the app-only open")
        };
        let mut app = open_app();
        let answered = app.put(b"x", b"1", None).expect("put x");
        app.put(b"y", b"1", None).expect("a put that acks past x");
        nodes.links().hold(NodeId(1), NodeId(2));
        nodes.links().hold(NodeId(1), NodeId(3));
        let put = TxnPut {
            group: rdb_api::db::DEFAULT_GROUP,
            object: b"z",
            value: b"1",
            if_version: None,
        };
        let unknown = app
            .txn(&[put], Duration::from_millis(100))
            .expect_err("nothing can acknowledge it");
        assert_eq!(unknown.error.kind, ErrorKind::UnknownOutcome, "{unknown:?}");
        let saved = *unknown.request.expect("UNKNOWN_OUTCOME keeps its request");
        app.shutdown();
        drop(app);

        nodes.links().heal_all();
        let until = Instant::now() + crate::host::test_patience(Duration::from_secs(10));
        while nodes.get(b"z").ok().and_then(|got| got.value).is_none() {
            assert!(Instant::now() < until, "z never published after the heal");
            std::thread::sleep(Duration::from_millis(20));
        }
        // The pause the held links made ends a moment after the heal: wait for a write to land.
        while let Err(refused) = nodes.put(b"w", b"1", None) {
            assert!(Instant::now() < until, "writes never resumed: {refused}");
            std::thread::sleep(Duration::from_millis(20));
        }

        let mut app = open_app();
        let replayed = did_it_land(&app, saved).expect("the restarted app asks");
        assert_eq!(
            replayed,
            Landed::Yes,
            "the unknown txn landed, and its resend replays it"
        );
        let refused = app
            .resend((*answered.sent).clone())
            .expect_err("x's answer was dropped by the first open's floor");
        assert_eq!(refused.error.kind, ErrorKind::StatusExpired, "{refused:?}");
        assert!(
            refused
                .error
                .detail
                .contains("an earlier open of this client received an answer for it"),
            "{refused:?}"
        );
        let expired = did_it_land(&app, *answered.sent)
            .unwrap_or_else(|error| panic!("never an Err for STATUS_EXPIRED: {error}"));
        assert_eq!(
            expired,
            Landed::ReadTheObject,
            "an answered request saved against the guide's rule"
        );
        assert_eq!(
            nodes.get(b"x").expect("get x").value.map(|(v, _)| v),
            Some(answered.seq.0),
            "x applied once"
        );
        app.shutdown();
        nodes.shutdown();
    }

    /// critic-w5g M3, embedded mode: a restart of the process that holds the copies is a reopen,
    /// so a new generation. A txn answered `UNKNOWN_OUTCOME` (links to the secondaries held) is
    /// saved; after the heal and a reopen, the guide's `did_it_land` resends it, gets
    /// `GENERATION_CHANGED`, and asks `status` with the generation it was sent in. The answer
    /// is a plain `Landed`, never an `Err`, and z holds its value once. Integration (~3 s): one
    /// fresh open until ready, a held link, one reopen until ready.
    #[config_log::retcd_test]
    fn m10_r357_the_guide_s_did_it_land_answers_an_embedded_app_after_its_reopen() {
        let rt = runtime();
        let store: Arc<dyn config_core::ConfigStore> = Arc::new(config_testkit::MemStore::new());
        let dir = config_testkit::fs::temp_dir();
        let mut db = ready_nodes(&rt, dir.path(), &store);
        db.links().hold(NodeId(1), NodeId(2));
        db.links().hold(NodeId(1), NodeId(3));
        let put = TxnPut {
            group: rdb_api::db::DEFAULT_GROUP,
            object: b"z",
            value: b"1",
            if_version: None,
        };
        let unknown = db
            .txn(&[put], Duration::from_millis(100))
            .expect_err("nothing can acknowledge it");
        assert_eq!(unknown.error.kind, ErrorKind::UnknownOutcome, "{unknown:?}");
        let saved = *unknown.request.expect("UNKNOWN_OUTCOME keeps its request");
        db.links().heal_all();
        let until = Instant::now() + crate::host::test_patience(Duration::from_secs(10));
        while db.get(b"z").ok().and_then(|got| got.value).is_none() {
            assert!(Instant::now() < until, "z never published after the heal");
            std::thread::sleep(Duration::from_millis(20));
        }
        db.shutdown();
        drop(db);

        let mut db = super::open(&rt, dir.path(), &store).expect("the reopen");
        db.wait_ready(crate::host::test_patience(Duration::from_secs(10)))
            .expect("the reopen is ready");
        let resent = db
            .resend(saved.clone())
            .expect_err("sent under the old generation");
        assert_eq!(
            resent.error.kind,
            ErrorKind::GenerationChanged,
            "the arm this row pins: {resent:?}"
        );
        let landed = did_it_land(&db, saved)
            .unwrap_or_else(|error| panic!("never an Err after a reopen: {error}"));
        assert_eq!(landed, Landed::Yes, "z applied before the reopen");
        let (_, value) = db.get(b"z").expect("get z").value.expect("z is there");
        assert_eq!(value.as_ref(), b"1");
        db.shutdown();
    }

    /// A-R394 E2 (tester tc2 S5), three-process mode: a txn answered `UNKNOWN_OUTCOME` (links to
    /// both secondaries held) is saved, both secondaries restart before either confirms it, and
    /// the owner, which never restarted, carries it into the new generation. After the app
    /// restarts, its resend is `GENERATION_CHANGED`, and `status` with the generation it was
    /// sent in, and with none, answers `Resolved`: the owner folds its own `Unknown` entry by
    /// the recovery's cutoff, as an embedded reopen's seed does from the durable row. The guide's
    /// `did_it_land` answers `Yes`. Integration (~4 s): one fresh open until ready, two node
    /// restarts, two app opens.
    #[config_log::retcd_test]
    fn m10_r394_e2_a_write_carried_across_a_secondary_restart_is_resolved_by_status() {
        let rt = runtime();
        let store: Arc<dyn config_core::ConfigStore> = Arc::new(config_testkit::MemStore::new());
        let dir = config_testkit::fs::temp_dir();
        let app_dir = config_testkit::fs::temp_dir();
        let mut nodes = ready_nodes(&rt, dir.path(), &store);
        let budgets = Budgets {
            warn_age_millis: 2_000,
            pause_age_millis: 4_000,
            ..fast()
        };
        let open_app = || {
            rt.block_on(Db::open_with(
                app_config(app_dir.path(), nodes.links(), ClientId(2)),
                Arc::clone(&store),
                rt.handle().clone(),
                budgets,
            ))
            .expect("the app-only open")
        };
        let mut app = open_app();
        app.put(b"x", b"1", None).expect("put x");
        nodes.links().hold(NodeId(1), NodeId(2));
        nodes.links().hold(NodeId(1), NodeId(3));
        let put = TxnPut {
            group: rdb_api::db::DEFAULT_GROUP,
            object: b"z",
            value: b"1",
            if_version: None,
        };
        let unknown = app
            .txn(&[put], Duration::from_millis(100))
            .expect_err("nothing can acknowledge it");
        assert_eq!(unknown.error.kind, ErrorKind::UnknownOutcome, "{unknown:?}");
        let saved = *unknown.request.expect("UNKNOWN_OUTCOME keeps its request");
        let (id, sent_in) = (saved.identity.request, saved.expected_generation);
        app.shutdown();
        drop(app);

        nodes.restart_node(NodeId(2)).expect("node 2 restarts");
        nodes.restart_node(NodeId(3)).expect("node 3 restarts");
        nodes.links().heal_all();
        let until = Instant::now() + crate::host::test_patience(Duration::from_secs(20));
        while nodes.get(b"z").ok().and_then(|got| got.value).is_none() {
            assert!(
                Instant::now() < until,
                "z never published after the restarts"
            );
            std::thread::sleep(Duration::from_millis(20));
        }
        while let Err(refused) = nodes.put(b"w", b"1", None) {
            assert!(Instant::now() < until, "writes never resumed: {refused}");
            std::thread::sleep(Duration::from_millis(20));
        }

        let mut app = open_app();
        let resent = app
            .resend(saved.clone())
            .expect_err("sent under the generation before the restarts");
        assert_eq!(
            resent.error.kind,
            ErrorKind::GenerationChanged,
            "the arm this row pins: {resent:?}"
        );
        for generation in [sent_in, None] {
            let status = app.status(id, generation).expect("status answers");
            assert!(
                matches!(status, TxnStatus::Resolved(_)),
                "z landed, so status({generation:?}) is Resolved: {status:?}"
            );
        }
        let landed = did_it_land(&app, saved)
            .unwrap_or_else(|error| panic!("never an Err after a generation change: {error}"));
        assert_eq!(landed, Landed::Yes, "z landed across the restarts");
        // Node 3 came back as a shadow, and the owner re-plans it regular once it caught up:
        // a commit of its own, fenced while it runs, so a read inside it is refused
        // `LEASE_EXPIRED` (gate run 2026-10-26). Wait for it to finish before reading.
        let until = Instant::now() + crate::host::test_patience(Duration::from_secs(20));
        loop {
            let owner = nodes
                .node_status()
                .into_iter()
                .find(|status| status.node == NodeId(1))
                .expect("node 1 answers a look");
            let three_regular = owner.pinned.iter().any(|member| {
                member.node == NodeId(3)
                    && member.role == rdb_core::contracts::ids::ReplicaRole::RegularSecondary
            });
            if three_regular && owner.fence.is_none() && owner.admits == Some(true) {
                break;
            }
            assert!(
                Instant::now() < until,
                "node 3 never re-planned regular, or node 1 never served after: pinned {:?}, \
                 fence {:?}, admits {:?}",
                owner.pinned,
                owner.fence,
                owner.admits
            );
            std::thread::sleep(Duration::from_millis(20));
        }
        let (_, value) = nodes.get(b"z").expect("get z").value.expect("z is there");
        assert_eq!(value.as_ref(), b"1");
        app.shutdown();
        nodes.shutdown();
    }

    /// critic-w5g A2, through `Db::call` itself: an app's txn waits at the owner (links to the
    /// secondaries held), and the process holding the copies shuts down under it, as `lr down`
    /// does. The app's call is answered `UNAVAILABLE` naming node 1 as gone out of reach, with
    /// no `no_mutation` claim, never the host fault a node of the app's own would be.
    /// Integration (~2 s): one fresh open until ready, a held link, one app open.
    #[config_log::retcd_test]
    fn m10_r357_d1_an_app_whose_owner_shuts_down_mid_call_is_told_unavailable() {
        let rt = runtime();
        let store: Arc<dyn config_core::ConfigStore> = Arc::new(config_testkit::MemStore::new());
        let dir = config_testkit::fs::temp_dir();
        let app_dir = config_testkit::fs::temp_dir();
        let mut nodes = ready_nodes(&rt, dir.path(), &store);
        let mut app = rt
            .block_on(Db::open_with(
                app_config(app_dir.path(), nodes.links(), ClientId(2)),
                Arc::clone(&store),
                rt.handle().clone(),
                fast(),
            ))
            .expect("the app-only open");
        app.put(b"x", b"1", None).expect("a put over the links");
        nodes.links().hold(NodeId(1), NodeId(2));
        nodes.links().hold(NodeId(1), NodeId(3));
        let refused = std::thread::scope(|scope| {
            let waiting = scope.spawn(|| {
                let put = TxnPut {
                    group: rdb_api::db::DEFAULT_GROUP,
                    object: b"z",
                    value: b"1",
                    if_version: None,
                };
                app.txn(&[put], Duration::from_secs(20))
            });
            std::thread::sleep(Duration::from_millis(300));
            nodes.shutdown();
            waiting.join().expect("the app's call")
        })
        .expect_err("the owner went away under the call");
        let text = refused.error.to_string();
        assert_eq!(
            (refused.error.kind, refused.error.no_mutation),
            (ErrorKind::Unavailable, false),
            "{text}"
        );
        assert!(
            text.contains("node 1, the owner, went out of reach while this call waited"),
            "{text}"
        );
        assert!(!text.contains("host fault"), "{text}");
        app.shutdown();
    }
}

/// A-R357 D1 (tester tc1): a call the owner in another process never answered, because its
/// link dropped while the call waited (`lr down`), is `UNAVAILABLE`: wait and retry, never a
/// host fault to report. The same drop by a node of this process stays a host fault.
/// review-s2 F-003: the write may have applied, so its one step is to resend the same request or
/// ask its status once the owner is back; it said "wait a few seconds and try again", which an
/// app follows with a new id.
#[test]
fn m10_r357_d1_an_owner_that_went_out_of_reach_mid_call_is_unavailable_not_a_host_fault() {
    let lost = unanswered(false, NodeId(1), Carries::Write);
    let text = lost.to_string();
    assert_eq!(
        (lost.kind, lost.retry, lost.no_mutation),
        (ErrorKind::Unavailable, RetryRule::RetryAfterRecovery, false),
        "{text}"
    );
    assert!(
        text.contains("node 1, the owner, went out of reach"),
        "{text}"
    );
    assert!(
        text.contains(
            "next: once the owner is back, send the same request again with `Db::resend`, or \
             ask `Db::status`; never send it under a new request id"
        ),
        "{text}"
    );
    assert!(!text.contains("try again"), "{text}");
    assert!(!text.contains("report this message"), "{text}");
    assert!(!text.contains("host fault"), "{text}");
    let local = unanswered(true, NodeId(1), Carries::Write).to_string();
    assert!(
        local.contains("host fault: the owner dropped the call unanswered"),
        "{local}"
    );
}

/// Issue #61: open a fresh folder, write until the owner's head is at least `writes`, trim every
/// copy to `head - keep` (`Db::trim_history`), shut down and open the folder again. Answers the
/// floor, after asserting that the reopen is ready, every copy reports it as `history_floor`
/// before and after, a put lands, every key written reads back, and no inventory failed.
#[cfg(debug_assertions)]
fn trimmed_then_reopened(method: &str, writes: u64, keep: u64) -> u64 {
    let rt = runtime();
    let store: Arc<dyn ConfigStore> = Arc::new(config_testkit::MemStore::new());
    let dir = config_testkit::fs::temp_dir();
    let patience = crate::host::test_patience(Duration::from_secs(10));
    let mut db = open(&rt, dir.path(), &store).expect("the fresh open");
    db.wait_ready(patience).expect("the fresh open is ready");
    let applied = |db: &Db| -> Vec<u64> {
        db.node_status()
            .iter()
            .map(|status| status.holds.map_or(0, |held| held.applied))
            .collect()
    };
    let mut written = 0;
    while applied(&db).first().copied().unwrap_or(0) < writes {
        written += 1;
        put_through_pauses(&db, format!("k{written}").as_bytes(), b"v", "a write");
    }
    let head = applied(&db).into_iter().max().expect("a node");
    let deadline = Instant::now() + patience;
    while applied(&db) != vec![head; 3] {
        assert!(
            Instant::now() < deadline,
            "every copy applies {head}: {:?}",
            applied(&db)
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    let through = head - keep;
    for node in ALL_NODES {
        assert_eq!(
            db.trim_history(node, through),
            Ok(through),
            "node {}",
            node.0
        );
    }
    let floors = |db: &Db| -> Vec<u64> {
        db.node_status()
            .iter()
            .map(|status| status.lengths.map_or(0, |lengths| lengths.history_floor))
            .collect()
    };
    assert_eq!(floors(&db), vec![through; 3], "trimmed");
    db.shutdown();
    drop(db);

    let db = open(&rt, dir.path(), &store).expect("the trimmed folder opens");
    db.wait_ready(patience).expect("the reopen is ready");
    put_through_pauses(&db, b"after", b"v", "a write after the reopen");
    assert_eq!(
        floors(&db),
        vec![through; 3],
        "the floor survives the reopen"
    );
    for key in (1..=written)
        .map(|n| format!("k{n}"))
        .chain(["after".to_owned()])
    {
        assert!(db.get(key.as_bytes()).is_ok(), "{key} reads back");
    }
    let failed = config_testkit::logs::lines_for_current_test(module_path!(), method)
        .into_iter()
        .filter(|line| line["@m"] == "inventory_failed")
        .count();
    assert_eq!(failed, 0, "every inventory answered");
    through
}

/// Issue #61 S1-R1, every node (design section 2, A5): a trimmed folder opens again. 12 writes,
/// every copy trimmed to `head - 4`, then the folder is shut down and opened again: every
/// node restarts. Each copy reports its inventory from F (the root rung from its trim mark, then
/// F through its head), the reopen is ready, a put lands, everything written reads back, and
/// every copy reports `history_floor` F. The per-node restart, with the ladders read directly,
/// is `host::catchup_tests::s1_r1_a_trimmed_trio_restarts_and_serves_with_its_ladders_at_the_floor`.
/// Cut: `survivor` reads the base record below F (no mark branch), red (the reopen is not
/// ready: `Blocked{NoEligibleRegular}`).
/// Integration (~3-5 s): two opens.
#[cfg(debug_assertions)]
#[config_log::retcd_test]
fn s1_r1_a_trimmed_folder_reopens_and_serves() {
    let through = trimmed_then_reopened("s1_r1_a_trimmed_folder_reopens_and_serves", 12, 4);
    assert!(through >= 8, "{through}");
}

/// Issue #61 S1-R10 cut (i) (design B1): an idle partition trimmed at its head, F = head, so the
/// record at F is the only one kept. Every node restarts (the folder opens again), and the
/// partition serves: the reopen's inventories prove the base from the mark and the record at F.
/// Cut: the trim deletes `<= F` (the record at F too), red (the reopen is not ready:
/// `Blocked{NoEligibleRegular}`).
/// Integration (~3-5 s): two opens.
#[cfg(debug_assertions)]
#[config_log::retcd_test]
fn s1_r10_i_an_idle_partition_trimmed_at_its_head_reopens_and_serves() {
    trimmed_then_reopened(
        "s1_r10_i_an_idle_partition_trimmed_at_its_head_reopens_and_serves",
        3,
        0,
    );
}

/// Issue #61 (t4's #137 note, design rev 5): a roll-forward that skips every copy below its
/// trim floor rolls none, and with the owner's copy here and empty the open is refused exactly
/// as an empty owner is (`empty_owner`), never let through holding no copy. With a
/// non-empty owner it is refused `Stale`, naming the generation no copy could take.
///
/// Function level, on the two halves the open runs (`Db::link_roll`, then `Db::unrolled` when
/// it rolled none): a real open would need a store record ahead of copies 32 levels deep. Three
/// writes, shut down; nodes 2 and 3 then link generations 2..=32 at the head (the depth
/// ceiling) and are trimmed one below it. The roll takes 33 at that seq, so its copied inherit
/// must undo the last write, which created its key, and proving the key absent before it needs
/// History below the floor (`HistoryMissing{below_floor}`). Node 1's copy is emptied.
/// Cut: `unrolled`'s empty-owner arm removed, red (`Stale`).
/// Integration (~1 s): one open, then direct calls.
#[config_log::retcd_test]
fn t61_empty_owner_with_every_copy_below_floor_refuses_open() {
    const METHOD: &str = "t61_empty_owner_with_every_copy_below_floor_refuses_open";
    let rt = runtime();
    let store: Arc<dyn ConfigStore> = Arc::new(config_testkit::MemStore::new());
    let dir = config_testkit::fs::temp_dir();
    {
        let mut db = open(&rt, dir.path(), &store).expect("the fresh open");
        db.wait_ready(crate::host::test_patience(Duration::from_secs(10)))
            .expect("the fresh open is ready");
        for key in [b"a", b"b", b"c"] {
            put_through_pauses(&db, key, b"1", "a write");
        }
        db.shutdown();
    }
    let (record, root) = match rt
        .block_on(partition_states(&store, 1))
        .expect("the record")
        .pop()
    {
        Some((_, PartitionState::Rooted(record, root))) => (record, root),
        _ => panic!("partition 1 holds a rooted record"),
    };
    let top = u64::try_from(rdb_storage::MAX_CHAIN_DEPTH).expect("a small ceiling");
    let nodes = dir.path().join("nodes");
    let mut engines: BTreeMap<NodeId, RocksEngine> = BTreeMap::new();
    let mut head = Seq::ZERO;
    for node in [2, 3] {
        let mut engine = RocksEngine::open(nodes.join(node.to_string())).expect("open copy");
        head = Seq(engine.buffered_applied(PARTITION, record.generation).0);
        for to in record.generation.0 + 1..=top {
            engine
                .inherit(PARTITION, Generation(to - 1), Generation(to), head)
                .expect("link one level deeper");
        }
        engine
            .stage_trim_history(
                PARTITION,
                Generation(top),
                rdb_storage::TrimFloor {
                    seq: Seq(head.0 - 1),
                    root_base: Seq::ZERO,
                    root_digest: rdb_core::contracts::digest::Digest::ROOT,
                },
            )
            .expect("trimmed below the head");
        engines.insert(NodeId(node), engine);
    }
    assert!(head > Seq(1), "a write below the head: {head:?}");
    std::fs::remove_dir_all(nodes.join("1")).expect("empty the owner's copy");
    engines.insert(
        NodeId(1),
        RocksEngine::open(nodes.join("1")).expect("the owner's empty copy"),
    );
    assert_eq!(record.owner, NodeId(1));
    let roll = Roll {
        count: admin::Count {
            n: 1,
            activated: record.generation,
        },
        revision: 0,
        from: Generation(top),
        to: Generation(top + 1),
        base: Seq(head.0 - 1),
        copies: vec![NodeId(2), NodeId(3)],
        record,
        root,
        possible_loss: None,
    };
    let rolled = Db::link_roll(&mut engines, dir.path(), PARTITION, &roll).expect("no fault");
    assert!(
        rolled.is_empty(),
        "every copy is below its floor: {rolled:?}"
    );
    let skipped = config_testkit::logs::lines_for_current_test(module_path!(), METHOD)
        .into_iter()
        .filter(|line| line["@m"] == "roll_forward_below_floor")
        .count();
    assert_eq!(skipped, 2);
    let instance = root.instance;
    let refused = rt.block_on(Db::unrolled(&engines, &store, &instance, &roll));
    let expected = rt
        .block_on(empty_owner(&store, &instance, &record, &root))
        .expect_err("an emptied owner of a rolled lineage is refused");
    assert_eq!(format!("{refused:?}"), format!("{expected:?}"));
    assert!(!matches!(refused, OpenError::Stale { .. }), "{refused:?}");

    // The owner's copy not empty: refused Stale, naming the generation.
    let owner = engines.remove(&NodeId(1)).expect("node 1");
    drop(owner);
    let held = engines.remove(&NodeId(2)).expect("node 2's copy");
    engines.insert(NodeId(1), held);
    match rt.block_on(Db::unrolled(&engines, &store, &instance, &roll)) {
        OpenError::Stale { generation, detail } => {
            assert_eq!(generation, top + 1);
            assert!(detail.contains("trimmed"), "{detail}");
        }
        other => panic!("Stale: {other:?}"),
    }
}

/// Issue #61 S3: open with `history_keep` and `history_budget_bytes` set, check the open hands
/// them to the restart path (`Respawn::retention`), write six records, and wait until every copy's
/// retention duty has trimmed (`history_floor` above 0). Answers the floors. With the spec's
/// defaults (30 min, 20 GiB) no copy trims in the row's patience, so a floor above 0 is the
/// setting reaching each host.
/// Cuts on both rows: the open's `Respawn` given the defaults, red (the restart path's retention
/// differs); the open's `spawn_on` given the defaults, red (no copy trims).
fn trimmed_by_settings(method: &str, keep: Option<Duration>, budget: Option<u64>) -> Vec<u64> {
    let rt = runtime();
    let store: Arc<dyn ConfigStore> = Arc::new(config_testkit::MemStore::new());
    let dir = config_testkit::fs::temp_dir();
    let patience = crate::host::test_patience(Duration::from_secs(10));
    let config = DbConfig {
        history_keep: keep,
        history_budget_bytes: budget,
        ..config(dir.path())
    };
    let expected = history_retention(&config);
    let mut db = rt
        .block_on(Db::open_with(
            config,
            Arc::clone(&store),
            rt.handle().clone(),
            fast(),
        ))
        .expect("the fresh open");
    assert_eq!(
        db.respawn.as_ref().map(|respawn| respawn.retention),
        Some(expected),
        "a restarted node keeps the open's retention"
    );
    db.wait_ready(patience).expect("the fresh open is ready");
    for n in 1..=6 {
        put_through_pauses(&db, format!("k{n}").as_bytes(), b"v", "a write");
    }
    let floors = |db: &Db| -> Vec<u64> {
        db.node_status()
            .iter()
            .map(|status| status.lengths.map_or(0, |lengths| lengths.history_floor))
            .collect()
    };
    let deadline = Instant::now() + patience;
    while floors(&db).contains(&0) {
        assert!(
            Instant::now() < deadline,
            "every copy's duty trims: {:?}",
            floors(&db)
        );
        std::thread::sleep(Duration::from_millis(50));
    }
    let trimmed = config_testkit::logs::lines_for_current_test(module_path!(), method)
        .into_iter()
        .filter(|line| line["@m"] == "host_history_trimmed")
        .count();
    assert!(trimmed >= 3, "each node logged its trim: {trimmed}");
    let floors = floors(&db);
    db.shutdown();
    floors
}

/// Issue #61 S3: `DbConfig::history_keep` reaches every host. Keep 0 and the default budget:
/// each copy's duty trims to what every copy has acknowledged.
/// Cut: `history_retention` ignores `history_keep`, red (no copy trims, and the restart path's
/// retention differs).
/// Integration (~2-4 s): one open.
#[config_log::retcd_test]
fn t61_s3_db_config_history_keep_reaches_every_host() {
    let floors = trimmed_by_settings(
        "t61_s3_db_config_history_keep_reaches_every_host",
        Some(Duration::ZERO),
        None,
    );
    assert!(floors.iter().all(|floor| *floor > 0), "{floors:?}");
}

/// Issue #61 S3: `DbConfig::history_budget_bytes` reaches every host. The default keep (30 min)
/// and a 1-byte budget: the cap trims each copy although the keep window holds everything.
/// Cut: `history_retention` ignores `history_budget_bytes`, red (no copy trims, and the
/// restart path's retention differs).
/// Integration (~2-4 s): one open.
#[config_log::retcd_test]
fn t61_s3_db_config_history_budget_bytes_reaches_every_host() {
    let floors = trimmed_by_settings(
        "t61_s3_db_config_history_budget_bytes_reaches_every_host",
        None,
        Some(1),
    );
    assert!(floors.iter().all(|floor| *floor > 0), "{floors:?}");
}

/// #200 / PR #171 review: the reopen heal's task runs in the opener's span, so its lines land
/// in the opener's own test file. Reopens a written folder; its owner heals, and that heal logs
/// `heal_members` from the runtime task. Cut: `Db::start_heal` instruments the task with
/// `Span::none()` in place of the opener's span; red at "a heal line in this test's file".
/// Integration (~1 s): one fresh open, one reopen until ready.
#[config_log::retcd_test]
fn own200_the_reopen_heal_logs_into_the_openers_test_file() {
    const METHOD: &str = "own200_the_reopen_heal_logs_into_the_openers_test_file";
    let rt = runtime();
    let store: Arc<dyn ConfigStore> = Arc::new(config_testkit::MemStore::new());
    let dir = config_testkit::fs::temp_dir();
    written_and_closed(&rt, dir.path(), &store);
    let mut db = open(&rt, dir.path(), &store).expect("the reopen");
    db.wait_ready(crate::host::test_patience(Duration::from_secs(30)))
        .expect("the reopen is ready");
    db.shutdown();
    let lines = config_testkit::logs::lines_for_current_test(module_path!(), METHOD);
    let names: std::collections::BTreeSet<_> = lines
        .iter()
        .filter_map(|line| line["@m"].as_str())
        .collect();
    assert!(
        names.contains("db_heal_started"),
        "the reopen heals: {names:?}"
    );
    assert!(
        names.contains("heal_members"),
        "a heal line in this test's file: {names:?}"
    );
}

#[config_log::retcd_test]
fn local_fenced_write_preserves_cas_and_durability_and_cannot_forward() {
    let rt = runtime();
    let store: Arc<dyn ConfigStore> = Arc::new(config_testkit::MemStore::new());
    let dir = config_testkit::fs::temp_dir();
    let mut owner = ready_db(&rt, dir.path(), &store);
    let mut app = open_app(&rt, &store, owner.links(), ClientId(2));
    let held = owner.ownership(owner.partition_for(GROUP)).unwrap().token;
    let write = |db: &Db, expect, value: &[u8]| {
        db.write_local_fenced_in(GROUP, b"local-cas", byte_doc(value), Some(expect), held)
    };
    let accepted = write(&owner, Expected::Absent, b"first").unwrap().unwrap();
    assert_eq!(
        (accepted.generation, accepted.owner_epoch),
        (held.generation, held.owner_epoch)
    );
    owner
        .wait_durable(
            GROUP,
            (accepted.generation, accepted.seq),
            Duration::from_secs(5),
        )
        .unwrap();
    let first = app.get_in(GROUP, b"local-cas").unwrap();
    let version = first.value.as_ref().unwrap().0;
    let remote = write(&app, Expected::Version(version), b"remote").unwrap_err();
    assert_eq!(remote.error.kind, ErrorKind::NotPrimary);
    assert!(remote.error.no_mutation && remote.request.is_none());
    assert_eq!(remote.status_request_id(), None);
    let stale = write(&owner, Expected::Absent, b"stale").unwrap_err();
    assert_eq!(stale.error.kind, ErrorKind::ConditionFailed);
    assert!(stale.error.no_mutation && stale.request.is_none());
    assert_eq!(
        owner.get_in(GROUP, b"local-cas").unwrap().value,
        first.value
    );
    let committed = write(&owner, Expected::Version(version), b"second")
        .unwrap()
        .unwrap();
    assert_eq!(committed.seq.0, accepted.seq.0 + 1);
    assert_eq!(
        app.get_in(GROUP, b"local-cas").unwrap().value,
        Some((version + 1, Bytes::from_static(b"second")))
    );
    app.shutdown();
    owner.shutdown();
}

/// Feed real writes through the normal three-copy open, age the rDB floor while
/// cleanup is off, then reopen with it enabled. Foreground calls and independent
/// filesystem table observations run while the background worker does the work.
#[cfg(unix)]
#[config_log::retcd_test]
fn history_reclaim_resumes_a_durable_floor_and_serves_foreground() {
    use std::os::unix::fs::MetadataExt;

    let rt = runtime();
    let store: Arc<dyn ConfigStore> = Arc::new(config_testkit::MemStore::new());
    let directory = config_testkit::fs::temp_dir();
    let patience = crate::host::test_patience(Duration::from_secs(45));
    let open = |keep: Option<Duration>, budget: Option<u64>| {
        let config = DbConfig {
            history_keep: keep,
            storage: StorageOptions {
                write_buffer_bytes: Some(8 << 20),
                memtable_budget_bytes: Some(16 << 20),
                history_reclaim_max_sst_bytes: budget,
                ..StorageOptions::default()
            },
            ..config(directory.path())
        };
        let db = rt
            .block_on(Db::open_with(
                config,
                store.clone(),
                rt.handle().clone(),
                fast(),
            ))
            .expect("open three copies");
        db.wait_ready(patience).expect("ordinary writes ready");
        db
    };
    let history_bytes = || -> Option<Vec<u64>> {
        use rocksdb::{Options, DB};
        (1..=3)
            .map(|node| {
                let path = directory.path().join("nodes").join(node.to_string());
                let options = Options::default();
                let names = DB::list_cf(&options, &path).ok()?;
                let db = DB::open_cf_for_read_only(&options, &path, &names, false).ok()?;
                db.live_files()
                    .ok()?
                    .iter()
                    .filter(|file| file.column_family_name == "history")
                    .map(|file| {
                        std::fs::metadata(path.join(file.name.trim_start_matches('/')))
                            .ok()
                            .map(|meta| meta.blocks() * 512)
                    })
                    .sum()
            })
            .collect()
    };

    let mut seed = open(None, None);
    let mut state = 0x31a3cc36ad1bf172_u64;
    let mut value = vec![0_u8; 256 << 10];
    for _ in 0..340 {
        for bytes in value.as_chunks_mut::<8>().0 {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            *bytes = state.to_le_bytes();
        }
        put_through_pauses(&seed, b"stable", &value, "fixture replacement");
    }
    seed.shutdown();
    drop(seed);

    let mut control = open(Some(Duration::ZERO), None);
    let until = Instant::now() + patience;
    while !control.node_status().iter().all(|node| {
        node.lengths
            .as_ref()
            .is_some_and(|lengths| lengths.history_floor >= 320)
    }) {
        assert!(
            Instant::now() < until,
            "all three logical History floors must advance"
        );
        std::thread::sleep(Duration::from_millis(60));
    }
    let before = history_bytes().expect("independent SST allocations after logical trim");
    assert!(before.iter().all(|&bytes| bytes > 12 << 20), "{before:?}");
    control.shutdown();
    drop(control);

    let start = Instant::now();
    let mut product = open(Some(Duration::ZERO), Some(256 << 20));
    let until = Instant::now() + patience * 2;
    let mut reads = Vec::new();
    let after = loop {
        let began = Instant::now();
        let read = product
            .get(b"stable")
            .expect("foreground read while reclaim runs");
        assert_eq!(read.value.unwrap().1.as_ref(), value.as_slice());
        reads.push(began.elapsed().as_micros() as u64);
        if let Some(after) = history_bytes().filter(|after| {
            before
                .iter()
                .zip(after)
                .all(|(before, after)| before.saturating_sub(*after) > 8 << 20)
        }) {
            break after;
        }
        assert!(
            Instant::now() < until,
            "all three physical History allocations must shrink, before={before:?}, now={:?}",
            history_bytes()
        );
        std::thread::sleep(Duration::from_millis(80));
    };
    let final_write = product
        .put(b"reclaim-control", b"after", None)
        .expect("fresh write");
    product
        .wait_durable(GROUP, (final_write.generation, final_write.seq), patience)
        .expect("ordinary durability barrier");
    let seen = product.node_status();
    assert_eq!(seen.len(), 3);
    assert!(seen.iter().all(|node| node.fault.is_none()));
    assert_eq!(
        product
            .get(b"reclaim-control")
            .unwrap()
            .value
            .unwrap()
            .1
            .as_ref(),
        b"after"
    );
    product.shutdown();
    for node in 1..=3 {
        let path = directory.path().join("nodes").join(node.to_string());
        let engine = RocksEngine::open_read_only(path).expect("independent member");
        assert!(
            engine
                .durable(final_write.partition, final_write.generation)
                .0
                >= final_write.seq.0
        );
    }
    reads.sort_unstable();
    println!(
        "history_reclaim_before={before:?} after={after:?} elapsed_ms={} foreground_reads={} p50_us={} p99_us={} max_us={} fresh_generation={} fresh_sequence={}",
        start.elapsed().as_millis(),
        reads.len(),
        reads[reads.len() / 2],
        reads[reads.len() * 99 / 100],
        reads[reads.len() - 1],
        final_write.generation.0,
        final_write.seq.0,
    );
}
