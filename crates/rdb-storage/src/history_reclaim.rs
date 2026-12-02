//! Background rewriting of already-removed History ranges. The worker does not create
//! tombstones or advance a retention floor. Repeated unfinished jobs for the same floor
//! back off from 30 seconds to 10 minutes, while other eligible floors keep their usual turn.
use rdb_core::contracts::{
    ids::{Generation, PartitionId},
    time::Tick,
};

use crate::RocksEngine;

#[cfg(unix)]
pub(crate) use unix::Reclaimer;

impl RocksEngine {
    /// Consider a local History-only job after the caller has checked recovery and transfer
    /// holds. The job requires the existing trim batch to be WAL-durable before scheduling.
    pub fn reclaim_history_idle(&mut self, now: Tick, eligible: &[(PartitionId, Generation)]) {
        #[cfg(not(unix))]
        let _ = (now, eligible);
        #[cfg(unix)]
        self.reclaim_history_unix(now, eligible);
    }
}

#[cfg(unix)]
mod unix {
    use super::*;
    use crate::keys::{encode_key, CF_HISTORY};
    use rdb_core::contracts::{ids::Seq, storage::Namespace};
    use rocksdb::{BottommostLevelCompaction, CompactOptions, DB};
    use std::{collections::BTreeMap, path::Path, thread::JoinHandle, time::Instant};

    type Identity = (PartitionId, Generation);
    type Task = JoinHandle<std::result::Result<bool, String>>;
    const CHECK_MILLIS: u64 = 30_000;
    const MAX_RETRY_MILLIS: u64 = 10 * 60_000;
    const HEADROOM_BYTES: u64 = 256 << 20;
    const MIN_EXPIRED_TABLE_BYTES: u64 = 1 << 20;

    struct Retry {
        floor: Seq,
        delay_millis: u64,
        at: Tick,
    }

    #[derive(Default)]
    pub(crate) struct Reclaimer {
        pub(crate) next: Option<Tick>,
        pub(crate) trim_wal_sequence: u64,
        last_attempt: Option<Identity>,
        retries: BTreeMap<Identity, Retry>,
        pub(crate) attempt: Option<(Identity, Seq, Task)>,
        pub(crate) settled: BTreeMap<Identity, Seq>,
    }

    impl Reclaimer {
        pub(crate) fn on_open(sequence: u64) -> Self {
            Self {
                trim_wal_sequence: sequence,
                next: None,
                last_attempt: None,
                retries: BTreeMap::new(),
                attempt: None,
                settled: BTreeMap::new(),
            }
        }

        fn record_spawn(
            &mut self,
            identity: Identity,
            floor: Seq,
            now: Tick,
            started: std::io::Result<Task>,
        ) {
            match started {
                Ok(handle) => self.attempt = Some((identity, floor, handle)),
                Err(error) => {
                    self.retry_later(identity, floor, now);
                    tracing::warn!(%error, "history_reclaim_worker_failed");
                }
            }
            self.next = Some(now.plus_millis(CHECK_MILLIS));
        }

        fn retry_later(&mut self, identity: Identity, floor: Seq, now: Tick) {
            let delay_millis = self
                .retries
                .get(&identity)
                .filter(|retry| retry.floor == floor)
                .map_or(CHECK_MILLIS, |retry| {
                    (retry.delay_millis * 2).min(MAX_RETRY_MILLIS)
                });
            self.retries.insert(
                identity,
                Retry {
                    floor,
                    delay_millis,
                    at: now.plus_millis(delay_millis),
                },
            );
        }
    }

    impl Drop for Reclaimer {
        fn drop(&mut self) {
            // Close must release the member directory before a normal restart.
            // A running worker owns a DB reference until it finishes.
            if let Some((_, _, work)) = self.attempt.take() {
                if work.join().is_err() {
                    tracing::warn!("history_reclaim_panicked_during_close");
                }
            }
        }
    }

    impl RocksEngine {
        pub(super) fn reclaim_history_unix(&mut self, now: Tick, eligible: &[Identity]) {
            let Some(limit) = self.storage_options().history_reclaim_max_sst_bytes else {
                return;
            };
            if let Some((_, _, work)) = &self.history_reclaim.attempt {
                if !work.is_finished() {
                    return;
                }
                let (identity, floor, work) = self.history_reclaim.attempt.take().unwrap();
                let settled = match work.join() {
                    Ok(Ok(settled)) => settled,
                    Ok(Err(error)) => {
                        tracing::warn!(%error, "history_reclaim_failed");
                        false
                    }
                    Err(_) => {
                        tracing::warn!("history_reclaim_panicked");
                        false
                    }
                };
                if settled {
                    self.history_reclaim.settled.insert(identity, floor);
                    self.history_reclaim.retries.remove(&identity);
                } else {
                    self.history_reclaim.retry_later(identity, floor, now);
                }
                self.history_reclaim.next = Some(now.plus_millis(CHECK_MILLIS));
            }
            if self.history_reclaim.next.is_some_and(|at| now < at)
                || !self.wal_synced_through_latest()
                || self.claim.is_none()
            {
                return;
            }

            // Include only the actual marks of eligible lineages and their linked parents;
            // those marks were clamped by the original logical trim.
            let mut ranges = BTreeMap::new();
            for &(partition, generation) in eligible {
                let mut level = generation;
                while let Some(marks) = self.lineages.get(&(partition, level)) {
                    let link = self.link(partition, level);
                    let first_possible = link.map_or(1, |link| link.base.0.saturating_add(1));
                    if let Some(floor) = marks.floor.filter(|floor| floor.seq.0 > first_possible) {
                        ranges.insert((partition, level), floor.seq);
                    }
                    let Some(link) = link else {
                        break;
                    };
                    level = link.parent;
                }
            }
            self.history_reclaim
                .settled
                .retain(|identity, _| ranges.contains_key(identity));
            // A temporarily held floor keeps its backoff. A newer floor starts fresh.
            self.history_reclaim.retries.retain(|identity, retry| {
                self.lineages
                    .get(identity)
                    .and_then(|marks| marks.floor)
                    .is_some_and(|floor| floor.seq == retry.floor)
            });
            let mut pending = ranges
                .into_iter()
                .filter(|(identity, floor)| {
                    self.history_reclaim
                        .settled
                        .get(identity)
                        .is_none_or(|prior| floor > prior)
                        && self
                            .history_reclaim
                            .retries
                            .get(identity)
                            .is_none_or(|retry| now >= retry.at)
                })
                .collect::<BTreeMap<_, _>>();
            let chosen = self.history_reclaim.last_attempt.and_then(|last| {
                use std::ops::Bound::{Excluded, Unbounded};
                pending
                    .range((Excluded(last), Unbounded))
                    .next()
                    .map(|(&identity, _)| identity)
            });
            let Some((identity, floor)) = chosen
                .and_then(|identity| pending.remove_entry(&identity))
                .or_else(|| pending.pop_first())
            else {
                return;
            };
            self.history_reclaim.last_attempt = Some(identity);
            // Keep the claim (and the DB lock) until background RocksDB work exits.
            let claim = self.claim.clone();
            let db = self.db.clone();
            let path = self.path().to_path_buf();
            let sequence = db.latest_sequence_number();
            let trim = self.history_reclaim.trim_wal_sequence;
            let memtable = self.storage_options().effective_memtable_budget_bytes() as u64;
            let subscriber = tracing::dispatcher::get_default(Clone::clone);
            let parent = tracing::Span::current();
            let started = std::thread::Builder::new()
                .name("rdb-history-reclaim".into())
                .spawn(move || {
                    let _claim = claim;
                    tracing::dispatcher::with_default(&subscriber, || {
                        parent.in_scope(|| {
                            run(
                                &db,
                                &path,
                                identity,
                                floor,
                                (sequence, trim),
                                memtable,
                                limit,
                            )
                        })
                    })
                });
            self.history_reclaim
                .record_spawn(identity, floor, now, started);
        }
    }

    fn run(
        db: &DB,
        path: &Path,
        (partition, generation): Identity,
        floor: Seq,
        (sequence, trim): (u64, u64),
        memtable: u64,
        limit: u64,
    ) -> Result<bool, String> {
        let get = |property: &str| db.property_int_value(property).map_err(|e| e.to_string());
        let busy = || {
            for property in [
                "rocksdb.num-running-compactions",
                "rocksdb.num-running-flushes",
                "rocksdb.background-errors",
            ] {
                if get(property).ok().flatten() != Some(0) {
                    return Some(property);
                }
            }
            // The host keeps a RocksDB view at its current applied watermark. An
            // already-trimmed view observes the tombstone and need not block recovery
            // of disk space; RocksDB still preserves all held snapshot semantics.
            if !get("rocksdb.oldest-snapshot-sequence")
                .ok()
                .flatten()
                .is_some_and(|oldest| {
                    oldest >= trim || oldest == 0 && get("rocksdb.num-snapshots") == Ok(Some(0))
                })
            {
                return Some("older_snapshot");
            }
            (db.latest_sequence_number() != sequence).then_some("foreground_write")
        };
        if let Some(reason) = busy() {
            tracing::info!(
                node_store = %path.display(),
                partition = partition.0,
                generation = generation.0,
                floor = floor.0,
                reason,
                "history_reclaim_busy"
            );
            return Ok(false);
        }
        compact_history(
            db,
            path,
            (partition, generation),
            floor,
            memtable,
            |total| {
                let space = rustix::fs::statvfs(path).map_err(|e| e.to_string())?;
                let free = space.f_bavail.saturating_mul(space.f_frsize);
                if total > limit || free < total.saturating_add(HEADROOM_BYTES) || busy().is_some()
                {
                    tracing::debug!(
                        partition = partition.0,
                        generation = generation.0,
                        floor = floor.0,
                        input_budget = limit,
                        estimated_input = total,
                        free,
                        "history_reclaim_deferred"
                    );
                    return Ok(false);
                }
                Ok(true)
            },
        )
    }

    fn compact_history(
        db: &DB,
        path: &Path,
        (partition, generation): Identity,
        floor: Seq,
        memtable: u64,
        admit: impl FnOnce(u64) -> Result<bool, String>,
    ) -> Result<bool, String> {
        let start = encode_key(partition, generation, Namespace::History, &[]);
        let end = encode_key(
            partition,
            generation,
            Namespace::History,
            &floor.0.to_be_bytes(),
        );
        let history_bytes = || -> Result<(u64, u64), String> {
            let files = db.live_files().map_err(|e| e.to_string())?;
            let mut total = 0u64;
            let mut expired = 0u64;
            for file in files
                .into_iter()
                .filter(|file| file.column_family_name == CF_HISTORY)
            {
                total = total.saturating_add(file.size as u64);
                if file.num_entries > file.num_deletions
                    && file.start_key.as_ref().is_some_and(|key| key >= &start)
                    && file.end_key.as_ref().is_some_and(|key| key < &end)
                {
                    expired = expired.saturating_add(file.size as u64);
                }
            }
            Ok((total, expired))
        };
        let (before, expired) = history_bytes()?;
        if expired < MIN_EXPIRED_TABLE_BYTES {
            tracing::debug!(
                node_store = %path.display(),
                partition = partition.0,
                generation = generation.0,
                floor = floor.0,
                expired_file_bytes = expired,
                "history_reclaim_no_expired_tables"
            );
            return Ok(true);
        }
        let total = before.saturating_add(memtable);
        if !admit(total)? {
            return Ok(false);
        }
        let cf = db
            .cf_handle(CF_HISTORY)
            .ok_or("missing History column family")?;
        let began = Instant::now();
        let mut options = CompactOptions::default();
        options.set_exclusive_manual_compaction(false);
        options.set_bottommost_level_compaction(BottommostLevelCompaction::ForceOptimized);
        // RocksDB flushes the overlapping memtable before its compaction. This is
        // intentionally a single nonexclusive job on this background worker.
        db.compact_range_cf_opt(cf, Some(&start), Some(&end), &options);
        // The binding discards CompactRange's status. Automatic compaction may also
        // replace files concurrently, so check remaining eligible bytes directly.
        let (after, remaining) = history_bytes()?;
        if remaining >= MIN_EXPIRED_TABLE_BYTES {
            tracing::warn!(
                node_store = %path.display(),
                partition = partition.0,
                generation = generation.0,
                floor = floor.0,
                remaining_expired_bytes = remaining,
                "history_reclaim_expired_tables_remain"
            );
            return Ok(false);
        }
        tracing::info!(
            node_store = %path.display(),
            partition = partition.0,
            generation = generation.0,
            floor = floor.0,
            estimated_input = total,
            expired_file_bytes = expired,
            before_sst_bytes = before,
            after_sst_bytes = after,
            millis = began.elapsed().as_millis() as u64,
            "history_reclaim_completed"
        );
        Ok(true)
    }

    #[cfg(test)]
    mod tests {
        use super::*;
        use crate::{StorageOptions, TrimFloor};
        use rdb_core::contracts::{
            authority::Lineage,
            digest::Digest,
            ids::{ConfigVersion, OwnerEpoch},
        };
        use rdb_sim::storage::history::canonical_history;

        fn expired_history(path: &Path, identity: Identity) -> DB {
            use rocksdb::{ColumnFamilyDescriptor, DBCompressionType, Options};

            let mut options = Options::default();
            options.create_if_missing(true);
            options.create_missing_column_families(true);
            options.set_compression_type(DBCompressionType::None);
            options.set_disable_auto_compactions(true);
            let key = encode_key(
                identity.0,
                identity.1,
                Namespace::History,
                &1u64.to_be_bytes(),
            );
            let history_cf = ColumnFamilyDescriptor::new(CF_HISTORY, options.clone());
            let db = DB::open_cf_descriptors(&options, path, [history_cf]).unwrap();
            let history = db.cf_handle(CF_HISTORY).unwrap();
            db.put_cf(history, &key, vec![1; 2 << 20]).unwrap();
            db.flush_cf(history).unwrap();
            db.delete_range_cf(
                history,
                key,
                encode_key(
                    identity.0,
                    identity.1,
                    Namespace::History,
                    &2u64.to_be_bytes(),
                ),
            )
            .unwrap();
            db
        }

        #[config_log::retcd_test]
        fn refused_or_failed_admission_leaves_expired_files_in_place() {
            with_compaction_watchdog(|| {
                let dir = config_testkit::fs::temp_dir();
                let identity = (PartitionId(7), Generation(3));
                let db = expired_history(dir.path(), identity);
                let data_files = || {
                    db.live_files()
                        .unwrap()
                        .into_iter()
                        .filter(|f| {
                            f.column_family_name == CF_HISTORY && f.num_entries > f.num_deletions
                        })
                        .map(|f| f.name)
                        .collect::<std::collections::BTreeSet<_>>()
                };
                let before = data_files();
                assert!(!before.is_empty());
                for answer in [Ok(false), Err("headroom unknown".to_owned())] {
                    let result =
                        compact_history(&db, dir.path(), identity, Seq(2), 0, |_| answer.clone());
                    assert_eq!(result, answer);
                    assert_eq!(data_files(), before);
                }
                // On the same writable DB, actually admitting the compaction retires those files.
                assert!(
                    compact_history(&db, dir.path(), identity, Seq(2), 0, |_| Ok(true)).unwrap()
                );
                assert!(data_files().is_disjoint(&before));
            });
        }

        #[config_log::retcd_test]
        fn refused_compaction_with_expired_files_stays_pending() {
            with_compaction_watchdog(|| {
                let dir = config_testkit::fs::temp_dir();
                let identity = (PartitionId(7), Generation(3));
                drop(expired_history(dir.path(), identity));
                // RocksDB refuses manual compaction on a read-only handle. The C binding
                // discards that error, so the remaining expired SST is our observable signal.
                let db = DB::open_cf_for_read_only(
                    &rocksdb::Options::default(),
                    dir.path(),
                    [CF_HISTORY],
                    false,
                )
                .unwrap();
                let expected_expired: u64 = db
                    .live_files()
                    .unwrap()
                    .iter()
                    .filter(|file| {
                        file.column_family_name == CF_HISTORY
                            && file.num_entries > file.num_deletions
                    })
                    .map(|file| file.size as u64)
                    .sum();
                assert!(expected_expired >= MIN_EXPIRED_TABLE_BYTES);
                let settled =
                    compact_history(&db, dir.path(), identity, Seq(2), 0, |_| Ok(true)).unwrap();
                assert!(!settled);
                let events = config_testkit::logs::lines_for_current_test(
                    module_path!(),
                    "refused_compaction_with_expired_files_stays_pending",
                );
                let remaining: Vec<_> = events
                    .iter()
                    .filter(|event| event["@m"] == "history_reclaim_expired_tables_remain")
                    .map(|event| event["remaining_expired_bytes"].as_u64())
                    .collect();
                assert_eq!(remaining, [Some(expected_expired)]);
            });
        }

        fn seed_floor(engine: &mut RocksEngine, id: Identity) -> TrimFloor {
            let lineage = Lineage {
                partition: id.0,
                generation: id.1,
                owner_epoch: OwnerEpoch(1),
            };
            for batch in canonical_history(lineage, ConfigVersion(1), 3)
                .unwrap()
                .batches
            {
                engine.commit(batch).unwrap();
            }
            let floor = TrimFloor {
                seq: Seq(2),
                root_base: Seq::ZERO,
                root_digest: Digest::ROOT,
            };
            engine.stage_trim_history(id.0, id.1, floor).unwrap();
            engine.sync_wal_through(Vec::new()).unwrap();
            floor
        }

        fn worker_timeout() -> std::time::Duration {
            std::time::Duration::from_secs(5) * config_testkit::poll::deadline_scale()
        }

        // RocksDB joins native pool threads during process exit. A timed-out Rust
        // thread alone would still let a stuck compaction hang the whole test binary.
        fn with_compaction_watchdog(work: impl FnOnce()) {
            run_compaction_watchdog(worker_timeout(), work)
                .unwrap_or_else(|error| panic!("{error}"));
        }

        const COMPACTION_CHILD_READY: &str = "native compaction child ready";

        fn run_compaction_watchdog(
            work_budget: std::time::Duration,
            work: impl FnOnce(),
        ) -> Result<(), String> {
            use rustix::process::{getpid, kill_process, Signal};
            use std::{
                fs,
                io::{self, Read},
                process::{Child, Command, ExitStatus, Stdio},
                sync::mpsc,
                time::Duration,
            };

            const CHILD_DIR: &str = "RDB_HISTORY_COMPACTION_TEST_CHILD_DIR";
            const OUTPUT_FILE: &str = "child-output";
            if let Some(dir) = std::env::var_os(CHILD_DIR) {
                // Only the parent holds the write end. Even SIGKILL closes it. Stop
                // the whole child directly, since native shutdown may itself be stuck.
                std::thread::spawn(|| {
                    let _ = io::stdin().read_exact(&mut [0]);
                    kill_process(getpid(), Signal::KILL).expect("stop orphaned compaction test");
                });
                eprintln!("{COMPACTION_CHILD_READY}");
                fs::write(Path::new(&dir).join("ready"), []).unwrap();
                work();
                fs::write(Path::new(&dir).join("completed"), []).unwrap();
                return Ok(());
            }
            let dir = config_testkit::fs::temp_dir();
            let child_dir = dir.path().to_path_buf();
            let output_path = child_dir.join(OUTPUT_FILE);
            let ready_path = child_dir.join("ready");
            let output = fs::File::create(&output_path).unwrap();
            let current = std::thread::current();
            let test = current.name().expect("libtest names its test thread");
            let (abort, aborted) = mpsc::channel::<Child>();
            let (done, reaped) = mpsc::channel();
            // Start the reaper before any child exists. It owns the scratch directory on
            // timeout and reads the final output after the child stops writing.
            let reaper = std::thread::Builder::new()
                .spawn(move || {
                    let Ok(mut child) = aborted.recv() else {
                        return;
                    };
                    let no_child = Some(rustix::io::Errno::CHILD.raw_os_error());
                    let status = loop {
                        match child.try_wait() {
                            Ok(Some(status)) => break Some(status),
                            Ok(None) => {
                                let _ = child.kill();
                            }
                            Err(e) if e.raw_os_error() == no_child => break None,
                            Err(_) => {}
                        }
                        // A failed kill or wait can be transient.
                        std::thread::sleep(Duration::from_millis(50));
                    };
                    let output =
                        fs::read_to_string(dir.path().join(OUTPUT_FILE)).unwrap_or_default();
                    drop(dir);
                    let _ = done.send((status, output));
                })
                .expect("start native compaction test reaper");
            let mut child = Command::new(std::env::current_exe().unwrap())
                .args(["--exact", test, "--test-threads=1", "--nocapture"])
                .env(CHILD_DIR, &child_dir)
                .env("RETCD_TEST_DATA_DIR", &child_dir)
                .stdin(Stdio::piped())
                .stdout(output.try_clone().unwrap())
                .stderr(output)
                .spawn()
                .expect("start native compaction test");
            // Keep the write end open until success or the watchdog fires.
            let parent_pipe = child.stdin.take().unwrap();
            let wait = |child: &mut Child| -> io::Result<ExitStatus> {
                let mut until = Instant::now() + worker_timeout();
                let mut ready = false;
                loop {
                    if let Some(status) = child.try_wait()? {
                        return Ok(status);
                    }
                    if !ready && ready_path.is_file() {
                        ready = true;
                        until = Instant::now() + work_budget;
                    }
                    if Instant::now() >= until {
                        return Err(io::ErrorKind::TimedOut.into());
                    }
                    std::thread::sleep(Duration::from_millis(10));
                }
            };
            let status = match wait(&mut child) {
                Ok(status) => status,
                Err(error) => {
                    drop(parent_pipe);
                    abort.send(child).expect("hand off compaction child");
                    let reaping = match reaped.recv_timeout(worker_timeout()) {
                        Ok((Some(status), output)) => format!("child exit: {status}\n{output}"),
                        Ok((None, output)) => format!("child already reaped\n{output}"),
                        Err(error) => format!("waiting for child exit: {error}"),
                    };
                    return Err(format!("native compaction test {test}: {error}; {reaping}"));
                }
            };
            let result = if status.success() && child_dir.join("completed").is_file() {
                Ok(())
            } else {
                Err(format!(
                    "native compaction test {test} exited {status}: {}",
                    fs::read_to_string(output_path).unwrap()
                ))
            };
            drop(abort);
            reaper.join().expect("stop native compaction test reaper");
            result
        }

        #[config_log::retcd_test]
        fn watchdog_reaps_a_blocked_child_and_keeps_its_diagnostics() {
            let budget =
                std::time::Duration::from_millis(200) * config_testkit::poll::deadline_scale();
            let error = run_compaction_watchdog(budget, || loop {
                std::thread::park();
            })
            .expect_err("a blocked child must time out");
            assert!(
                error.contains(&std::io::ErrorKind::TimedOut.to_string()),
                "{error}"
            );
            assert!(error.contains("child exit: signal: 9"), "{error}");
            assert!(error.contains(COMPACTION_CHILD_READY), "{error}");
        }

        fn inject_completion(
            engine: &mut RocksEngine,
            identity: Identity,
            floor: Seq,
            now: Tick,
            result: fn() -> Result<bool, String>,
        ) {
            engine.history_reclaim.attempt = Some((identity, floor, std::thread::spawn(result)));
            let deadline = Instant::now() + worker_timeout();
            while engine.history_reclaim.attempt.is_some() {
                assert!(Instant::now() < deadline, "timed out collecting job");
                engine.reclaim_history_idle(now, &[identity]);
                std::thread::yield_now();
            }
        }

        fn take_scheduled(engine: &mut RocksEngine, identity: Identity, floor: Seq) {
            let (chosen, through, task) = engine
                .history_reclaim
                .attempt
                .take()
                .expect("scheduled cleanup");
            assert_eq!((chosen, through), (identity, floor));
            // Even if RocksDB stalls, the waiting test can exit without joining that worker.
            let (finished, result) = std::sync::mpsc::channel();
            std::thread::spawn(move || {
                let _ = finished.send(task.join());
            });
            result
                .recv_timeout(worker_timeout())
                .expect("scheduled cleanup timed out")
                .expect("scheduled worker panicked")
                .expect("scheduled cleanup failed");
        }

        #[config_log::retcd_test]
        fn failed_cleanup_retries_the_same_durable_floor_after_backoff() {
            let outcomes: [fn() -> Result<bool, String>; 3] = [
                || Ok(false),
                || Err("transient disk error".to_owned()),
                || panic!("worker fault"),
            ];
            for outcome in outcomes {
                let dir = config_testkit::fs::temp_dir();
                let options = StorageOptions {
                    history_reclaim_max_sst_bytes: Some(u64::MAX),
                    ..Default::default()
                };
                let mut engine = RocksEngine::open_with(dir.path(), options).unwrap();
                let identity = (PartitionId(1), Generation(1));
                let floor = seed_floor(&mut engine, identity);
                let mut now = Tick::ZERO;
                for delay in [30_000, 60_000, 120_000, 240_000, 480_000, 600_000, 600_000] {
                    inject_completion(&mut engine, identity, floor.seq, now, outcome);
                    engine.reclaim_history_idle(now.plus_millis(delay - 1), &[identity]);
                    assert!(
                        engine.history_reclaim.attempt.is_none(),
                        "early retry at {delay}"
                    );
                    now = now.plus_millis(delay);
                    engine.reclaim_history_idle(now, &[identity]);
                    take_scheduled(&mut engine, identity, floor.seq);
                }
            }
        }

        #[config_log::retcd_test]
        fn failed_spawn_defers_only_its_floor_and_success_clears_its_retry() {
            let dir = config_testkit::fs::temp_dir();
            let mut engine = RocksEngine::open_with(
                dir.path(),
                StorageOptions {
                    history_reclaim_max_sst_bytes: Some(u64::MAX),
                    ..StorageOptions::default()
                },
            )
            .unwrap();
            let first = (PartitionId(1), Generation(1));
            let other = (PartitionId(2), Generation(1));
            let floor = seed_floor(&mut engine, first).seq;
            seed_floor(&mut engine, other);
            for now in [Tick::ZERO, Tick(CHECK_MILLIS)] {
                engine.history_reclaim.record_spawn(
                    first,
                    floor,
                    now,
                    Err(std::io::Error::other("cannot spawn worker")),
                );
            }

            let halfway = Tick(2 * CHECK_MILLIS);
            engine.reclaim_history_idle(halfway, &[first]);
            assert!(engine.history_reclaim.attempt.is_none());
            engine.reclaim_history_idle(halfway, &[first, other]);
            take_scheduled(&mut engine, other, floor);
            let due = Tick(3 * CHECK_MILLIS);
            engine.reclaim_history_idle(due, &[first]);
            take_scheduled(&mut engine, first, floor);
            inject_completion(&mut engine, first, floor, due, || Ok(true));
            assert!(!engine.history_reclaim.retries.contains_key(&first));
            engine.reclaim_history_idle(due.plus_millis(MAX_RETRY_MILLIS), &[first]);
            assert!(
                engine.history_reclaim.attempt.is_none(),
                "settled floor must stay idle"
            );
        }

        #[config_log::retcd_test]
        fn one_floors_backoff_allows_other_work_and_resets_on_advance() {
            let dir = config_testkit::fs::temp_dir();
            let mut engine = RocksEngine::open_with(
                dir.path(),
                StorageOptions {
                    history_reclaim_max_sst_bytes: Some(u64::MAX),
                    ..StorageOptions::default()
                },
            )
            .unwrap();
            let first = (PartitionId(1), Generation(1));
            let other = (PartitionId(2), Generation(1));
            let mut floor = seed_floor(&mut engine, first);
            seed_floor(&mut engine, other);
            let mut now = Tick::ZERO;
            for delay in [30_000, 60_000] {
                inject_completion(&mut engine, first, floor.seq, now, || Ok(false));
                now = now.plus_millis(delay);
                engine.reclaim_history_idle(now, &[first]);
                take_scheduled(&mut engine, first, floor.seq);
            }
            // The third failure defers this floor for 120 s. Another floor should run after
            // the normal 30 s store-wide limit, including while the first is temporarily held.
            inject_completion(&mut engine, first, floor.seq, now, || Ok(false));
            engine.reclaim_history_idle(now.plus_millis(CHECK_MILLIS), &[other]);
            take_scheduled(&mut engine, other, floor.seq);
            engine.reclaim_history_idle(now.plus_millis(CHECK_MILLIS * 2), &[first]);
            assert!(engine.history_reclaim.attempt.is_none());

            floor.seq = Seq(3);
            engine.stage_trim_history(first.0, first.1, floor).unwrap();
            engine.sync_wal_through(Vec::new()).unwrap();
            engine.reclaim_history_idle(now.plus_millis(CHECK_MILLIS * 2), &[first]);
            take_scheduled(&mut engine, first, floor.seq);
        }
    }
}
