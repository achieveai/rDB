//! Background rewriting of already-removed History ranges. The worker does not create
//! tombstones or advance a retention floor.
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
    const HEADROOM_BYTES: u64 = 256 << 20;
    const MIN_EXPIRED_TABLE_BYTES: u64 = 1 << 20;

    #[derive(Default)]
    pub(crate) struct Reclaimer {
        pub(crate) next: Option<Tick>,
        pub(crate) trim_wal_sequence: u64,
        last_attempt: Option<Identity>,
        pub(crate) attempt: Option<(Identity, Seq, Task)>,
        pub(crate) settled: BTreeMap<Identity, Seq>,
    }

    impl Reclaimer {
        pub(crate) fn on_open(sequence: u64) -> Self {
            Self {
                trim_wal_sequence: sequence,
                next: None,
                last_attempt: None,
                attempt: None,
                settled: BTreeMap::new(),
            }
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
                match work.join() {
                    Ok(Ok(true)) => {
                        self.history_reclaim.settled.insert(identity, floor);
                    }
                    Ok(Ok(false)) => {}
                    Ok(Err(error)) => {
                        self.history_reclaim.settled.insert(identity, floor);
                        tracing::warn!(%error, "history_reclaim_failed");
                    }
                    Err(_) => {
                        self.history_reclaim.settled.insert(identity, floor);
                        tracing::warn!("history_reclaim_panicked");
                    }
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
            let mut pending = ranges
                .into_iter()
                .filter(|(identity, floor)| {
                    self.history_reclaim
                        .settled
                        .get(identity)
                        .is_none_or(|prior| floor > prior)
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
            match std::thread::Builder::new()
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
                }) {
                Ok(handle) => self.history_reclaim.attempt = Some((identity, floor, handle)),
                Err(error) => tracing::warn!(%error, "history_reclaim_worker_failed"),
            }
            self.history_reclaim.next = Some(now.plus_millis(CHECK_MILLIS));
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
        let start = encode_key(partition, generation, Namespace::History, &[]);
        let end = encode_key(
            partition,
            generation,
            Namespace::History,
            &floor.0.to_be_bytes(),
        );
        let files = db.live_files().map_err(|e| e.to_string())?;
        let mut total = memtable;
        let mut expired: u64 = 0;
        for file in files
            .iter()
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
        let space = rustix::fs::statvfs(path).map_err(|e| e.to_string())?;
        let free = space.f_bavail.saturating_mul(space.f_frsize);
        if total > limit || free < total.saturating_add(HEADROOM_BYTES) || busy().is_some() {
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
        let cf = db
            .cf_handle(CF_HISTORY)
            .ok_or("missing History column family")?;
        let began = Instant::now();
        let mut options = CompactOptions::default();
        options.set_exclusive_manual_compaction(false);
        options.set_bottommost_level_compaction(BottommostLevelCompaction::ForceOptimized);
        // RocksDB flushes the overlapping memtable before its compaction. This is
        // intentionally a single nonexclusive job on this background worker.
        db.compact_range_cf_opt(cf, Some(start), Some(end), &options);
        let after: u64 = db
            .live_files()
            .map_err(|e| e.to_string())?
            .iter()
            .filter(|file| file.column_family_name == CF_HISTORY)
            .map(|file| file.size as u64)
            .sum();
        tracing::info!(
            node_store = %path.display(),
            partition = partition.0,
            generation = generation.0,
            floor = floor.0,
            estimated_input = total,
            expired_file_bytes = expired,
            before_sst_bytes = total.saturating_sub(memtable),
            after_sst_bytes = after,
            millis = began.elapsed().as_millis() as u64,
            "history_reclaim_completed"
        );
        Ok(true)
    }
}
