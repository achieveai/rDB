//! One thread per rDB node (M9 architecture §3, §4).
//!
//! The thread **solely owns** its node's [`RocksEngine`], the six kernel modules, the adopted
//! authority triple and the timer wheel. Nothing outside it reads the engine: a client's value
//! leaves the thread as owned bytes, read from the step view of the step that answered it (§4.2).
//!
//! It mirrors the simulator's `Dispatcher` and `Runner` (`rdb_sim::harness`), on a wall clock:
//!
//! * **Offers.** A kernel event goes to its named consumers first, in [`route::offer_order`],
//!   then to the rest. A storage completion a module asked for goes to that module alone. Each
//!   module's effects are carried out before the next module is offered the event. A decline by
//!   a named consumer of a routed event, or by the addressee, is a host fault, as it stops a sim
//!   run.
//! * **The hop is zero.** Every completion is queued behind the current event, FIFO, and the
//!   queue is drained before the next mailbox message.
//! * **Duties no kernel emits (§4.1).** A flush every [`HOST_FLUSH_EVERY_MILLIS`], the health
//!   evaluation L1 is owed every [`HEALTH_EVAL_PERIOD_MILLIS`], A1's first `AcquireDue` on the
//!   primary [`ACQUIRE_AFTER_RECOVERED_MILLIS`] after the recovery, the start-of-process
//!   revocation replay (none persisted in M9: Decision 4), and the retention trim every
//!   [`HOST_TRIM_EVERY_MILLIS`] (ADR-rdb-0004 §4, achieveai/rDB#34).
//! * **Fail loud (§4.4).** An effect the host cannot serve logs `host_unsupported` and faults the
//!   node. A faulted node answers every later call with the fault and runs nothing else. It never
//!   drops an effect and never fakes an answer.

use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::path::PathBuf;
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, Sender, TryRecvError};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use crate::db::error::{FEED_HISTORY_STEP, FEED_OTHER_COPY_STEP, FEED_STOPPED_STEP};
use bytes::Bytes;
use rdb_core::authority::clock::{expiry_proven, ClockView};
use rdb_core::authority::grant::GrantRecord;
use rdb_core::authority::partition::{
    PartitionLifecycle, PartitionRecord, RecordMember, INSTANCE_LEN,
};
use rdb_core::authority::{Authority, AuthorityState, AuthorityTimer};
use rdb_core::contracts::authority::{
    AuthorityEffect, AuthorityEvent, AuthorityFact, AuthorityView, BlockReason, Boundary,
    DenyReason, FenceCredential, FenceScope, FencingProof, Lineage, PartitionMode, Revocation,
    Verdict,
};
use rdb_core::contracts::control::ControlEvent;
use rdb_core::contracts::digest::{Digest, Domain};
use rdb_core::contracts::envelope::{ReplicaProgress, ReplicationEnvelope};
use rdb_core::contracts::errors::{ErrorKind, RdbError};
use rdb_core::contracts::event::{
    Budgets, ClientEvent, Effect, EffectKind, Event, EventKind, KernelEffect, KernelEvent, Module,
    ModuleName, ReplyEffect, StepCtx,
};
use rdb_core::contracts::ids::{
    AffinityId, AppliedSeq, BatchId, BootId, ConfigVersion, CorrelationId, DurableSeq, EventId,
    FlushTicket, Generation, MessageId, NodeId, OwnerEpoch, PartitionId, ReplicaRole, RequestId,
    RequestIdentity, Revision, Seq, SnapshotHandle, TenantId, TimerId, TimerVersion,
};
use rdb_core::contracts::ignore::KernelIgnoredReason;
use rdb_core::contracts::membership::{CopyId, Member, PartitionConfig};
use rdb_core::contracts::publication::{PublicationEffect, PublicationEvent};
use rdb_core::contracts::recovery::{
    CommittedWithout, DurableProof, LineageAnchor, NoteState, PriorMember, PriorRecord,
    RecoveryEffect, RecoveryEvent, RecoveryPlan, RecoveryResult, SurvivorInventory, TailRelease,
};
use rdb_core::contracts::storage::{
    CapturedPrefix, DurablePrefix, Namespace, SnapshotRead, StorageEvent, StorageFault, StoreEffect,
};
use rdb_core::contracts::time::{Tick, TimerEffect, TimerFired};
use rdb_core::contracts::trace::ReadServiceOutcome;
use rdb_core::contracts::transport::{Frame, PeerLabel, SendEffect, TransportEvent};
use rdb_core::contracts::txn::{Condition, Mutation, TxnRequest, TxnResult, TxnStatus};
use rdb_core::contracts::version::{API_VERSION, ENVELOPE_VERSION};
use rdb_core::partition_map::{affinity_hash, partition_of};
use rdb_core::protection::{Mode, Protection, HEALTH_EVAL_TIMER};
use rdb_core::publication::{Publication, ReplicationView};
use rdb_core::recovery::{Recovery, RecoveryPhase};
use rdb_core::replication::append::{
    record_batch, AppendReceiver, CatchUpPlan, Head, ReceiverInit,
};
use rdb_core::replication::progress::DigestLookup;
use rdb_core::replication::{wire, Replication};
use rdb_core::route::{self, Arm, Edge};
use rdb_core::transaction::dedup::DedupIndex;
use rdb_core::transaction::{FreezeCause, Inflight, Limits, QueueMode, Transaction, TxnKernel};
use rdb_storage::TrimFloor;
use rdb_storage::{
    InheritError, Inherited, PossibleLossMark, PublishMark, RocksEngine, RocksSnapshot,
    StorageOptions, MAX_CHAIN_DEPTH,
};
use rdb_value::blob::{Blob, Upload};
use rdb_value::collection::{CollectionKind, ElemOp, Members};
use rdb_value::delta::{ApplyError, Delta};
use rdb_value::keys::{
    list_objects, list_values, list_versions, parse, root_key, IdValue, ListError, Listed, RootKey,
};
use rdb_value::list::{Items, ListOp, Start, Token, DEFAULT_BLOCK_MAX};
use rdb_value::repair::Cleared;
use rdb_value::value::Value;
use rdb_value::{Compiled, Corrupt, Document, Expected, ValueError};

use crate::clock::{ClockGuard, HostClock};
use crate::control::ControlAdapter;
use crate::db::ApiError;
use crate::feed::{self, FeedCursor, FeedPage};
use crate::ownership::{
    deactivating_lead_millis, ownership_due, ownership_step, Judged, OwnState, OwnerToken,
    OwnerViews, OwnershipEvent, Step, Subscriber,
};
use crate::transport::Links;

mod dedup_fill;
use dedup_fill::{Crossed, Fill};
pub mod snapshot;
use snapshot::{SnapshotChunk, SnapshotOffer, SnapshotOfferRefused, SnapshotPull};
mod retention;
pub(crate) use retention::HistoryRetention;
use retention::{RetentionState, RETENTION_DUTY_MILLIS};

/// The boot every node starts at when a `Db` opens; the scenarios lowering uses the same value
/// (`rdb_sim` tests, `support::scenarios::run::BOOT`). `Db::restart_node` starts a node again
/// at its previous boot plus one (M9 S2b).
pub const BOOT: BootId = BootId(1);

/// The host flusher's period, in milliseconds. The same value as the scenarios lowering's
/// `HOST_FLUSH_EVERY_MILLIS`. Mandatory: without it a recovered copy reports durable 0 for ever
/// and L1 never resumes (L-R177gf; s0-probe, control D).
pub const HOST_FLUSH_EVERY_MILLIS: u64 = 100;

/// #90: how often a primary looks for copies a barrier can now ask.
const BARRIER_DUTY_MILLIS: u64 = 5;

/// #87: how long a feed call waits for the control read it started, at most, before it is
/// refused "call again". A read of `partitions/{p}` takes milliseconds; this is under the
/// default `Timeouts::read` (1 s), so a caller hears the refusal rather than its own timeout.
const FEED_READ_WAIT_MILLIS: u64 = 500;

/// #90: the most barriers one node holds at once: 256 partitions at a 5 s timeout hold 1280. A
/// bound, so a stalled disk cannot grow the table without limit.
pub(crate) const MAX_BARRIERS: usize = 4096;

/// The trim duty's period, in milliseconds: how often the host looks for published writes
/// older than [`Budgets::dedup_retention_millis`] and lets T1 and P1 drop their retained
/// answers (achieveai/rDB#34).
pub const HOST_TRIM_EVERY_MILLIS: u64 = 1_000;

/// D6 (ruling A-R172): the trim duty deletes trimmed Dedup rows on disk at most once per this
/// period: a quarter of the retention, and never less often than once a minute.
fn trim_delete_period(retention_millis: u64) -> u64 {
    (retention_millis / 4).min(60_000)
}

/// A-R183 C2 (critic-d6b): the most publish marks a partition keeps, besides the newest of each
/// generation. 64 marks of 24 bytes span the whole retention in about 1.5 KB.
const PUBLISH_MARKS: usize = 64;

/// A publish mark as the host holds it: `(generation, seq, tick)`, a `published_at` entry.
type Mark = (Generation, Seq, Tick);

/// The width of one `published_at` bucket (design-ackfloor §3).
const PUBLISH_BUCKET_MILLIS: u64 = 1_000;

/// Record that `generation` published through `seq` at `now`: one `published_at` entry per
/// (generation, `width` ms bucket), not one per write (design-ackfloor §3, D8). `width` is
/// [`PUBLISH_BUCKET_MILLIS`] outside crate tests. A publish in the newest entry's bucket moves
/// that entry up to its seq and its tick, so an entry `(g, seq, at)` still says every seq of
/// `g` up to `seq` was published by `at`. Keeping the newest tick (Rev 3 A4) means
/// [`Host::trim_aged`] frees a seq up to one bucket late, never early.
fn record_published(
    published: &mut VecDeque<Mark>,
    width: u64,
    generation: Generation,
    seq: Seq,
    now: Tick,
) {
    let bucket = |at: Tick| at.0 / width.max(1);
    match published.back_mut() {
        Some((g, last, at)) if *g == generation && bucket(*at) == bucket(now) => {
            *last = (*last).max(seq);
            *at = (*at).max(now);
        }
        _ => published.push_back((generation, seq, now)),
    }
}

/// A-R183 C2: the publish marks of one partition's `published_at`, oldest first: every
/// `step`-th entry, so at most [`PUBLISH_MARKS`] of them span the whole queue, and the newest
/// entry of each generation, since a mark covers the seqs of one generation only.
fn sample_marks(published: &VecDeque<Mark>) -> Vec<Mark> {
    let step = published.len().div_ceil(PUBLISH_MARKS).max(1);
    published
        .iter()
        .enumerate()
        .filter(|&(at, &(generation, _, _))| {
            (at + 1) % step == 0
                || published
                    .get(at + 1)
                    .is_none_or(|&(next, _, _)| next != generation)
        })
        .map(|(_, entry)| *entry)
        .collect()
}

/// The marks as storage keeps them.
fn publish_marks(marks: &[Mark]) -> Vec<PublishMark> {
    marks
        .iter()
        .map(|&(generation, seq, tick)| PublishMark {
            generation,
            seq,
            tick,
        })
        .collect()
}

/// How long after a recovery the primary's A1 is first woken to acquire its grant, when the
/// recovery did not commit `Active`. The same value as the lowering's
/// `ACQUIRE_AFTER_CUTOFF_MILLIS`; nothing in the kernel arms the first `AcquireDue` (A1's own
/// docs).
pub const ACQUIRE_AFTER_RECOVERED_MILLIS: u64 = 500;

/// [`ACQUIRE_AFTER_RECOVERED_MILLIS`] after a recovery that committed `Active` (ruling A-R165).
/// Not 0: the peers hear the recovery about 10 ms after the commit.
pub const ACQUIRE_AFTER_ACTIVE_MILLIS: u64 = 50;

/// The cadence H1 owes L1 (design §4.6), as `rdb_sim::harness::protection` keeps it.
pub const HEALTH_EVAL_PERIOD_MILLIS: u64 = 50;

/// How long after F1 commits a recovery each other member hears of it, as the sim's
/// `CONTROL_WATCH_MILLIS`.
pub const CONTROL_WATCH_MILLIS: u64 = 10;

/// The handle T1 and P1 read the step view under, as the sim's `STEP_VIEW`. Never bound.
pub const STEP_VIEW: SnapshotHandle = SnapshotHandle(u64::MAX);

/// How long a recovery committed below `Active` may go without its rebuild pinning (no
/// post-commit `SyncWalThrough`) before the host reports it stalled. Crate tests set the host
/// field directly. F1 arms no timer before the pin, so without this watch the partition stays
/// below `Active` in silence (defect D2, lead ruling 2026-10-07). It is a report, not a fault:
/// the node keeps serving and puts keep the answer they had.
pub const REBUILD_PIN_WAIT_MILLIS: u64 = 5_000;

/// Issue #61 (design N3): the "not before" poll hint on a write refused read-only while this
/// owner rebuilds a copy from a snapshot. Fixed, and not an estimate: the source knows how much
/// it has sent, not how much is left.
pub const REBUILD_RETRY_HINT: Duration = Duration::from_secs(5);

/// How long the owner lets L1 refuse writes on account of one copy before it re-plans the
/// partition without that copy (M10 S2 part (b), rulings A-R277, A-R281, A-R282): the paused
/// clock of the host's drop duty. A reachable copy's clock starts at the later of the last
/// admit and the last membership commit, and starts again whenever the blamed copy changes or
/// its durable sequence advances, so a copy still catching up is never dropped. 2x L1's 5 s
/// resume hold. Also how long a shadow may stay unreachable before it is given up, and how
/// often a blocked re-plan or an unanswered revocation is sent again. Crate tests set the host
/// field directly. The unreachable clock has its own value,
/// [`UNREACHABLE_DROP_AFTER_MILLIS`].
pub const PEER_DROP_AFTER_MILLIS: u64 = 10_000;

/// How long the owner has had no link to a regular secondary before it re-plans the partition
/// without that copy, the default of `Timeouts::unreachable_drop_after` (#94, S4f). The member
/// counts from the first check that found it unreachable, through rejoins and commits, until
/// it links again or reports another boot (#67, A-R435). Longer than a process restart, which
/// rejoins by `PeerBooted` instead. Crate tests set the host field directly.
pub const UNREACHABLE_DROP_AFTER_MILLIS: u64 = 10_000;

/// The shortest `Timeouts::unreachable_drop_after` an open takes. A shorter clock drops a copy
/// over a restart or a brief link loss, and the copy then waits for a restart to come back.
pub const MIN_UNREACHABLE_DROP_AFTER_MILLIS: u64 = 2_000;

/// #107: how long the owner's link to a copy its own clock dropped must stay up before
/// [`Host::live_readd_duty`] probes it for a re-add at its live boot. A link that flaps inside
/// this costs nothing. The same 5 s as L1's `resume_hold_millis`, but its own value, since L1
/// reads that budget. Crate tests set the host field directly.
pub const LIVE_READD_HOLD_MILLIS: u64 = 5_000;

/// #107 M3 exit: how long a shadow the live re-add pinned may stay unpromoted, counted from the
/// commit that pinned it. Past it the owner gives the shadow up ([`Host::live_readd_shadow_duty`]).
pub const LIVE_READD_SHADOW_GIVE_UP_MILLIS: u64 = 30 * 60 * 1_000;

/// #107 M3 exit: how many promote re-plans for a shadow the live re-add pinned may end without
/// committing the promote before the owner gives it up ([`Host::live_readd_promote_ended`]).
pub const LIVE_READD_SHADOW_GIVE_UP_BLOCKS: u32 = 3;

/// Critic M2 (A-R442): how many records behind the primary's head a shadow may be when the owner
/// promotes it. The promote's barrier replays the rest inside the fence, where writes pause, so
/// this bounds the pause at promote: the catch-up cursor sends one record a round trip, and in the
/// host rows 123 records behind paused writes 717 ms; at 32 the pause measured 133-193 ms
/// (2026-10-26), under the 0.5 s goal with the re-plan's own cost. A shadow that keeps up
/// trails by the records in flight, far below this; one that trails more is still catching up,
/// and waits. The owner judges it when the shadow's `CopyCaughtUp` arrives, at the head, as
/// well as at each drop duty (issue #113, promote at catch-up). Between R1's shadow probes a
/// shadow trails by one probe interval of writes, so under nonstop writes a drop duty alone
/// always found it past this bound and never promoted it.
pub const PROMOTE_LAG_RECORDS: u64 = 32;

/// A-R458, A-R461: the most records a node reads ahead into its kept ladders in one duty: an
/// owner's dormant ladder while a move's shadow catches up (`Host::warm_dormant_ladder`), and
/// every held partition's inventory ladder (`Host::ladder_duty`). A full read of 20k records
/// took 475-595 ms inside a re-plan's fence (2026-10-26); a thousand a duty spreads that
/// outside it.
pub const WARM_RUNGS: u64 = 1_000;

/// A-R459, A-R463: how long a move's shadow may stay further than [`PROMOTE_LAG_RECORDS`]
/// behind the owner's head with no progress before the owner gives the move up and keeps the
/// source. Progress is a lag below every one seen since the clock began, or the bulk copy below
/// the pin's cutoff advancing; either starts the clock again, so a history of any size moves.
/// The catch-up sends one record a round trip, so a shadow under a write load faster than that,
/// or on a slow link, never gets within the bound; without a deadline the move, and every other
/// one, waited for good. Batched catch-up is the follow-up (workstream C).
pub const MOVE_CATCH_UP_MILLIS: u64 = 90_000;

/// How often the owner checks whether a copy has held writes up for [`PEER_DROP_AFTER_MILLIS`].
pub(crate) const DROP_CHECK_EVERY_MILLIS: u64 = 200;

/// `inventory_failed` reasons a normal join can give: a copy that missed the anchor's generation
/// or holds a different head than it asks for (#101). They log at Info; any other reason means
/// something is wrong and stays Error.
const INVENTORY_FAILED_EXPECTED: [&str; 3] = [
    "anchor_generation_absent",
    "missed_generation_held_below_base",
    "missed_generation_held_past_base",
];

/// How long a repair that ended `ReadOnly` again waits before it runs again with nothing about
/// its members moved (A-R353, amending A-R346): it doubles at each such retry, up to
/// [`REPAIR_RETRY_CAP_MILLIS`], so a transient F1 miss never leaves the partition read-only for
/// good, and a persistent one fences reads at most once a minute. Crate tests set the host
/// field directly.
const REPAIR_RETRY_FIRST_MILLIS: u64 = 5_000;

/// The longest wait between two repairs of one partition with nothing moved (A-R353).
const REPAIR_RETRY_CAP_MILLIS: u64 = 60_000;

/// How many times R1 may re-send one record to one copy, with that copy's acknowledged
/// progress unmoved and below the primary's applied head, before the host warns
/// `replication_copy_not_advancing` (D4 re-sent about 150 times in silence). R1's retransmit
/// timer fires every 100 ms, so the line comes about 1.5 s after the copy falls behind. A copy
/// level with the head is never reported, however often R1 re-sends to it (D5).
pub const STUCK_RESENDS: u32 = 15;

/// How many calls may queue under one identity behind the call that waits (F-002). A `Db`
/// caller sends at most a status query and a resend while its put waits, and `put&` one more;
/// 4 leaves one spare and still bounds a caller that loops. Past it a write is refused as
/// `UNKNOWN_OUTCOME` and a read as `INVALID_ARGUMENT`; neither is sent.
pub const MAX_QUEUED_PER_IDENTITY: usize = 4;

/// How long past its request's deadline (`remaining_millis`) a put's waiter is kept before it
/// expires as `UNKNOWN_OUTCOME` (F-014). P1 may withhold a published put's reply for good, at
/// a denied Reply check, a fence or a new lineage, and nothing else answers that waiter. The
/// margin keeps a reply that is merely late from losing the race.
pub const TXN_WAITER_MARGIN_MILLIS: u64 = 500;

/// The only affinity S0 writes in.
const AFFINITY: AffinityId = AffinityId(1);

/// The site of the host flusher's `Flushed`: no partition, no correlation.
const FLUSH_SITE: Site = Site {
    partition: PartitionId(0),
    correlation: CorrelationId(0),
};

/// The longest the thread sleeps with nothing due, so a missed wake costs at most this.
const IDLE_WAIT: Duration = Duration::from_millis(1_000);

/// D10: the most letters `Host::run` takes from its mailbox before it runs the due duties.
const MAIL_BEFORE_DUTIES: usize = 256;

/// The age from which a turn of `Host::run` reads its mailbox only twice more before the due
/// duties. The count alone is no limit on time: 256 reads of 1 MB took 3.7 s, the timer that renews
/// the grant fired that late more than once, and the grant (`Budgets::grant_millis`) ran out. Half
/// the dispatch margin (`Budgets::dispatch_margin_millis`).
const MAIL_TURN: Duration = Duration::from_millis(50);

/// A-R192a: a step of a node's thread longer than this is logged at info (`host_slow_step`).
const SLOW_STEP_MILLIS: u64 = 250;

/// Issue #109: a WAL sync in flight longer than this is slow, and the host says so at Warn
/// without faulting: `wal_sync_slow_in_flight` once while it runs, and `wal_sync_slow` when
/// it returns to a live node (`Host::synced`). A sync that returns after the node faulted, or
/// at stop, logs its own Info line instead (`sync_finished_after_fault`,
/// `sync_finished_at_stop`). 5 s, about 1.7 times the slowest sync measured under load
/// (2,973 ms, lr6), the old stuck limit. Only a sync still in flight past
/// `sync_stuck_millis` faults the node.
const SYNC_SLOW_WARN_MILLIS: u64 = 5_000;

/// The discovery window the test rows run with, in place of the spec's 2 s: 100 ms, times
/// `RETCD_TEST_DEADLINE_SCALE`. It is also the deadline of the control CAS that closes the
/// window. That CAS takes 5-20 ms here, and up to ~80 ms with the suite running in parallel;
/// past the deadline an unbound F1, as every `Trio` host's is, blocks for good with
/// `BlockPromotion { reason: ControlUnknown }` (a bound one, as every `Db`'s is, reads
/// `partitions/{p}` and resolves instead, ruling A-R182), and
/// the row waits out its patience for a commit that cannot come (G2 at 20 ms; at 100 ms on a
/// host also running a coverage build, 2026-10-07). So it stretches with the scale, as the
/// waits do. Even scaled it is short of a loaded host's stalls (~470 ms, 2026-10-08), so only
/// rows that count F1's deadlines take it; the rest keep the spec's 2 s (see `Trio::fast`).
#[cfg(test)]
pub(crate) fn test_discovery_window_millis() -> u64 {
    100 * u64::from(config_testkit::poll::deadline_scale())
}

/// How long a test row waits for a state it expects: `base`, times `RETCD_TEST_DEADLINE_SCALE`,
/// as the cluster rows' deadlines are. A wait, never a sleep.
#[cfg(test)]
pub(crate) fn test_patience(base: Duration) -> Duration {
    base * config_testkit::poll::deadline_scale()
}

/// Test-only (#80 S4 M5b): how long a [`ReplanHold`] keeps a re-plan before the host faults,
/// scaled as a wait.
#[cfg(test)]
pub(crate) const REPLAN_HOLD_PATIENCE: Duration = Duration::from_secs(60);

/// Test-only (#80 S4 M5b): every host of `instance` stops each re-plan that re-adds `rejoiner`
/// before it is built ([`Host::replan_hold`]), until [`Self::release`]. A row arms it to land
/// `admin::remove_node` between a re-add's start and its build.
#[cfg(test)]
pub(crate) struct ReplanHold {
    instance: [u8; INSTANCE_LEN],
    rejoiner: NodeId,
    reached: std::sync::atomic::AtomicU32,
    released: std::sync::atomic::AtomicBool,
}

#[cfg(test)]
static REPLAN_HOLDS: Mutex<Vec<Arc<ReplanHold>>> = Mutex::new(Vec::new());

/// Test-only: the (instance, node) pairs whose next not-live pin [`Host::pinnable`] allows.
#[cfg(test)]
static PIN_ONCE: Mutex<Vec<([u8; INSTANCE_LEN], NodeId)>> = Mutex::new(Vec::new());

#[cfg(test)]
impl ReplanHold {
    /// Hold every re-plan of `instance` that re-adds `rejoiner` from now on.
    pub(crate) fn arm(instance: [u8; INSTANCE_LEN], rejoiner: NodeId) -> Arc<Self> {
        let hold = Arc::new(Self {
            instance,
            rejoiner,
            reached: std::sync::atomic::AtomicU32::new(0),
            released: std::sync::atomic::AtomicBool::new(false),
        });
        REPLAN_HOLDS
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(Arc::clone(&hold));
        hold
    }

    /// Let the first re-plan of `instance` that finds `rejoiner` not live pin it all the same,
    /// once: the late commit `admin::remove_node`'s re-list reports.
    pub(crate) fn pin_once(instance: [u8; INSTANCE_LEN], rejoiner: NodeId) {
        PIN_ONCE
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push((instance, rejoiner));
    }

    /// How many re-plans have reached the hold.
    pub(crate) fn reached(&self) -> u32 {
        self.reached.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Let every held re-plan go on, and hold no more.
    pub(crate) fn release(self: &Arc<Self>) {
        REPLAN_HOLDS
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .retain(|hold| !Arc::ptr_eq(hold, self));
        self.released
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }
}

/// The `Db` rows' budgets where L1's timing is not the subject (A-R392): the spec's, with the
/// resume hold cut to 50 ms so a fresh partition admits at once, and L1's warn and pause ages
/// scaled as a wait. At scale 1 they equal the spec's 1 s and 2 s exactly. The scale stretches
/// deadlines only (AGENTS.md); this is the one protection budget that also stretches, because
/// its age is measured against fsyncs and loop turns that a loaded host stalls for 0.5-2.8 s.
/// A 400 ms pause age turned each such stall into a correct pause that the row did not expect
/// (A-R291, A-R293, A-R313, A-R389, A-R391); A-R313 first scaled them this way, on one row.
/// A row that asserts L1's timing takes [`test_budgets_pausing`] instead, or fixed literals
/// (Trio's `fast_pause`, the spec-budget rows in `sync_tests`).
#[cfg(test)]
pub(crate) fn test_budgets() -> Budgets {
    let millis = |base: u64| {
        u64::try_from(test_patience(Duration::from_millis(base)).as_millis()).unwrap_or(u64::MAX)
    };
    Budgets {
        resume_hold_millis: 50,
        warn_age_millis: millis(Budgets::SPEC_DEFAULTS.warn_age_millis),
        pause_age_millis: millis(Budgets::SPEC_DEFAULTS.pause_age_millis),
        ..Budgets::SPEC_DEFAULTS
    }
}

/// [`test_budgets`], with L1 warning at 200 ms and pausing at 400 ms at every scale: for the rows
/// whose subject is an L1 pause, or its absence past the pause age (A-R392's opt-in list).
#[cfg(test)]
pub(crate) fn test_budgets_pausing() -> Budgets {
    Budgets {
        warn_age_millis: 200,
        pause_age_millis: 400,
        ..test_budgets()
    }
}

/// Fail a test row at once when `status` shows F1 in a terminal phase. `Blocked` lasts until a
/// fresh fence, which no row sends, and `Quarantined` for good, so nothing a row waits on can
/// follow; waiting out its patience only hides why (lead ruling (c), 2026-10-07: a 300 ms CAS
/// deadline once read as "no rebuild watch within 15s"). `window_millis` is the discovery
/// window, which is also the deadline a `ControlUnknown` block ran out of.
#[cfg(test)]
#[track_caller]
pub(crate) fn assert_not_blocked(status: &NodeStatus, window_millis: u64) {
    let Some(phase) = status.recovery.as_deref() else {
        return;
    };
    if let Some(reason) = phase
        .strip_prefix("Blocked(")
        .and_then(|rest| rest.strip_suffix(')'))
    {
        panic!(
            "node {} F1 blocked: {reason} at {window_millis} ms (the discovery window and CAS \
             deadline); nothing this row waits on can follow",
            status.node.0
        );
    }
    assert!(
        phase != "Quarantined",
        "node {} F1 quarantined; nothing this row waits on can follow",
        status.node.0
    );
}

/// A message to a node thread.
#[derive(Debug)]
pub enum Msg {
    /// Block the node's thread until the sender answers or is dropped: a paused process
    /// (SIGSTOP, a frozen VM). Crate tests only.
    #[cfg(test)]
    Stall(std::sync::mpsc::Receiver<()>),
    /// #83: send this subscriber the node's current ownership state, then every change
    /// (`Db::ownership_events`).
    Subscribe(Arc<Subscriber>),
    /// A control call or watch completed. A node drops one whose `boot` is not its own: the
    /// effect was asked for by an earlier process of the node (M9 S2b, critic M2).
    Control {
        /// The partition of the effect that asked.
        partition: PartitionId,
        /// Its correlation.
        correlation: CorrelationId,
        /// The boot of the node process that asked.
        boot: BootId,
        /// The completion.
        event: ControlEvent,
    },
    /// The control adapter could not carry an effect out. Faults the node, unless `boot` is not
    /// the node's own, as for [`Msg::Control`].
    Fault {
        /// The boot of the node process that asked.
        boot: BootId,
        /// Which fault.
        kind: &'static str,
        /// Its detail.
        detail: String,
    },
    /// Ruling A-R184: the open counter marks `generation` activated, so this node may acquire
    /// under it and admit writes. Dropped unless `boot` is the node's own, as [`Msg::Control`].
    Activated {
        /// The boot of the node process that asked.
        boot: BootId,
        /// The partition.
        partition: PartitionId,
        /// The generation now marked.
        generation: Generation,
    },
    /// A-R399: who `partitions/{partition}` names as owner, read once after a node fence
    /// ([`ControlAdapter::read_owner_after_fence`]). `None`: the record is absent or does not
    /// decode. Changes only how this node refuses a client while fenced; dropped unless `boot`
    /// is the node's own, as [`Msg::Control`].
    OwnerLearned {
        /// The boot of the node process that asked.
        boot: BootId,
        /// The partition.
        partition: PartitionId,
        /// The node fence the read was begun under ([`Host`]'s `owner_fence`).
        fence: u64,
        /// The owner the record names.
        owner: Option<NodeId>,
        /// The generation the record names, with `owner`. #90 (PR #104 review): a newer one ends
        /// this node's barriers below it.
        generation: Option<Generation>,
    },
    /// #87 (R2): what `partitions/{partition}` said when this node read it for the change feed
    /// ([`ControlAdapter::read_partition_for_feed`]). A secondary serves the feed only while
    /// such a read, begun at `started`, is fresh. Dropped unless `boot` is the node's own.
    FeedRead {
        /// The boot of the node process that asked.
        boot: BootId,
        /// The partition.
        partition: PartitionId,
        /// When the read began, on this node's clock.
        started: Tick,
        /// What the record says, or why it could not be read.
        read: Result<FeedControlRead, String>,
    },
    /// A-R446: a routed `FenceProven` and what `partitions/1` and its owner's grant said when
    /// this node read them for it ([`ControlAdapter::read_fence_facts`]). F1 is given the proof
    /// only when [`bind_routed_fence`] holds; dropped unless `boot` is the node's own, as
    /// [`Msg::Control`].
    FenceBound {
        /// The boot of the node process that asked.
        boot: BootId,
        /// The partition the proof was routed to.
        partition: PartitionId,
        /// The correlation it was routed with.
        correlation: CorrelationId,
        /// The proof as it arrived.
        proof: Box<FencingProof>,
        /// The records read, or why they could not be.
        facts: Result<FenceFacts, String>,
        /// Whether this is the one re-read after a refusal by this node's clock alone
        /// ([`fence_recheck_millis`]; A-R446b).
        rechecked: bool,
    },
    /// #80 S5n: the note `partitions/{partition}` held when a re-plan whose held note was behind
    /// read it ([`ControlAdapter::read_replan_note`]). Dropped unless `boot` is the node's own.
    ReplanNote {
        /// The boot of the node process that asked.
        boot: BootId,
        /// The partition.
        partition: PartitionId,
        /// The epoch the re-plan is revoking.
        epoch: OwnerEpoch,
        /// The generation the re-plan is planning from.
        generation: Generation,
        /// The note read, at or past `generation`.
        note: CommittedWithout,
    },
    /// R5: the reopen's heal planned `partition` without these regular copies, each at
    /// `UNLINKED_BOOT` (`admin::heal`): no record proves the boot a copy runs now, since a
    /// frozen or expired grant can name an older process of a node that already runs again.
    /// The heal sends it only with `live_readd` on (`admin::may_leave_out`), and each copy is
    /// recorded for #107's live re-add as an unreachable drop, so its first link back, whatever
    /// boot it reports, is a live return. Sent before the heal's `Plan`. Not routed; local to
    /// this process, so no wire change.
    HealLeftOut {
        /// The partition.
        partition: PartitionId,
        /// The copies left out.
        left: Vec<Member>,
    },
    /// An event from the admin (bootstrap's `Plan` and `FenceProven`). Not routed.
    Inject {
        /// The partition.
        partition: PartitionId,
        /// The correlation.
        correlation: CorrelationId,
        /// The event.
        kind: EventKind,
    },
    /// A peer's frame.
    Frame {
        /// The partition of the effect that sent it.
        partition: PartitionId,
        /// Its correlation.
        correlation: CorrelationId,
        /// Who sent it.
        from: PeerLabel,
        /// The frame.
        frame: Frame,
    },
    /// A recovery request for a copy this node holds.
    PeerAsk {
        /// The node whose F1 asked.
        asker: NodeId,
        /// The partition.
        partition: PartitionId,
        /// The asking effect's correlation.
        correlation: CorrelationId,
        /// What it asks.
        ask: PeerAsk,
    },
    /// F1's `CatchUp` or `CatchUpBeforeGrant`, routed to the node holding the source copy (D7).
    CatchUp {
        /// The node whose F1 asked: where the source's `CopyCaughtUp` goes.
        asker: NodeId,
        /// The partition.
        partition: PartitionId,
        /// The asking effect's correlation.
        correlation: CorrelationId,
        /// The source copy.
        from: CopyId,
        /// The copy to catch up.
        to: CopyId,
        /// Through this sequence.
        through: Seq,
        /// F1's credential for this transfer.
        credential: FenceCredential,
        /// What the source restores its dormant receiver from (A-R173).
        seed: Box<DormantSeed>,
    },
    /// Restore this node's dormant receiver for a catch-up it is the target of (A-R173).
    Restore {
        /// The partition.
        partition: PartitionId,
        /// What the receiver is restored from.
        seed: Box<DormantSeed>,
    },
    /// A kernel event routed here from another node: a recovery answer.
    Routed {
        /// The partition.
        partition: PartitionId,
        /// The correlation.
        correlation: CorrelationId,
        /// The event.
        kind: KernelEvent,
    },
    /// #90: `copy` holds `through` of `generation` on disk, for the asker's barrier `barrier`.
    /// Credited only if `generation` and `through` still match it: the barrier table restarts
    /// with the process and a link queue can deliver an old frame after that, so the id alone
    /// proves nothing.
    DurableProved {
        /// The partition the barrier is on: a barrier id and a generation are per host and per
        /// partition, so a queued frame could otherwise match another partition's barrier.
        partition: PartitionId,
        /// The asker's barrier.
        barrier: u64,
        /// The copy that synced.
        copy: CopyId,
        /// The lineage it synced in.
        generation: Generation,
        /// How far.
        through: Seq,
    },
    /// Issue #61 S2: a primary offers `copy` a snapshot ([`snapshot`] module docs).
    SnapshotOffer(Box<SnapshotOffer>),
    /// Issue #61 S2: the target asks for the next page.
    SnapshotPull(SnapshotPull),
    /// Issue #61 S2: one page of the source's pinned view.
    SnapshotChunk(Box<SnapshotChunk>),
    /// Issue #61 S2: the target refused an offer or stopped an install.
    SnapshotOfferRefused(SnapshotOfferRefused),
    /// A copy's answer to an inventory ask, stamped with the anchor it was asked about. The
    /// asker drops it when that is not its current plan's anchor: a late answer to an older
    /// run's ask, queued by the link while the copy was down (D8, A-R337).
    Answered {
        /// The partition.
        partition: PartitionId,
        /// The correlation.
        correlation: CorrelationId,
        /// The anchor of the ask this answers.
        asked: LineageAnchor,
        /// The answer: `InventoryReported` or `InventoryFailed`.
        kind: KernelEvent,
    },
    /// The control plane's watch of a committed recovery, heard by this member (M10 replaces
    /// the in-process fan-out; lead ruling, 2026-10-07).
    Landed {
        /// The committed result.
        result: Box<RecoveryResult>,
        /// The partition.
        partition: PartitionId,
        /// The correlation of F1's emission.
        correlation: CorrelationId,
        /// The node whose F1 committed it.
        emitter: NodeId,
        /// Not before this tick.
        not_before: Tick,
        /// `Timeouts::live_readd` on the owner whose F1 committed it (#107 slice 2b). A re-post
        /// ([`Host::copy_ahead`]) relays that owner's value, never the relaying node's. A copy
        /// refused this landing marks its receiver only when it is on ([`Host::land_link`]).
        owner_live_readd: bool,
    },
    /// A client call.
    Client(Client),
    /// A write pinned to this process and owner token. Never crosses the peer wire.
    FencedClient(Client, OwnerToken),
    /// Report this node's state for a partition.
    Inspect {
        /// The partition.
        partition: PartitionId,
        /// Where the answer goes.
        reply: Sender<NodeStatus>,
    },
    /// An ordinary status request from the currently authenticated data-node link. The
    /// transport supplies its local connection id and when it received the request.
    /// This local-only message has the same response as `Inspect`.
    InspectPeer {
        /// The partition.
        partition: PartitionId,
        /// The peer the connection's certificate named.
        peer: NodeId,
        /// The connection that received the request.
        connection: u64,
        /// Receipt on this host, before any transport or mailbox hold.
        received: Instant,
        /// Receives this peer's boot before the status reply only if its next boot can rejoin.
        confirmed: Sender<BootId>,
        /// Where the regular status answer goes.
        reply: Sender<NodeStatus>,
    },
    /// #202: answer this node's state for `partition` and whether it is re-planning it at a
    /// restarted copy's new boot ([`Host::boot_replan_pending`]), read together on the node's
    /// thread, so a recovery that finished since a look cannot pass for a pending block (PR
    /// #238 review). Local only, like [`Msg::PeerBooted`]: never sent over the links, so no
    /// wire change. `Db::wait_ready` asks an owner it runs whose recovery is `Blocked`.
    BootReplan {
        /// The partition.
        partition: PartitionId,
        /// Where the answer goes: the status, and whether the re-plan is pending.
        reply: Sender<(NodeStatus, bool)>,
    },
    /// #177 (PR #238 review): answer this node's possible-loss record for `partition`, or why
    /// it cannot be read. Local only, like [`Msg::BootReplan`]: `Db::ack_possible_loss` asks
    /// the nodes it runs, so a read that fails is never taken for "no record".
    PossibleLossOf {
        /// The partition.
        partition: PartitionId,
        /// Where the answer goes: the record, `None` when none stands, or the read's failure.
        reply: Sender<Result<Option<PossibleLoss>, String>>,
    },
    /// Peer `node` started again as `boot` (#42, A-R249). Local only: the net handshake posts
    /// it when it sees a new boot for a known peer, and [`crate::db::Db::restart_node`] does in
    /// process. The record owner re-plans each partition whose pinned config holds a member at an
    /// older boot than its link now reports; any other node logs `peer_booted_ignored`.
    PeerBooted {
        /// The peer that restarted.
        node: NodeId,
        /// Its new boot.
        boot: BootId,
    },
    /// **Dev tool only**, debug builds (ruling A-R230): damage the record at `key` in `ns` of
    /// lineage `(partition, generation)` in this node's own copy, through
    /// [`RocksEngine::damage_record`], and answer how it went. Local only, like
    /// [`Msg::PeerBooted`]: never sent over the links. `rdb_dev admin damage-copy` uses it
    /// through [`crate::db::Db::damage_record`].
    #[cfg(debug_assertions)]
    Damage {
        /// The partition.
        partition: PartitionId,
        /// The lineage's generation.
        generation: Generation,
        /// The namespace.
        ns: Namespace,
        /// The key in `ns`, as stored: a `History` record's is its seq, u64 big-endian.
        key: Vec<u8>,
        /// How ([`RocksEngine::damage_record_as`]).
        how: rdb_storage::RecordDamage,
        /// Where the answer goes.
        reply: Sender<Result<(), rdb_storage::DamageRefused>>,
    },
    /// **Dev tool only**, debug builds (#170 review r1): delete this node's `History` records
    /// with a seq in `seqs` through lineage `(partition, generation)`'s chain
    /// ([`RocksEngine::drop_history`]): a raised floor, or a hole. Local only, like
    /// [`Msg::Damage`]. Answers how many it deleted.
    #[cfg(debug_assertions)]
    DropHistory {
        /// The partition.
        partition: PartitionId,
        /// The lineage's generation.
        generation: Generation,
        /// The seqs dropped.
        seqs: std::ops::Range<u64>,
        /// Where the answer goes.
        reply: Sender<Result<u64, String>>,
    },
    /// **Dev tool only**, debug builds (#65, critic-bb §3 mode C): replace the head `History`
    /// record of lineage `(partition, generation)` in this node's own copy with a different one
    /// that is still validly chained (same seq and `prev_digest`, another `request_digest`, the
    /// digest recomputed, the progress record moved with it), so this copy diverges from the
    /// others the way a split brain would and recovery quarantines rather than finds damage.
    /// Local only, like [`Msg::Damage`]. Answers the seq it forked.
    #[cfg(debug_assertions)]
    Fork {
        /// The partition.
        partition: PartitionId,
        /// The lineage's generation.
        generation: Generation,
        /// Where the answer goes.
        reply: Sender<Result<Seq, String>>,
    },
    /// **Dev tool only**, debug builds (issue #61, design section 2 A5): trim this node's copy
    /// of `partition` to `through` (`Host::trim_history_through`) and answer the new floor,
    /// or why not. Local only, like [`Msg::Damage`]. `rdb_dev admin trim-history` uses it
    /// through [`crate::db::Db::trim_history`].
    #[cfg(debug_assertions)]
    TrimHistory {
        /// The partition.
        partition: PartitionId,
        /// The new floor: the record at it is kept, every one below is deleted.
        through: Seq,
        /// Where the answer goes.
        reply: Sender<Result<Seq, String>>,
    },
    /// #65 (critic-bb §3): rebuild node `node`'s copy of `partition`. Local only, like
    /// [`Msg::PeerBooted`]: [`crate::db::Db::rebuild`] sends it to an owner in its own process.
    /// The owner checks the guards; a pinned `node` is dropped first, and a quarantined F1 is
    /// replaced by a fresh run without it. `reply` hears once a commit leaving `node` out has
    /// landed, or why not, within `within`.
    Rebuild {
        /// The partition.
        partition: PartitionId,
        /// The node whose copy is rebuilt.
        node: NodeId,
        /// How long the owner waits for the commit that leaves `node` out.
        within: Duration,
        /// Where the answer goes.
        reply: RebuildReply,
    },
    /// F4 (ruling A-R317): this node's syncer finished the WAL sync it was handed. Local only,
    /// like [`Msg::PeerBooted`]: only the node's own syncer thread posts it.
    Synced(SyncDone),
    /// Stop the thread.
    Stop,
}

/// Where [`Msg::Rebuild`]'s answer goes. Opaque outside the crate: only `Db::rebuild` sends one.
#[derive(Debug)]
pub struct RebuildReply(
    pub(crate) Sender<Result<crate::admin::rebuild::Ready, crate::admin::rebuild::Unready>>,
);

impl RebuildReply {
    fn send(&self, answer: Result<crate::admin::rebuild::Ready, crate::admin::rebuild::Unready>) {
        // The asker may have given up; then nobody needs the answer.
        let _ = self.0.send(answer);
    }
}

/// What a node's syncer reports when a WAL sync it ran returns ([`Msg::Synced`]).
#[derive(Debug)]
pub struct SyncDone {
    sync: rdb_storage::WalSync,
    flushed: Result<(), String>,
    /// How long the WAL fsync ([`rdb_storage::WalSync::flush`]) took on the syncer, test delay included.
    millis: u64,
}

/// A recovery request one node's F1 makes of a copy another node holds.
#[derive(Debug, Clone)]
pub enum PeerAsk {
    /// `QueryInventory` for one copy, under the plan's anchor.
    Inventory {
        /// The copy.
        copy: CopyId,
        /// The plan's anchor: the only lineage an empty copy can report.
        anchor: LineageAnchor,
        /// The last writable generation L the plan's ledger names, `None` when unknown (issue
        /// #105): what the holder's tail scan and its `holds_last_writable` answer are about.
        last_writable: Option<Generation>,
        /// The plan's `release.through` (`admin forget-tail --through H`), `None` on an
        /// automatic run (issue #105, design section 13). For this ask only, the holder does
        /// not report a tail at or below it, and links a missed generation past it by copy.
        /// Never stored on the holder.
        release_through: Option<Seq>,
    },
    /// `SyncWalThrough` for one copy.
    Sync {
        /// The copy.
        copy: CopyId,
        /// Through this sequence.
        cutoff: Seq,
        /// In this lineage.
        generation: Generation,
        /// Whether F1 is past its commit. The digest does not depend on it: seq 0 is `Digest::ROOT`
        /// and any other seq the stored record's digest (D2 ruling, rule 3). A holder that has not
        /// landed the generation waits for the landing before it answers (D7).
        post_commit: bool,
    },
    /// #90: prove this copy's WAL is synced through `through` in `generation`, for barrier
    /// `barrier` on the asker. Answered with [`Msg::DurableProved`], or not at all.
    DurableThrough {
        /// The copy.
        copy: CopyId,
        /// Through this sequence.
        through: Seq,
        /// In this lineage.
        generation: Generation,
        /// The asker's barrier.
        barrier: u64,
    },
    /// Issue #61 (design rev 4 N4, rev 5e): F1's `ProbeDigestAt` for one copy, under the plan's
    /// anchor. The holder answers in the anchor's generation, the one its inventory reported
    /// (`Host::probe`): `ProbeAnswered` with the digest it holds at `seq`, `ProbeUnavailable`
    /// when it holds no record there (below its trim floor, or above its head), and nothing
    /// when its read fails, so F1's probe deadline drops the copy.
    Probe {
        /// The copy probed.
        copy: CopyId,
        /// The plan's anchor: its generation is the one probed.
        anchor: LineageAnchor,
        /// The seq probed.
        seq: Seq,
    },
}

/// What a node restores its dormant R1 receiver from (lead ruling A-R173): the asking F1's
/// plan configuration (this open's boots), and the lineage and control revision of the
/// credential F1 minted from its fence proof. All three come from the heal's one
/// `partitions/{id}` read, never from an engine (critic-d7 F4).
#[derive(Debug, Clone)]
pub struct DormantSeed {
    /// The plan's configuration.
    pub config: PartitionConfig,
    /// The prior lineage: partition, generation and owner epoch.
    pub lineage: Lineage,
    /// The record's `mod_revision`: row 6R's floor.
    pub revision: Revision,
    /// F1's selected cutoff and its digest (`RecoveryEffect::CatchUp::through_digest`). A
    /// target keeps it in its `CatchUpPlan`, where it pins the historical rule's plan half
    /// (issue #105 unit 2, architect section 15.3).
    pub cutoff: (Seq, Digest),
}

impl DormantSeed {
    fn new(config: PartitionConfig, credential: &FenceCredential, cutoff: (Seq, Digest)) -> Self {
        Self {
            config,
            lineage: Lineage {
                partition: credential.partition,
                generation: credential.prior_generation,
                owner_epoch: credential.prior_owner_epoch,
            },
            revision: credential.control_revision,
            cutoff,
        }
    }
}

/// A client call and where its answer goes.
#[derive(Debug)]
pub struct Client {
    /// The partition addressed.
    pub partition: PartitionId,
    /// The call.
    pub call: ClientCall,
    /// Where the answer goes. A dropped receiver is not an error.
    pub reply: Sender<Answer>,
}

/// What a client asks.
///
/// A `Get` or `GetPrevious` sent under the identity of a put that expired (F-014) can be
/// answered by P1's late `UNKNOWN_OUTCOME` for that put, through `reply`'s `(Failed, _)` arm.
/// `Db` never does this: each of its gets mints a fresh identity.
#[derive(Debug, Clone)]
pub enum ClientCall {
    /// Apply `change` to object `object`, compiled here against the step view and sent.
    Put {
        /// The identity minted for it.
        identity: RequestIdentity,
        /// The object id.
        object: Bytes,
        /// What the write changes.
        change: Change,
        /// When the write may happen; `None` is the version the compile sees.
        expect: Option<Expected>,
        /// The kernel deadline.
        remaining_millis: u64,
    },
    /// Compile one transaction of `puts`, each as [`ClientCall::Put`] compiles its one, and
    /// answer [`Answer::Compiled`] without sending it. The caller holds the request before
    /// anything is sent, so every later outcome, its own timeout included, can hand it back for
    /// an unchanged [`ClientCall::Resend`] (defect w24). The request's affinity is the first
    /// put's group, or group 1 with no puts, which the kernel then refuses. One put that does
    /// not compile refuses the whole transaction, naming it as `op <index>`.
    Compile {
        /// The identity minted for it.
        identity: RequestIdentity,
        /// The puts, in request order.
        puts: Vec<PutOp>,
        /// The kernel deadline.
        remaining_millis: u64,
    },
    /// Send an earlier request again, unchanged.
    Resend {
        /// The request.
        request: TxnRequest,
    },
    /// Read object `object` at the publication barrier.
    Get {
        /// The identity minted for it.
        identity: RequestIdentity,
        /// The affinity group the object lives in.
        group: AffinityId,
        /// The object id.
        object: Bytes,
        /// What to read of it.
        look: Look,
    },
    /// Read object `object` from the previously published view, at once (P1's
    /// `ReadPrevious`): it never waits for a write in flight.
    GetPrevious {
        /// The identity minted for it.
        identity: RequestIdentity,
        /// The object id.
        object: Bytes,
    },
    /// Ask what became of `identity`.
    Status {
        /// The identity.
        identity: RequestIdentity,
        /// The generation the caller believes it ran in.
        generation: Option<Generation>,
    },
    /// M11: move the copy on node `from` to node `to`, or say where that move stands
    /// ([`Answer::Moved`]). Only the pinned primary takes it; asking again resumes a move. It
    /// changes who holds a copy, and the owner completes it with its own store credentials, so
    /// over a link only an admin app may send it (`NetConfig::admin_apps`, A-R479).
    Move {
        /// The identity minted for it.
        identity: RequestIdentity,
        /// The member that gives its copy up.
        from: NodeId,
        /// The node that takes it, first as a shadow.
        to: NodeId,
    },
    /// #80 S4 (A-R456 narrowed by the lead, 2026-11-21: refill): add a copy of the partition on
    /// node `to`, or say where that refill stands ([`Answer::Moved`]). Only the pinned primary
    /// takes it, and only below rf regular copies: `to` joins as a shadow at its live boot and is
    /// pinned regular once caught up; no copy leaves and the owner stays. Asking again resumes
    /// it. It changes who holds a copy, so over a link only an admin app may send it
    /// (`NetConfig::admin_apps`, A-R479).
    Refill {
        /// The identity minted for it.
        identity: RequestIdentity,
        /// The node that takes the new copy, first as a shadow.
        to: NodeId,
    },
    /// M11 T12 over processes: `admin rebuild node` from an app with no node of its own
    /// ([`Answer::Rebuilt`]). Only the pinned primary takes it, and only for a node it does not
    /// pin: a spare is noted for the free slot, a copy already left out is answered as it is.
    /// Dropping a pinned copy needs the owner's own process. A noted spare is pinned once it
    /// restarts, so this changes membership too: over a link only an admin app may send it
    /// (`NetConfig::admin_apps`, A-R479).
    Rebuild {
        /// The identity minted for it.
        identity: RequestIdentity,
        /// The node to take back.
        node: NodeId,
    },
    /// Issue #105: `admin forget-tail` ([`Answer::TailForgotten`]). Only the pinned primary
    /// takes it. It re-plans the partition with [`TailRelease`]: every held tail at or below
    /// `through` given up, or the intact rule waived, for that one run. What it gives up is gone
    /// for good, so over a link only an admin app may send it (`NetConfig::admin_apps`).
    ForgetTail {
        /// The identity minted for it.
        identity: RequestIdentity,
        /// What the run gives up.
        release: TailRelease,
        /// `--give-up-live-copy`: give up a tail a live copy reports too.
        give_up_live_copy: bool,
    },
    /// #177: `admin ack-possible-loss` ([`Answer::PossibleLossAcked`]). Any node takes it, for
    /// the record its own store holds: one that names another generation is refused
    /// `INVALID_ARGUMENT` and kept, so a stale ack cannot clear a newer record; with none
    /// standing it answers at once. Over a link only an admin app may send it
    /// (`NetConfig::admin_apps`), as for a forget-tail.
    AckPossibleLoss {
        /// The identity minted for it.
        identity: RequestIdentity,
        /// The generation of the record to clear.
        generation: Generation,
    },
    /// #90: answer [`Answer::Durable`] once every regular copy pinned now has proved its WAL
    /// synced through `through` in `generation`. Carries no identity, so it never queues behind
    /// a call and never blocks a write.
    WaitDurable {
        /// The generation of the write.
        generation: Generation,
        /// The write's position.
        through: Seq,
        /// How long the barrier may wait.
        remaining_millis: u64,
    },
    /// #87: the committed transactions after `from`, read from this node's copy
    /// ([`Answer::Changes`]). Answered in the step that takes it; the identity only names the
    /// caller in logs, so it never queues behind a call.
    Changes {
        /// The identity minted for it.
        identity: RequestIdentity,
        /// The cursor after the last record the caller has.
        from: FeedCursor,
        /// The most records to return, at most [`crate::feed::FEED_PAGE_RECORDS`].
        max: u32,
    },
}

/// One write of a [`ClientCall::Compile`]: apply `change` to `object` in affinity group
/// `group`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PutOp {
    /// The affinity group the object lives in.
    pub group: AffinityId,
    /// The object id.
    pub object: Bytes,
    /// What the write changes.
    pub change: Change,
    /// When the write may happen. `None` is the version the compile sees, absent included;
    /// `Some(Absent)` creates only; `Some(Version(v))` writes only at version `v`.
    pub expect: Option<Expected>,
}

/// What one write changes. The kind of the object is fixed when it is created; a change of
/// another kind is `INVALID_ARGUMENT` (`KindMismatch`). `Chunk`, `Gc` and `Clear` are the
/// exceptions. A chunk is stored under an object of any kind, or none, and only its publish is
/// refused (A-R127); a gc deletes the chunks that no blob names. A clear takes every kind but
/// one: a chunk record at the root key, which no write puts there and no read takes, is
/// `KindMismatch`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Change {
    /// Document ops, applied in order to the whole document (ADR-rdb-0012).
    Doc(Delta),
    /// Map ops, applied in order (ADR-rdb-0013): `Put`, `Remove` and the `Need` checks.
    Map(Vec<ElemOp>),
    /// Set ops, applied in order (ADR-rdb-0013): `Add`, `Remove` and the `Need` checks.
    Set(Vec<ElemOp>),
    /// List edits, applied in order (ADR-rdb-0016). A create makes an ordinary list (`records`
    /// false) with the default block size.
    List(Vec<ListEdit>),
    /// Store chunk `index` of upload `upload` for the blob at the object (ADR-rdb-0014 §5). The
    /// caller mints the upload id (S4 Q1). Takes no `expect`. The same bytes already stored
    /// compile to nothing, never sent ([`Answer::Unchanged`]).
    Chunk {
        /// The upload the chunk belongs to.
        upload: Upload,
        /// The chunk's position, from 0.
        index: u32,
        /// The chunk's bytes.
        bytes: Bytes,
    },
    /// Publish upload `upload` as the blob at the object (ADR-rdb-0014 §6): every chunk is
    /// checked against `size`, `chunk_size` and `sha256` before the root is written. That blob
    /// already at the root compiles to nothing: [`Answer::Unchanged`] once it is published,
    /// `UNKNOWN_OUTCOME` while it is applied and not yet published (C-3).
    Publish {
        /// The upload whose chunks the blob is.
        upload: Upload,
        /// The blob's length in bytes.
        size: u64,
        /// Every chunk's length, except the last.
        chunk_size: u64,
        /// SHA-256 of the whole blob.
        sha256: [u8; 32],
    },
    /// Delete one batch of the object's chunks that its blob does not name, at a version at or
    /// below `floor` (ADR-rdb-0014 §8). The caller picks the floor (S4 Q1): a chunk of an upload
    /// still in progress above it is kept. Takes no `expect`. Nothing left to delete compiles to
    /// nothing, never sent ([`Answer::Unchanged`]).
    Gc {
        /// The highest chunk version that may go.
        floor: u64,
    },
    /// Clear a damaged object (M9 S6; ADR-rdb-0013 decision 11): prove it damaged, then delete
    /// one batch of its records, each at the version the proof read. Clean records go first;
    /// faulting records and the root go last, so the object reads as damaged until the batch
    /// that empties it. Takes no `expect`. An object that reads back cleanly is
    /// `CONDITION_FAILED`, and a newer build's record `INCOMPATIBLE_VERSION`, both never sent.
    /// Nothing stored compiles to nothing ([`Answer::Unchanged`]) once the view is published;
    /// `UNKNOWN_OUTCOME`, never sent, while it is applied and not yet published.
    Clear,
    /// Delete the object, whatever its kind, in batches (#147, `rdb_value::repair::delete_object`).
    /// Write it again until it answers [`Answer::Unchanged`]: nothing is stored under the object,
    /// once the view is published. Between batches the object reads as valid or absent, never as
    /// damage (PR #178 review r1): a map, set or list loses entries through its own compile, so
    /// its count and links stay true; a blob's root goes first, leaving chunks with no root,
    /// which read as absent; any other object keeps its root to the last batch. `expect`
    /// `Version(v)` makes every batch a CAS on the root, and the chunks a deleted blob leaves go
    /// on under it; `Absent` is refused. A re-created object never inherits old records.
    Delete,
}

impl Change {
    /// The kind's name, for logs.
    #[must_use]
    pub const fn name(&self) -> &'static str {
        match self {
            Self::Doc(_) => "doc",
            Self::Map(_) => "map",
            Self::Set(_) => "set",
            Self::List(_) => "list",
            Self::Chunk { .. } => "chunk",
            Self::Publish { .. } => "publish",
            Self::Gc { .. } => "gc",
            Self::Clear => "clear",
            Self::Delete => "delete",
        }
    }
}

/// One list edit (A-R116). A position counts from the start, or from the end when negative:
/// `-1` is the last item. Positions read the list as the earlier edits left it, as
/// `rdb_value`'s `ListOp` positions do. The owner turns them into `ListOp`s against the list
/// version the write is checked against, so a concurrent change cannot shift one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ListEdit {
    /// Add the value at the end.
    Push(Value),
    /// Add the value before position `at`; `at` may also be the count, the end.
    Insert {
        /// The new item's position.
        at: i64,
        /// The new item's value.
        value: Value,
    },
    /// Remove the item at `at`.
    Remove {
        /// The item's position.
        at: i64,
    },
    /// Replace the value of the item at `at`.
    Replace {
        /// The item's position.
        at: i64,
        /// Its new value.
        value: Value,
    },
    /// Move the item at `from` so that it ends at `to`.
    Move {
        /// The item's position now.
        from: i64,
        /// Its position after the move.
        to: i64,
    },
}

/// What a read looks at.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Look {
    /// The whole document.
    Doc,
    /// Up to `limit` map entries or set members in element order, after `after` (which need not
    /// be an element) or from the first. Element order is encoded-key order: by type first, then
    /// by value, so the integer `3` lists before the float `1.5` (A-R122).
    Members {
        /// Start after this key.
        after: Option<Value>,
        /// The most elements to return.
        limit: usize,
    },
    /// Up to `limit` list items from position `at`. A negative `at` counts from the end: `-1` is
    /// the last item, read against the count of the list this read sees (A-R116).
    Items {
        /// The first position.
        at: i64,
        /// The most items to return.
        limit: usize,
    },
    /// Up to `limit` list items from where an earlier page stopped. A token from another
    /// generation or list version is `STALE_CONTINUATION` (C-2).
    ItemsAfter {
        /// The earlier page's `next`.
        token: Token,
        /// The most items to return.
        limit: usize,
    },
    /// Bytes `offset … offset + len` of a blob, with its manifest, from one view (ADR-rdb-0014
    /// §7). `len` 0 reads the manifest alone.
    Range {
        /// The first byte.
        offset: u64,
        /// How many bytes.
        len: u64,
    },
    /// Up to `limit` objects in the group whose id starts with the read's object id, in id
    /// order, after object `after` when given (#147). Each object costs one seek: a collection's
    /// entries are never read. An object with no root, such as an unpublished upload's chunks,
    /// is listed only with `rootless`. Each page is its own view.
    List {
        /// Start after this object id.
        after: Option<Bytes>,
        /// The most objects to return.
        limit: usize,
        /// List objects with no root too.
        rootless: bool,
    },
    /// The id and version of each object a [`Look::List`] without `rootless` lists, in the same
    /// order and pages ([`crate::Db::list_versions_in`]). It does not notice a damaged value:
    /// reading that object still does. It is answered only in the process of the partition's
    /// owner, and [`crate::Db::read_in`] takes none.
    Versions {
        /// Start after this object id.
        after: Option<Bytes>,
        /// The most objects to return.
        limit: usize,
    },
    /// The view to list ids, versions and values from ([`crate::Db::list_values_in`]), which the
    /// caller walks on its own thread. It is answered only where [`Self::Versions`] is.
    Values {
        /// Start after this object id.
        after: Option<Bytes>,
        /// The most objects to return.
        limit: usize,
    },
    /// The version of each of these objects ([`crate::Db::versions_of_in`]). No value is opened,
    /// and it is answered only where [`Self::Versions`] is.
    VersionsOf {
        /// The object ids.
        ids: Vec<Bytes>,
    },
}

/// What a read saw.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Seen {
    /// No object at that id.
    Absent,
    /// A page of object ids ([`Look::List`]). `full`: the page holds `limit` objects, so more
    /// may follow; ask again after the last.
    Objects {
        /// The objects, in id order.
        objects: Vec<Listed>,
        /// The page is full.
        full: bool,
    },
    /// A page of object ids and versions ([`Look::Versions`]); `full` as in [`Self::Objects`].
    Versions {
        /// The objects, in id order.
        objects: Vec<(Vec<u8>, u64)>,
        /// The page is full.
        full: bool,
    },
    /// The version of each object asked for, in that order ([`Look::VersionsOf`]). `None`: it has
    /// no root.
    VersionsOf(Vec<Option<u64>>),
    /// A document and its version.
    Doc(Document),
    /// A page of a map or set, with its root.
    Members(Members),
    /// A page of a list, with its root and where to resume.
    Items(Items),
    /// A blob's manifest and version, and the asked bytes of it.
    Range {
        /// The blob's root as read.
        blob: Blob,
        /// The bytes asked for.
        bytes: Bytes,
    },
}

/// A view the owner answered a read from, for the caller to walk on its own thread.
///
/// It holds the database open, so its node stops, and a restart opens the folder again, only once
/// it is dropped. Take one for a page, never one for many.
///
/// **Nothing that can wait for a lock or for the host may run while one is held.** Who stops the
/// node may hold that lock, and waits for this view. So walk, drop it, and only then do the rest:
/// `Db::explained` too takes the lock of the nodes.
#[derive(Debug, Clone)]
pub struct LentView {
    /// Declared first, so it is dropped before the node hears of it.
    view: RocksSnapshot,
    _lent: Sender<()>,
}

impl LentView {
    /// Up to `limit` objects of `group` whose id starts with `prefix`, after `after`, with their
    /// values, and whether more may follow; [`list_values`].
    ///
    /// # Errors
    ///
    /// Stored damage in the keys, and a storage fault the walk met: what it found may then be
    /// short, so none of it is answered.
    pub(crate) fn values(
        &self,
        group: AffinityId,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: usize,
    ) -> Result<(Vec<IdValue>, bool), ApiError> {
        let (cursor, tenant) = (self.view.cursor(), crate::db::TENANT);
        let bytes = VALUE_PAGE_BYTES;
        let listed = list_values(&cursor, tenant, group, prefix, after, limit, bytes);
        view_whole(&self.view, "list of values").map_err(|fault| fault.error())?;
        listed.map_err(|error| list_refused(None, group, &error))
    }

    /// The view's generation and position.
    pub(crate) fn place(&self) -> (Generation, Seq) {
        (self.view.generation(), self.view.at())
    }
}

/// A page of values ends once it is over this.
const VALUE_PAGE_BYTES: usize = 256 * 1024;

/// How long a node's thread waits for the views it lent before it says so in the log, once. A page
/// takes milliseconds. Crate tests do not wait that long.
const LENT_WAIT_LOGGED: Duration = Duration::from_millis(if cfg!(test) { 100 } else { 1_000 });

/// A node's answer to a client call.
#[derive(Debug, Clone)]
pub enum Answer {
    /// The transaction published.
    Txn {
        /// What the kernel answered.
        result: TxnResult,
        /// The request, so the caller can resend it.
        request: TxnRequest,
    },
    /// A read was answered.
    Read {
        /// How P1 served it.
        outcome: ReadServiceOutcome,
        /// What it saw.
        seen: Seen,
        /// The generation of the view it was served from.
        generation: Generation,
        /// The position of that view.
        at: Seq,
        /// The node served it from a recovery `ReadOnly` generation (spec §8.4 step 4): a lone
        /// copy's declared cutoff, which may lack writes acknowledged just before the loss
        /// (A-R401 F3, A-R402).
        recovery_mode: bool,
    },
    /// A [`Look::Values`] was answered.
    View(LentView),
    /// A put compiled and not sent. Send it with [`ClientCall::Resend`].
    Compiled(TxnRequest),
    /// The writes compiled to nothing: what they ask is already stored. Nothing was sent.
    Unchanged,
    /// A status query was answered.
    Status(TxnStatus),
    /// Where a [`ClientCall::Move`] stands.
    Moved(MoveAnswer),
    /// A [`ClientCall::Rebuild`] was taken: the operator's line.
    Rebuilt(String),
    /// A [`ClientCall::ForgetTail`] was taken: the operator's line, naming what is given up.
    TailForgotten(String),
    /// A [`ClientCall::AckPossibleLoss`] was taken: the operator's line.
    PossibleLossAcked(String),
    /// A [`ClientCall::WaitDurable`] was proved on every regular copy.
    Durable,
    /// A [`ClientCall::Changes`] page.
    Changes(FeedPage),
    /// The call failed.
    Error {
        /// Why.
        error: ApiError,
        /// The request of a put still waiting when the node faulted. Nothing else carries it: a
        /// [`ClientCall::Resend`] caller already holds what it sent.
        request: Option<TxnRequest>,
    },
}

/// Where a copy move stands (M11): `done` once the target is pinned regular and the source is
/// out. `line` is the operator's line.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MoveAnswer {
    /// The move has committed.
    pub done: bool,
    /// What to print.
    pub line: String,
}

impl Answer {
    /// This answer, with a read's `recovery_mode` set to `on`. Any other answer is unchanged.
    #[must_use]
    fn in_mode(mut self, on: bool) -> Self {
        if let Self::Read { recovery_mode, .. } = &mut self {
            *recovery_mode = on;
        }
        self
    }
}

/// The reasons a copy reports [`TailRefused`]: its own history, not a passing condition, stops a
/// repair from taking it back (#79 S4d).
pub const TAIL_REFUSED_REASONS: [&str; 5] = [
    "held_past_base",
    "missed_generation_held_past_base",
    "interrupted_copy",
    "tail_on_older_lineage",
    "tail_head_unreadable",
];

/// A tail a copy holds above an inventory's base on a lineage other than the anchor's, that the
/// copy cannot report as a survivor (issue #105): what [`Host::tail_scan`] found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct TailHit {
    /// The lineage holding it.
    from: Generation,
    /// Its highest record.
    head: Seq,
    /// The generation that wrote the record at `head`; `None` when it could not be read (N5).
    stamp: Option<Generation>,
    /// The record's digest at `head`; `None` when it could not be read. Design section 16 G1:
    /// two lineages at one head holding the same record tie.
    digest: Option<Digest>,
    /// One of [`TAIL_REFUSED_REASONS`].
    reason: &'static str,
}

/// A copy's own history stops a repair from taking it back, so re-planning cannot help: it holds
/// a tail above a generation's base, or a copy interrupted part way through staging (#79 S4d). A
/// repair holds when every member that answered reports this. Crosses the wire.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TailRefused {
    /// The generation the copy could not join.
    pub generation: Generation,
    /// The newest sequence this copy holds (of the staged copy's parent, when it was interrupted).
    pub head: Seq,
    /// The generation's base: the copy holds seqs past it that no surviving history agrees on.
    pub base: Seq,
    /// One of [`TAIL_REFUSED_REASONS`].
    pub reason: &'static str,
    /// Issue #105 unit 2 (design section 3.8): where this tail stands against adoption onto this
    /// generation. Only [`TailAdoption::Adoptable`] lets a repair run for it.
    pub adoption: TailAdoption,
}

/// Issue #105 unit 2 (design sections 3.8 and 8.1, lead ruling on the forget-tail narrowing):
/// whether a held tail can come back by adoption, and if not, why. Crosses the wire.
///
/// | State | Repair | `forget-tail --through` over it |
/// |---|---|---|
/// | `Adoptable` | re-plans: the next inventory adopts it | needs `--give-up-live-copy` |
/// | `NotReady` | holds | needs `--give-up-live-copy`: a later landing can make it adoptable |
/// | `Refused` | holds | needs no flag: a failed proof can restore nothing |
/// | `Unchecked` | holds | needs `--give-up-live-copy`, as before unit 2 |
/// | `Trimmed` | holds | needs `--give-up-live-copy`: it cannot come back, but nothing proved it superseded |
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TailAdoption {
    /// Every adoption proof holds against the generation (P1 to P3, and replay's
    /// preconditions where they apply).
    Adoptable,
    /// The proofs hold so far, but a precondition of the write is not met yet, named by one of
    /// the first [`ADOPTION_NOT_READY`] entries of [`ADOPTION_REFUSALS`]:
    /// * `replay_not_ready`: the anchor lineage is not linked, is staging, or is below the base;
    /// * `tail_parent_copying`: another child is staging a copy of the tail's lineage below its
    ///   head, a release set-aside whose run crashed (design section 16 G3); its re-run ends it;
    /// * `tail_sealed_for_other`: the tail's lineage is sealed by a child other than the anchor's
    ///   lineage (G3). A backstop: after G1 and G2 the scan does not reach it.
    NotReady(&'static str),
    /// A proof failed, named by one of [`ADOPTION_REFUSALS`]. The tail cannot come back.
    Refused(&'static str),
    /// Recorded by a refusal that did not run the adoption proofs (a landing's or a
    /// survivor's own check), or by one whose reason is not in [`ADOPTION_REFUSALS`]: check B's
    /// `tail_has_no_floor` and `tail_history_read_failed` (#121), or a write that failed after
    /// the proofs held. The next landing scan replaces it.
    Unchecked,
    /// Issue #61 (lead rulings R10 and R16, #61's protocol version): the proofs could not run because the
    /// history they read is trimmed, named by one of [`ADOPTION_TRIMMED`]. The tail cannot come
    /// back by adoption, yet giving it up still takes `--give-up-live-copy`: the copy may hold
    /// the only record of an acknowledged write (design rev 5a).
    Trimmed(&'static str),
}

impl TailAdoption {
    /// The state [`Host::adoption`]'s answer names. Issue #61's trimmed-history reasons
    /// ([`ADOPTION_TRIMMED`]) are [`Self::Trimmed`] (lead ruling R16). Any other reason outside
    /// [`ADOPTION_REFUSALS`], the wire vocabulary, is `Unchecked`, at adoption and at landing
    /// alike (#153 lead ruling): as `Refused` it would not decode on a peer, so a status naming
    /// it would close the link, and a bare `forget-tail` over it would need no
    /// `--give-up-live-copy`.
    pub(crate) fn of<T>(answer: &Result<T, &'static str>) -> Self {
        match answer {
            Ok(_) => Self::Adoptable,
            Err(reason) if ADOPTION_TRIMMED.contains(reason) => Self::Trimmed(reason),
            Err(reason) if ADOPTION_REFUSALS[..ADOPTION_NOT_READY].contains(reason) => {
                Self::NotReady(reason)
            }
            Err(reason) if ADOPTION_REFUSALS.contains(reason) => Self::Refused(reason),
            Err(_) => Self::Unchecked,
        }
    }

    /// Whether a repair re-plans for this tail: only when adoption is ready.
    #[must_use]
    pub const fn is_adoptable(self) -> bool {
        matches!(self, Self::Adoptable)
    }

    /// Whether `admin forget-tail --through` over this tail needs `--give-up-live-copy` (lead
    /// ruling R16 item 2: named for the flag, not for whether the tail can come back). A tail
    /// that could come back without the operator needs it, and so does a [`Self::Trimmed`] one,
    /// which cannot come back but was never proved superseded. Only a failed proof needs none.
    #[must_use]
    pub const fn needs_give_up_flag(self) -> bool {
        match self {
            Self::Adoptable | Self::NotReady(_) | Self::Unchecked | Self::Trimmed(_) => true,
            Self::Refused(_) => false,
        }
    }
}

/// Issue #61 (lead ruling R16, #61's protocol version): the reasons [`TailAdoption::Trimmed`] names. Each
/// says the history the adoption proofs read is trimmed: `tail_below_floor` before P1,
/// `base_below_floor` from `Host::chain`.
pub const ADOPTION_TRIMMED: [&str; 2] = ["tail_below_floor", "base_below_floor"];

/// How many of [`ADOPTION_REFUSALS`], from the first, are [`TailAdoption::NotReady`]'s.
pub const ADOPTION_NOT_READY: usize = 3;

/// Every reason [`Host::adoption`] answers that crosses the wire, [`TailAdoption::NotReady`]'s
/// first ([`ADOPTION_NOT_READY`] of them). A reason crossing the wire must be one of these.
/// Check B's two (`tail_has_no_floor`, `tail_history_read_failed`, #121) are not: a peer on an
/// older build would refuse them, so they hold the tail [`TailAdoption::Unchecked`].
pub const ADOPTION_REFUSALS: [&str; 11] = [
    "replay_not_ready",
    "tail_parent_copying",
    "tail_sealed_for_other",
    "last_writable_unknown",
    "tail_not_last_writable",
    "tail_head_unreadable",
    "tail_set_aside",
    "base_digest_differs",
    "tail_not_contiguous",
    "anchor_lineage_differs",
    "tail_too_long",
];

/// The most records a holder replays onto its anchor lineage to adopt a tail (issue #105, design
/// section 5.1, assumption A6). A longer tail answers `TailHeld` and needs an operator.
pub const ADOPT_REPLAY_MAX: u64 = 1_024;

/// How a holder adopts a tail onto the anchor's lineage (issue #105, design section 5.1).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Adopt {
    /// The copy holds no lineage at the anchor's generation, or holds it staging a copy of the
    /// whole tail that crashed part way (design section 16 G4): link it onto the tail's lineage
    /// at the tail's head (`held == base`; a `Linked` inherit, or `Copied` at the depth
    /// ceiling, which the same-arguments re-run resumes).
    Link,
    /// A child below the anchor's generation is staging a copy of the whole tail, an earlier
    /// adoption's flatten that crashed part way (design section 16 G4): finish that copy with
    /// the same arguments, then link the anchor's generation onto the child.
    Resume {
        /// The staged child.
        child: Generation,
    },
    /// The copy already holds the anchor's lineage, linked, at `from` or above the base: append
    /// the tail's records after `from` onto it.
    Replay {
        /// The anchor lineage's head, where the replayed records start after.
        from: Seq,
    },
}

/// One node's state for one partition, for `nodes` and the ready poller.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeStatus {
    /// The node.
    pub node: NodeId,
    /// The boot of the node's running process.
    pub boot: BootId,
    /// The host fault, once one happened: the node's, the same text whichever partition is
    /// asked about. A fault from stored feed damage names the offending sequence positions,
    /// never a digest or a value. Any authenticated app may read it over the links: a status
    /// read is `WireMsg::Inspect`, the app-readable route. `Db::node_status` and
    /// `Db::node_status_in` ask only the nodes their process runs, so in an app-only process they
    /// return no nodes. So it shows sequence positions in other tenants' history, and no content,
    /// until #154 scopes apps to their certificates (#170 review r6/r7/r9; owner ruling R-Q3 on
    /// #87).
    pub fault: Option<String>,
    /// What this node holds for the partition; `None` before it holds any lineage.
    pub holds: Option<Holding>,
    /// A1's state, as one word and a grant id.
    pub authority: String,
    /// Why A1 is fenced; `None` while it is not.
    pub fence: Option<DenyReason>,
    /// Whether A1 is fenced and its self-replace poll (A-R96) will still read its own grant
    /// record again ([`Authority::self_replace_polling`]). `false` once a poll found the record
    /// not this boot's to replace, or absent: nothing in M9 then lifts the fence (F-004, F-016).
    pub fence_polling: bool,
    /// Whether A1's self-replace stopped for good ([`Authority::self_replace_stopped`]), in any
    /// state: also `Unheld`, when the stop landed mid self-replace, where `fence` is `None` and
    /// `fence_polling` is `false` and nothing else says A1 stopped trying (W8-D1).
    pub replace_stopped: bool,
    /// F1's phase for the partition, when an instance exists.
    pub recovery: Option<String>,
    /// The newest generation this node recovered or landed.
    pub recovered: Option<Generation>,
    /// R1's role here: `primary`, `secondary` or `none`.
    pub role: &'static str,
    /// L1's mode, when live.
    pub protection: Option<String>,
    /// Whether this node admits writes now: L1 admits and A1 holds a grant. `None` while L1 is
    /// not live. `protection` is L1 alone and `authority` A1 alone. A put sent behind a
    /// transaction still waiting to publish waits in the queue for it (`in_flight`), and is
    /// refused `PROTECTION_PAUSED` only once that transaction passes its deadline unpublished,
    /// which `waits_on` then names (lead ruling A-R252).
    pub admits: Option<bool>,
    /// P1's published position, when P1 serves the partition here.
    pub published: Option<(Generation, Seq)>,
    /// The request this node's T1 holds applied and not yet published, which publishing it
    /// resolves (`Inflight::Dispatched`). `None` when nothing is applied unpublished: a request
    /// refused at admission, or never sent, is not here (Msg 8, W6-D1).
    pub in_flight: Option<RequestId>,
    /// The applied sequence this node's T1 queue is frozen on, unpublished, while the freeze is
    /// a lost authority or that write itself (`QueueMode::Frozen { unresolved }`). Every write
    /// is refused until it publishes, even with A1 holding a grant again and L1 admitting
    /// (U1, ruling A-R109). `None` while the queue is open or nothing is unresolved.
    pub waits_on: Option<Seq>,
    /// The `recovery_rebuild_stalled` line, once this node reported the partition's rebuild
    /// stalled; cleared when it activates.
    pub stalled: Option<String>,
    /// While a control reload of this node's is retrying, how many of its lists have failed.
    /// Filled by `Db::node_status` from the control adapter; the host itself leaves it `None`.
    pub reload_pending: Option<u32>,
    /// How many entries each per-write index holds here (M10 S2, A-R272): read-only, for the
    /// bench's memory proof. The host fills it; it never crosses the wire, so a status read
    /// from a peer has `None`.
    pub lengths: Option<IndexLengths>,
    /// The members of the newest configuration this node landed or committed for the
    /// partition, with their roles; empty before it holds one. `Db::promote` reads it from the
    /// node it promotes, before it writes, so a shadow is refused and stays a shadow (review-s2
    /// F-004, A-R412). Crosses the wire.
    pub pinned: Vec<Member>,
    /// The version of the configuration `pinned` belongs to; `None` before it holds one.
    /// `admin::promote` refuses when it is not `partitions/1`'s (A-R415 C-2). Crosses the wire.
    pub config_version: Option<ConfigVersion>,
    /// Whether at least one copy can acknowledge a write now: L1's `qualifies_now` at head.
    /// `None` while L1 is not live. `false` on a primary under `OVERLOADED` or
    /// `PROTECTION_PAUSED` means it is cut off, not merely under pressure (R4-7). Crosses the
    /// wire (#80 S2c).
    pub qualifying_copy: Option<bool>,
    /// Whether this node's clock bound is reported lost: `clock_bound_lost` in its log, Breaches
    /// not outnumbered, or no Agree since start while a Breach stands. Crosses the wire (#80 S2c).
    pub clock_bound_lost: bool,
    /// "A recovery committed without these copies" (#80 S5n): `Known` only when this node
    /// committed the generation it has adopted. `Unknown` is not "no note"; ask the primary.
    /// Crosses the wire.
    pub committed_without: NoteState,
    /// Why a repair cannot take this copy back, when its history stops it (#79 S4d). `None` while
    /// nothing does. Built when the status is, from the refusal recorded at the landing or the
    /// inventory, or from a staged child on the newest lineage, so a restart cannot hide one.
    /// Crosses the wire.
    pub tail_refused: Option<TailRefused>,
    /// Issue #61 (design rev 5 M1): the command an operator must run, when a copy holds a tail
    /// past the history floor that only `admin forget-tail` can give up. On that copy, from its
    /// own `tail_held` refusal of an offer; on the owner, from a refusal it heard and no
    /// forget-tail has released yet. Names the copy, its node, `H` and the full command.
    /// It can instead carry budget advice: on a source that gave a copy up after the history
    /// budget overran its transfers ([`rdb_core::replication::retention::needs_history_budget`]).
    /// `None` while nothing needs one. Crosses the wire.
    pub needs_operator: Option<String>,
    /// The `nodes/` revision this node's membership watcher last applied
    /// ([`crate::net::Net::members_revision`], #80 S4); `None` with no `Net`, or before the
    /// watcher's first list. Crosses the wire, added under protocol 13.
    pub members_revision: Option<u64>,
    /// #177: the possible-loss record this node's store holds for the partition, until
    /// `Db::ack_possible_loss` clears it; `None` while none stands. Read from the store each
    /// time the status is built, so a restart cannot hide one. Crosses the wire.
    pub possible_loss: Option<PossibleLoss>,
    /// Storage error when the standing record could not be read.
    pub possible_loss_error: Option<String>,
}

/// #177: the `tracing` target of every possible-loss line (`failover_possible_loss` and the
/// lines beside it). Named, not the module path, so a code move never renames it.
pub(crate) const FAILOVER_TARGET: &str = "rdb_api::failover";

/// #177: why a promote may have lost writes that were acknowledged: the OS of a copy's host
/// may have rebooted since that copy last ran, and a reboot drops what its page cache held
/// that was not yet on disk.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum PossibleLossReason {
    /// The copy's open found another OS boot than the one on file: the host rebooted.
    OsBootChanged,
    /// The copy's open could not tell: no boot on file (its last open never became ready), an
    /// unreadable boot id, or a platform with none to compare.
    OsBootUnknown,
}

impl PossibleLossReason {
    /// The `reason` field of `failover_possible_loss`: `os_boot_changed` or `os_boot_unknown`.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::OsBootChanged => "os_boot_changed",
            Self::OsBootUnknown => "os_boot_unknown",
        }
    }

    /// Of two reasons, the one a record keeps: unknown wins, since "cannot tell" may hide a
    /// reboot and "rebooted" says no more than that.
    #[must_use]
    pub const fn worst(self, other: Self) -> Self {
        match (self, other) {
            (Self::OsBootChanged, Self::OsBootChanged) => Self::OsBootChanged,
            _ => Self::OsBootUnknown,
        }
    }

    pub(crate) const fn from_cause(cause: rdb_storage::PossibleLossCause) -> Self {
        match cause {
            rdb_storage::PossibleLossCause::OsBootChanged => Self::OsBootChanged,
            rdb_storage::PossibleLossCause::OsBootUnknown => Self::OsBootUnknown,
        }
    }

    pub(crate) const fn cause(self) -> rdb_storage::PossibleLossCause {
        match self {
            Self::OsBootChanged => rdb_storage::PossibleLossCause::OsBootChanged,
            Self::OsBootUnknown => rdb_storage::PossibleLossCause::OsBootUnknown,
        }
    }

    /// The reason an open's OS-boot verdict gives, `None` for the same boot. A platform with
    /// no boot id to compare counts as unknown.
    pub(crate) const fn from_os_boot(verdict: crate::os_boot::OsBoot) -> Option<Self> {
        match verdict {
            crate::os_boot::OsBoot::Same => None,
            crate::os_boot::OsBoot::Changed => Some(Self::OsBootChanged),
            crate::os_boot::OsBoot::Unknown | crate::os_boot::OsBoot::Unsupported => {
                Some(Self::OsBootUnknown)
            }
        }
    }
}

/// #177: a partition's possible-loss record, as [`NodeStatus::possible_loss`] reports it. A
/// failover chose its target while a copy restored from a store whose host may have rebooted
/// was a member, so writes acknowledged before the failover may be gone from every copy. rDB
/// keeps serving; the record is for an operator to re-check the group and clear.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PossibleLoss {
    /// The node the promote landed on, which holds the record.
    pub copy: NodeId,
    /// The generation that promote committed. `Db::ack_possible_loss` must name it.
    pub generation: Generation,
    /// Where that generation starts: the promoted copy's applied seq when the promote landed
    /// on it. Re-check writes acknowledged before the failover at seqs above this point:
    /// the promoted copy may lack them.
    pub applied: u64,
    /// Why.
    pub reason: PossibleLossReason,
}

/// The entry counts of a node's per-write indexes for one partition (M10 S2, A-R272). Each is
/// 0 where the node holds no such index.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IndexLengths {
    /// T1's dedup index: one entry per remembered request.
    pub dedup: usize,
    /// P1's status index: one entry per request whose status it holds.
    pub status: usize,
    /// R1's digest ladder: the primary's tracker history, or the receiver's on a secondary.
    pub ladder: usize,
    /// The host's `published_at` publish marks.
    pub published_at: usize,
    /// T1's dedup cap (`Limits::dedup_cap`, `DbConfig::dedup_cap`): `dedup` at this many
    /// answers `OVERLOADED` to a new write (issue #98). 0 where the node holds no T1 index.
    pub dedup_cap: usize,
    /// Issue #61: the trim floor of this copy's newest lineage of the partition, the lowest seq
    /// whose History record it keeps. 0 while it was never trimmed, or holds no lineage.
    pub history_floor: u64,
    /// Issue #61 S3: the logical bytes of History this copy's newest lineage of the partition
    /// keeps, from its trim floor through its applied head (an estimate, R25). 0 when it holds
    /// no lineage.
    pub history_bytes: u64,
    /// Issue #149: the rungs of this node's kept inventory ladder of the partition, the one
    /// an inventory answer extends instead of reading every record again.
    pub inventory_rungs: usize,
    /// Issue #149: the bytes in use in this node's block cache, shared by every partition, so
    /// each partition reports the same number. `None` when the engine could not say, logged
    /// `block_cache_unread`.
    pub block_cache_bytes: Option<u64>,
}

/// The lineage a node holds and how far it holds it. An owner reports its adopted generation
/// and its store; a secondary reports what its receiver took, since it adopts none (OB2). A
/// copy with neither, as a restarted copy is until it rejoins, reports the lineage its store
/// restored (#177): the newest one neither staged nor sealed, with its store's marks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Holding {
    /// The generation held.
    pub generation: Generation,
    /// The owner epoch it was held under. Never compare it: `None` means a holding reported
    /// from a restored store, which keeps no owner epoch (#177), and epoch 0 is a real epoch,
    /// so `None` is not 0.
    pub owner_epoch: Option<OwnerEpoch>,
    /// Highest contiguous sequence applied. A live copy's is its buffered applied. A restored
    /// copy's is `RocksEngine::buffered_applied` read after the reopen, which is what the WAL
    /// and the store recovered, nothing a live buffer still held (t4's ask on #177): keep it
    /// that read. It is never more than the copy holds, so comparing the two is conservative:
    /// a restored copy can only look shorter than it is.
    pub applied: u64,
    /// Highest contiguous sequence proved durable.
    pub durable: u64,
    /// #177: for a holding reported from a restored store (`owner_epoch` `None`), why its host
    /// may have lost acknowledged writes: this process's open found the OS boot changed or could
    /// not tell. `None` for every other holding, and for a restored one whose open found the
    /// same boot. A failover that sees it on any member logs `failover_possible_loss`.
    pub restored: Option<PossibleLossReason>,
}

impl Holding {
    /// #177: whether this holding was reported from a restored store (a copy restarted while
    /// its owner is dead, not yet rejoined), as `Host::restored_holding` reports one, rather
    /// than by a live owner or receiver. Decisions ask this, never `owner_epoch` directly. Not
    /// [`Self::restored`]: that is `None` for a restored copy on the same OS boot too.
    #[must_use]
    pub const fn is_restored(&self) -> bool {
        self.owner_epoch.is_none()
    }
}

/// A node's thread has stopped: nothing sent to it is read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("node {} has stopped", .0 .0)]
pub struct NodeStopped(pub NodeId);

/// A running node.
#[derive(Debug)]
pub struct NodeHandle {
    /// The node.
    pub node: NodeId,
    /// The boot this process of the node runs at.
    pub boot: BootId,
    /// Set when a restart did not start this node again: `boot` is then the boot it was
    /// given, and no process runs it (F-013).
    pub(crate) start_failed: bool,
    /// The id of the restart that stops and starts this node outside the node lock, while it
    /// does (#170 review r6): a call to this node waits until the restart is over, while calls
    /// to the other nodes go on. Only that restart clears it (review r7): a restart that has
    /// already published its new handle never clears the next one's mark.
    pub(crate) restarting: Option<u64>,
    tx: Sender<Msg>,
    join: Option<JoinHandle<()>>,
    /// The node's published views, for `Db::ownership` and `Db::still_owner` (#84).
    pub(crate) owner_views: Arc<OwnerViews>,
}

impl NodeHandle {
    /// Send `msg` to the node.
    ///
    /// # Errors
    ///
    /// [`NodeStopped`] when the node's thread has stopped; the message is dropped.
    pub fn send(&self, msg: Msg) -> Result<(), NodeStopped> {
        self.tx.send(msg).map_err(|_| NodeStopped(self.node))
    }

    /// The node's mailbox, for a task that outlives this borrow (the reopen's heal).
    pub(crate) fn sender(&self) -> Sender<Msg> {
        self.tx.clone()
    }

    /// A node with no thread: what is sent to it queues in the returned mailbox and is never
    /// answered. Crate tests only.
    #[cfg(test)]
    pub(crate) fn unanswered(node: NodeId) -> (Self, Receiver<Msg>) {
        let (tx, rx) = mpsc::channel();
        (
            Self {
                node,
                boot: BOOT,
                start_failed: false,
                restarting: None,
                tx,
                join: None,
                owner_views: OwnerViews::new(node, HostClock::start()),
            },
            rx,
        )
    }

    /// Ask the thread to stop and wait for it.
    pub fn stop(&mut self) {
        let join = self.ask_stop();
        Self::await_stop(self.node, join, &self.owner_views);
    }

    /// Ask the thread to stop, and hand back its join for [`Self::await_stop`]: a restart waits
    /// for it outside the node lock (#170 review r6).
    pub(crate) fn ask_stop(&mut self) -> Option<JoinHandle<()>> {
        let _ = self.tx.send(Msg::Stop);
        self.join.take()
    }

    /// Wait for `node`'s thread, asked to stop by [`Self::ask_stop`], to end.
    pub(crate) fn await_stop(node: NodeId, join: Option<JoinHandle<()>>, owner_views: &OwnerViews) {
        if let Some(join) = join {
            if join.join().is_err() {
                tracing::error!(node = node.0, "node_thread_panicked");
            }
        }
        // A stopped node admits nothing, so it owns nothing (#84).
        owner_views.clear();
    }
}

/// Start node `node` on a RocksDB engine at `dir`.
///
/// # Errors
///
/// The engine's open refusal, or the thread could not be spawned.
pub fn spawn(
    node: NodeId,
    dir: PathBuf,
    links: Arc<Links>,
    control: Arc<ControlAdapter>,
    clock: HostClock,
) -> Result<NodeHandle, String> {
    spawn_with(
        node,
        dir,
        links,
        control,
        clock,
        Budgets::SPEC_DEFAULTS,
        Limits::default(),
        UNREACHABLE_DROP_AFTER_MILLIS,
        false,
        BOOT,
        StorageOptions::default(),
        1,
        crate::db::ALL_NODES.into(),
        HistoryRetention::DEFAULT,
    )
}

/// [`spawn`] with `budgets` in place of the spec's, T1's `limits`, the unreachable drop
/// clock, and `boot`. Crate tests
/// shorten the budgets, so a start is ready in well under a second; nothing outside the crate
/// can. `Db` lowers only `limits.dedup_cap`, as its `dedup_cap` option asks, and passes a boot
/// above [`BOOT`] only when it restarts the node.
#[allow(clippy::too_many_arguments)]
pub(crate) fn spawn_with(
    node: NodeId,
    dir: PathBuf,
    links: Arc<Links>,
    control: Arc<ControlAdapter>,
    clock: HostClock,
    budgets: Budgets,
    limits: Limits,
    unreachable_drop_after_millis: u64,
    live_readd: bool,
    boot: BootId,
    storage: StorageOptions,
    partitions: u32,
    nodes: Arc<[NodeId]>,
    retention: HistoryRetention,
) -> Result<NodeHandle, String> {
    // The open's storage options, on a restart too (A-R253).
    let engine = RocksEngine::open_with(&dir, storage)
        .map_err(|e| format!("node {}: open {}: {e}", node.0, dir.display()))?;
    spawn_on(
        node,
        engine,
        links,
        control,
        clock,
        budgets,
        limits,
        unreachable_drop_after_millis,
        live_readd,
        boot,
        partitions,
        nodes,
        retention,
    )
}

/// [`spawn_with`] on an engine the caller already opened (M10, arch R3b): `Db::open` opens all
/// three first, which takes their `LOCK`s and reads their instance, and only then knows the
/// boot to start them at.
#[allow(clippy::too_many_arguments)]
pub(crate) fn spawn_on(
    node: NodeId,
    engine: RocksEngine,
    links: Arc<Links>,
    control: Arc<ControlAdapter>,
    clock: HostClock,
    budgets: Budgets,
    limits: Limits,
    unreachable_drop_after_millis: u64,
    live_readd: bool,
    boot: BootId,
    partitions: u32,
    nodes: Arc<[NodeId]>,
    retention: HistoryRetention,
) -> Result<NodeHandle, String> {
    let (tx, rx) = mpsc::channel();
    links.register(node, tx.clone(), boot);
    let path = engine.path().to_path_buf();
    let mut host = Host::new(node, engine, links, control, clock);
    let owner_views = Arc::clone(&host.owner_views);
    host.syncer = Some(Syncer::start(node, path, tx.clone())?);
    host.boot = boot;
    host.budgets = budgets;
    host.unreachable_drop_after_millis = unreachable_drop_after_millis;
    host.live_readd.on = live_readd;
    host.partition_count = partitions;
    host.nodes = nodes;
    host.history_retention = retention;
    host.transaction = Transaction::with_limits(limits);
    let (lent, returned) = mpsc::channel();
    host.lent = lent;
    host.warn_possible_losses();
    // In crate tests the node thread logs under the opener's span, so a `#[retcd_test]` row
    // reads its own nodes' lines from its own file rather than the shared untagged one.
    #[cfg(test)]
    let span = tracing::Span::current();
    let join = std::thread::Builder::new()
        .name(format!("rdb-node-{}", node.0))
        .spawn(move || {
            #[cfg(test)]
            let _span = span.enter();
            host.run(&rx);
            // The engine is gone. Its `LOCK` goes with the last view a caller still walks, each
            // for one page at most, and a restart opens the folder once this thread has ended.
            if returned.recv_timeout(LENT_WAIT_LOGGED) == Err(mpsc::RecvTimeoutError::Timeout) {
                tracing::warn!(node = node.0, "node_waits_for_lent_views");
                let _ = returned.recv();
            }
        })
        .map_err(|e| format!("node {}: spawn: {e}", node.0))?;
    Ok(NodeHandle {
        node,
        boot,
        start_failed: false,
        restarting: None,
        tx,
        join: Some(join),
        owner_views,
    })
}

/// The owner's re-plan of a partition after a member restarted (#42, A-R249; arch-s2 "Restart
/// heal and drain"). A restarted copy is linked again only by a commit that pins its new boot,
/// so the owner drains its own epoch and plans the next generation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Rejoin {
    /// `RevokeEpochRequested` for `epoch` is with A1; the plan follows its `DrainProof`.
    Revoking { epoch: OwnerEpoch, replan: Replan },
    /// The plan and its fence went to F1 for this generation; the commit ends the re-plan.
    Planned {
        generation: Generation,
        replan: Replan,
    },
}

/// What one re-plan is for, kept from its revocation to its commit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Replan {
    /// The member the plan leaves out (M10 S2 part (b)), if any.
    drop: Option<NodeId>,
    /// The restarted member the plan links again at its new boot, if any. When F1 blocks the
    /// plan on its copy, the plan is replaced without it (rulings A-R306, A-R316), and it stays
    /// out: nothing links a member that is not pinned until M3's add half lands.
    rejoiner: Option<NodeId>,
    /// A-R366: the re-plan is [`Host::shadow_duty`]'s promote, the only one that pins the
    /// rejoiner shadow as a regular secondary. Any other re-plan (a restart) pins it again as a
    /// shadow at its live boot.
    promote: bool,
    /// When the revocation was asked.
    since: Tick,
    /// Issue #105: what `admin forget-tail` gives up for this re-plan's run, carried into the
    /// plan's [`RecoveryPlan::release`]. Default (nothing) for every automatic re-plan.
    release: TailRelease,
    /// #107: why the drop this re-plan makes may come back without a restart, carried from
    /// [`Host::drop_copy`] to the commit, where [`Host::note_left_out`] records it in
    /// [`LiveReadd::clocked`]. `None` for every other re-plan, and always with the setting off.
    cause: Option<LiveReturn>,
}

/// #107: what the owner's own drop clock saw when it dropped a copy, so the copy may be re-added
/// at the boot it still runs once its link is back ([`Host::live_readd_duty`]). Kept in memory
/// only, per partition and node, in [`LiveReadd::clocked`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct LiveReturn {
    /// The clock that fired.
    clock: DropClock,
    /// The copy's durable sequence as the owner's tracker last saw it at the drop. Not read in
    /// slice 2a; slice 3's `Paused` arm with no link loss compares against it.
    durable: Option<DurableSeq>,
    /// Whether the owner saw the copy's link down while the clock ran. Always true for the
    /// unreachable clock. A paused drop is recorded only with it (Rev 5 M1).
    link_lost: bool,
}

/// #107 slice 2a: an owner's live re-add, its setting and what [`Host::live_readd_duty`] keeps
/// between checks. Memory only: a restarted or new owner starts with nothing recorded, so each
/// copy it finds left out is restart-only.
struct LiveReadd {
    /// `Timeouts::live_readd`. Off by default: then nothing is recorded in [`Self::clocked`]
    /// and [`Host::live_readd_duty`] does nothing.
    on: bool,
    /// [`LIVE_READD_HOLD_MILLIS`]; crate tests set it directly.
    hold_millis: u64,
    /// Per partition and node, a copy this owner's own drop clock left out, and why
    /// ([`LiveReturn`]). Set by [`Host::note_left_out`] from the committed plan's
    /// [`Replan::cause`], so an operator's drop, a move, a promote or a give-up has none, and
    /// by R5's `Msg::HealLeftOut` for each copy the reopen's heal left out.
    /// Spent by the one live re-add it allows (slice 2a: one attempt per drop), and removed by
    /// a commit that pins the node regular, or that leaves it out with no cause.
    clocked: BTreeMap<(PartitionId, NodeId), LiveReturn>,
    /// How the link to each [`Self::clocked`] copy has stood since the duty last looked.
    links: BTreeMap<(PartitionId, NodeId), LinkSeen>,
    /// Rev 5 m4: the one `Inspect` the duty has out, and when it went.
    probe: Option<(Tick, PartitionId, RepairProbe)>,
    /// The partition and node [`Host::readd_candidate`] may re-add at the boot it was left out
    /// at. Set by the duty only around its own call into [`Host::rejoin_if_stale`], so no
    /// other caller reaches the same-boot arm.
    armed: Option<(PartitionId, NodeId)>,
    /// Each gate refusal ([`Host::live_readd_refusal`]) logged `live_readd_refused`, so the
    /// line comes once per partition, node and reason while the copy's entry lasts.
    refusals_logged: BTreeSet<(PartitionId, NodeId, &'static str)>,
    /// M3 exit: the re-add re-plan the duty started, per partition, with the node and the boot
    /// it pins. Read and cleared by the next commit of this owner's own re-plan.
    readding: BTreeMap<PartitionId, (NodeId, BootId)>,
    /// M3 exit: each shadow a live re-add pinned, from that commit until a commit pins it
    /// regular or leaves it out. One entry per drop: the re-add is spent, so the give-up is
    /// final until a restart.
    shadows: BTreeMap<(PartitionId, NodeId), ReaddShadow>,
}

/// #107 M3 exit: a shadow a live re-add pinned, as the owner keeps it until the promote.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ReaddShadow {
    /// The commit that pinned it: the drop it is the one re-add of.
    generation: Generation,
    /// When this owner saw that commit; [`LIVE_READD_SHADOW_GIVE_UP_MILLIS`] counts from here.
    since: Tick,
    /// Promote re-plans for it that ended without committing the promote.
    blocks: u32,
    /// The boot the commit pinned it at. Its clock and blocks belong to that process: once a
    /// newer boot of the node is pinned (it restarted), the tracking is cleared (review r1).
    boot: BootId,
}

impl LiveReadd {
    fn off() -> Self {
        Self {
            on: false,
            hold_millis: LIVE_READD_HOLD_MILLIS,
            clocked: BTreeMap::new(),
            links: BTreeMap::new(),
            probe: None,
            armed: None,
            refusals_logged: BTreeSet::new(),
            readding: BTreeMap::new(),
            shadows: BTreeMap::new(),
        }
    }
}

/// #107: how [`Host::live_readd_duty`] last saw the link to a [`LiveReadd::clocked`] copy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LinkSeen {
    /// Up since `since` on the one connection `conn` ([`Links::connection`]). Another
    /// connection is a reconnect, which starts the hold again.
    Up { since: Tick, conn: u64 },
    /// Down since `since`.
    Down { since: Tick },
}

/// M11: a copy move the owner was asked for, from its ask to the commit that pins `to`
/// regular without `from`. Kept in memory only: once `to` is pinned as a shadow, asking again
/// resumes it (D2).
#[derive(Debug, Clone, PartialEq, Eq)]
struct CopyMove {
    from: NodeId,
    to: NodeId,
    /// Set when the move was given up; the next ask answers it once and clears the entry.
    abandoned: Option<String>,
    /// A-R457 (a): the move ended by filling a free slot. Its promote found fewer than rf
    /// regular copies, so the target was pinned regular and the source kept its copy.
    /// `abandoned` says so, and the next ask answers it with [`MOVE_ENDED`], not with
    /// [`MOVE_STEP`]'s claim that the move did nothing.
    ///
    /// [`MOVE_ENDED`]: crate::db::error::MOVE_ENDED
    /// [`MOVE_STEP`]: crate::db::error::MOVE_STEP
    filled: bool,
    /// A-R459: the move was given up because its shadow stayed too far behind the head. Its
    /// next ask says why even with the target reachable (T9 would start it afresh), and the ask
    /// after that starts it afresh.
    lagged: bool,
}

/// #80 S4 (A-R456 narrowed: refill): a refill the owner was asked for, from its ask to the
/// commit that pins `to` regular. Kept in memory only, like [`CopyMove`]: once `to` is pinned
/// as a shadow, asking again resumes it, and [`Host::shadow_duty`] promotes a shadow below rf
/// regular copies with or without the entry.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Refill {
    to: NodeId,
    /// Set when the refill was given up; the next ask answers it once and clears the entry.
    abandoned: Option<String>,
}

/// A-R463: a move's shadow found behind the head, and since when it has made no progress:
/// its lag reached no new low, and the bulk copy below the pin's cutoff did not advance.
#[derive(Debug, Clone, Copy)]
struct CatchUp {
    to: NodeId,
    since: Tick,
    /// The least the shadow was behind at any duty since the clock began.
    low: u64,
    /// What the shadow had acknowledged at the last duty.
    acked: u64,
    /// Issue #61 (design M5): entries this owner's snapshot transfer to the shadow had served
    /// at the last duty, 0 with none. The owner is the source, so the copy advancing counts.
    pulled: u64,
}

/// A-R458, A-R461: a ladder of verified digests this node keeps for one partition across
/// re-plans, so a re-plan extends it by the records that arrived since instead of reading every
/// record again. Two are kept: the one last given a dormant receiver (R1 drops the dormant
/// receiver at each `Recovered`, so a re-plan restores a new one), and the one a survivor
/// inventory reports. The digests chain, so a tip this engine still holds at the same digest
/// proves every rung below it. A reopen starts with none.
#[derive(Debug)]
struct KeptLadder {
    generation: Generation,
    /// The plan's primary, node and boot, when a dormant ladder was read; `None` for an
    /// inventory ladder.
    owner: Option<(NodeId, BootId)>,
    /// Every verified digest from the first rung through the tip, dense: `(0, ROOT)` for a
    /// dormant ladder, the generation's base for an inventory ladder read cold (critic-s1b A1).
    rungs: Vec<(Seq, Digest)>,
}

/// Issue #61 (design section 3.5): a hold on trimming one partition's History, from boot or
/// from an inventory this node answered.
#[derive(Debug, Clone, Copy)]
struct InventoryPin {
    /// Held until this node lands a generation newer than this one.
    generation: Generation,
    /// When it was taken: it expires [`Host::inventory_pin_millis`] later.
    since: Tick,
}

/// Issue #61 (design section 3.5, rev 4 m-c): an inventory pin holds at most 10 minutes.
pub(crate) const INVENTORY_PIN_MILLIS: u64 = 600_000;

/// #65: an `admin rebuild` the owner answers once the commit that leaves `node` out lands.
#[derive(Debug)]
struct RebuildAsk {
    node: NodeId,
    mode: crate::admin::rebuild::RebuildMode,
    /// The generation committed when it was asked: the answer waits for a newer one.
    from: Generation,
    deadline: Tick,
    reply: RebuildReply,
}

/// What `admin rebuild` plans the drop from: the owner's newest commit, revoked as any re-plan
/// is, or, with no commit here, the quarantined run's own plan and fence (Revobot #73 finding 1).
enum RebuildBasis {
    Committed(OwnerEpoch),
    Quarantined(Box<(RecoveryPlan, FencingProof)>),
}

/// The correlation of the owner's restart re-plan: its revocation, plan and fence (#42).
const REJOIN: CorrelationId = CorrelationId(3);

/// #67 (A-R435): since when the owner has had no link to a member, and the boot its link
/// reported then. Another boot starts the count again.
#[derive(Debug, Clone, Copy)]
struct Unreachable {
    since: Tick,
    boot: Option<BootId>,
}

/// Issue #79 (option A): a regular secondary below the durable quorum floor that L1 reads, since
/// when, and the floor it was below then ([`Host::warn_lagging`]). It clears when the copy
/// reaches `min(target, current floor)`, so a copy that keeps up with a moving floor never warns.
#[derive(Debug, Clone, Copy)]
struct Lagging {
    since: Tick,
    target: DurableSeq,
    /// Whether `copy_durable_lagging` was logged for this entry, so it is logged once.
    warned: bool,
    /// When it was logged: the lagging drop clock starts no earlier ([`Host::drop_duty`]).
    warned_at: Tick,
}

/// Which clock planned a drop ([`Host::drop_duty`]), logged as `clock`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DropClock {
    /// The member had no link for `peer_drop_after_millis` (#67, A-R435).
    Unreachable,
    /// L1 refused writes on account of the copy for `peer_drop_after_millis` (A-R281).
    Paused,
    /// Issue #79 (Q1): the copy stayed below the durable quorum floor past its
    /// `copy_durable_lagging` Warn for `peer_drop_after_millis`, linked or not.
    Lagging,
}

impl DropClock {
    fn name(self) -> &'static str {
        match self {
            Self::Unreachable => "unreachable",
            Self::Paused => "paused",
            Self::Lagging => "lagging",
        }
    }
}

/// #67 (A-R434): a member that restarted while a re-plan was planned, and the plan it was seen
/// under. The plan is named by its generation and its `since`, since a retried plan keeps the
/// generation and gets a new `since`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct BootMark {
    generation: Generation,
    since: Tick,
    member: NodeId,
}

/// The copy the owner holds responsible for L1 refusing writes, and since when (M10 S2 part (b)).
#[derive(Debug, Clone, Copy)]
struct Blame {
    copy: CopyId,
    /// When the clock started: the first check that found writes refused on account of `copy`,
    /// or the last time its durable sequence advanced.
    since: Tick,
    durable: DurableSeq,
    /// Whether `membership_drop_refused` was logged for this blame, so it is logged once.
    refused_logged: bool,
    /// #107 (Rev 5 M1): whether a check while this clock ran found the copy's member with no
    /// link. A frozen or cut-off copy under writes is dropped on this clock, about 5 s after its
    /// link closes (`PROBE_SILENCE`); this is what says so.
    link_lost: bool,
}

impl Blame {
    /// The blame after a check at `now` found writes refused on account of `copy` at `durable`:
    /// `prev` kept while it names the same copy at the same durable sequence, a new clock
    /// otherwise (A-R282 N1: a copy whose durable sequence advances is still catching up).
    fn next(prev: Option<&Self>, copy: CopyId, durable: DurableSeq, now: Tick) -> Self {
        match prev {
            Some(prev) if prev.copy == copy && prev.durable == durable => *prev,
            _ => Self {
                copy,
                since: now,
                durable,
                refused_logged: false,
                link_lost: false,
            },
        }
    }

    /// #107: this blame with a check's link reading. A loss seen once stays seen for the clock.
    fn seen_unlinked(self, unlinked: bool) -> Self {
        Self {
            link_lost: self.link_lost || unlinked,
            ..self
        }
    }
}

/// A partition's activation marks on one node (ruling A-R184).
#[derive(Debug, Default, Clone, Copy)]
struct Activation {
    /// The newest generation this process asked the open counter to mark.
    asked: Generation,
    /// The newest generation the open counter is known to mark.
    marked: Generation,
    /// The first acquire, waiting on the mark of its generation: when it is due.
    acquire: Option<(Generation, Site, Tick)>,
}

/// What a node does when F1 reports a commit, set by [`after_commit`] for its data directory.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AfterCommit {
    /// Abort the process: the commit is in the control store and nothing after it ran.
    Abort,
    /// Fault the node instead, so a crate row can go on in the same process.
    #[cfg(test)]
    Fault,
}

/// The data directories whose nodes act on a commit report, and how.
static AFTER_COMMIT: Mutex<Vec<(PathBuf, AfterCommit)>> = Mutex::new(Vec::new());

/// The `--abort-after-commit` hook (ruling A-R184): every node started afterwards on a copy
/// under `dir`, spelled as the `DbConfig::dir` the open is given, aborts the whole process as
/// soon as F1 reports a recovery committed, before the node links the new generation or marks
/// it activated. So the reopen finds `partitions/1` at a generation no copy holds. A dev and
/// test hook; never call it in an app.
#[doc(hidden)]
pub fn abort_after_commit(dir: &std::path::Path) {
    set_after_commit(dir, Some(AfterCommit::Abort));
}

/// Set or clear what nodes under `dir` do on a commit report.
pub(crate) fn set_after_commit(dir: &std::path::Path, what: Option<AfterCommit>) {
    let mut hooks = AFTER_COMMIT
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    hooks.retain(|(at, _)| at != dir);
    if let Some(what) = what {
        hooks.push((dir.to_path_buf(), what));
    }
}

/// Test-only: node directories whose host sleeps once, for the time given, before it answers
/// its next inventory ask, so F1's discovery window closes without it (A-R185, answer-first).
#[cfg(test)]
static PAUSE_BEFORE_INVENTORY: Mutex<Vec<(PathBuf, Duration)>> = Mutex::new(Vec::new());

/// Test-only: the host on the copy at `node_dir` sleeps `pause` before it answers its next
/// inventory ask, once.
#[cfg(test)]
pub(crate) fn pause_before_inventory(node_dir: &std::path::Path, pause: Duration) {
    PAUSE_BEFORE_INVENTORY
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .push((node_dir.to_path_buf(), pause));
}

/// Test-only: node directories whose host loses its next landing's `CopyCaughtUp` once, as a
/// dropped message would (#59 item 4).
#[cfg(test)]
static DROP_CAUGHT_UP: Mutex<Vec<PathBuf>> = Mutex::new(Vec::new());

/// Test-only: the host on the copy at `node_dir` does not send its next landing's
/// `CopyCaughtUp`, once; only [`Host::resend_caught_up`] can then deliver it.
#[cfg(test)]
pub(crate) fn drop_first_caught_up(node_dir: &std::path::Path) {
    DROP_CAUGHT_UP
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .push(node_dir.to_path_buf());
}

/// Test-only: node directories whose host's adoption proofs answer the refusal given, every
/// time, so a row's holder keeps one adoption state whatever its tail (issue #105 unit 2,
/// architect section 14 item 2: rows that race adoption fix their holder's state).
#[cfg(test)]
static REFUSE_ADOPTION: Mutex<Vec<(PathBuf, &'static str)>> = Mutex::new(Vec::new());

/// Test-only: [`Host::adoption`] on the copy at `node_dir` answers `reason`, one of
/// [`ADOPTION_REFUSALS`], from now on.
#[cfg(test)]
pub(crate) fn refuse_adoption(node_dir: &std::path::Path, reason: &'static str) {
    assert!(
        ADOPTION_REFUSALS.contains(&reason),
        "not a refusal: {reason}"
    );
    REFUSE_ADOPTION
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .push((node_dir.to_path_buf(), reason));
}

/// The first re-send of a landing's `CopyCaughtUp` (#59 item 4), and the cap its doubling
/// stops at: a bounded backoff, kept until F1's post-commit sync reaches this copy.
const CAUGHT_UP_RESEND_FIRST_MILLIS: u64 = 1_000;
const CAUGHT_UP_RESEND_MAX_MILLIS: u64 = 8_000;
/// The re-send that logs one warn, `caught_up_resend_unanswered`, and goes on: a count cap
/// would bring back the silent stall after a long link hold (A-R422).
const CAUGHT_UP_RESEND_WARN_AT: u32 = 16;

/// A landing's `CopyCaughtUp`, kept for [`Host::resend_caught_up`] until F1 has it.
#[derive(Debug)]
struct CaughtUpResend {
    event: RecoveryEvent,
    emitter: NodeId,
    correlation: CorrelationId,
    attempt: u32,
    next: Tick,
}

/// Node directories whose host sleeps once, for the time given, before its next barrier sync
/// (a `SyncWalThrough` before the commit), as a slow fsync would (D10). Empty unless
/// [`pause_before_sync`] armed it.
static PAUSE_BEFORE_SYNC: Mutex<Vec<(PathBuf, Duration)>> = Mutex::new(Vec::new());

/// The `--pause-before-sync` hook (ruling A-R198): the host on the copy at `node_dir`, spelled
/// as `DbConfig::dir` joined with `nodes/<n>`, sleeps `pause` before its next barrier sync,
/// once, and logs `test_sync_paused` when it does. A dev and test hook; never call it in an
/// app.
#[doc(hidden)]
pub fn pause_before_sync(node_dir: &std::path::Path, pause: Duration) {
    PAUSE_BEFORE_SYNC
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .push((node_dir.to_path_buf(), pause));
}

/// F4 rows (ruling A-R317): node directories whose WAL syncs sleep first, as a slow disk's
/// fsync would: `(dir, pause, every)`, once unless `every`. The sleep runs where the fsync runs,
/// on the syncer or inline, so a row sees which thread a slow disk holds. Crate tests only.
#[cfg(test)]
static SLOW_SYNC: Mutex<Vec<(PathBuf, Duration, bool)>> = Mutex::new(Vec::new());

/// Arm [`SLOW_SYNC`] for the host on `node_dir`, as `DbConfig::dir` joined with `nodes/<n>`.
#[cfg(test)]
pub(crate) fn slow_sync(node_dir: &std::path::Path, pause: Duration, every: bool) {
    SLOW_SYNC
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .push((node_dir.to_path_buf(), pause, every));
}

/// Disarm every [`SLOW_SYNC`] entry for `node_dir`.
#[cfg(test)]
pub(crate) fn clear_slow_sync(node_dir: &std::path::Path) {
    SLOW_SYNC
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .retain(|(dir, _, _)| dir != node_dir);
}

/// The [`SLOW_SYNC`] sleep armed for the engine at `path`, taken if it was armed once.
#[cfg(test)]
fn slow_sync_pause(path: &std::path::Path) -> Option<Duration> {
    let mut armed = SLOW_SYNC
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let at = armed.iter().position(|(dir, _, _)| path.starts_with(dir))?;
    let (_, pause, every) = armed[at];
    if !every {
        armed.remove(at);
    }
    Some(pause)
}

#[cfg(not(test))]
const fn slow_sync_pause(_path: &std::path::Path) -> Option<Duration> {
    None
}

/// #170 review r5: node directories whose next WAL sync is held at its fsync until the row lets
/// it go: `(dir, entered, release)`. The sync says `entered` once it is held, then waits until
/// `release` hears or its sender drops, so a row that panics never leaves it held. Once.
/// Crate tests only.
#[cfg(test)]
#[allow(clippy::type_complexity)]
static HOLD_SYNC: Mutex<Vec<(PathBuf, Sender<()>, Receiver<()>)>> = Mutex::new(Vec::new());

/// Arm [`HOLD_SYNC`] for the host on `node_dir`: the receiver hears once its next WAL sync is
/// held, and that sync returns once the sender sends or drops.
#[cfg(test)]
pub(crate) fn hold_sync(node_dir: &std::path::Path) -> (Receiver<()>, Sender<()>) {
    let (entered, held) = mpsc::channel();
    let (release, released) = mpsc::channel();
    HOLD_SYNC
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .push((node_dir.to_path_buf(), entered, released));
    (held, release)
}

/// The [`HOLD_SYNC`] hold armed for the engine at `path`, if any: wait there, once.
#[cfg(test)]
fn held_sync(node: NodeId, path: &std::path::Path) {
    let armed = {
        let mut armed = HOLD_SYNC
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        armed
            .iter()
            .position(|(dir, _, _)| path.starts_with(dir))
            .map(|at| armed.remove(at))
    };
    let Some((_, entered, released)) = armed else {
        return;
    };
    tracing::info!(node = node.0, "test_sync_held");
    let _ = entered.send(());
    let _ = released.recv();
    tracing::info!(node = node.0, "test_sync_released");
}

/// The WAL lengths recorded just before each fsync, by watched node directory (row 44 of #80
/// S5d). Each file keeps its last recorded length.
#[cfg(test)]
static WAL_LENGTHS: Mutex<Vec<(PathBuf, BTreeMap<PathBuf, u64>)>> = Mutex::new(Vec::new());

/// Start recording the WAL lengths of the host on `node_dir`. The lengths now are the first
/// record, so a run in which no fsync follows cuts back to this moment, not to nothing.
#[cfg(test)]
pub(crate) fn watch_wal_lengths(node_dir: &std::path::Path) {
    let mut lengths = BTreeMap::new();
    read_wal_lengths(node_dir, &mut lengths);
    WAL_LENGTHS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .push((node_dir.to_path_buf(), lengths));
}

/// Stop recording for `node_dir`, and what was recorded: each WAL file's last pre-fsync length.
#[cfg(test)]
pub(crate) fn watched_wal_lengths(node_dir: &std::path::Path) -> BTreeMap<PathBuf, u64> {
    let mut watched = WAL_LENGTHS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let at = watched
        .iter()
        .position(|(dir, _)| dir == node_dir)
        .expect("this directory was watched");
    watched.remove(at).1
}

/// WAL syncs run per node, for row 42's report.
#[cfg(test)]
static WAL_SYNCS: Mutex<BTreeMap<NodeId, u64>> = Mutex::new(BTreeMap::new());

#[cfg(test)]
fn count_wal_sync(node: NodeId) {
    *WAL_SYNCS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .entry(node)
        .or_default() += 1;
}

/// WAL syncs run on `node` so far, across this process.
#[cfg(test)]
pub(crate) fn wal_sync_count(node: NodeId) -> u64 {
    WAL_SYNCS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .get(&node)
        .copied()
        .unwrap_or(0)
}

#[cfg(test)]
fn record_wal_lengths(path: &std::path::Path) {
    let mut watched = WAL_LENGTHS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if let Some((_, lengths)) = watched.iter_mut().find(|(dir, _)| path.starts_with(dir)) {
        read_wal_lengths(path, lengths);
    }
}

#[cfg(test)]
fn read_wal_lengths(path: &std::path::Path, lengths: &mut BTreeMap<PathBuf, u64>) {
    for entry in std::fs::read_dir(path).expect("the engine directory") {
        let entry = entry.expect("a directory entry");
        if entry.path().extension().is_some_and(|ext| ext == "log") {
            let length = entry.metadata().expect("the WAL's metadata").len();
            lengths.insert(entry.path(), length);
        }
    }
}

/// Run one WAL sync's fsync on this thread, after any [`SLOW_SYNC`] sleep: `(result, millis)`.
fn run_wal_sync(
    node: NodeId,
    path: &std::path::Path,
    sync: &rdb_storage::WalSync,
) -> (Result<(), String>, u64) {
    let started = Instant::now();
    #[cfg(test)]
    held_sync(node, path);
    if let Some(pause) = slow_sync_pause(path) {
        let millis = u64::try_from(pause.as_millis()).unwrap_or(u64::MAX);
        tracing::info!(node = node.0, millis, "test_sync_slowed");
        std::thread::sleep(pause);
    }
    #[cfg(test)]
    record_wal_lengths(path);
    #[cfg(test)]
    count_wal_sync(node);
    let flushed = sync.flush();
    (flushed, millis(started))
}

/// F4 (ruling A-R317): a node's syncer, one thread that runs each WAL sync the node's thread
/// began, one at a time, and posts [`Msg::Synced`] back to the node's mailbox. So the node's
/// thread never waits on an fsync: timers, renewals, reads, L1 and commits go on meanwhile.
#[derive(Debug)]
struct Syncer {
    jobs: Sender<rdb_storage::WalSync>,
    join: Option<JoinHandle<()>>,
}

impl Syncer {
    fn start(node: NodeId, path: PathBuf, mailbox: Sender<Msg>) -> Result<Self, String> {
        let (jobs, rx) = mpsc::channel::<rdb_storage::WalSync>();
        #[cfg(test)]
        let span = tracing::Span::current();
        let join = std::thread::Builder::new()
            .name(format!("rdb-sync-{}", node.0))
            .spawn(move || {
                #[cfg(test)]
                let _span = span.enter();
                for sync in rx {
                    let (flushed, millis) = run_wal_sync(node, &path, &sync);
                    let done = SyncDone {
                        sync,
                        flushed,
                        millis,
                    };
                    if mailbox.send(Msg::Synced(done)).is_err() {
                        break;
                    }
                }
            })
            .map_err(|e| format!("node {}: spawn syncer: {e}", node.0))?;
        Ok(Self {
            jobs,
            join: Some(join),
        })
    }

    /// Close the job queue and wait for the sync in flight, if any, to return. A stuck disk
    /// keeps this waiting, as a stuck inline fsync kept the node's stop waiting before A-R317.
    fn stop(self) {
        let Self { jobs, join } = self;
        drop(jobs);
        if let Some(join) = join {
            if join.join().is_err() {
                tracing::error!("syncer_thread_panicked");
            }
        }
    }
}

/// F4 (A-R317): what a WAL sync is for, done when it returns. Each needs a sync that began
/// after it was asked for, so one asked while a sync is in flight waits for the next.
#[derive(Debug)]
enum AfterSync {
    /// The host flusher's `Flushed` over these prefixes.
    Duty {
        ticket: FlushTicket,
        captured: Vec<CapturedPrefix>,
    },
    /// A module's `StoreEffect::Flush`.
    Flush {
        ticket: FlushTicket,
        captured: Vec<CapturedPrefix>,
        site: Site,
    },
    /// A1's revocation, staged; persisted once a sync that began after the write returns.
    Revocation {
        partition: PartitionId,
        epoch: OwnerEpoch,
        site: Site,
    },
    /// A-R217 and A-R326: a new generation's link, written unsynced. The acquires its landings
    /// schedule wait in [`Host::link_pending`] until this sync returns.
    Link {
        partition: PartitionId,
        generation: Generation,
        started: Instant,
    },
    /// A-R326: a holder's recovery sync (`PeerAsk::Sync`), answered once this sync returns.
    Answer {
        reply: Reply,
        copy: CopyId,
        post_commit: bool,
        captured: [CapturedPrefix; 1],
    },
}

impl AfterSync {
    fn captured(&self) -> &[CapturedPrefix] {
        match self {
            Self::Duty { captured, .. } | Self::Flush { captured, .. } => captured,
            Self::Answer { captured, .. } => captured,
            Self::Revocation { .. } | Self::Link { .. } => &[],
        }
    }
}

/// Where a holder's recovery-sync answer goes.
#[derive(Debug, Clone, Copy)]
enum Reply {
    /// A peer's F1, over the peer link.
    Peer {
        asker: NodeId,
        correlation: CorrelationId,
    },
    /// This node's own F1 (D10's own asks).
    Here(Site),
    /// #90: a barrier's asker, which takes [`Msg::DurableProved`] and not a kernel event.
    Barrier { asker: NodeId, proof: BarrierProof },
}

/// #90: what one copy proves to one barrier.
#[derive(Debug, Clone, Copy)]
struct BarrierProof {
    partition: PartitionId,
    barrier: u64,
    copy: CopyId,
    generation: Generation,
    through: Seq,
}

/// #90: one [`ClientCall::WaitDurable`] in progress, on the primary.
#[derive(Debug)]
struct Barrier {
    partition: PartitionId,
    generation: Generation,
    /// The tracker's lineage when it started: what A1 must still admit for the barrier to
    /// answer `Ok` (PR #104 review).
    lineage: Lineage,
    through: Seq,
    deadline: Tick,
    started: Instant,
    /// How many copies were required when it started, for the log line.
    copies: usize,
    /// The regular copies not yet proved, fixed when the barrier starts. Nothing removes one
    /// but its own proof: not a dead peer, and not a majority.
    owed: BTreeMap<CopyId, NodeId>,
    /// The owed copies already asked. One ask, no retry: a lost one ends in the timeout.
    asked: BTreeSet<CopyId>,
    /// Every copy proved it while A1 did not admit: the `Ok` waits for A1 to admit again, for
    /// a newer generation, or for the timeout. Logged once.
    withheld: bool,
    reply: Sender<Answer>,
}

/// A-R326: one landing's acquire, waiting in [`Host::link_pending`] for its link sync.
type LinkWaiter = (Box<RecoveryResult>, Site);

/// The sync in flight on the syncer.
#[derive(Debug)]
struct InFlight {
    started: Instant,
    after: Vec<AfterSync>,
    /// Issue #109: `wal_sync_slow_in_flight` is logged for this sync, once.
    warned: bool,
}

/// D18's stall (ruling A-R206): node directories whose host's run loop sleeps once, at the top of
/// an iteration, when its own copy of partition 1 is durable further than the primary's floor,
/// at least through the `Seq` given, and through everything it has applied (A-R389), while L1
/// admits (A-R392). So the peers' answers that would raise the floor land in its mailbox while
/// it sleeps, and nothing but those answers is needed to make every record safe. Crate tests
/// only.
#[cfg(test)]
static STALL_LOOP: Mutex<Vec<(PathBuf, Seq, Duration)>> = Mutex::new(Vec::new());

/// Arm [`STALL_LOOP`] for the host on `node_dir`, as `DbConfig::dir` joined with `nodes/<n>`.
#[cfg(test)]
pub(crate) fn stall_loop_once(node_dir: &std::path::Path, through: Seq, pause: Duration) {
    STALL_LOOP
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .push((node_dir.to_path_buf(), through, pause));
}

/// Whether the stall armed for `node_dir` has yet to fire.
#[cfg(test)]
pub(crate) fn stall_loop_armed(node_dir: &std::path::Path) -> bool {
    STALL_LOOP
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .iter()
        .any(|(dir, _, _)| dir == node_dir)
}

/// Test-only: node directories whose running host faults at its next commit report, once, as
/// [`AfterCommit::Fault`] does for a host started after [`set_after_commit`]. Read at the report,
/// so a row can arm a host that is already running (issue #105 unit 2, crash "between the CAS and
/// `Recovered`").
#[cfg(test)]
static FAULT_NEXT_COMMIT: Mutex<Vec<PathBuf>> = Mutex::new(Vec::new());

/// Arm [`FAULT_NEXT_COMMIT`] for the host on `node_dir`, as `DbConfig::dir` joined with
/// `nodes/<n>`.
#[cfg(test)]
pub(crate) fn fault_next_commit(node_dir: &std::path::Path) {
    FAULT_NEXT_COMMIT
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .push(node_dir.to_path_buf());
}

/// Test-only: node directories whose running host sends no recovery catch-up record past the
/// `Seq` given, until [`clear_recovery_send_cap`], as a holder whose link is cut part-way through
/// would. Every send is capped, not only the first: a catch-up opens with a send of the head
/// record alone and then re-sends record by record (observed, 2026-11-10). The head record itself
/// still goes: it is the probe whose gap the receiver asks to have filled, and capping it too
/// stalled the catch-up at its start (observed 2026-11-11, every send `from=42 through=7`). It
/// stays unapplied above the gap. So a row can stop a catch-up strictly inside a tail without
/// racing it (issue #105 unit 2, critic-s15 M2 (2)).
#[cfg(test)]
static CAP_RECOVERY_SEND: Mutex<Vec<(PathBuf, Seq)>> = Mutex::new(Vec::new());

/// Arm [`CAP_RECOVERY_SEND`] for the host on `node_dir`, as `DbConfig::dir` joined with
/// `nodes/<n>`.
#[cfg(test)]
pub(crate) fn cap_recovery_send(node_dir: &std::path::Path, through: Seq) {
    CAP_RECOVERY_SEND
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .push((node_dir.to_path_buf(), through));
}

/// Disarm [`CAP_RECOVERY_SEND`] for `node_dir`.
#[cfg(test)]
pub(crate) fn clear_recovery_send_cap(node_dir: &std::path::Path) {
    CAP_RECOVERY_SEND
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .retain(|(dir, _)| dir != node_dir);
}

/// The target of the events a host logs once or more per write (#158): `reply`, `client_call`,
/// `client_compile`, `txn_dispatch`, `step_view`, `authority_view` and `publication_fact`. In
/// production they are debug (the change of state among them info), so `info` keeps them out;
/// a target of their own lets a filter turn them on, in a test or a diagnosis, without every
/// other debug line of `rdb_api`.
pub const WRITE_LOG_TARGET: &str = "rdb_api::host::write";

/// Test-only: node directories whose host, started afterwards, summarises refusals over the
/// window given instead of [`refusals::WINDOW_MS`], so a row sees several windows close in
/// well under a second (#158).
#[cfg(test)]
static REFUSAL_WINDOW: Mutex<Vec<(PathBuf, u64)>> = Mutex::new(Vec::new());

/// Arm [`REFUSAL_WINDOW`] for hosts under `dir`, as `DbConfig::dir` is spelled.
#[cfg(test)]
pub(crate) fn set_refusal_window(dir: &std::path::Path, window_ms: u64) {
    REFUSAL_WINDOW
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .push((dir.to_path_buf(), window_ms));
}

/// The refusal summary window for the host whose store is at `path`.
#[cfg(test)]
fn refusal_window_for(path: &std::path::Path) -> u64 {
    REFUSAL_WINDOW
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .iter()
        .find(|(dir, _)| path.starts_with(dir))
        .map_or(refusals::WINDOW_MS, |(_, window)| *window)
}

/// The refusal summary window: always [`refusals::WINDOW_MS`] outside crate tests.
#[cfg(not(test))]
const fn refusal_window_for(_path: &std::path::Path) -> u64 {
    refusals::WINDOW_MS
}

fn after_commit_for(path: &std::path::Path) -> Option<AfterCommit> {
    AFTER_COMMIT
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .iter()
        .find(|(dir, _)| path.starts_with(dir))
        .map(|(_, what)| *what)
}

/// The triple the next step for a partition carries.
#[derive(Debug, Default, Clone, Copy)]
struct Adopted {
    generation: Generation,
    owner_epoch: OwnerEpoch,
    config_version: ConfigVersion,
}

/// #87 (R2): what one read of `partitions/{p}` said, for the change feed
/// ([`Msg::FeedRead`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FeedControlRead {
    /// The generation the record names.
    pub generation: Generation,
    /// The owner it names.
    pub owner: NodeId,
    /// The members it pins, `None` for a layout that pins none.
    pub members: Option<Vec<RecordMember>>,
}

/// #87 (R2): what a secondary knows of `partitions/{p}` for the change feed.
#[derive(Debug, Default)]
struct FeedFreshness {
    /// The last read that answered, and when it began.
    read: Option<(Tick, FeedControlRead)>,
    /// A read is in flight.
    in_flight: bool,
    /// Why the last read failed, until a read answers again: the refusal "call again" names it
    /// (review r4, thread 4654680320). Its first [`FEED_READ_FAILURE_CHARS`] characters, then
    /// "..." when more were left out, so at most 203 characters.
    failed: Option<String>,
    /// Feed calls waiting for that read: answered when it lands, or at their `until`
    /// ([`FEED_READ_WAIT_MILLIS`]), whichever is first. A call is never refused only because
    /// it started the read: a consumer that calls less often than once a grant was refused at
    /// every call (#87 lr walk).
    waiting: Vec<FeedWaiter>,
}

/// How many characters of a failed control read's error a feed refusal repeats
/// ([`FeedFreshness::failed`]): enough to name the cause, never a whole store error. A longer
/// error is cut there and gains "...", so the excerpt is at most 203 characters.
const FEED_READ_FAILURE_CHARS: usize = 200;

/// A feed call parked on its partition's control read ([`FeedFreshness::waiting`]).
#[derive(Debug)]
struct FeedWaiter {
    identity: RequestIdentity,
    from: FeedCursor,
    max: u32,
    reply: Sender<Answer>,
    until: Tick,
}

/// What [`Host::feed_fresh`] found.
#[derive(Debug)]
enum Freshness {
    /// This secondary may serve.
    Fresh,
    /// No read answered within the grant and one is in flight: the call may wait for it.
    Reading,
    /// Refused, with the caller's error.
    Refused(ApiError),
}

/// What [`Host::changes`] answers: a page or a refusal, or wait for the control read.
#[derive(Debug)]
enum FeedCall {
    Answer(Result<FeedPage, ApiError>),
    WaitForRead,
}

/// Where a completion goes: the partition and correlation of the effect that asked.
#[derive(Debug, Clone, Copy)]
struct Site {
    partition: PartitionId,
    correlation: CorrelationId,
}

/// One event waiting to be offered.
#[derive(Debug)]
struct Queued {
    fence: Option<OwnerToken>,
    event: Event,
    /// Scheduled from a kernel effect: a named consumer's decline is a fault.
    routed: bool,
    /// Offered to this module alone.
    addressed: Option<ModuleName>,
}

/// Something due later than now.
#[derive(Debug)]
enum Delayed {
    Event(Queued),
    Landing {
        result: Box<RecoveryResult>,
        site: Site,
        emitter: NodeId,
        owner_live_readd: bool,
    },
    RebuildCheck {
        partition: PartitionId,
        generation: Generation,
    },
    /// A put's waiter reaches its deadline plus [`TXN_WAITER_MARGIN_MILLIS`]: it expires if
    /// it is still the one sent as `event`.
    TxnExpiry {
        identity: RequestIdentity,
        event: EventId,
    },
}

impl Delayed {
    /// The kind, for `host_slow_step` (A-R192a).
    const fn name(&self) -> &'static str {
        match self {
            Self::Event(_) => "event",
            Self::Landing { .. } => "landing",
            Self::RebuildCheck { .. } => "rebuild_check",
            Self::TxnExpiry { .. } => "txn_expiry",
        }
    }
}

/// A recovery this node's F1 committed below `Active`, watched until it activates (D2).
#[derive(Debug)]
struct RebuildWatch {
    generation: Generation,
    mode: PartitionMode,
    cutoff: Seq,
    required: Vec<CopyId>,
    since: Tick,
    /// F1 asked for a post-commit sync: the rebuild point is pinned, and F1's own deadline
    /// (`RebuildStalled`) bounds the rest.
    pinned: bool,
    /// The copies F1 has named in `RebuildStalled`: each is reported once, though F1 names it
    /// again at every deadline.
    unproven: BTreeSet<CopyId>,
    /// F1 named a copy the stall line does not carry yet (PC15: reported once per step).
    unreported: bool,
}

/// What a repair saw of one member it re-planned for (A-R346 M1): the boot its link reports
/// and the durable sequence this primary's tracker holds for it. A new boot, a higher durable
/// sequence, or the link going down and up again lets the next repair run at once
/// ([`RepairHeld::moved`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct RepairMark {
    node: NodeId,
    boot: Option<BootId>,
    durable: DurableSeq,
}

/// One copy a held repair names (#79 S4d): the member and the refusal it answered with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct TailHold {
    node: NodeId,
    copy: CopyId,
    refused: TailRefused,
}

/// One `Inspect` a repair check sent (A-R350): the node, and where its answer arrives.
type RepairProbe = (NodeId, Receiver<NodeStatus>);

/// The answer to an `Inspect` sent at `sent` over `(to, from)`'s link, when it came back in
/// time: within two drop checks of `now`, with the direction `to` -> `from` not `dropped`. In
/// this process the answer comes back over its own channel, not over `Links`, so a copy whose
/// direction back is dropped counts as not answering (A-R353). [`Host::repair_duty`] and
/// [`Host::live_readd_duty`] both read their probes through it.
fn inspect_answer(
    sent: Tick,
    now: Tick,
    back: (NodeId, NodeId),
    dropped: &[(NodeId, NodeId)],
    answer: &Receiver<NodeStatus>,
) -> Option<NodeStatus> {
    (HostClock::millis_until(sent, now) <= 2 * DROP_CHECK_EVERY_MILLIS && !dropped.contains(&back))
        .then(|| answer.try_recv().ok())
        .flatten()
}

/// The last repair of one partition (A-R346 M1, A-R353): what it saw of its members, when it
/// ran, how long the next one waits with nothing moved, and whether that wait was logged.
#[derive(Debug, Clone, PartialEq, Eq)]
struct RepairHeld {
    marks: Vec<RepairMark>,
    at: Tick,
    wait_millis: u64,
    logged: bool,
}

impl RepairHeld {
    /// Whether a member moved since this repair: another member set, a new boot, or a higher
    /// durable sequence. Durable sequences number one partition's records across generations,
    /// so they compare across the trackers each generation's primary builds; only a rise
    /// counts, because a new tracker that has not heard a member yet reads it as 0.
    fn moved(&self, now: &[RepairMark]) -> bool {
        self.marks.len() != now.len()
            || self.marks.iter().zip(now).any(|(last, now)| {
                last.node != now.node || last.boot != now.boot || now.durable > last.durable
            })
    }

    /// The wait after a retry of this repair with nothing moved: double this one, never past
    /// [`REPAIR_RETRY_CAP_MILLIS`] (A-R353).
    fn next_wait(&self) -> u64 {
        self.wait_millis
            .saturating_mul(2)
            .min(REPAIR_RETRY_CAP_MILLIS)
    }
}

/// One copy's sends of one record, for the stuck-cursor warning.
#[derive(Debug)]
struct Resends {
    generation: Generation,
    through: Seq,
    acked: ReplicaProgress,
    /// Sends that repeat the previous one (`generation`, `through` and `acked` unchanged) and
    /// find the copy below the head. Set back to 0 by a send that changes any of the three or
    /// finds the copy level.
    resends: u32,
    /// This episode's warning was written; a change to any of the three, or the copy reaching
    /// the head, starts a new one.
    reported: bool,
}

impl Resends {
    /// What must stay unchanged for a send to continue the episode.
    const fn episode(&self) -> (Generation, Seq, ReplicaProgress) {
        (self.generation, self.through, self.acked)
    }
}

/// L1 for one partition, with the next evaluation H1 owes it.
#[derive(Debug, Default)]
struct HostedL1 {
    protection: Protection,
    next_eval: Option<Tick>,
}

/// A pending client call.
#[derive(Debug)]
struct Pending {
    reply: Sender<Answer>,
    kind: PendingKind,
    /// The event that sent it, so a [`Delayed::TxnExpiry`] meets only its own waiter.
    event: EventId,
    since: Tick,
}

#[derive(Debug)]
enum PendingKind {
    Txn(TxnRequest),
    Read(RootKey, Look),
    Previous(RootKey),
}

/// Why a node faulted, typed (A-R178): every waiter is refused with [`Fault::error`], and every
/// call after with [`Fault::refusal`], except a status query, which gets [`Fault::error`] (#136).
/// A view that read stored damage refuses as
/// `CORRUPT_HISTORY` (retry `Quarantine`), as a compile that decodes damage does; any other
/// fault is [`ApiError::owner_fault`].
#[derive(Debug, Clone, PartialEq, Eq)]
struct Fault {
    /// The kind of stored damage the node read, when that is why it faulted.
    damage: Option<ErrorKind>,
    detail: String,
}

impl Fault {
    fn error(&self) -> ApiError {
        match self.damage {
            Some(kind) => ApiError::new(kind, format!("host fault: {}", self.detail)),
            None => ApiError::owner_fault(&self.detail),
        }
    }

    /// [`Self::error`] for a call that reached the node after it faulted: refused before
    /// admission, so it mutated nothing (#124, ruling Q15 (b)). Its retry rule is unchanged.
    /// A call admitted before the fault keeps [`Self::error`], and so does a status query after
    /// it: it is about an earlier write that may have applied (#136). A resend takes this
    /// refusal, as `Db::put`'s first send; `Db::resend` clears `no_mutation` itself.
    fn refusal(&self) -> ApiError {
        let mut error = self.error();
        error.no_mutation = true;
        error
    }

    /// [`Self::error`] for a feed call (#87), which writes nothing, so it claims no mutation.
    /// Stored history damage carries the feed's step, read another copy or rebuild from your
    /// own source, which suits a cursor and not a put or a get (review r2). A fault that names
    /// no damage carries the other-copy step (review r4): a feed reads, so another member can
    /// serve it while this node is faulted. Other damage keeps the owner-fault step.
    fn feed_error(&self) -> ApiError {
        let mut error = self.error();
        error.no_mutation = true;
        let step = match self.damage {
            Some(ErrorKind::CorruptHistory) => Some(FEED_HISTORY_STEP),
            None => Some(FEED_OTHER_COPY_STEP),
            Some(_) => None,
        };
        if let Some(step) = step.filter(|step| !error.detail.ends_with(step)) {
            error.detail = format!("{}; next: {step}", error.detail);
        }
        error
    }
}

/// A fault that names no stored damage: [`ApiError::owner_fault`] (#134; `ApiError::host`
/// before it, as before A-R178).
impl From<String> for Fault {
    fn from(detail: String) -> Self {
        Self {
            damage: None,
            detail,
        }
    }
}

/// Why a step produced no effects.
enum StepError {
    Module(RdbError),
    Host(Fault),
}

/// An empty view, for the four modules that do not read storage.
struct EmptyView;

impl SnapshotRead for EmptyView {
    fn handle(&self) -> SnapshotHandle {
        SnapshotHandle(0)
    }
    fn at(&self) -> Seq {
        Seq::ZERO
    }
    fn generation(&self) -> Generation {
        Generation(0)
    }
    fn get(&self, _ns: Namespace, _key: &[u8]) -> Option<Bytes> {
        None
    }
    fn version(&self, _ns: Namespace, _key: &[u8]) -> Option<u64> {
        None
    }
    fn scan(&self, _ns: Namespace, _from: &[u8], _limit: usize) -> Vec<(Bytes, Bytes)> {
        Vec::new()
    }
}

/// The node: everything its thread owns.
struct Host {
    node: NodeId,
    /// This process's boot: [`BOOT`], or higher after `Db::restart_node`. Every event and step
    /// carries it, so does every frame this node sends, and a control completion asked for
    /// under another boot is dropped (M9 S2b).
    boot: BootId,
    engine: RocksEngine,
    links: Arc<Links>,
    control: Arc<ControlAdapter>,
    clock: HostClock,
    budgets: Budgets,
    /// How many partitions the database has (#79). Above 1, this node refuses a client call
    /// addressed to a partition its group does not map to.
    partition_count: u32,
    /// The nodes partitions were first placed over (#80 S1b): the formation record's, or nodes
    /// 1 to 3. [`Self::restore_left_out`] re-seats a partition's copies from them.
    nodes: Arc<[NodeId]>,

    authority: Authority,
    transaction: Transaction,
    replication: Replication,
    publication: Publication,
    l1: BTreeMap<PartitionId, HostedL1>,
    recoveries: BTreeMap<PartitionId, Recovery>,

    adopted: BTreeMap<PartitionId, Adopted>,
    /// #80 S5n: per partition, the note this node's F1 last committed, with its generation and
    /// instance, set on every commit (an empty note included, R8-1). `Self::land` does not set
    /// it, and a restart starts empty: status then says `Unknown`, never "no note".
    without: BTreeMap<PartitionId, (Generation, [u8; 16], CommittedWithout)>,
    /// `(id) -> (version, due, site)`, sim `Clock` semantics.
    timers: BTreeMap<TimerId, (TimerVersion, Tick, Site)>,
    queue: VecDeque<Queued>,
    delayed: BTreeMap<(Tick, u64), Delayed>,
    next_delayed: u64,
    next_event: u64,
    next_frame: u32,
    next_flush: Tick,
    next_ticket: u64,
    next_trim: Tick,
    /// Per partition, the newest published `(generation, seq)` of each (generation, bucket) and
    /// when it was published, oldest first, until the trim duty ages it out ([`record_published`]).
    /// Only the owner's P1 publishes, so only the owner fills it.
    published_at: BTreeMap<PartitionId, VecDeque<(Generation, Seq, Tick)>>,
    /// [`PUBLISH_BUCKET_MILLIS`]; crate tests lower it.
    publish_bucket_millis: u64,
    /// [`HOST_TRIM_EVERY_MILLIS`]; crate tests lower it.
    trim_every_millis: u64,
    /// D6 (A-R170 D, A-R172): per partition and generation, the newest trim floor `below` not yet
    /// deleted on disk (critic-d6b C6: a restored older floor must not overwrite the newer
    /// generation's), and per partition when the last durable delete ran. One delete per
    /// [`trim_delete_period`] at most, with the latest floor. Each floor keeps the publish tick
    /// of its last seq, so [`Host::mark_duty`] marks the rows it covers until they are deleted.
    trim_floors: BTreeMap<(PartitionId, Generation), (Seq, Tick)>,
    trim_deleted_at: BTreeMap<PartitionId, Tick>,
    /// How many trims the duty sent and how many durable deletes ran, for the rows.
    trims_sent: u64,
    trim_deletes: u64,
    /// Issue #98: per partition, which of `dedup_cap_high` and `dedup_cap_full` were logged and
    /// not yet re-armed ([`Host::watch_dedup_fill`]).
    dedup_fill: BTreeMap<PartitionId, Fill>,
    /// D6 (A-R170 A, critic-d6 C1): per committed generation this node landed, when the Dedup
    /// rows of every older generation it holds retire: one retention after the landing.
    retire_due: BTreeMap<(PartitionId, Generation), Tick>,
    /// A-R183 (S1-6, critic-d6b): the partitions whose durable publish marks this process has
    /// restored, at its first landing. Marks are written only for these, so a process never
    /// overwrites the marks an earlier one left before it has read them.
    marks_restored: BTreeSet<PartitionId>,
    /// A-R183 C2: per partition, the publish marks last written (or read, at the restore) and
    /// when.
    marks_written: BTreeMap<PartitionId, (Tick, Vec<Mark>)>,
    flushed_once: bool,
    /// Per partition, the step view and the `(generation, applied)` it was built at. Per
    /// partition, because the flusher's completions arrive on partition 0 and would otherwise
    /// evict partition 1's view every 100 ms.
    views: BTreeMap<PartitionId, ((Generation, AppliedSeq), RocksSnapshot)>,
    /// Cloned into each [`LentView`]: the node's thread ends when all are gone.
    lent: Sender<()>,
    bound: BTreeMap<SnapshotHandle, RocksSnapshot>,
    pending: BTreeMap<RequestIdentity, Pending>,
    /// Calls under an identity that already has a waiter in `pending`, in arrival order: each
    /// is sent once the one before it is answered (F-002). At most
    /// [`MAX_QUEUED_PER_IDENTITY`] per identity.
    queued: BTreeMap<RequestIdentity, VecDeque<(Client, Option<OwnerToken>)>>,
    /// Status queries sent and not yet stepped, by their event. Never in `pending`, so never
    /// behind a write (F-014): P1 answers one in the step that takes it.
    statuses: BTreeMap<EventId, (RequestIdentity, Sender<Answer>)>,
    /// The anchor each queued inventory answer was asked about, by its event (D8, A-R337).
    answer_stamps: BTreeMap<EventId, LineageAnchor>,
    /// The status query whose event is being stepped, until P1's answer takes it.
    answering: Option<(RequestIdentity, Sender<Answer>)>,
    plans: BTreeMap<PartitionId, RecoveryPlan>,
    /// Revobot #73 finding 1: per partition, the last fence F1 was offered, the one its newest run
    /// started on. An `admin rebuild` out of a quarantine with no commit here plans from it.
    fences: BTreeMap<PartitionId, FencingProof>,
    committed: BTreeMap<PartitionId, Box<RecoveryResult>>,
    /// When this single-partition host last committed or landed a placement. An Inspect
    /// retained before it may answer status but cannot record a left-out boot for it.
    startup_placement_at: Option<Instant>,
    landed: BTreeSet<(PartitionId, Generation)>,
    /// D7: per lineage, the one post-commit sync a peer asked of a generation this node has
    /// not landed. Answered right after the landing's inherit, so the proof is of a generation
    /// this copy holds; the latest ask wins.
    deferred_syncs: BTreeMap<(PartitionId, Generation), (NodeId, CorrelationId, PeerAsk)>,
    /// #90: the barriers this node's primaries are waiting on, by id.
    barriers: BTreeMap<u64, Barrier>,
    /// #90: the id of the next barrier.
    next_barrier: u64,
    /// #90: when [`Self::barrier_duty`] next runs. Only matters while `barriers` holds any.
    next_barrier_duty: Tick,
    /// D7: each recovery catch-up this node sources, by `(partition, target copy)`: the node
    /// and correlation of the F1 that asked, where R1's `CopyCaughtUp` for that copy goes (the
    /// sim's `catch_ups`, B-R59). A newer ask for the same copy replaces it, as R1's cursor does.
    catch_ups: BTreeMap<(PartitionId, CopyId), (NodeId, CorrelationId)>,
    /// Partitions whose dormant receiver holds its full ladder (A-R173, critic-d7 F2): built
    /// once, by the first catch-up this node sources; a new dormant receiver forgets it.
    ladders: BTreeSet<PartitionId>,
    /// A-R458: each partition's last dormant ladder, extended on the next source restore.
    dormant_ladders: BTreeMap<PartitionId, KeptLadder>,
    /// A-R461: each partition's survivor-inventory ladder, warmed by [`Self::ladder_duty`] and
    /// extended by [`Self::survivor`], so a join's inventory reads only what arrived since.
    inventory_ladders: BTreeMap<PartitionId, KeptLadder>,
    /// Critic-s1b A2: how many passes [`Self::ladder_duty`] has made. Each starts one partition
    /// further on, so a write rate above its budget cannot starve the partitions at the end.
    ladder_passes: usize,
    /// H2 (A-R254): each `(partition, copy)`'s last barrier served, so a repeat is dropped
    /// (B-R48: R1 keeps no memory of its asks; the consumer dedups). Issue #61: one per copy,
    /// so a new barrier replaces it; a transfer that ends other than by refusal forgets it. With
    /// the generation it was served under (lead ruling R18), so a new commit serves it again.
    snapshots_served: BTreeMap<(PartitionId, CopyId), (Generation, Seq)>,
    /// Issue #61: per `(partition, copy)`, the `install_retryable` refusals heard
    /// at one `(generation, barrier)` of [`Self::snapshots_served`]. The first
    /// [`snapshot::SNAPSHOT_RETRY_LIMIT`] (3) such refusals each forget the barrier, so R1's next
    /// ask re-offers it. The 4th keeps the barrier and records the tick it ran out, until
    /// `Host::retry_duty` re-opens it. Cleared on the copy's caught-up release.
    snapshot_retries: BTreeMap<(PartitionId, CopyId), snapshot::RetryCount>,
    /// How long an exhausted barrier stays kept before the retry duty re-opens
    /// it and probes the copy. [`snapshot::SNAPSHOT_RETRY_BACKOFF_MILLIS`]; rows set it lower.
    snapshot_retry_backoff_millis: u64,
    /// Issue #61 S2: the snapshot transfers this primary serves, by `(partition, copy)`.
    transfers: BTreeMap<(PartitionId, CopyId), snapshot::Transfer>,
    /// The next [`snapshot::Transfer`]'s instance.
    next_transfer_id: u64,
    /// Issue #61 S2: the install this target runs, per partition.
    installs: BTreeMap<PartitionId, snapshot::Install>,
    /// Issue #61 S2: the most entries one snapshot page carries. [`COPY_BATCH_KEYS`]; rows set
    /// it lower to reach a later page with few keys.
    ///
    /// [`COPY_BATCH_KEYS`]: rdb_storage::COPY_BATCH_KEYS
    snapshot_page_keys: usize,
    /// The most bytes one snapshot page carries, in
    /// [`rdb_storage::snapshot_entry_bytes`]: [`SNAPSHOT_PAGE_BYTES`]. Rows set it lower to
    /// reach a page cut by size with few keys.
    ///
    /// [`SNAPSHOT_PAGE_BYTES`]: snapshot::SNAPSHOT_PAGE_BYTES
    snapshot_page_bytes: usize,
    /// Issue #61 S2-R3: flip one byte of the page with this index (0 is the first) this source
    /// sends, after its chain is computed. Rows only.
    #[cfg(debug_assertions)]
    snapshot_chunk_fault: Option<u64>,
    /// Issue #61 S2-R1b: while set, this source opens transfers but sends no offer, so a row
    /// can land writes past `S` first. Rows only.
    #[cfg(debug_assertions)]
    snapshot_offer_held: bool,
    /// Issue #61: while set, this source's next export fails once at its view
    /// read (`snapshot_catchup_unserved{reason = view_failed}`), as a storage fault there would.
    /// Rows only.
    #[cfg(debug_assertions)]
    snapshot_export_fault: bool,
    /// Issue #61 S2-R2b: while set, this source answers no pull for a page at or past this
    /// index (0 is the first), so a row can stop a target mid-install. Rows only.
    #[cfg(debug_assertions)]
    snapshot_pages_held_from: Option<u64>,
    /// Issue #61: while above 0, this target's next page write fails as a storage
    /// fault would (`InstallError::Storage`), once per page, counting down. Rows only.
    #[cfg(debug_assertions)]
    snapshot_install_faults: u32,
    /// [`snapshot::SNAPSHOT_PULL_RETRY_MILLIS`]; crate tests set it directly.
    snapshot_pull_retry_millis: u64,
    /// H3 (A-R254): the correlation `committed` was heard under, for a re-post of that root,
    /// with the committing owner's `live_readd` it came with, which the re-post relays (#107
    /// slice 2b). Inserted with `committed`, always.
    committed_correlation: BTreeMap<PartitionId, (CorrelationId, bool)>,
    /// (partition, generation) this copy linked at its landing, outside the barrier (A-R185).
    land_linked: BTreeSet<(PartitionId, Generation)>,
    /// #59 item 4: the `CopyCaughtUp` each such link answered, re-sent until F1 has it.
    caught_up_resends: BTreeMap<(PartitionId, Generation), CaughtUpResend>,
    acquire_scheduled: BTreeSet<PartitionId>,
    /// Per partition, the restart re-plan this owner is running (#42, A-R249).
    rejoins: BTreeMap<PartitionId, Rejoin>,
    /// Per partition, each member a drop plan left out, at the boot it was pinned at (A-R329).
    /// When its link reports a newer boot while the commit pins fewer than rf3's copies, the
    /// owner re-plans with it as the rejoiner, as for a restart; its entry goes once it is
    /// pinned again.
    left_out: BTreeMap<PartitionId, Vec<Member>>,
    /// S4a: each left-out copy `copy_left_out_until_restart` has been logged for, so the line
    /// comes once per partition, node and boot.
    left_out_warned: BTreeSet<(PartitionId, NodeId, BootId)>,
    /// #107: the live re-add's setting and state ([`Self::live_readd_duty`]).
    live_readd: LiveReadd,
    /// Per partition, the spares `admin rebuild` noted in `left_out` for a free slot (M11
    /// A-R456, critic A5). A slot takes one note; a note is pending while its node is still left
    /// out. Memory only: a new owner starts with none, so the operator re-runs the rebuild.
    spare_notes: BTreeMap<PartitionId, BTreeSet<NodeId>>,
    /// M11: per partition, the copy move this owner was asked for and has not yet answered
    /// done ([`Host::move_step`]). Only the ask: where the move stands is read from the
    /// commit's pinned members each time (D2, A-R452).
    moves: BTreeMap<PartitionId, CopyMove>,
    /// #80 S4: per partition, the refill this owner was asked for and has not yet answered done
    /// ([`Host::refill_step`]). Only the ask, as for [`Self::moves`].
    refills: BTreeMap<PartitionId, Refill>,
    /// M11 (A-R452 amendment): per partition, the last move that committed here, `(from, to)`.
    /// While the commit still shows it done it is answered `moved` on every ask, so a replayed
    /// plan passes. In memory only: a restarted owner, or a new one, refuses the replay (T1).
    moved: BTreeMap<PartitionId, (NodeId, NodeId)>,
    /// #65: per partition, the divergence evidence F1's last `Quarantine` reported, for
    /// `admin rebuild`'s G6. Kept until a rebuild replaces the quarantined F1.
    quarantines: BTreeMap<PartitionId, rdb_core::contracts::recovery::DivergenceEvidence>,
    /// #65: per partition, the `admin rebuild` waiting for the commit that leaves its node out
    /// ([`Host::rebuild_duty`]).
    rebuild_asks: BTreeMap<PartitionId, RebuildAsk>,
    /// The epoch of the `EpochRevocationPersisted` being offered, when that is the event in
    /// hand. A1 emits `DrainProof` only for that event, and the proof is for that epoch alone:
    /// a re-asked revocation persists twice, and a late second proof must not plan from a later
    /// epoch (critic-degraded A-4, ruling A-R321).
    revocation_persisted: Option<OwnerEpoch>,
    /// A-R399 (tester-final D3): per partition, the owner `partitions/{p}` named when this node
    /// read it after its last node fence; absent until that read answers. Read only while A1 is
    /// fenced, to refuse a client `NOT_PRIMARY` naming that owner instead of `LEASE_EXPIRED`.
    owner_after_fence: BTreeMap<PartitionId, Option<NodeId>>,
    /// How many node fences this node has had: each one's owner reads carry it, so a read
    /// begun under an earlier fence, answering late, is dropped (critic-d3 A3).
    owner_fence: u64,
    /// #87 (R2): per partition a change-feed call asked about, this node's last good read of
    /// `partitions/{p}` and whether another is in flight.
    feed_reads: BTreeMap<PartitionId, FeedFreshness>,
    /// Per partition, the copy this owner holds responsible for L1 refusing writes (M10 S2 (b)).
    blamed: BTreeMap<PartitionId, Blame>,
    /// How many of A1's next `DrainProof`s this host loses, as if A1 never answered. Crate
    /// tests only (A-R316).
    #[cfg(test)]
    drain_proofs_to_lose: u32,
    /// Whether this host refuses every inventory F1 asks of it for a generation past the
    /// first, as a copy it cannot take in does (`missed_generation_held_below_base`, #59).
    /// Crate tests only (A-R346 M1).
    #[cfg(test)]
    refuse_inventories: bool,
    /// Whether [`Self::repair_duty`] does nothing, so a row can wait for this host to adopt a
    /// `ReadOnly` commit before a repair re-plans past it (issue #112). Crate tests only.
    #[cfg(test)]
    hold_repairs: bool,
    /// Per partition, since when a member its `ReadOnly` commit left outside the barrier has
    /// been linked again (critic-degraded M3).
    repair_since: BTreeMap<PartitionId, Tick>,
    /// Issue #61 R26 (b): per partition, the copy a `ReadOnly` commit left outside that R1 has
    /// since caught up, with its node and the commit's generation. The repair re-plans with it
    /// at the next check, and until then a refused write names it
    /// ([`Self::rebuilding_read_only`]). Read only while the commit's generation is current.
    caught_up_outside: BTreeMap<PartitionId, (Generation, CopyId, NodeId)>,
    /// Per partition, the last repair ([`RepairHeld`], A-R346 M1, A-R353). Kept across the
    /// generations it makes, until the commit is not `ReadOnly` or such a member's link goes
    /// down, so a repair that ends `ReadOnly` again runs again only once a member moved or its
    /// wait has passed.
    repaired: BTreeMap<PartitionId, RepairHeld>,
    /// [`REPAIR_RETRY_FIRST_MILLIS`]; crate tests set it directly.
    repair_retry_first_millis: u64,
    /// Per partition, the `Inspect` probes the last repair check sent to the members it would
    /// repair for, and when (A-R350): a repair runs only for a member that answered one.
    repair_probes: BTreeMap<PartitionId, (Tick, Vec<RepairProbe>)>,
    /// Per partition, the refusal recorded when this copy's own landing or inventory could not
    /// join a generation because of a tail past its base (#79 S4d). In memory only: a restart
    /// loses it, and the next landing or inventory records it again. Cleared by a successful land.
    tail_refused: BTreeMap<PartitionId, TailRefused>,
    /// #177: per partition, the generation a bound promote fence leads to and the possible-loss
    /// reason its stored plan carries, until that generation lands here ([`Self::recovered`]).
    possible_loss_planned: BTreeMap<PartitionId, (Generation, PossibleLossReason)>,
    /// Per partition, the refusals a repair is held on, as last logged (#79 S4d). Read back to
    /// log once per change and to name the copy in the `RECOVERY_READ_ONLY` text.
    tail_holds: BTreeMap<PartitionId, Vec<TailHold>>,
    /// Issue #61 (design rev 5b): per partition and copy, a `tail_held` refusal of this
    /// primary's offer, with the tail's head. In memory: an owner restart loses it, and the
    /// next refused offer records it again. Dropped by an accepted forget-tail whose `--through`
    /// covers it, on that copy's `CopyCaughtUp`, or when a commit pins it as a member again.
    offer_holds: BTreeMap<PartitionId, BTreeMap<CopyId, snapshot::OfferHold>>,
    /// Issue #61 (design rev 5 M1): per partition, the tail this copy refused an offer for,
    /// warned `copy_needs_forget_tail` once. Cleared by an install, or when an inventory ask
    /// gives the tail up (`Host::tail_released`).
    offer_tail_held: BTreeMap<PartitionId, snapshot::OfferTailHeld>,
    /// Per partition, the pinned generation and the answering stalled nodes a repair waits on
    /// (A-R383), as last logged `membership_repair_rebuild_hold_started` (issue #106). Read back
    /// to log once per change and to log the hold's end.
    rebuild_hold: BTreeMap<PartitionId, (Generation, Vec<NodeId>)>,
    /// The copies F1 named in `RebuildStalled` during the step being run, per partition.
    stall_step: BTreeMap<PartitionId, BTreeSet<CopyId>>,
    /// Per partition, the copies F1's latest `RebuildStalled` step named, with the watched
    /// generation they are for: replaced at each step that names any (A-R426 M8). Unlike
    /// [`RebuildWatch::unproven`], a copy that has since proved is no longer in it.
    latest_stall: BTreeMap<PartitionId, (Generation, BTreeSet<CopyId>)>,
    /// #67 (A-R433, A-R434): per partition, a member that restarted while its re-plan was
    /// planned and not yet `Blocked`, keyed on that plan (its generation and `since`). The next
    /// drop check that finds F1 blocked on that same plan re-plans at once
    /// ([`Self::replan_on_boot`]); a mark for any other plan is dropped unused.
    boot_seen_while_planned: BTreeMap<PartitionId, BootMark>,
    /// #202: per partition, the `since` of the re-plan [`Self::replan_for_boot`] started, while
    /// that re-plan is the partition's rejoin (revoking, then planned). Removed as soon as any
    /// other re-plan replaces it ([`Self::start_revoke`]) or the rejoin ends. In memory only: a
    /// restarted node holds none, and an open's wait starts fresh.
    boot_replans: BTreeMap<PartitionId, Tick>,
    /// #67 (A-R435): per (partition, pinned regular secondary), since when this owner has had
    /// no link to it ([`Self::count_unreachable`]).
    unreachable: BTreeMap<(PartitionId, NodeId), Unreachable>,
    /// Issue #79: per (partition, pinned regular secondary), a copy below the durable quorum
    /// floor ([`Self::warn_lagging`]).
    lagging: BTreeMap<(PartitionId, CopyId), Lagging>,
    /// M11 T4: per partition, the shadow a move pinned and since when this owner has had no
    /// link to it ([`Self::shadow_give_up_duty`]).
    shadow_unreachable: BTreeMap<PartitionId, (NodeId, Tick)>,
    /// A-R459, A-R463: per partition, the shadow a move this owner holds pinned while it is
    /// further than [`PROMOTE_LAG_RECORDS`] behind the head, and its progress clock
    /// ([`Self::move_lag_duty`]).
    move_catching_up: BTreeMap<PartitionId, CatchUp>,
    /// M11 T10: per partition, the promote re-plan (its generation and `since`) whose move
    /// target this owner told F1 was lost ([`Self::move_target_lost_duty`]); told once a plan.
    target_lost_told: BTreeMap<PartitionId, (Generation, Tick)>,
    /// M11 T7: partitions whose revocation was asked while A1 held no grant. A1 records such a
    /// revocation but answers no `DrainProof` (it has no view to supersede), so
    /// [`Self::retry_blocked_rejoin`] asks it again as soon as A1 holds one, instead of after
    /// `peer_drop_after_millis`.
    revoke_unheld: BTreeSet<PartitionId>,
    /// Per partition, the planned re-plan F1 was first seen `Blocked` on by a drop check, and
    /// when: (generation, the plan's `since`, seen at). `blocked_ms` of `rejoin_replan_on_boot`,
    /// which is `None` when no drop check saw the block before the re-plan.
    blocked_seen: BTreeMap<PartitionId, (Generation, Tick, Tick)>,
    next_drop_check: Tick,
    /// [`PEER_DROP_AFTER_MILLIS`]; crate tests set it directly.
    peer_drop_after_millis: u64,
    /// `Timeouts::unreachable_drop_after`, read only by [`Self::unreachable_past_clock`];
    /// crate tests set it directly.
    unreachable_drop_after_millis: u64,
    /// [`MOVE_CATCH_UP_MILLIS`]; crate tests set it directly.
    move_catch_up_millis: u64,
    /// D9 (A-R398): a restart re-plan from an `Active` commit pins the restarted secondary as a
    /// shadow ([`Self::restart_shadowed`]). Crate rows of the regular rejoin path (F1 routes the
    /// catch-up, as it still does from any other commit) set it false.
    restart_shadow: bool,
    /// The instance this node's engine is bound to when it started, whose open counter holds
    /// the activation marks (A-R184). `None` on an unbound engine (crate host rows): nothing
    /// is marked, and nothing waits on a mark.
    instance: Option<[u8; INSTANCE_LEN]>,
    /// Per partition, the activation marks this node asked for and has (ruling A-R184).
    activation: BTreeMap<PartitionId, Activation>,
    /// Set by [`after_commit`] for this node's data directory: what to do on a commit report.
    after_commit: Option<AfterCommit>,
    rebuilds: BTreeMap<PartitionId, RebuildWatch>,
    /// The stall line, per partition, once reported, up to its effect, with the mode it names;
    /// cleared when the partition activates. [`Self::status`] adds the effect as it reads the
    /// line, so the line says what is true then, not when it was written (F-012).
    stalled: BTreeMap<PartitionId, (String, PartitionMode)>,
    /// [`REBUILD_PIN_WAIT_MILLIS`]; crate tests set it directly.
    rebuild_pin_wait_millis: u64,
    resends: BTreeMap<(PartitionId, CopyId), Resends>,
    /// [`STUCK_RESENDS`]; crate tests lower it.
    stuck_resends: u32,
    fault: Option<Fault>,
    /// The tick the step being carried out was offered at, its `StepCtx::now`: the tick a
    /// module judged at, which a line about one of its effects names.
    stepped_at: Tick,
    /// Per partition, the last view A1 published. `txn_dispatch` and `host_stall` measure the
    /// grant left against its horizon (M9 S2a, critic A2).
    authority_views: BTreeMap<PartitionId, AuthorityView>,
    /// The same views, shared with [`crate::Db`] for an app's `ownership` and `still_owner`
    /// (#84). Written in [`Self::report_view`] with `authority_views`, before T1 steps again.
    pub(crate) owner_views: Arc<OwnerViews>,
    /// #83: where each partition stands in this node's ownership stream, and who hears it.
    /// Judged once per turn in [`Self::ownership_duty`].
    own_states: BTreeMap<PartitionId, OwnState>,
    /// #83 (#123 review): partitions whose last view admitted nothing from its publication on
    /// (a fence's, or one already past), as [`OwnerViews::publish`] drops them. The stream judges
    /// them as no view, so a clock stepped back later cannot make one admit again.
    dead_views: BTreeSet<PartitionId>,
    subscribers: Vec<Arc<Subscriber>>,
    /// Peer frames this process took from its mailbox, for `node_stopped`: what a restarted
    /// node is still sent, though it holds no role (M9 S2b, critic A5).
    frames_received: u64,
    /// D10 (A-R196(1)): asks F1 put to a copy this node holds, answered once every effect of the
    /// step that made them is out, so the asks to peers leave before this node's own fsync.
    own_asks: Vec<(Site, PeerAsk)>,
    /// Issue #61 (design section 3.5, rev 4 m-c): each partition whose History this node must
    /// not trim yet. One is held from boot at the newest generation held then, and replaced by
    /// each inventory this node answers, at the anchor's generation. It is released once this
    /// node lands a newer generation, or after [`Self::inventory_pin_millis`] (logged
    /// `inventory_pin_expired`). No byte cap overrides it.
    inventory_pins: BTreeMap<PartitionId, InventoryPin>,
    /// Issue #61: how long an inventory pin holds at most ([`INVENTORY_PIN_MILLIS`]).
    pub(crate) inventory_pin_millis: u64,
    /// Issue #61 S3: this node's `history_keep` and `history_budget_bytes`.
    pub(crate) history_retention: HistoryRetention,
    /// Issue #61 S3: each held partition's retention state (`host::retention`).
    retention: BTreeMap<PartitionId, RetentionState>,
    /// When the retention duty runs next.
    next_retention: Tick,
    /// F4 (A-R317): this node's syncer. `None` runs each sync inline, on this thread: a host a
    /// crate row drives by hand has none.
    syncer: Option<Syncer>,
    /// The sync in flight on the syncer, at most one.
    syncing: Option<InFlight>,
    /// What waits for the next sync: asked for while one was in flight.
    sync_next: Vec<AfterSync>,
    /// A-R326: new generations whose link sync is requested and not yet returned, each with
    /// the acquires its landings scheduled, run when it returns (A-R217).
    link_pending: BTreeMap<(PartitionId, Generation), Vec<LinkWaiter>>,
    /// [`rdb_storage::StorageOptions::sync_stuck_millis`]: a sync in flight longer faults the
    /// node, so its grant lapses and another can take over.
    sync_stuck_millis: u64,
    /// The next step view fails to build, as a storage fault would (F-001 rows).
    #[cfg(test)]
    fail_step_view: bool,
    /// A1's answers to P1's Reply check are denied, as a lease expired since publication would
    /// be, so P1 withholds the reply (F-014 rows).
    #[cfg(test)]
    deny_reply_checks: bool,
    /// The next answer to P1's Publication check is turned into a deny, once: the write stays
    /// applied and unanswered, as a revocation staged after its dispatch leaves it (S4c).
    #[cfg(test)]
    deny_next_publication_check: bool,
    /// Each module offer, and the synced write of a clean stop's final marks, first sleep this
    /// long, so a row can see a slow step logged (PR #60 review F8, F9).
    #[cfg(test)]
    step_pause: Duration,
    /// #158: refused requests, counted per window, so info carries a first line per key and
    /// one summary per window instead of one line per refusal.
    refusals: refusals::RefusalLog,
}

impl Host {
    fn new(
        node: NodeId,
        engine: RocksEngine,
        links: Arc<Links>,
        control: Arc<ControlAdapter>,
        clock: HostClock,
    ) -> Self {
        let now = clock.now();
        let engine_instance = engine.instance();
        let engine_sync_stuck = engine.storage_options().effective_sync_stuck_millis();
        let after_commit = after_commit_for(engine.path());
        // Issue #61 (rev 4 m-c): from boot, each partition held is pinned at its newest
        // generation until this node lands a newer one.
        let mut inventory_pins: BTreeMap<PartitionId, InventoryPin> = BTreeMap::new();
        for (partition, generation) in engine.lineages() {
            let pin = inventory_pins.entry(partition).or_insert(InventoryPin {
                generation,
                since: now,
            });
            pin.generation = pin.generation.max(generation);
        }
        let refusal_window = refusal_window_for(engine.path());
        Self {
            node,
            boot: BOOT,
            engine,
            links,
            control,
            clock,
            budgets: Budgets::SPEC_DEFAULTS,
            partition_count: 1,
            nodes: crate::db::ALL_NODES.into(),
            authority: Authority::new(),
            transaction: Transaction::default(),
            replication: Replication::default(),
            publication: Publication::default(),
            l1: BTreeMap::new(),
            recoveries: BTreeMap::new(),
            adopted: BTreeMap::new(),
            without: BTreeMap::new(),
            timers: BTreeMap::new(),
            queue: VecDeque::new(),
            delayed: BTreeMap::new(),
            next_delayed: 0,
            next_event: 1,
            next_frame: 1,
            next_flush: now.plus_millis(HOST_FLUSH_EVERY_MILLIS),
            next_ticket: 1,
            next_trim: now.plus_millis(HOST_TRIM_EVERY_MILLIS),
            published_at: BTreeMap::new(),
            publish_bucket_millis: PUBLISH_BUCKET_MILLIS,
            trim_every_millis: HOST_TRIM_EVERY_MILLIS,
            trim_floors: BTreeMap::new(),
            trim_deleted_at: BTreeMap::new(),
            trims_sent: 0,
            trim_deletes: 0,
            dedup_fill: BTreeMap::new(),
            retire_due: BTreeMap::new(),
            marks_restored: BTreeSet::new(),
            marks_written: BTreeMap::new(),
            flushed_once: false,
            views: BTreeMap::new(),
            lent: mpsc::channel().0,
            bound: BTreeMap::new(),
            pending: BTreeMap::new(),
            queued: BTreeMap::new(),
            statuses: BTreeMap::new(),
            answer_stamps: BTreeMap::new(),
            answering: None,
            plans: BTreeMap::new(),
            fences: BTreeMap::new(),
            committed: BTreeMap::new(),
            startup_placement_at: None,
            landed: BTreeSet::new(),
            deferred_syncs: BTreeMap::new(),
            barriers: BTreeMap::new(),
            next_barrier: 1,
            next_barrier_duty: now,
            catch_ups: BTreeMap::new(),
            ladders: BTreeSet::new(),
            dormant_ladders: BTreeMap::new(),
            inventory_ladders: BTreeMap::new(),
            ladder_passes: 0,
            snapshots_served: BTreeMap::new(),
            snapshot_retries: BTreeMap::new(),
            snapshot_retry_backoff_millis: snapshot::SNAPSHOT_RETRY_BACKOFF_MILLIS,
            transfers: BTreeMap::new(),
            next_transfer_id: 1,
            installs: BTreeMap::new(),
            snapshot_page_keys: rdb_storage::COPY_BATCH_KEYS,
            snapshot_page_bytes: snapshot::SNAPSHOT_PAGE_BYTES,
            #[cfg(debug_assertions)]
            snapshot_chunk_fault: None,
            #[cfg(debug_assertions)]
            snapshot_offer_held: false,
            #[cfg(debug_assertions)]
            snapshot_export_fault: false,
            #[cfg(debug_assertions)]
            snapshot_pages_held_from: None,
            #[cfg(debug_assertions)]
            snapshot_install_faults: 0,
            snapshot_pull_retry_millis: snapshot::SNAPSHOT_PULL_RETRY_MILLIS,
            committed_correlation: BTreeMap::new(),
            land_linked: BTreeSet::new(),
            caught_up_resends: BTreeMap::new(),
            acquire_scheduled: BTreeSet::new(),
            rejoins: BTreeMap::new(),
            left_out: BTreeMap::new(),
            left_out_warned: BTreeSet::new(),
            live_readd: LiveReadd::off(),
            spare_notes: BTreeMap::new(),
            moves: BTreeMap::new(),
            refills: BTreeMap::new(),
            moved: BTreeMap::new(),
            quarantines: BTreeMap::new(),
            rebuild_asks: BTreeMap::new(),
            revocation_persisted: None,
            owner_after_fence: BTreeMap::new(),
            feed_reads: BTreeMap::new(),
            owner_fence: 0,
            blamed: BTreeMap::new(),
            #[cfg(test)]
            drain_proofs_to_lose: 0,
            #[cfg(test)]
            refuse_inventories: false,
            #[cfg(test)]
            hold_repairs: false,
            repair_since: BTreeMap::new(),
            caught_up_outside: BTreeMap::new(),
            repaired: BTreeMap::new(),
            repair_retry_first_millis: REPAIR_RETRY_FIRST_MILLIS,
            repair_probes: BTreeMap::new(),
            tail_refused: BTreeMap::new(),
            possible_loss_planned: BTreeMap::new(),
            tail_holds: BTreeMap::new(),
            offer_holds: BTreeMap::new(),
            offer_tail_held: BTreeMap::new(),
            rebuild_hold: BTreeMap::new(),
            stall_step: BTreeMap::new(),
            latest_stall: BTreeMap::new(),
            boot_seen_while_planned: BTreeMap::new(),
            boot_replans: BTreeMap::new(),
            unreachable: BTreeMap::new(),
            lagging: BTreeMap::new(),
            shadow_unreachable: BTreeMap::new(),
            move_catching_up: BTreeMap::new(),
            target_lost_told: BTreeMap::new(),
            revoke_unheld: BTreeSet::new(),
            blocked_seen: BTreeMap::new(),
            next_drop_check: now.plus_millis(DROP_CHECK_EVERY_MILLIS),
            peer_drop_after_millis: PEER_DROP_AFTER_MILLIS,
            unreachable_drop_after_millis: UNREACHABLE_DROP_AFTER_MILLIS,
            move_catch_up_millis: MOVE_CATCH_UP_MILLIS,
            restart_shadow: true,
            instance: engine_instance,
            activation: BTreeMap::new(),
            after_commit,
            rebuilds: BTreeMap::new(),
            stalled: BTreeMap::new(),
            rebuild_pin_wait_millis: REBUILD_PIN_WAIT_MILLIS,
            resends: BTreeMap::new(),
            stuck_resends: STUCK_RESENDS,
            fault: None,
            stepped_at: now,
            authority_views: BTreeMap::new(),
            owner_views: OwnerViews::new(node, clock),
            own_states: BTreeMap::new(),
            dead_views: BTreeSet::new(),
            subscribers: Vec::new(),
            frames_received: 0,
            own_asks: Vec::new(),
            inventory_pins,
            inventory_pin_millis: INVENTORY_PIN_MILLIS,
            history_retention: HistoryRetention::DEFAULT,
            retention: BTreeMap::new(),
            next_retention: now.plus_millis(RETENTION_DUTY_MILLIS),
            syncer: None,
            syncing: None,
            sync_next: Vec::new(),
            link_pending: BTreeMap::new(),
            sync_stuck_millis: engine_sync_stuck,
            #[cfg(test)]
            fail_step_view: false,
            #[cfg(test)]
            deny_reply_checks: false,
            #[cfg(test)]
            deny_next_publication_check: false,
            #[cfg(test)]
            step_pause: Duration::ZERO,
            refusals: refusals::RefusalLog::new(refusal_window),
        }
    }

    /// Queue `EpochRevocationRestored` for each revocation this node's store holds, in key order
    /// (the sim's `restore_revocations`). A store that cannot list them faults the node: A1 would
    /// otherwise start without fences a restart must keep.
    fn restore_revocations(&mut self) {
        let restored = match self.engine.epoch_revocations() {
            Ok(restored) => restored,
            Err(fault) => {
                tracing::error!(node = self.node.0, ?fault, "revocation_replay_failed");
                self.set_fault(Fault::from(format!(
                    "read epoch revocations at start: {fault:?}"
                )));
                return;
            }
        };
        tracing::info!(
            node = self.node.0,
            kind = "revocation_replay",
            count = restored.len(),
            "host_duty"
        );
        for (partition, epoch) in restored {
            let kind = EventKind::Kernel(KernelEvent::Authority(
                AuthorityEvent::EpochRevocationRestored { partition, epoch },
            ));
            self.push(
                Site {
                    partition,
                    correlation: REJOIN,
                },
                kind,
                false,
                None,
            );
        }
    }

    fn run(mut self, rx: &Receiver<Msg>) {
        // §4.1 (L-R178e): replay every persisted revocation to A1 before anything else reaches
        // it. The queue is empty here and the first `AcquireDue` waits for a recovery, so these
        // are the first events A1 is offered. A fresh A1 serves nothing, so it fences nothing.
        self.restore_revocations();
        'run: loop {
            #[cfg(test)]
            self.stall_loop();
            // D10 (A-R196(1)): mail already here is taken before the due duties, so a deadline
            // that came due during a stall is judged after the answers that beat it, not before.
            // D18 (A-R206): and drained before them too. A peer frame's `DurableAdvanced` is
            // queued only when its frame is stepped, so taken but not drained it would land
            // behind the health eval `run_due` queues, and L1 would judge exposure on progress
            // the mailbox already had. A drain can stall in turn (a slow barrier fsync, D10's
            // row), so the mailbox is read again after every drain, until a read finds nothing.
            // At most `MAIL_BEFORE_DUTIES` letters, so a busy mailbox cannot starve the duties. Nor
            // can one that fills again while slow letters are carried out, once the turn is
            // `MAIL_TURN` old. Two more reads then, not one: what the first takes can stall the drain,
            // as a long inventory read does, and the second takes the answers that came meanwhile.
            let mut taken = 0;
            let (turn, mut late_reads) = (Instant::now(), 0);
            loop {
                if self.fault.is_none() {
                    self.drain();
                }
                late_reads += u32::from(turn.elapsed() >= MAIL_TURN);
                let before = taken;
                while taken < MAIL_BEFORE_DUTIES {
                    match rx.try_recv() {
                        Ok(Msg::Stop) | Err(TryRecvError::Disconnected) => break 'run,
                        Ok(msg) => {
                            self.handle(msg);
                            taken += 1;
                        }
                        Err(TryRecvError::Empty) => break,
                    }
                }
                if taken == before || taken == MAIL_BEFORE_DUTIES || late_reads == 2 {
                    break;
                }
            }
            // PR #60 review F4: a step that faults the node ends the turn. Nothing after it
            // runs, so no duty writes marks, links or activations for a node that has failed.
            if self.fault.is_none() {
                self.drain();
            }
            if self.fault.is_none() {
                self.run_due();
            }
            if self.fault.is_none() {
                self.drain();
            }
            // #83: once per turn, after the views this turn published and before the wait, which
            // is armed for the next horizon (ruling B-1). A faulted node deactivates here too.
            self.ownership_duty();
            self.refusal_summary_duty();
            let wait = self.wait();
            match rx.recv_timeout(wait) {
                Ok(Msg::Stop) | Err(RecvTimeoutError::Disconnected) => break,
                Ok(msg) => self.handle(msg),
                Err(RecvTimeoutError::Timeout) => {}
            }
        }
        self.stop_tail(rx);
    }

    /// What a clean stop does after the run loop ends, in order: answers that need no disk
    /// first, then the work that waits on it.
    fn stop_tail(&mut self, rx: &Receiver<Msg>) {
        // #158: the open window's refusals are summarised now, so a stop loses no count.
        let closed = self.refusals.stop();
        self.refusal_summaries(closed);
        // #83: a stopped node sends no more, so it ends what it held, then its subscribers end
        // everywhere and subscribe again: a restarted node would otherwise never be heard. Before
        // the syncer stops and the final marks (#123 review): both wait on the disk, and a stuck
        // disk must not hold back the terminal `Deactivated` events.
        self.ownership_stop();
        // #170 review r3/r4 (thread 4654331881): feed calls parked on a control read are
        // answered now, for the same reason: retryable, nothing written, the node not faulted.
        self.stop_feed_waiters();
        // F4 (A-R317): the sync in flight returns before the final marks, so their synced write
        // never waits behind it on a live node.
        if let Some(syncer) = self.syncer.take() {
            syncer.stop();
            self.finish_sync_at_stop(rx);
        }
        // A-R186: a clean stop writes one final synced mark set, whatever the period, so a
        // reopen ages every write this process published from its publish tick, not from its
        // landing. A crash or kill writes none; that tail keeps the landing plus the retention.
        if self.fault.is_none() {
            // PR #60 review F8: a synced write, timed like every other duty.
            let started = Instant::now();
            let marked = self.mark_duty(self.clock.now(), 0, "final_marks", true);
            self.slow_step("duty", || "final_marks".to_owned(), started);
            if let Err(fault) = marked {
                self.set_fault(fault);
            }
        }
        tracing::info!(
            node = self.node.0,
            boot = self.boot.0,
            faulted = self.fault.is_some(),
            frames = self.frames_received,
            "node_stopped"
        );
    }

    /// [`STALL_LOOP`]: sleep once, armed for this copy, when its own copy of partition 1 is
    /// durable through the armed `Seq`, through all it has applied, and further than the primary's
    /// floor, while L1 admits.
    #[cfg(test)]
    fn stall_loop(&mut self) {
        let partition = PartitionId(1);
        let mut armed = STALL_LOOP
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(at) = armed
            .iter()
            .position(|(dir, _, _)| self.engine.path().starts_with(dir))
        else {
            return;
        };
        let Some(primary) = self.replication.primary(self.node, partition) else {
            return;
        };
        let floor = primary.tracker().min_required_durable().0;
        let generation = self.adopted(partition).generation;
        let own = self.engine.durable(partition, generation).0;
        // A-R389: and durable through all it has applied. A record applied but not yet synced
        // here stays unsafe until this loop syncs it, which the stall forbids; L1 would then
        // pause on the primary's own exposure, rightly, and no mail could clear it.
        let applied = self.engine.buffered_applied(partition, generation).0;
        let through = armed[at].1;
        if own < through.0 || own <= floor || own < applied {
            return;
        }
        // A-R392: and L1 admitting. A stall that begins paused can log no new `allow=false`
        // after it, so the row would pass without testing anything.
        let now = self.clock.now();
        let admitting = self
            .l1
            .get(&partition)
            .and_then(|l1| l1.protection.admission_state(now))
            .is_some_and(|state| state.allow);
        if !admitting {
            return;
        }
        let (_, _, pause) = armed.remove(at);
        drop(armed);
        let millis = u64::try_from(pause.as_millis()).unwrap_or(u64::MAX);
        tracing::info!(
            node = self.node.0,
            own,
            applied,
            floor,
            millis,
            "test_loop_stalled"
        );
        std::thread::sleep(pause);
    }

    /// #80 S2c, design 7.1: while `Fenced` with the bound lost, and no recovery here defers it,
    /// let the clock guard move this clock forward if a majority of the cluster is proved ahead.
    /// Forward only and never while `Held`: a Held node's checks end in a fence first.
    fn reanchor_clock(&mut self) {
        let Some(guard) = self.clock.guard() else {
            return;
        };
        if !guard.lost() || !self.authority.state().is_fenced() {
            return;
        }
        if crate::clock::reanchor_deferred(self.recoveries.values().map(Recovery::phase)) {
            return;
        }
        guard.reanchor_if_behind();
    }

    /// #158: count a refused request: a failed reply, or a compile refused before anything was
    /// sent. `refusal_first`, at info, is the first refusal of its `(reason, partition)` key, or
    /// the first after a whole window in which that key was not refused. Every refusal is also
    /// in a `refusal_summary` when its window closes, so an isolated refusal costs 2 info lines,
    /// its first and a summary with count 1. That is intended: the summaries' counts add up to
    /// the debug `reply` and refused `client_compile` lines.
    ///
    /// The request is logged as its `request_id_hash` (M7 field discipline), and the refusal as
    /// its reason only: its detail can name a request or a key's text. The debug line of the
    /// same refusal carries the detail.
    fn note_refusal(
        &mut self,
        partition: PartitionId,
        identity: RequestIdentity,
        reason: ErrorKind,
    ) {
        let request = refusals::request_id_hash(identity);
        let (closed, first) =
            self.refusals
                .record(self.clock.now().0, (reason, partition.0), request);
        self.refusal_summaries(closed);
        if first {
            tracing::info!(
                node = self.node.0,
                partition = partition.0,
                reason = ?reason,
                request_id_hash = %refusals::hash_hex(request),
                "refusal_first"
            );
        }
    }

    /// #158: close the refusal windows that have ended, one `refusal_summary` each.
    fn refusal_summary_duty(&mut self) {
        let closed = self.refusals.roll(self.clock.now().0);
        self.refusal_summaries(closed);
    }

    /// One `refusal_summary` line at info per closed window: its refusals and keys, the top
    /// keys by count as a JSON array (`reason`, `partition`, `count`, and the `first` and `last`
    /// requests' `request_id_hash`), the rest folded into `others_keys` and `others_refusals`,
    /// and the refusals of keys past the window's cap in `over_cap_refusals`.
    fn refusal_summaries(&self, closed: Vec<refusals::Summary>) {
        for summary in closed {
            tracing::info!(
                node = self.node.0,
                window_ms = summary.window_ms,
                keys = summary.keys,
                refusals = summary.refusals,
                others_keys = summary.others_keys,
                others_refusals = summary.others_refusals,
                over_cap_refusals = summary.over_cap_refusals,
                top = %summary.top_json(),
                "refusal_summary"
            );
        }
    }

    /// How long to wait for mail: until the next due duty, at most [`IDLE_WAIT`].
    fn wait(&self) -> Duration {
        if self.fault.is_some() {
            return IDLE_WAIT;
        }
        let now = self.clock.now();
        let due = [
            Some(self.next_flush),
            Some(self.next_trim),
            Some(self.next_retention),
            Some(self.next_drop_check),
            self.timers.values().map(|(_, at, _)| *at).min(),
            self.l1.values().filter_map(|l1| l1.next_eval).min(),
            self.delayed.keys().next().map(|(at, _)| *at),
            self.caught_up_resends
                .values()
                .map(|resend| resend.next)
                .min(),
            (!self.barriers.is_empty()).then_some(self.next_barrier_duty),
            self.ownership_next_due(),
            self.refusals.due().map(Tick),
        ]
        .into_iter()
        .flatten()
        .min();
        let wait = due.map_or(IDLE_WAIT, |at| {
            Duration::from_millis(HostClock::millis_until(now, at)).min(IDLE_WAIT)
        });
        self.until_stuck().map_or(wait, |stuck| wait.min(stuck))
    }

    // ------------------------------------------------------------------ mailbox

    /// A control completion or fault asked for by an earlier process of this node, `from_boot`:
    /// never offered and never a fault (M9 S2b, critic M2). An unheld A1 acts on a read of its
    /// own grant whoever asked for it, and an acquire that read starts would commit a grant this
    /// process cannot serve.
    fn drop_stale(&self, msg: &Msg, from_boot: BootId) {
        let what = match msg {
            Msg::Control { event, .. } => format!("control/{}", head(&format!("{event:?}"))),
            Msg::Fault { kind, .. } => format!("fault/{kind}"),
            Msg::Activated { generation, .. } => format!("activated/{}", generation.0),
            Msg::OwnerLearned { .. } => "owner_learned".to_owned(),
            Msg::FeedRead { .. } => "feed_read".to_owned(),
            Msg::FenceBound { .. } => "fence_bound".to_owned(),
            Msg::ReplanNote { .. } => "replan_note".to_owned(),
            _ => "other".to_owned(),
        };
        tracing::info!(
            node = self.node.0,
            boot = self.boot.0,
            from_boot = from_boot.0,
            what,
            "control_stale_boot_dropped"
        );
    }

    /// One letter, timed (A-R192a).
    fn handle(&mut self, msg: Msg) {
        let (name, started) = (msg_name(&msg), Instant::now());
        self.handle_msg(msg);
        self.slow_step("mail", || name.to_owned(), started);
    }

    /// A-R192a: a step of this node's thread that took longer than [`SLOW_STEP_MILLIS`] is
    /// logged at info, naming the step, so a silence in the log names what the thread was doing.
    /// `what` is built only then; it names a kind, never a key or a value.
    fn slow_step(&self, step: &'static str, what: impl FnOnce() -> String, started: Instant) {
        let took = millis(started);
        if took > SLOW_STEP_MILLIS {
            tracing::info!(
                node = self.node.0,
                step,
                what = what(),
                millis = took,
                "host_slow_step"
            );
        }
    }

    fn handle_msg(&mut self, msg: Msg) {
        // #83: a faulted node is subscribed too; its current state is "nothing active".
        let msg = match msg {
            Msg::Subscribe(subscriber) => return self.subscribe(subscriber),
            other => other,
        };
        if let Some(fault) = self.fault.clone() {
            if let Msg::Synced(done) = msg {
                self.finish_sync_after_fault(done);
                return;
            }
            self.answer_faulted(msg, &fault);
            return;
        }
        let outcome = match msg {
            Msg::Control { boot, .. }
            | Msg::Fault { boot, .. }
            | Msg::Activated { boot, .. }
            | Msg::OwnerLearned { boot, .. }
            | Msg::FeedRead { boot, .. }
            | Msg::FenceBound { boot, .. }
            | Msg::ReplanNote { boot, .. }
                if boot != self.boot =>
            {
                self.drop_stale(&msg, boot);
                Ok(())
            }
            Msg::Control {
                partition,
                correlation,
                event,
                ..
            } => {
                let site = Site {
                    partition,
                    correlation,
                };
                self.push(site, EventKind::Control(event), false, None);
                Ok(())
            }
            Msg::Fault { kind, detail, .. } => {
                Err(format!("control adapter: {kind}: {detail}").into())
            }
            Msg::Activated {
                partition,
                generation,
                ..
            } => {
                self.activated(partition, generation);
                Ok(())
            }
            Msg::OwnerLearned {
                partition,
                fence,
                owner,
                generation,
                ..
            } => {
                // A read begun under an earlier fence, or answering after A1 left Fenced, says
                // nothing about this fence (critic-d3 A3).
                if fence != self.owner_fence || fence_of(self.authority.state()).is_none() {
                    tracing::debug!(
                        node = self.node.0,
                        partition = partition.0,
                        fence,
                        current = self.owner_fence,
                        "host_owner_learned_stale"
                    );
                } else if owner == Some(self.node) {
                    // #66: a promote freezes this node's grant before it names the new owner,
                    // so the read at the fence names this node. Read again while the same fence
                    // holds; a later fence or a regained grant drops the answer above and ends
                    // it. Debug: it repeats for as long as the fence lasts.
                    tracing::debug!(
                        node = self.node.0,
                        partition = partition.0,
                        fence,
                        "host_owner_still_self"
                    );
                    self.owner_after_fence.insert(partition, owner);
                    self.control.read_owner_after_fence(
                        self.node,
                        self.boot,
                        partition,
                        fence,
                        crate::control::OWNER_REREAD_AFTER,
                    );
                } else {
                    tracing::info!(
                        node = self.node.0,
                        partition = partition.0,
                        owner = owner.map(|owner| owner.0),
                        generation = generation.map(|generation| generation.0),
                        fence,
                        "host_owner_learned"
                    );
                    self.owner_after_fence.insert(partition, owner);
                    // #90 (PR #104 review): a promote replaced this node and told it nothing.
                    // The record names the generation it committed, so this node's barriers
                    // below it end now, not at their timeout.
                    if let Some(generation) = generation {
                        self.end_barriers_below(partition, generation);
                    }
                }
                Ok(())
            }
            Msg::HealLeftOut { partition, left } => {
                tracing::info!(
                    node = self.node.0,
                    partition = partition.0,
                    left_out = ?left.iter().map(|m| (m.node.0, m.boot.0)).collect::<Vec<_>>(),
                    "heal_left_out_noted"
                );
                // R5: a left-out copy returns by #107 once its link is back, whether it never
                // stopped or started again (PR #181 ruling A). Memory only, like a drop's: a
                // restart of this owner forgets it, and the copy then waits for its own restart.
                if self.live_readd.on {
                    for member in left
                        .iter()
                        .filter(|member| member.boot == crate::admin::UNLINKED_BOOT)
                    {
                        tracing::info!(
                            node = self.node.0,
                            partition = partition.0,
                            left_out = member.node.0,
                            "heal_left_out_clocked"
                        );
                        self.live_readd.clocked.insert(
                            (partition, member.node),
                            LiveReturn {
                                clock: DropClock::Unreachable,
                                durable: None,
                                link_lost: true,
                            },
                        );
                    }
                }
                let entry = self.left_out.entry(partition).or_default();
                for member in left {
                    entry.retain(|known| known.node != member.node);
                    entry.push(member);
                }
                Ok(())
            }
            Msg::FeedRead {
                partition,
                started,
                read,
                ..
            } => self.feed_read(partition, started, read),
            Msg::Inject {
                partition,
                correlation,
                kind,
            } => {
                tracing::info!(
                    node = self.node.0,
                    partition = partition.0,
                    event = event_name(&kind),
                    "inject"
                );
                self.push(
                    Site {
                        partition,
                        correlation,
                    },
                    kind,
                    false,
                    None,
                );
                Ok(())
            }
            Msg::Frame {
                partition,
                correlation,
                from,
                frame,
            } => {
                self.frames_received += 1;
                if !self.append_deferred(partition, &frame) {
                    let kind = EventKind::Transport(TransportEvent::Delivered { from, frame });
                    self.push(
                        Site {
                            partition,
                            correlation,
                        },
                        kind,
                        false,
                        None,
                    );
                }
                Ok(())
            }
            Msg::PeerAsk {
                asker,
                partition,
                correlation,
                ask,
            } => {
                self.answer_peer(asker, partition, correlation, &ask);
                Ok(())
            }
            Msg::CatchUp {
                asker,
                partition,
                correlation,
                from,
                to,
                through,
                credential,
                seed,
            } => {
                let site = Site {
                    partition,
                    correlation,
                };
                self.source_catch_up(asker, site, (from, to, through), credential, &seed);
                Ok(())
            }
            Msg::Restore { partition, seed } => {
                self.restore_dormant(partition, &seed, false);
                Ok(())
            }
            Msg::SnapshotOffer(offer) => self.snapshot_offer(*offer),
            Msg::SnapshotPull(pull) => {
                self.snapshot_pull(pull);
                Ok(())
            }
            Msg::SnapshotChunk(chunk) => self.snapshot_chunk(*chunk),
            Msg::SnapshotOfferRefused(refused) => {
                self.snapshot_refused_heard(&refused);
                Ok(())
            }
            Msg::DurableProved {
                partition,
                barrier,
                copy,
                generation,
                through,
            } => {
                self.durable_proved(BarrierProof {
                    partition,
                    barrier,
                    copy,
                    generation,
                    through,
                });
                Ok(())
            }
            Msg::Routed {
                partition,
                correlation,
                kind,
            } => {
                let site = Site {
                    partition,
                    correlation,
                };
                // A-R266: a promote's plan and fence come this way, from whichever process ran
                // it; logged as `inject` lines are, so a row can see both arrive, in order.
                let admin = match &kind {
                    KernelEvent::Recovery(RecoveryEvent::Plan(_)) => Some("plan"),
                    KernelEvent::Recovery(RecoveryEvent::FenceProven(_)) => Some("fence_proven"),
                    _ => None,
                };
                if let Some(event) = admin {
                    tracing::info!(
                        node = self.node.0,
                        partition = partition.0,
                        correlation = correlation.0,
                        event,
                        "routed_admin_event"
                    );
                }
                // A-R446: a routed fence is bound to this node's own control reads before F1
                // sees it (`bind_routed_fence`), from whichever process sent it. A-R447: a
                // routed plan is only logged; the bound fence brings the stored one.
                match kind {
                    KernelEvent::Recovery(RecoveryEvent::FenceProven(proof)) => {
                        self.control.read_fence_facts(
                            self.node,
                            self.boot,
                            partition,
                            correlation,
                            proof,
                            None,
                        );
                    }
                    KernelEvent::Recovery(RecoveryEvent::Plan(_)) => {}
                    kind => self.push(site, EventKind::Kernel(kind), true, None),
                }
                Ok(())
            }
            Msg::ReplanNote {
                partition,
                epoch,
                generation,
                note,
                ..
            } => self.replan_note_read(partition, epoch, generation, note),
            Msg::FenceBound {
                partition,
                correlation,
                proof,
                facts,
                rechecked,
                ..
            } => {
                let now = self.clock.now();
                let expiry = facts
                    .as_ref()
                    .ok()
                    .and_then(|facts| facts.grant.as_ref())
                    .map(|grant| grant.expiry_utc_ms);
                // #80 S2c: this node's clock is out of bound, so no proof made on it holds, and
                // waiting by the 2-epsilon re-check would only name the wrong cause.
                let bound = self.clock.sample(now, &self.budgets).bound_established;
                let bound = if bound {
                    bind_routed_fence(partition, &proof, facts, now, &self.budgets)
                } else {
                    Err((
                        "clock_bound_lost",
                        format!("node {}'s clock bound is lost", self.node.0),
                    ))
                };
                match bound {
                    Ok((plan, possible_loss)) => {
                        tracing::info!(
                            node = self.node.0,
                            partition = partition.0,
                            control_revision = proof.control_revision.0,
                            rechecked,
                            possible_loss = possible_loss.map(PossibleLossReason::as_str),
                            "routed_fence_bound"
                        );
                        // #177: kept for the landing of the generation this fence leads to,
                        // which writes the record with its switch. A newer fence replaces it.
                        let generation = proof.prior_generation.next();
                        match possible_loss {
                            Some(reason) => {
                                self.possible_loss_planned
                                    .insert(partition, (generation, reason));
                            }
                            None => {
                                self.possible_loss_planned.remove(&partition);
                            }
                        }
                        let site = Site {
                            partition,
                            correlation,
                        };
                        // A-R447: the stored plan, then the proof, in the order a promote sends
                        // them.
                        for event in [
                            RecoveryEvent::Plan(Box::new(plan)),
                            RecoveryEvent::FenceProven(proof),
                        ] {
                            let kind = KernelEvent::Recovery(event);
                            self.push(site, EventKind::Kernel(kind), true, None);
                        }
                    }
                    // A-R446b (critic-63 M2): this node's clock may lag the promoter's by up to 2ε
                    // while both are in bound. Short by no more than that, it reads and checks
                    // once more when its own clock would prove the expiry; never twice.
                    Err(("expiry_not_proven", detail)) if !rechecked => {
                        match expiry.and_then(|at| fence_recheck_millis(at, now, &self.budgets)) {
                            Some(wait) => {
                                tracing::info!(
                                    node = self.node.0,
                                    partition = partition.0,
                                    control_revision = proof.control_revision.0,
                                    wait_millis = wait,
                                    detail,
                                    "routed_fence_recheck"
                                );
                                self.control.read_fence_facts(
                                    self.node,
                                    self.boot,
                                    partition,
                                    correlation,
                                    proof,
                                    Some(Duration::from_millis(wait)),
                                );
                            }
                            None => tracing::warn!(
                                node = self.node.0,
                                partition = partition.0,
                                control_revision = proof.control_revision.0,
                                reason = "expiry_not_proven",
                                detail = format!("{detail}; short by more than 2 clock errors"),
                                rechecked,
                                "routed_fence_refused"
                            ),
                        }
                    }
                    Err((reason, detail)) => tracing::warn!(
                        node = self.node.0,
                        partition = partition.0,
                        control_revision = proof.control_revision.0,
                        reason,
                        detail,
                        rechecked,
                        "routed_fence_refused"
                    ),
                }
                Ok(())
            }
            Msg::Answered {
                partition,
                correlation,
                asked,
                kind,
            } => {
                let site = Site {
                    partition,
                    correlation,
                };
                // Checked in `process`, against the plan current when the answer is offered.
                let queued = self.queued(site, EventKind::Kernel(kind), true, None);
                self.answer_stamps.insert(queued.event.id, asked);
                self.queue.push_back(queued);
                Ok(())
            }
            Msg::Landed {
                result,
                partition,
                correlation,
                emitter,
                not_before,
                owner_live_readd,
            } => {
                let site = Site {
                    partition,
                    correlation,
                };
                self.delay(
                    not_before,
                    Delayed::Landing {
                        result,
                        site,
                        emitter,
                        owner_live_readd,
                    },
                );
                Ok(())
            }
            Msg::Client(client) => self.client(client),
            Msg::FencedClient(client, token) => self.client_with_fence(client, Some(token)),
            Msg::Inspect { partition, reply } => {
                let _ = reply.send(self.status(partition));
                Ok(())
            }
            Msg::InspectPeer {
                partition,
                peer,
                connection,
                received,
                confirmed,
                reply,
            } => {
                let status = self.status(partition);
                if let Some(boot) =
                    self.observe_startup_peer(partition, peer, connection, received, &status)
                {
                    let _ = confirmed.send(boot);
                }
                let _ = reply.send(status);
                Ok(())
            }
            Msg::BootReplan { partition, reply } => {
                let _ = reply.send((self.status(partition), self.boot_replan_pending(partition)));
                Ok(())
            }
            Msg::PossibleLossOf { partition, reply } => {
                let _ = reply.send(self.read_possible_loss(partition));
                Ok(())
            }
            Msg::PeerBooted { node, boot } => {
                self.peer_booted(node, boot);
                Ok(())
            }
            #[cfg(debug_assertions)]
            Msg::DropHistory {
                partition,
                generation,
                seqs,
                reply,
            } => {
                let answer = self
                    .engine
                    .drop_history(partition, generation, seqs.clone());
                tracing::warn!(
                    node = self.node.0,
                    partition = partition.0,
                    generation = generation.0,
                    from = seqs.start,
                    below = seqs.end,
                    answer = ?answer,
                    "host_history_dropped"
                );
                let _ = reply.send(answer);
                Ok(())
            }
            #[cfg(debug_assertions)]
            Msg::Damage {
                partition,
                generation,
                ns,
                key,
                how,
                reply,
            } => {
                let answer = self
                    .engine
                    .damage_record_as(partition, generation, ns, &key, how);
                tracing::warn!(
                    node = self.node.0,
                    partition = partition.0,
                    generation = generation.0,
                    ?ns,
                    refused = ?answer.as_ref().err(),
                    "host_record_damage"
                );
                let _ = reply.send(answer);
                Ok(())
            }
            #[cfg(debug_assertions)]
            Msg::Fork {
                partition,
                generation,
                reply,
            } => {
                let answer = self.fork_head(partition, generation);
                tracing::warn!(
                    node = self.node.0,
                    partition = partition.0,
                    generation = generation.0,
                    answer = ?answer,
                    "host_record_fork"
                );
                let _ = reply.send(answer);
                Ok(())
            }
            #[cfg(debug_assertions)]
            Msg::TrimHistory {
                partition,
                through,
                reply,
            } => {
                let answer = self.trim_history_through(partition, through);
                if let Err(reason) = &answer {
                    tracing::warn!(
                        node = self.node.0,
                        partition = partition.0,
                        through = through.0,
                        reason = reason.as_str(),
                        "host_history_trim_refused"
                    );
                }
                let _ = reply.send(answer);
                Ok(())
            }
            Msg::Rebuild {
                partition,
                node,
                within,
                reply,
            } => {
                self.rebuild_asked(partition, node, within, reply);
                Ok(())
            }
            Msg::Synced(done) => self.on_synced(done),
            #[cfg(test)]
            Msg::Stall(release) => {
                let _ = release.recv();
                Ok(())
            }
            Msg::Subscribe(subscriber) => {
                self.subscribe(subscriber);
                Ok(())
            }
            Msg::Stop => Ok(()),
        };
        if let Err(fault) = outcome {
            self.set_fault(fault);
        }
    }

    fn answer_faulted(&self, msg: Msg, fault: &Fault) {
        match msg {
            Msg::Client(client) | Msg::FencedClient(client, _) => {
                // A status query is about an earlier write, which may have applied before the
                // fault: its refusal must not say nothing was applied, or the step sends that
                // write again as a new one (#136). A resend keeps the refusal: `Db::put` sends
                // a compiled request first as a resend, and that first send was never admitted
                // (#124, `m10_124_...`); `Db::resend` clears `no_mutation` for a real resend. A
                // feed read gets `feed_error`, which names the step when the history is damaged
                // (#87).
                let error = match client.call {
                    ClientCall::Status { .. } => fault.error(),
                    ClientCall::Changes { .. } => fault.feed_error(),
                    _ => fault.refusal(),
                };
                let _ = client.reply.send(Answer::Error {
                    error,
                    request: None,
                });
            }
            Msg::Inspect { partition, reply }
            | Msg::InspectPeer {
                partition, reply, ..
            } => {
                let _ = reply.send(self.status(partition));
            }
            // Review r3/r4 (thread 4654331877): the seam's own reply carries the fault, so the
            // caller hears why nothing was dropped instead of a dropped reply.
            #[cfg(debug_assertions)]
            Msg::DropHistory { reply, .. } => {
                let _ = reply.send(Err(format!(
                    "the node has faulted, so nothing was dropped: {}",
                    fault.detail
                )));
            }
            _ => {}
        }
    }

    /// Fail the node and every waiter. The first fault is the cause, so it is the one kept and
    /// reported, and any waiter still open is answered with it; a later fault is only logged
    /// (PR #60 review F4).
    fn set_fault(&mut self, fault: Fault) {
        // #84 review: a faulted node admits nothing, so its owner views go before any waiter
        // reads the fault below.
        self.owner_views.revoke();
        let fault = match self.fault.take() {
            Some(first) => {
                tracing::error!(
                    node = self.node.0,
                    detail = %fault.detail,
                    first = %first.detail,
                    "host_fault_after_fault"
                );
                first
            }
            None => {
                tracing::error!(node = self.node.0, detail = %fault.detail, damage = ?fault.damage, "host_fault");
                fault
            }
        };
        for (identity, pending) in std::mem::take(&mut self.pending) {
            let request = match pending.kind {
                PendingKind::Txn(request) => Some(request),
                PendingKind::Read(..) | PendingKind::Previous(_) => None,
            };
            tracing::info!(
                node = self.node.0,
                request = identity.request.0,
                "pending_failed_by_fault"
            );
            let _ = pending.reply.send(Answer::Error {
                error: fault.error(),
                request,
            });
        }
        for (identity, queue) in std::mem::take(&mut self.queued) {
            for (client, _) in queue {
                tracing::info!(
                    node = self.node.0,
                    request = identity.request.0,
                    "queued_failed_by_fault"
                );
                let _ = client.reply.send(Answer::Error {
                    error: fault.error(),
                    request: None,
                });
            }
        }
        // #87 review r1: feed calls parked on a control read, answered now rather than at their
        // `until`, which a faulted node never reaches.
        for (partition, entry) in &mut self.feed_reads {
            for waiter in std::mem::take(&mut entry.waiting) {
                tracing::info!(
                    node = self.node.0,
                    partition = partition.0,
                    client = waiter.identity.client.0,
                    "feed_waiter_failed_by_fault"
                );
                let _ = waiter.reply.send(Answer::Error {
                    error: fault.feed_error(),
                    request: None,
                });
            }
        }
        let statuses = std::mem::take(&mut self.statuses).into_values();
        for (identity, reply) in statuses.chain(self.answering.take()) {
            tracing::info!(
                node = self.node.0,
                request = identity.request.0,
                "status_failed_by_fault"
            );
            let _ = reply.send(Answer::Error {
                error: fault.error(),
                request: None,
            });
        }
        for (key, (asker, _, _)) in std::mem::take(&mut self.deferred_syncs) {
            self.drop_deferred_sync(key, asker, "fault");
        }
        for (barrier, waiting) in std::mem::take(&mut self.barriers) {
            tracing::info!(node = self.node.0, barrier, "barrier_failed_by_fault");
            let _ = waiting.reply.send(Answer::Error {
                error: fault.error(),
                request: None,
            });
        }
        self.queue.clear();
        self.fault = Some(fault);
    }

    // ------------------------------------------------------------------ duties

    /// Queue every duty due now: timers, L1's health evaluations, the flush, delayed items.
    fn run_due(&mut self) {
        if self.stuck_sync() {
            return;
        }
        self.reanchor_clock();
        let now = self.clock.now();
        let due: Vec<TimerId> = self
            .timers
            .iter()
            .filter(|(_, (_, at, _))| *at <= now)
            .map(|(id, _)| *id)
            .collect();
        for id in due {
            if let Some((version, scheduled_at, site)) = self.timers.remove(&id) {
                self.report_stall(id, scheduled_at, now);
                let fired = TimerFired {
                    id,
                    version,
                    scheduled_at,
                };
                self.push(site, EventKind::Timer(fired), false, None);
            }
        }
        let evals: Vec<(PartitionId, Tick)> = self
            .l1
            .iter_mut()
            .filter_map(|(partition, l1)| {
                let at = l1.next_eval.filter(|at| *at <= now)?;
                l1.next_eval = Some(now.plus_millis(HEALTH_EVAL_PERIOD_MILLIS));
                Some((*partition, at))
            })
            .collect();
        for (partition, at) in evals {
            let fired = TimerFired {
                id: HEALTH_EVAL_TIMER,
                version: TimerVersion(0),
                scheduled_at: at,
            };
            let site = Site {
                partition,
                correlation: CorrelationId::default(),
            };
            self.push(site, EventKind::Timer(fired), false, None);
        }
        if self.next_barrier_duty <= now {
            self.next_barrier_duty = now.plus_millis(BARRIER_DUTY_MILLIS);
            self.barrier_duty(now);
            if self.fault.is_some() {
                return;
            }
        }
        if let Err(fault) = self.feed_duty(now) {
            self.set_fault(fault);
            return;
        }
        if self.next_flush <= now {
            self.next_flush = now.plus_millis(HOST_FLUSH_EVERY_MILLIS);
            let started = Instant::now();
            let flushed = self.flush_duty();
            self.slow_step("duty", || "flush".to_owned(), started);
            if let Err(fault) = flushed {
                self.set_fault(fault);
                return;
            }
        }
        if self.next_trim <= now {
            self.next_trim = now.plus_millis(self.trim_every_millis);
            let started = Instant::now();
            let trimmed = self.trim_duty(now);
            self.slow_step("duty", || "trim".to_owned(), started);
            if let Err(fault) = trimmed {
                self.set_fault(fault);
                return;
            }
        }
        if self.next_retention <= now {
            self.next_retention = now.plus_millis(RETENTION_DUTY_MILLIS);
            let started = Instant::now();
            self.retention_duty(now);
            self.slow_step("duty", || "retention".to_owned(), started);
        }
        if self.next_drop_check <= now {
            self.next_drop_check = now.plus_millis(DROP_CHECK_EVERY_MILLIS);
            self.drop_duty(now);
            let started = Instant::now();
            self.ladder_duty();
            self.slow_step("duty", || "ladder".to_owned(), started);
        }
        self.rebuild_duty(now);
        self.transfer_duty(now);
        if let Err(fault) = self.install_duty(now) {
            self.set_fault(fault);
            return;
        }
        self.resend_caught_up(now);
        let later = self.delayed.split_off(&(Tick(now.0.saturating_add(1)), 0));
        let due = std::mem::replace(&mut self.delayed, later);
        for (_, item) in due {
            let (name, started) = (item.name(), Instant::now());
            let outcome = match item {
                Delayed::Event(queued) => {
                    self.queue.push_back(queued);
                    Ok(())
                }
                Delayed::Landing {
                    result,
                    site,
                    emitter,
                    owner_live_readd,
                } => self.land(result, site, emitter, owner_live_readd),
                Delayed::RebuildCheck {
                    partition,
                    generation,
                } => {
                    self.rebuild_check(partition, generation);
                    Ok(())
                }
                Delayed::TxnExpiry { identity, event } => self.expire_txn(identity, event, now),
            };
            self.slow_step("delayed", || name.to_owned(), started);
            if let Err(fault) = outcome {
                self.set_fault(fault);
                return;
            }
        }
    }

    /// #59 item 4: keep a landing's `CopyCaughtUp` for [`Self::resend_caught_up`], but only
    /// when F1 can use it: the pin names this copy a regular secondary and the commit is not
    /// `Active`, so F1 has a rebuild to pin (A-R422). A shadow's, or one for an `Active`
    /// commit, is sent once and never re-sent.
    fn track_caught_up(
        &mut self,
        result: &RecoveryResult,
        event: &RecoveryEvent,
        emitter: NodeId,
        site: Site,
    ) {
        let regular =
            result.committed.pinned_config.members.iter().any(|member| {
                member.node == self.node && member.role == ReplicaRole::RegularSecondary
            });
        if !regular || result.mode == PartitionMode::Active {
            return;
        }
        self.caught_up_resends.insert(
            (site.partition, result.new_generation),
            CaughtUpResend {
                event: event.clone(),
                emitter,
                correlation: site.correlation,
                attempt: 0,
                next: self.clock.now().plus_millis(CAUGHT_UP_RESEND_FIRST_MILLIS),
            },
        );
    }

    /// #59 item 4: re-send each landing's `CopyCaughtUp` that is due, to the F1 that committed,
    /// under its correlation, doubling the wait from [`CAUGHT_UP_RESEND_FIRST_MILLIS`] up to
    /// [`CAUGHT_UP_RESEND_MAX_MILLIS`]. F1 takes a repeat as it takes the first: required and
    /// awaited, it pins; already pinned, it syncs the copy again; once activating or active, it
    /// ignores it. Ends at F1's post-commit sync ([`Self::request_holder_sync`]) or a newer
    /// landing of the partition ([`Self::land`]); a node that stops drops it with the host.
    fn resend_caught_up(&mut self, now: Tick) {
        let node = self.node;
        for (&(partition, generation), resend) in &mut self.caught_up_resends {
            if resend.next > now {
                continue;
            }
            resend.attempt = resend.attempt.saturating_add(1);
            let wait = CAUGHT_UP_RESEND_FIRST_MILLIS
                .saturating_mul(1 << resend.attempt.min(3))
                .min(CAUGHT_UP_RESEND_MAX_MILLIS);
            resend.next = now.plus_millis(wait);
            tracing::debug!(
                node = node.0,
                partition = partition.0,
                generation = generation.0,
                attempt = resend.attempt,
                "caught_up_resent"
            );
            if resend.attempt == CAUGHT_UP_RESEND_WARN_AT {
                tracing::warn!(
                    node = node.0,
                    partition = partition.0,
                    generation = generation.0,
                    emitter = resend.emitter.0,
                    attempts = resend.attempt,
                    "caught_up_resend_unanswered"
                );
            }
            let msg = Msg::Routed {
                partition,
                correlation: resend.correlation,
                kind: KernelEvent::Recovery(resend.event.clone()),
            };
            if let Err(fault) = self.links.send(node, resend.emitter, msg) {
                tracing::debug!(
                    node = node.0,
                    emitter = resend.emitter.0,
                    ?fault,
                    "caught_up_resend_unreachable"
                );
            }
        }
    }

    /// The host flusher: every lineage the engine holds, through its applied prefix.
    ///
    /// A-R192b: when every lineage is already durable through its applied prefix, the sync
    /// would move nothing, so the fsync is skipped. `Flushed` still goes out, carrying the
    /// durable marks the engine holds, which are what that sync would have returned: every
    /// durability proof sees the same event either way. Only this duty skips; a
    /// `StoreEffect::Flush`, a barrier `SyncWalThrough` and a holder's sync always sync.
    ///
    /// A-R214: it also syncs while any write since the last sync is unsynced, as a dedup delete
    /// or an inherit at base 0 is: those raise no applied mark, so durable == applied misses
    /// them ([`RocksEngine::wal_synced_through_latest`]).
    ///
    /// F4 (A-R317): the fsync runs on the syncer and `Flushed` goes out when it returns. While
    /// a sync is in flight the duty does nothing: one sync at a time, and the next duty after
    /// it returns captures what was written meanwhile.
    fn flush_duty(&mut self) -> Result<(), Fault> {
        if self.syncing.is_some() {
            return Ok(());
        }
        let lineages = self.engine.lineages();
        if lineages.is_empty() {
            return Ok(());
        }
        let synced = !self.engine.wal_synced_through_latest()
            || lineages.iter().any(|&(partition, generation)| {
                self.engine.durable(partition, generation).0
                    < self.engine.buffered_applied(partition, generation).0
            });
        let ticket = FlushTicket(self.next_ticket);
        self.next_ticket += 1;
        let started = Instant::now();
        let skipped = if synced {
            let captured = lineages
                .into_iter()
                .map(|(partition, generation)| CapturedPrefix {
                    partition,
                    generation,
                    through: self.engine.buffered_applied(partition, generation),
                })
                .collect();
            self.start_sync(vec![AfterSync::Duty { ticket, captured }])?;
            None
        } else {
            let durable = lineages
                .into_iter()
                .map(|(partition, generation)| DurablePrefix {
                    partition,
                    generation,
                    through: self.engine.durable(partition, generation),
                })
                .collect();
            Some(StorageEvent::Flushed { ticket, durable })
        };
        if self.flushed_once {
            tracing::debug!(
                node = self.node.0,
                kind = "flush",
                ticket = ticket.0,
                synced,
                millis = millis(started),
                "host_duty"
            );
        } else {
            self.flushed_once = true;
            tracing::info!(
                node = self.node.0,
                kind = "flush",
                ticket = ticket.0,
                synced,
                period_ms = HOST_FLUSH_EVERY_MILLIS,
                "host_duty"
            );
        }
        if let Some(kind) = skipped {
            self.push(FLUSH_SITE, EventKind::Storage(kind), false, None);
        }
        Ok(())
    }

    // ------------------------------------------------------------------ syncer (F4, A-R317)

    /// F4 (A-R317): `item` needs a WAL sync that begins after now. With one in flight it waits
    /// for the next, which begins as soon as that one returns; otherwise one begins now.
    fn request_sync(&mut self, item: AfterSync) -> Result<(), Fault> {
        if self.syncing.is_some() {
            self.sync_next.push(item);
            return Ok(());
        }
        self.start_sync(vec![item])
    }

    /// Begin one WAL sync for `after` on this node's syncer. What it may credit is fixed now
    /// ([`RocksEngine::begin_sync`]). Only crate tests build a host without a syncer (`Trio`
    /// and the one-host rows, which step it by hand); there the sync runs inline on the
    /// stepping thread. Outside tests a host without one faults rather than fsync inline,
    /// because an inline fsync is the stall F4 removes (A-R317).
    fn start_sync(&mut self, after: Vec<AfterSync>) -> Result<(), Fault> {
        let captured = after
            .iter()
            .flat_map(|item| item.captured().iter().cloned())
            .collect();
        let sync = self.engine.begin_sync(captured);
        let Some(syncer) = &self.syncer else {
            return self.sync_without_syncer(sync, after);
        };
        if syncer.jobs.send(sync).is_err() {
            return Err(Fault::from("the WAL syncer thread has stopped".to_owned()));
        }
        self.syncing = Some(InFlight {
            started: Instant::now(),
            after,
            warned: false,
        });
        Ok(())
    }

    /// A crate test's hand-stepped host: the sync runs inline on the stepping thread.
    #[cfg(test)]
    fn sync_without_syncer(
        &mut self,
        sync: rdb_storage::WalSync,
        after: Vec<AfterSync>,
    ) -> Result<(), Fault> {
        let (flushed, millis) = run_wal_sync(self.node, self.engine.path(), &sync);
        let done = SyncDone {
            sync,
            flushed,
            millis,
        };
        self.synced(done, after)
    }

    /// Outside tests every host is built by `spawn_on`, which starts its syncer; one without
    /// it faults loudly instead of an fsync on the node's thread.
    #[cfg(not(test))]
    #[allow(clippy::unused_self, clippy::needless_pass_by_value)]
    fn sync_without_syncer(
        &mut self,
        sync: rdb_storage::WalSync,
        after: Vec<AfterSync>,
    ) -> Result<(), Fault> {
        drop((sync, after));
        tracing::error!(node = self.node.0, "wal_sync_no_syncer");
        Err(Fault::from(
            "no WAL syncer: a host syncs only through its syncer (A-R317)".to_owned(),
        ))
    }

    /// [`Msg::Synced`]: the sync in flight returned. Its work is answered, then the next sync
    /// begins for what waited.
    fn on_synced(&mut self, done: SyncDone) -> Result<(), Fault> {
        let Some(flight) = self.syncing.take() else {
            return Err(Fault::from(
                "the WAL syncer returned a sync none was in flight for".to_owned(),
            ));
        };
        self.synced(done, flight.after)?;
        if self.syncing.is_none() && !self.sync_next.is_empty() {
            let next = std::mem::take(&mut self.sync_next);
            self.start_sync(next)?;
        }
        Ok(())
    }

    /// Finish one sync: the durable marks move ([`RocksEngine::finish_sync`]), then each of
    /// `after` is answered with its own prefixes, in order.
    fn synced(&mut self, done: SyncDone, after: Vec<AfterSync>) -> Result<(), Fault> {
        let SyncDone {
            sync,
            flushed,
            millis: took,
        } = done;
        let ok = flushed.is_ok();
        let result = self.engine.finish_sync(sync, flushed);
        if took > SYNC_SLOW_WARN_MILLIS {
            tracing::warn!(
                node = self.node.0,
                millis = took,
                ok,
                slow_ms = SYNC_SLOW_WARN_MILLIS,
                stuck_ms = self.sync_stuck_millis,
                "wal_sync_slow"
            );
        } else if took > SLOW_STEP_MILLIS {
            tracing::info!(node = self.node.0, millis = took, ok, "wal_sync_slow");
        }
        let mut at = 0;
        for item in after {
            let count = item.captured().len();
            let flushed = |ticket| match &result {
                Ok(durable) => StorageEvent::Flushed {
                    ticket,
                    durable: durable[at..at + count].to_vec(),
                },
                Err(fault) => StorageEvent::FlushFailed {
                    ticket,
                    fault: *fault,
                },
            };
            match item {
                AfterSync::Duty { ticket, .. } => {
                    let kind = flushed(ticket);
                    self.push(FLUSH_SITE, EventKind::Storage(kind), false, None);
                }
                AfterSync::Flush { ticket, site, .. } => {
                    let kind = flushed(ticket);
                    self.push(site, EventKind::Storage(kind), false, None);
                }
                AfterSync::Revocation {
                    partition,
                    epoch,
                    site,
                } => {
                    if let Err(fault) = &result {
                        tracing::error!(
                            node = self.node.0,
                            partition = partition.0,
                            epoch = epoch.0,
                            ?fault,
                            "persist_epoch_revocation_failed"
                        );
                        return Err(Fault::from(format!(
                            "persist epoch {} revocation of partition {}: {fault:?}",
                            epoch.0, partition.0
                        )));
                    }
                    tracing::info!(
                        node = self.node.0,
                        partition = partition.0,
                        epoch = epoch.0,
                        "epoch_revocation_persisted"
                    );
                    let kind = EventKind::Kernel(KernelEvent::Authority(
                        AuthorityEvent::EpochRevocationPersisted { partition, epoch },
                    ));
                    self.push(site, kind, true, None);
                }
                AfterSync::Link {
                    partition,
                    generation,
                    started,
                } => {
                    let waiting = self
                        .link_pending
                        .remove(&(partition, generation))
                        .unwrap_or_default();
                    if let Err(fault) = &result {
                        return Err(Fault::from(format!(
                            "sync the link of p{} g{}: {fault:?}",
                            partition.0, generation.0
                        )));
                    }
                    tracing::info!(
                        node = self.node.0,
                        partition = partition.0,
                        generation = generation.0,
                        millis = millis(started),
                        acquires = waiting.len(),
                        "link_synced"
                    );
                    for (landed, site) in waiting {
                        self.schedule_acquire(&landed, site);
                    }
                }
                AfterSync::Answer {
                    reply,
                    copy,
                    post_commit,
                    captured: [capture],
                } => {
                    if let Some(answer) =
                        self.sync_answer(capture, copy, post_commit, result.is_ok())
                    {
                        self.send_answer(reply, capture.partition, answer);
                    }
                }
            }
            at += count;
        }
        Ok(())
    }

    /// F4 (A-R317): a sync that returns after the node faulted is finished, so the engine counts
    /// no sync in flight and a later stop finds none to wait for (critic-f4 A2: before this, the
    /// stop logged a false `sync_lost_at_stop`). What waited on it is dropped: a faulted node
    /// answers nothing, and a reopen recovers from disk.
    fn finish_sync_after_fault(&mut self, done: SyncDone) {
        let Some(flight) = self.syncing.take() else {
            tracing::error!(node = self.node.0, "synced_with_none_in_flight_after_fault");
            return;
        };
        let SyncDone {
            sync,
            flushed,
            millis: took,
        } = done;
        let ok = flushed.is_ok();
        let finished = self.engine.finish_sync(sync, flushed).is_ok();
        tracing::info!(
            node = self.node.0,
            millis = took,
            ok,
            finished,
            dropped = flight.after.len() + self.sync_next.len(),
            "sync_finished_after_fault"
        );
        self.sync_next.clear();
    }

    /// F4 (A-R317): at stop, once the syncer has returned, finish the sync it was running, so
    /// the engine raises its durable marks and counts no sync in flight before the final marks.
    /// What waited on it is dropped: the node is stopping, and a reopen recovers from disk.
    /// The syncer sends [`Msg::Synced`] before it exits, so a missing one is a fault.
    fn finish_sync_at_stop(&mut self, rx: &Receiver<Msg>) {
        let Some(flight) = self.syncing.take() else {
            return;
        };
        let done = rx.try_iter().find_map(|msg| match msg {
            Msg::Synced(done) => Some(done),
            _ => None,
        });
        let Some(SyncDone {
            sync,
            flushed,
            millis: took,
        }) = done
        else {
            tracing::error!(node = self.node.0, "sync_lost_at_stop");
            self.set_fault(Fault::from(
                "the WAL syncer stopped without returning its sync".to_owned(),
            ));
            return;
        };
        let ok = flushed.is_ok();
        let result = self.engine.finish_sync(sync, flushed);
        tracing::info!(
            node = self.node.0,
            millis = took,
            ok,
            dropped = flight.after.len() + self.sync_next.len(),
            "sync_finished_at_stop"
        );
        if let Err(fault) = result {
            self.set_fault(Fault::from(format!(
                "the WAL sync in flight at stop failed: {fault:?}"
            )));
        }
    }

    // ------------------------------------------------------------------ barriers (#90)

    /// Start one barrier, or answer why it cannot start. Nothing here waits.
    fn start_barrier(
        &mut self,
        partition: PartitionId,
        generation: Generation,
        through: Seq,
        remaining_millis: u64,
        reply: Sender<Answer>,
    ) {
        match self.barrier_copies(partition, generation, through) {
            Err(error) => {
                tracing::info!(
                    node = self.node.0,
                    partition = partition.0,
                    generation = generation.0,
                    through = through.0,
                    kind = ?error.kind,
                    "durable_barrier_refused"
                );
                // A refusal for a grant that ran out names the new owner once this node has read
                // it, as a write's does, so `Db` re-reads the route either way.
                let refused = Answer::Error {
                    error,
                    request: None,
                };
                let _ = reply.send(self.redirect(partition, refused));
            }
            Ok((owed, lineage)) => {
                let barrier = self.next_barrier;
                self.next_barrier += 1;
                self.barriers.insert(
                    barrier,
                    Barrier {
                        partition,
                        generation,
                        lineage,
                        through,
                        deadline: self.clock.now().plus_millis(remaining_millis),
                        started: Instant::now(),
                        copies: owed.len(),
                        owed,
                        asked: BTreeSet::new(),
                        withheld: false,
                        reply,
                    },
                );
                tracing::info!(
                    node = self.node.0,
                    partition = partition.0,
                    generation = generation.0,
                    through = through.0,
                    barrier,
                    "durable_barrier_started"
                );
                // Now, not at the next duty: a copy that has already applied it is asked in the
                // step that took the call.
                self.barrier_duty(self.clock.now());
            }
        }
    }

    /// The regular copies a barrier at `(generation, through)` must hear from, and the lineage it
    /// runs under, or why it is refused. Every primary and regular secondary pinned now: not a
    /// majority and not "live" copies, because losing the copies that were proved leaves the one
    /// that was not.
    fn barrier_copies(
        &self,
        partition: PartitionId,
        generation: Generation,
        through: Seq,
    ) -> Result<(BTreeMap<CopyId, NodeId>, Lineage), ApiError> {
        let Some(primary) = self.replication.primary(self.node, partition) else {
            let mut error = ApiError::from_kernel(&RdbError::NotPrimary {
                partition,
                hint: self.owner_after_fence.get(&partition).copied().flatten(),
            });
            error.detail = format!(
                "node {} is not the primary of partition {}",
                self.node.0, partition.0
            );
            return Err(error);
        };
        let tracker = primary.tracker();
        // The tracker, not `committed`: `land` inserts `committed` with no generation check,
        // so a late `Landed` can lower it.
        let current = tracker.lineage().generation;
        if generation != current {
            return Err(barrier_generation_changed(generation, current));
        }
        // PR #104 review: a promote that drops this node leaves its primary tracker here, at the
        // old generation and fenced. A1's verdict is the one a write gets, so the refusal is too:
        // `LEASE_EXPIRED`, or `NOT_PRIMARY` naming the new owner once this node has read it
        // (`Self::redirect`). `Db` re-reads the route on both, so a retry leaves this node.
        let lineage = tracker.lineage();
        if let Verdict::Deny(reason) =
            self.authority
                .may_admit_at(lineage, self.clock.now(), &self.budgets)
        {
            let mut refused = crate::db::refused_read(reason.client_error_kind(Boundary::PreApply));
            refused.detail = format!(
                "node {} may not answer for partition {} now ({reason:?}); no barrier was started",
                self.node.0, partition.0
            );
            refused.no_mutation = true;
            return Err(refused);
        }
        if self.committed.get(&partition).is_some_and(|committed| {
            // `committed` can be stale (above): only the current generation's mode counts.
            committed.new_generation == current && committed.mode == PartitionMode::ReadOnly
        }) {
            return Err(ApiError::from_kernel(&RdbError::RecoveryReadOnly {
                partition,
                generation,
            }));
        }
        if through > tracker.head() {
            return Err(ApiError::invalid(format!(
                "seq {} is above what partition {} has applied here ({}): no such write was \
                 published here",
                through.0,
                partition.0,
                tracker.head().0
            )));
        }
        if self.barriers.len() >= MAX_BARRIERS {
            return Err(ApiError::from_kernel(&RdbError::Overloaded { partition }));
        }
        let owed = tracker
            .config()
            .members
            .iter()
            .filter(|member| member.role != ReplicaRole::Shadow)
            .map(|member| (member.copy, member.node))
            .collect();
        Ok((owed, lineage))
    }

    /// Ask every owed copy that has applied its barrier's position, and time out the barriers
    /// past their deadline.
    fn barrier_duty(&mut self, now: Tick) {
        let mut expired = Vec::new();
        let mut asks = Vec::new();
        let mut proved = Vec::new();
        for (id, barrier) in &mut self.barriers {
            if barrier.deadline <= now {
                expired.push(*id);
                continue;
            }
            if barrier.owed.is_empty() {
                proved.push(*id);
                continue;
            }
            let Some(primary) = self.replication.primary(self.node, barrier.partition) else {
                continue;
            };
            let tracker = primary.tracker();
            if tracker.lineage().generation != barrier.generation {
                continue;
            }
            for (copy, node) in &barrier.owed {
                let applied = tracker
                    .peer(*copy)
                    .is_some_and(|peer| peer.progress.buffered_applied.0 >= barrier.through.0);
                if applied && barrier.asked.insert(*copy) {
                    let site = Site {
                        partition: barrier.partition,
                        correlation: CorrelationId(*id),
                    };
                    let ask = PeerAsk::DurableThrough {
                        copy: *copy,
                        through: barrier.through,
                        generation: barrier.generation,
                        barrier: *id,
                    };
                    asks.push((*node, site, ask));
                }
            }
        }
        for (node, site, ask) in asks {
            self.ask(node, site, ask);
        }
        self.answer_own_asks();
        for id in proved {
            self.finish_barrier(id);
        }
        for id in expired {
            let Some(barrier) = self.barriers.remove(&id) else {
                continue;
            };
            let owed = barrier
                .owed
                .iter()
                .map(|(copy, node)| format!("copy {} on node {}", copy.0, node.0))
                .collect::<Vec<_>>()
                .join(", ");
            tracing::warn!(
                node = self.node.0,
                partition = barrier.partition.0,
                generation = barrier.generation.0,
                through = barrier.through.0,
                millis = millis(barrier.started),
                owed = owed.as_str(),
                "durable_barrier_unconfirmed"
            );
            let detail = if barrier.owed.is_empty() {
                format!(
                    "generation {} seq {} of partition {} not confirmed in time: every regular \
                     copy proved it, but node {}'s grant stopped admitting before it could answer, \
                     and a newer owner may have replaced it; read back",
                    barrier.generation.0, barrier.through.0, barrier.partition.0, self.node.0
                )
            } else {
                format!(
                    "generation {} seq {} of partition {} not proved durable in time; still owed: \
                     {owed}",
                    barrier.generation.0, barrier.through.0, barrier.partition.0
                )
            };
            let _ = barrier.reply.send(Answer::Error {
                error: ApiError::new(ErrorKind::DurabilityUnconfirmed, detail),
                request: None,
            });
        }
    }

    /// At a copy: prove `proof` to `asker`, or stay silent. A copy that may not answer sends
    /// nothing, and the barrier ends in its timeout.
    fn durable_through(&mut self, partition: PartitionId, asker: NodeId, proof: BarrierProof) {
        if let Some(reason) = self.durable_refused(partition, proof.generation) {
            tracing::info!(
                node = self.node.0,
                partition = partition.0,
                copy = proof.copy.0,
                generation = proof.generation.0,
                through = proof.through.0,
                reason,
                "durable_through_refused"
            );
            return;
        }
        if self.engine.durable(partition, proof.generation).0 >= proof.through.0 {
            tracing::info!(
                node = self.node.0,
                partition = partition.0,
                through = proof.through.0,
                "durable_through_fast"
            );
            self.send_proof(partition, asker, proof);
            return;
        }
        let requested = self.request_sync(AfterSync::Answer {
            reply: Reply::Barrier { asker, proof },
            copy: proof.copy,
            post_commit: false,
            captured: [CapturedPrefix {
                partition,
                generation: proof.generation,
                through: AppliedSeq(proof.through.0),
            }],
        });
        if let Err(fault) = requested {
            self.set_fault(fault);
        }
    }

    /// Why this node may not speak for its copy at `generation`, or `None`. A sealed copy has
    /// told a recovery its head; a restarted one holds no copy until a catch-up restores a
    /// dormant receiver; neither may add to a barrier that a recovery has overtaken.
    fn durable_refused(
        &self,
        partition: PartitionId,
        generation: Generation,
    ) -> Option<&'static str> {
        if let Some(primary) = self.replication.primary(self.node, partition) {
            return (primary.tracker().lineage().generation != generation)
                .then_some("primary_at_another_generation");
        }
        let Some(receiver) = self.replication.receiver(self.node, partition) else {
            return Some("no_copy");
        };
        if receiver.is_dormant() {
            Some("dormant")
        } else if receiver.retired() {
            Some("retired")
        } else if receiver.sealed() {
            Some("sealed")
        } else if receiver.lineage().generation != generation {
            Some("receiver_at_another_generation")
        } else {
            None
        }
    }

    fn send_proof(&mut self, partition: PartitionId, asker: NodeId, proof: BarrierProof) {
        tracing::info!(
            node = self.node.0,
            partition = partition.0,
            copy = proof.copy.0,
            generation = proof.generation.0,
            through = proof.through.0,
            barrier = proof.barrier,
            "durable_through_proved"
        );
        if asker == self.node {
            self.durable_proved(proof);
            return;
        }
        let msg = Msg::DurableProved {
            partition,
            barrier: proof.barrier,
            copy: proof.copy,
            generation: proof.generation,
            through: proof.through,
        };
        if let Err(fault) = self.links.send(self.node, asker, msg) {
            tracing::warn!(
                node = self.node.0,
                asker = asker.0,
                ?fault,
                "durable_proof_unreachable"
            );
        }
    }

    /// At the primary: credit one proof, and answer the barrier when none is owed.
    fn durable_proved(&mut self, proof: BarrierProof) {
        let Some(barrier) = self.barriers.get_mut(&proof.barrier) else {
            tracing::debug!(
                node = self.node.0,
                barrier = proof.barrier,
                "durable_proof_for_no_barrier"
            );
            return;
        };
        if proof.partition != barrier.partition
            || proof.generation != barrier.generation
            || proof.through < barrier.through
        {
            tracing::warn!(
                node = self.node.0,
                barrier = proof.barrier,
                copy = proof.copy.0,
                generation = proof.generation.0,
                through = proof.through.0,
                "durable_proof_not_credited"
            );
            return;
        }
        barrier.owed.remove(&proof.copy);
        if barrier.owed.is_empty() {
            self.finish_barrier(proof.barrier);
        }
    }

    /// Answer `Ok` for barrier `id`, whose every copy has proved it, only while A1 still admits
    /// its lineage (PR #104 review). A promote commits a newer generation only after this node's
    /// grant is proved expired (`admin::promote_looked` step 5), and from that point A1 admits
    /// nothing here, so a genuine proof delayed past the commit cannot give `Ok`. Withheld, the
    /// barrier waits for A1 to admit again ([`Self::barrier_duty`] retries), for a newer
    /// generation ([`Self::end_barriers_below`]), or for its timeout.
    fn finish_barrier(&mut self, id: u64) {
        let Some(barrier) = self.barriers.get_mut(&id) else {
            return;
        };
        if let Verdict::Deny(reason) =
            self.authority
                .may_admit_at(barrier.lineage, self.clock.now(), &self.budgets)
        {
            if !barrier.withheld {
                barrier.withheld = true;
                tracing::warn!(
                    node = self.node.0,
                    partition = barrier.partition.0,
                    generation = barrier.generation.0,
                    through = barrier.through.0,
                    barrier = id,
                    ?reason,
                    "durable_barrier_withheld"
                );
            }
            return;
        }
        let Some(barrier) = self.barriers.remove(&id) else {
            return;
        };
        tracing::info!(
            node = self.node.0,
            partition = barrier.partition.0,
            generation = barrier.generation.0,
            through = barrier.through.0,
            millis = millis(barrier.started),
            copies = barrier.copies,
            "durable_barrier"
        );
        let _ = barrier.reply.send(Answer::Durable);
    }

    /// A generation at or above `new` serves `partition` now: every barrier below it ends in
    /// `GENERATION_CHANGED`. Below, not different: a late `Recovered` for an older generation
    /// must not end a newer barrier.
    fn end_barriers_below(&mut self, partition: PartitionId, new: Generation) {
        let ended: Vec<u64> = self
            .barriers
            .iter()
            .filter(|(_, barrier)| barrier.partition == partition && barrier.generation < new)
            .map(|(id, _)| *id)
            .collect();
        for id in ended {
            let Some(barrier) = self.barriers.remove(&id) else {
                continue;
            };
            tracing::info!(
                node = self.node.0,
                partition = partition.0,
                generation = barrier.generation.0,
                new = new.0,
                through = barrier.through.0,
                millis = millis(barrier.started),
                "durable_barrier_generation_changed"
            );
            let _ = barrier.reply.send(Answer::Error {
                error: barrier_generation_changed(barrier.generation, new),
                request: None,
            });
        }
    }

    /// F4 (A-R317): a sync in flight past [`Self::sync_stuck_millis`] is a stuck disk. The
    /// node faults, as any host fault does: it runs nothing more, so A1 renews no more, and the
    /// grant lapses for another node to take over. `true` when it faulted.
    ///
    /// Issue #109: one in flight past [`SYNC_SLOW_WARN_MILLIS`] but not past the stuck limit is
    /// slow, not yet stuck. It is logged once at Warn and costs nothing else: it credits nothing
    /// until it returns, and L1 pauses admission on unsafe age meanwhile.
    fn stuck_sync(&mut self) -> bool {
        let Some(flight) = &self.syncing else {
            return false;
        };
        let held = millis(flight.started);
        self.stuck_sync_held(held)
    }

    /// [`Self::stuck_sync`] for a sync in flight `held` ms: the watchdog's rule on a given
    /// age, so a row can hold its boundaries to the millisecond. `false` with none in flight.
    fn stuck_sync_held(&mut self, held: u64) -> bool {
        let stuck_ms = self.sync_stuck_millis;
        let Some(flight) = &mut self.syncing else {
            return false;
        };
        if held <= stuck_ms {
            if held > SYNC_SLOW_WARN_MILLIS && !flight.warned {
                flight.warned = true;
                tracing::warn!(
                    node = self.node.0,
                    held_ms = held,
                    slow_ms = SYNC_SLOW_WARN_MILLIS,
                    stuck_ms,
                    "wal_sync_slow_in_flight"
                );
            }
            return false;
        }
        tracing::error!(
            node = self.node.0,
            held_ms = held,
            stuck_ms = self.sync_stuck_millis,
            "wal_sync_stuck"
        );
        self.set_fault(Fault::from(format!(
            "WAL sync in flight for {held} ms, past the {} ms stuck limit",
            self.sync_stuck_millis
        )));
        true
    }

    /// How long until [`Self::stuck_sync`] next has something to do for the sync in flight:
    /// warn it is slow, then fault it as stuck. `None` when none is in flight.
    fn until_stuck(&self) -> Option<Duration> {
        let flight = self.syncing.as_ref()?;
        self.until_stuck_after(flight.started.elapsed())
    }

    /// [`Self::until_stuck`] for a sync in flight `elapsed`: the wake rule on a given age, so a
    /// row can check the interval exactly. `None` when none is in flight.
    fn until_stuck_after(&self, elapsed: Duration) -> Option<Duration> {
        self.syncing.as_ref().map(|flight| {
            let next = if flight.warned || SYNC_SLOW_WARN_MILLIS >= self.sync_stuck_millis {
                self.sync_stuck_millis
            } else {
                SYNC_SLOW_WARN_MILLIS
            };
            Duration::from_millis(next.saturating_add(1)).saturating_sub(elapsed)
        })
    }

    /// The trim duty (achieveai/rDB#34; ADR-rdb-0004 §4): per partition, the published writes
    /// at least [`Budgets::dedup_retention_millis`] old go from T1's dedup index and P1's status
    /// index together, as one `DedupTrim` and one `StatusTrim` with the same `below`: the
    /// last aged seq plus one, so no younger entry goes. A write ages from its publish, never
    /// its commit, so a write still held unpublished is never trimmed. A sweep, not a waiter.
    ///
    /// D6 (A-R170 D, A-R172): what a trim drops from memory is deleted on disk too, so a reopen
    /// does not seed it again. The delete runs at most once per [`trim_delete_period`], with
    /// the latest floor; a reopen may seed what the trims since the last delete dropped.
    ///
    /// A-R183 (S1-6): a coarse copy of the publish times outlives the process as publish marks
    /// ([`Self::mark_duty`]), and a reopen ages what they cover from its publish
    /// ([`Self::restore_marks`]). The rest of what a reopen seeds is aged from the landing:
    /// [`Self::retire_duty`] retires every older generation one retention after this node
    /// landed the new one (A-R170 A). A fault in any delete or mark write fails the node.
    ///
    /// Ticks are the wall clock sampled once per process ([`HostClock`]). A forward step of the
    /// wall clock between a quit and a reopen shortens a restored mark's window by the step,
    /// less `clock_error_millis` (critic-d6b; the same assumption as the heal's guard 2).
    fn trim_duty(&mut self, now: Tick) -> Result<(), Fault> {
        self.trim_aged(now, "trim");
        self.trim_delete_duty(now)?;
        self.mark_duty(
            now,
            trim_delete_period(self.budgets.dedup_retention_millis),
            "marks",
            false,
        )?;
        self.retire_duty(now)
    }

    /// The trim duty's sweep in memory: per partition and generation, oldest first, the
    /// `published_at` entries at least a retention old go, as one `DedupTrim` and one
    /// `StatusTrim` below the last of them plus one, and that floor is kept for the delete. It
    /// moves to the next generation only once a whole generation has aged, and stops at the
    /// first entry that has not (PR #60 review F2: a restore holding several generations
    /// trims them all at once). `kind` names the `host_duty` line.
    fn trim_aged(&mut self, now: Tick, kind: &'static str) {
        let retention = self.budgets.dedup_retention_millis;
        let mut trims = Vec::new();
        for (partition, published) in &mut self.published_at {
            while let Some(&(generation, _, _)) = published.front() {
                let mut last: Option<(Seq, Tick)> = None;
                while let Some(&(g, seq, at)) = published.front() {
                    if g != generation || at.plus_millis(retention) > now {
                        break;
                    }
                    last = Some((seq, at));
                    published.pop_front();
                }
                let Some((last, at)) = last else {
                    break;
                };
                trims.push((*partition, generation, Seq(last.0 + 1), at));
            }
        }
        for (partition, generation, below, at) in trims {
            tracing::info!(
                node = self.node.0,
                kind,
                partition = partition.0,
                generation = generation.0,
                below = below.0,
                retention_ms = retention,
                "host_duty"
            );
            let site = Site {
                partition,
                correlation: CorrelationId::default(),
            };
            self.push(
                site,
                EventKind::Kernel(KernelEvent::DedupTrim { generation, below }),
                false,
                None,
            );
            self.push(
                site,
                EventKind::Kernel(KernelEvent::StatusTrim { generation, below }),
                false,
                None,
            );
            self.trims_sent += 1;
            self.trim_floors
                .insert((partition, generation), (below, at));
        }
    }

    /// A-R183 (S1-6, critic-d6b): durable publish marks. A mark `(generation, seq, tick)` is a
    /// `published_at` entry copied verbatim, so every seq of `generation` up to `seq` was
    /// published by `tick` (C1). At most [`PUBLISH_MARKS`] plus the newest of each generation
    /// ([`sample_marks`]), plus one per floor trimmed but not yet deleted on disk, whose rows
    /// would otherwise lose their mark until the delete. Checked at most once per
    /// `period` (the trim duty passes [`trim_delete_period`]; a clean stop passes 0, A-R186)
    /// and written, synced,
    /// only when they changed (C2), and only for a partition whose marks this process has
    /// restored. A lost or late write only frees less. Only the owner publishes, so the other
    /// copies write none and keep the landing plus the retention (C7). `kind` names the
    /// `host_duty` line.
    ///
    /// F4 (A-R317): the periodic duty stages its write, unsynced, and the syncer's next sync
    /// makes it durable, so this thread never waits on an fsync for marks. `synced` writes them
    /// synced instead: the clean stop does, once its syncer has stopped.
    fn mark_duty(
        &mut self,
        now: Tick,
        period: u64,
        kind: &'static str,
        synced: bool,
    ) -> Result<(), Fault> {
        let mut due = Vec::new();
        for partition in &self.marks_restored {
            let last = self.marks_written.get(partition);
            if last.is_some_and(|(at, _)| at.plus_millis(period) > now) {
                continue;
            }
            // Trimmed but not yet deleted rows are still on disk, so they keep a mark: their
            // floor's last seq, at its publish tick (lead k205).
            let mut marks: Vec<Mark> = self
                .trim_floors
                .range((*partition, Generation(0))..=(*partition, Generation(u64::MAX)))
                .map(|(&(_, generation), &(below, at))| (generation, Seq(below.0 - 1), at))
                .collect();
            marks.extend(
                self.published_at
                    .get(partition)
                    .map(sample_marks)
                    .unwrap_or_default(),
            );
            let changed = last.is_none_or(|(_, written)| *written != marks);
            due.push((*partition, marks, changed));
        }
        for (partition, marks, changed) in due {
            if changed {
                #[cfg(test)]
                if kind == "final_marks" {
                    std::thread::sleep(self.step_pause);
                }
                let marks_now = publish_marks(&marks);
                if synced {
                    self.engine.put_publish_marks(partition, &marks_now)
                } else {
                    self.engine.stage_publish_marks(partition, &marks_now)
                }
                .map_err(|fault| format!("publish marks of p{}: {fault:?}", partition.0))?;
                tracing::info!(
                    node = self.node.0,
                    kind,
                    partition = partition.0,
                    marks = marks.len(),
                    newest = ?marks.last().map(|(g, seq, at)| (g.0, seq.0, at.0)),
                    period_ms = period,
                    "host_duty"
                );
            }
            self.marks_written.insert(partition, (now, marks));
        }
        Ok(())
    }

    /// A-R183 (S1-6, critic-d6b): at this process's first landing on `partition`, the publish
    /// marks an earlier process left go back to the front of `published_at`, oldest first, so
    /// the trim duty ages what they cover from its publish. Only generations below `serving`,
    /// and only lineages the engine holds, or the durable delete would fault the node (C3).
    /// Each tick gains `clock_error_millis`: it was read on another process's clock (C5). Rows
    /// above the newest mark keep the landing plus the retention ([`Self::retire_duty`]).
    fn restore_marks(&mut self, partition: PartitionId, serving: Generation) -> Result<(), Fault> {
        if !self.marks_restored.insert(partition) {
            return Ok(());
        }
        let read = self
            .engine
            .publish_marks(partition)
            .map_err(|fault| format!("publish marks of p{}: {fault:?}", partition.0))?;
        let read: Vec<Mark> = read
            .into_iter()
            .map(|mark| (mark.generation, mark.seq, mark.tick))
            .collect();
        let held = self.engine.lineages();
        let epsilon = self.budgets.clock_error_millis;
        let mut restored: Vec<Mark> = read
            .iter()
            .filter(|(generation, _, _)| {
                *generation < serving && held.contains(&(partition, *generation))
            })
            .map(|&(generation, seq, at)| (generation, seq, at.plus_millis(epsilon)))
            .collect();
        restored.sort_unstable_by_key(|&(generation, seq, _)| (generation, seq));
        tracing::info!(
            node = self.node.0,
            partition = partition.0,
            serving = serving.0,
            read = read.len(),
            restored = restored.len(),
            newest = ?restored.last().map(|(g, seq, at)| (g.0, seq.0, at.0)),
            "publish_marks_restored"
        );
        let published = self.published_at.entry(partition).or_default();
        for entry in restored.into_iter().rev() {
            published.push_front(entry);
        }
        self.marks_written
            .insert(partition, (self.clock.now(), read));
        // A-R193: what the marks show already aged is trimmed now, before this landing's
        // `Recovered` and so before the host admits, not on the first trim tick up to
        // [`HOST_TRIM_EVERY_MILLIS`] later. T1 and P1 keep a trim that comes before the seed.
        self.trim_aged(self.clock.now(), "pre_trim");
        Ok(())
    }

    /// D6 D: the latest trim floor of each partition and generation, deleted on disk once per
    /// [`trim_delete_period`] at most (A-R172). Local and unreplicated; synced by storage.
    fn trim_delete_duty(&mut self, now: Tick) -> Result<(), Fault> {
        let period = trim_delete_period(self.budgets.dedup_retention_millis);
        let due: Vec<((PartitionId, Generation), Seq)> = self
            .trim_floors
            .iter()
            .filter(|((partition, _), _)| {
                self.trim_deleted_at
                    .get(partition)
                    .is_none_or(|last| last.plus_millis(period) <= now)
            })
            .map(|(key, &(below, _))| (*key, below))
            .collect();
        for ((partition, generation), below) in due {
            self.trim_floors.remove(&(partition, generation));
            self.trim_deleted_at.insert(partition, now);
            // F4 (A-R317): staged; the syncer's next sync makes it durable. A crash before then
            // may reseed it, as a reopen already may for every trim since the last delete.
            let deleted = self
                .engine
                .stage_dedup_trimmed(partition, generation, below)
                .map_err(|fault| {
                    format!(
                        "dedup trim delete of p{} g{} below {}: {fault:?}",
                        partition.0, generation.0, below.0
                    )
                })?;
            self.trim_deletes += 1;
            tracing::info!(
                node = self.node.0,
                kind = "trim_delete",
                partition = partition.0,
                generation = generation.0,
                below = below.0,
                deleted,
                period_ms = period,
                "host_duty"
            );
        }
        Ok(())
    }

    /// D6 A (A-R170, critic-d6 C1 and critic-f5 C6): one retention after this node landed a
    /// committed generation `g`, every older generation whose Dedup rows it holds retires. T1
    /// and P1 drop them (`RetireGeneration`), and storage deletes them at every level `g` reads
    /// (`delete_dedup_below`, `end` = the newest retired generation plus one, never `g`).
    ///
    /// The generations are read from disk, never from what this node landed: a copy can hold a
    /// generation it never landed (a missed link, A-R177). A generation this node did not
    /// inherit retires nothing here; a later landing it does hold covers it.
    fn retire_duty(&mut self, now: Tick) -> Result<(), Fault> {
        let due: Vec<(PartitionId, Generation)> = self
            .retire_due
            .iter()
            .filter(|(_, at)| **at <= now)
            .map(|(key, _)| *key)
            .collect();
        for (partition, serving) in due {
            self.retire_due.remove(&(partition, serving));
            if !self.engine.lineages().contains(&(partition, serving)) {
                tracing::info!(
                    node = self.node.0,
                    partition = partition.0,
                    serving = serving.0,
                    "dedup_retire_not_held"
                );
                continue;
            }
            let retired = self.dedup_generations_below(partition, serving)?;
            let Some(newest) = retired.last().copied() else {
                continue;
            };
            let site = Site {
                partition,
                correlation: CorrelationId::default(),
            };
            for generation in &retired {
                self.push(
                    site,
                    EventKind::Kernel(KernelEvent::RetireGeneration {
                        generation: *generation,
                    }),
                    false,
                    None,
                );
            }
            self.engine
                .delete_dedup_below(partition, serving, &(newest.0 + 1).to_be_bytes())
                .map_err(|fault| {
                    format!(
                        "dedup retire delete of p{} g{} through g{}: {fault:?}",
                        partition.0, serving.0, newest.0
                    )
                })?;
            tracing::info!(
                node = self.node.0,
                kind = "retire",
                partition = partition.0,
                serving = serving.0,
                retired = ?retired.iter().map(|g| g.0).collect::<Vec<_>>(),
                "host_duty"
            );
        }
        Ok(())
    }

    /// The generations below `serving` that hold a Dedup row lineage `(partition, serving)`
    /// reads, oldest first. A `dedup_key` leads with its generation, so one seek finds each.
    fn dedup_generations_below(
        &self,
        partition: PartitionId,
        serving: Generation,
    ) -> Result<Vec<Generation>, Fault> {
        let view = self
            .engine
            .snapshot(partition, serving, STEP_VIEW)
            .map_err(|fault| {
                format!("retire view of p{} g{}: {fault:?}", partition.0, serving.0)
            })?;
        let mut found = Vec::new();
        let mut from = 0_u64.to_be_bytes().to_vec();
        while let Some((key, _)) = view.scan(Namespace::Dedup, &from, 1).into_iter().next() {
            let Some(generation) = key
                .get(..8)
                .and_then(|head| <[u8; 8]>::try_from(head).ok())
                .map(u64::from_be_bytes)
            else {
                return Err(Fault::from(format!(
                    "retire scan of p{} g{}: a dedup key of {} bytes",
                    partition.0,
                    serving.0,
                    key.len()
                )));
            };
            if generation >= serving.0 {
                break;
            }
            found.push(Generation(generation));
            from = (generation + 1).to_be_bytes().to_vec();
        }
        view_whole(&view, "retire scan")?;
        Ok(found)
    }

    /// A kernel refusal for its caller. An `OVERLOADED` from a full dedup index (admission check
    /// 9) also says when the trim duty can first free room, as a "not before" hint
    /// ([`ApiError::with_retry_after`]; A-R183). Its kind and retry rule stay the kernel's:
    /// `BoundedJitter` promises safety, not timing.
    fn refusal(&self, partition: PartitionId, error: &RdbError) -> ApiError {
        let refused = ApiError::from_kernel(error);
        if matches!(error, RdbError::RecoveryReadOnly { .. }) {
            return self.named_read_only(partition, refused);
        }
        if !matches!(error, RdbError::Overloaded { .. }) {
            return refused;
        }
        let full = self
            .transaction
            .kernel(self.node, partition)
            .is_some_and(|kernel| {
                let unanswered = kernel.queue_len() + usize::from(kernel.inflight().is_some());
                kernel.dedup().len() + unanswered >= kernel.limits().dedup_cap
            });
        match full.then(|| self.cap_frees_in(partition, self.clock.now())) {
            Some(Some(after)) => refused.with_retry_after(after),
            _ => refused,
        }
    }

    /// A read-only refusal's detail, with the copies a held repair names and the step this owner
    /// can actually give (#79 S4d), when that is why it stays read-only. Issue #61 (design N3):
    /// else, while this owner rebuilds a copy from a snapshot, the copy and the transfer's
    /// progress, [`crate::db::error::REBUILDING_STEP`], and a "not before" poll hint of
    /// [`REBUILD_RETRY_HINT`], which is not an estimate. Unchanged otherwise.
    fn named_read_only(&self, partition: PartitionId, mut refused: ApiError) -> ApiError {
        let Some(holds) = self.tail_holds.get(&partition) else {
            return self.rebuilding_read_only(partition, refused);
        };
        let named = holds
            .iter()
            .map(|hold| {
                let (copy, node) = (hold.copy.0, hold.node.0);
                let (head, base) = (hold.refused.head.0, hold.refused.base.0);
                if hold.refused.reason == "interrupted_copy" {
                    format!(
                        "copy {copy} on node {node} holds an interrupted copy ({})",
                        hold.refused.reason
                    )
                } else {
                    format!(
                        "copy {copy} on node {node} holds seqs {}..={head} past cutoff {base} ({})",
                        base + 1,
                        hold.refused.reason
                    )
                }
            })
            .collect::<Vec<_>>()
            .join(", ");
        // Issue #105 unit 2 (design section 8.3): the step depends on whether every tail named
        // can come back on its own.
        let adoptable = holds
            .iter()
            .all(|hold| hold.refused.adoption.is_adoptable());
        let step = match (adoptable, refused.no_mutation) {
            (true, true) => crate::db::error::TAIL_ADOPTABLE_NEW_WRITE,
            (true, false) => crate::db::error::TAIL_ADOPTABLE_RESEND,
            (false, true) => crate::db::error::TAIL_HELD_NEW_WRITE,
            (false, false) => crate::db::error::TAIL_HELD_RESEND,
        };
        refused.detail = format!("{}: {named}; {step}", refused.detail);
        refused
    }

    /// [`Self::named_read_only`]'s rebuild arm (issue #61, design N3): the first transfer this
    /// node serves for `partition`, by copy, named with its progress. Unchanged with none.
    fn rebuilding_read_only(&self, partition: PartitionId, mut refused: ApiError) -> ApiError {
        let Some(((_, copy), transfer)) = self
            .transfers
            .range((partition, CopyId(0))..)
            .find(|((at, _), _)| *at == partition)
        else {
            return self.caught_up_read_only(partition, refused);
        };
        let millis = transfer.opened.millis_until(self.clock.now());
        refused.detail = format!(
            "{}: copy {} on node {} is being rebuilt from a snapshot: {} entries ({:.1} MiB) sent \
             in {}.{} s; writes resume when it is caught up",
            refused.detail,
            copy.0,
            transfer.node.0,
            transfer.pulled,
            transfer.bytes as f64 / f64::from(1u32 << 20),
            millis / 1000,
            (millis % 1000) / 100,
        );
        let mut refused = refused.with_retry_after(REBUILD_RETRY_HINT);
        refused.detail = format!("{}; {}", refused.detail, crate::db::error::REBUILDING_STEP);
        refused
    }

    /// [`Self::rebuilding_read_only`] once the transfer has ended (issue #61 R26): a copy the
    /// `ReadOnly` commit left outside is caught up, and writes wait for the owner's re-plan with
    /// it ([`Self::repair_on_caught_up`]). Unchanged when none is, or for an older commit.
    fn caught_up_read_only(&self, partition: PartitionId, mut refused: ApiError) -> ApiError {
        let current = self
            .committed
            .get(&partition)
            .map(|committed| committed.new_generation);
        let Some((_, copy, node)) = self
            .caught_up_outside
            .get(&partition)
            .filter(|(generation, _, _)| Some(*generation) == current)
        else {
            return refused;
        };
        refused.detail = format!(
            "{}: copy {} on node {} is caught up; writes resume when the owner re-plans with it",
            refused.detail, copy.0, node.0,
        );
        let mut refused = refused.with_retry_after(REBUILD_RETRY_HINT);
        refused.detail = format!("{}; {}", refused.detail, crate::db::error::REBUILDING_STEP);
        refused
    }

    /// A-R399 (tester-final D3): a fenced node whose after-fence read of `partitions/{p}` named
    /// another owner refuses a client `NOT_PRIMARY` with that owner as the hint, where it would
    /// have refused `LEASE_EXPIRED`, so an app routed here re-reads the owner and leaves. Only
    /// the refusal changes: an answer that is not a `LEASE_EXPIRED` refusal provably mutating
    /// nothing, a node not fenced, a read not answered yet, or one naming this node or no one
    /// goes out as it came. A1 is never told; nothing is admitted or made durable here.
    fn redirect(&self, partition: PartitionId, answer: Answer) -> Answer {
        let expired = match &answer {
            Answer::Error { error, .. } => {
                error.kind == ErrorKind::LeaseExpired && error.no_mutation
            }
            Answer::Read { outcome, .. } => {
                *outcome == ReadServiceOutcome::Rejected(ErrorKind::LeaseExpired)
            }
            _ => false,
        };
        if !expired || fence_of(self.authority.state()).is_none() {
            return answer;
        }
        let Some(Some(owner)) = self.owner_after_fence.get(&partition).copied() else {
            return answer;
        };
        if owner == self.node {
            return answer;
        }
        let request = match answer {
            Answer::Error { request, .. } => request,
            _ => None,
        };
        let mut error = ApiError::from_kernel(&RdbError::NotPrimary {
            partition,
            hint: Some(owner),
        });
        error.no_mutation = true;
        error.detail = format!(
            "node {} lost its grant, and partitions/{} names node {} as owner; this send wrote \
             nothing",
            self.node.0, partition.0, owner.0
        );
        Answer::Error { error, request }
    }

    /// A-R183 (critic-d6b candidate 3): how long until the trim duty can first free a dedup
    /// entry of `partition`: the earliest scheduled free, at the trim tick that runs it. A lower
    /// bound, "not before": an admitted write may take the room first.
    ///
    /// A-R187: only an event that frees at least one entry T1 holds counts (A-R209's
    /// [`DedupIndex::holds_through`]; a retired generation holds none). A retire due counts when
    /// this node holds its serving lineage, as [`Self::retire_duty`] requires, and an older
    /// generation on disk still holds an entry. A `published_at` bucket `(g, seq, at)` counts when
    /// `g` holds an entry at or below `seq`; it is trimmed once it and every bucket before it are
    /// a retention old, since [`Self::trim_aged`] pops front first.
    /// `None` when nothing counts: the hint is left out, never invented.
    fn cap_frees_in(&self, partition: PartitionId, now: Tick) -> Option<Duration> {
        let retention = self.budgets.dedup_retention_millis;
        let dedup = self.transaction.kernel(self.node, partition)?.dedup();
        let every = self.trim_every_millis.max(1);
        // The first trim tick at or after `due`.
        let sweep = |due: Tick| {
            let ticks = due.0.saturating_sub(self.next_trim.0).div_ceil(every);
            self.next_trim.plus_millis(ticks.saturating_mul(every))
        };
        let retire = self
            .retire_due
            .iter()
            .filter(|((p, serving), _)| *p == partition && self.retire_frees(*p, *serving, dedup))
            .map(|(_, at)| sweep(*at))
            .min();
        // A sweep pops front first, so a bucket waits for every bucket before it.
        let mut runs = self.next_trim;
        let aged = self
            .published_at
            .get(&partition)
            .into_iter()
            .flatten()
            .find_map(|&(generation, seq, at)| {
                runs = runs.max(sweep(at.plus_millis(retention)));
                dedup.holds_through(generation, seq).then_some(runs)
            });
        let runs = retire.into_iter().chain(aged).min()?;
        Some(Duration::from_millis(runs.0.saturating_sub(now.0)))
    }

    /// Issue #98: after each step, warn once when `partition`'s dedup index reaches 80% of its
    /// cap (`dedup_cap_high`) and once when it reaches the cap (`dedup_cap_full`), each re-armed
    /// only once the index falls well below its mark ([`dedup_fill`]). Every change to the index
    /// is a T1 step, so watching here sees each one. A node with no T1 instance for the
    /// partition holds no index, and its marks are re-armed. Fields: the fill and the cap, the
    /// retention, and when the trim duty can first free an entry (`frees_in_ms`, absent when no
    /// time is known: the same "not before" an `OVERLOADED` carries).
    fn watch_dedup_fill(&mut self, partition: PartitionId) {
        let Some(kernel) = self.transaction.kernel(self.node, partition) else {
            self.dedup_fill.remove(&partition);
            return;
        };
        let (len, cap) = (kernel.dedup().len(), kernel.limits().dedup_cap);
        let crossed = self
            .dedup_fill
            .entry(partition)
            .or_default()
            .observe(len, cap);
        for mark in crossed {
            let frees_in_ms = self
                .cap_frees_in(partition, self.clock.now())
                .map(|after| u64::try_from(after.as_millis()).unwrap_or(u64::MAX));
            let retention_ms = self.budgets.dedup_retention_millis;
            match mark {
                Crossed::High => tracing::warn!(
                    node = self.node.0,
                    partition = partition.0,
                    len,
                    cap,
                    high_mark = dedup_fill::high_mark(cap),
                    retention_ms,
                    frees_in_ms,
                    "dedup_cap_high"
                ),
                Crossed::Full => tracing::warn!(
                    node = self.node.0,
                    partition = partition.0,
                    len,
                    cap,
                    retention_ms,
                    frees_in_ms,
                    "dedup_cap_full"
                ),
            }
        }
    }

    /// A-R187: whether the retire due for `(partition, serving)` would free an entry T1 holds.
    /// A disk scan that fails names no free; the retire duty itself faults the node on it.
    fn retire_frees(
        &self,
        partition: PartitionId,
        serving: Generation,
        dedup: &DedupIndex,
    ) -> bool {
        if !self.engine.lineages().contains(&(partition, serving)) {
            return false;
        }
        match self.dedup_generations_below(partition, serving) {
            Ok(generations) => generations
                .into_iter()
                .any(|generation| dedup.holds_through(generation, Seq(u64::MAX))),
            Err(fault) => {
                tracing::warn!(
                    node = self.node.0,
                    partition = partition.0,
                    serving = serving.0,
                    fault = %fault.detail,
                    "retry_hint_scan_failed"
                );
                false
            }
        }
    }

    /// D6 A: this node landed committed generation `generation` for the first time, so the
    /// older generations' Dedup rows retire one retention from now (A-R170; "stamp now" is
    /// accepted, critic-d6 F2).
    fn stamp_retirement(&mut self, partition: PartitionId, generation: Generation) {
        let at = self
            .clock
            .now()
            .plus_millis(self.budgets.dedup_retention_millis);
        self.retire_due.insert((partition, generation), at);
    }

    /// F-014: the put sent as `event` still waits at its deadline plus the margin, so P1 has
    /// withheld its reply or never will send one. Its caller is told `UNKNOWN_OUTCOME` with the
    /// request, to ask `status`, and the calls queued behind it go on.
    fn expire_txn(
        &mut self,
        identity: RequestIdentity,
        event: EventId,
        now: Tick,
    ) -> Result<(), Fault> {
        let Entry::Occupied(waiter) = self.pending.entry(identity) else {
            return Ok(());
        };
        if waiter.get().event != event {
            return Ok(());
        }
        let pending = waiter.remove();
        let PendingKind::Txn(request) = pending.kind else {
            return Err(fail_waiter(
                &self.owner_views,
                &pending.reply,
                format!(
                    "a put's expiry met request {}'s {:?}",
                    identity.request.0, pending.kind
                ),
            ));
        };
        let age_ms = now.0.saturating_sub(pending.since.0);
        tracing::warn!(
            node = self.node.0,
            tenant = identity.tenant.0,
            client = identity.client.0,
            request = identity.request.0,
            age_ms,
            remaining_ms = request.remaining_millis,
            "txn_waiter_expired"
        );
        let _ = pending.reply.send(Answer::Error {
            error: ApiError::new(
                ErrorKind::UnknownOutcome,
                format!(
                    "request {} had no reply {age_ms} ms after it was sent; ask its status",
                    identity.request.0
                ),
            ),
            request: Some(request),
        });
        self.release_queued(identity)
    }

    fn delay(&mut self, at: Tick, item: Delayed) {
        self.delayed.insert((at, self.next_delayed), item);
        self.next_delayed += 1;
    }

    // ------------------------------------------------------------------ horizon lines (S2a)

    /// `host_stall`: a kernel timer due at `due` fires at `now`, later than the dispatch margin
    /// A1's horizon keeps. `grant_margin_ms` is the least time left to any published view's
    /// horizon, negative once past it. It sees a late timer only, never a stall between a step
    /// and its storage effect (critic A2).
    fn report_stall(&self, timer: TimerId, due: Tick, now: Tick) {
        let late_ms = now.0.saturating_sub(due.0);
        if late_ms <= self.budgets.dispatch_margin_millis {
            return;
        }
        let grant_margin_ms = self
            .authority_views
            .values()
            .map(|view| margin_ms(view.valid_through_tick, now))
            .min();
        tracing::warn!(
            node = self.node.0,
            timer = timer.0,
            due = due.0,
            at = now.0,
            late_ms,
            grant_margin_ms,
            "host_stall"
        );
    }

    /// #83: judge every partition A1 has published a view of, and send each change of its
    /// ownership state to every subscriber. Once per turn, before the wait. Subscribers another
    /// host dropped are let go here, so a dropped receiver ends once every host has turned.
    fn ownership_duty(&mut self) {
        self.subscribers
            .retain(|subscriber| !subscriber.is_dropped());
        let now = self.clock.now();
        let lead_millis = deactivating_lead_millis(&self.budgets);
        let partitions: Vec<PartitionId> = self.authority_views.keys().copied().collect();
        for partition in partitions {
            let prev = self.own_states.get(&partition).copied().unwrap_or_default();
            let view = self.judged_view(partition);
            // Writability is read only where it can matter: a partition not yet active whose
            // view admits. An active one leaves only by its view, its horizon or a fault.
            let owns = view.is_some_and(|view| {
                crate::ownership::owns_at(&view, now, OwnerToken::of(view.lineage))
            });
            let (writable, queue_open) = if prev == OwnState::Inactive && owns {
                self.writable_primary(partition, now)
            } else {
                (false, false)
            };
            let judged = Judged {
                view,
                now,
                faulted: self.fault.is_some(),
                writable,
                queue_open,
                lead_millis,
            };
            let (next, steps) = ownership_step(prev, &judged);
            if next == OwnState::Inactive {
                self.own_states.remove(&partition);
            } else {
                self.own_states.insert(partition, next);
            }
            // The log's horizon is A1's last view even when it is dead (fenced, or published
            // already past its horizon), so a `Deactivated` it ends still says where the
            // horizon was (#123: own83_5 read 0 when that publication landed first).
            let logged = self.authority_views.get(&partition).copied();
            for step in steps {
                let event = self.ownership_event(partition, step);
                self.log_ownership_event(&event, step, logged.as_ref());
                self.publish_ownership(event);
            }
        }
    }

    /// The view the stream judges `partition` by: A1's last, unless it admitted nothing from
    /// its publication on ([`Self::dead_views`]).
    fn judged_view(&self, partition: PartitionId) -> Option<AuthorityView> {
        if self.dead_views.contains(&partition) {
            return None;
        }
        self.authority_views.get(&partition).copied()
    }

    /// #83 (#123 review): the node stopped, so it admits nothing. Each partition it held sends
    /// what a lost view sends (`Deactivating` with a deadline of now unless already warned, then
    /// `Deactivated`), after the owner map reads false, and then every subscriber is dropped.
    fn ownership_stop(&mut self) {
        self.owner_views.clear();
        let judged = Judged {
            view: None,
            now: self.clock.now(),
            faulted: true,
            writable: false,
            queue_open: false,
            lead_millis: deactivating_lead_millis(&self.budgets),
        };
        for (partition, prev) in std::mem::take(&mut self.own_states) {
            let (_, steps) = ownership_step(prev, &judged);
            for step in steps {
                let event = self.ownership_event(partition, step);
                self.log_ownership_event(&event, step, None);
                self.publish_ownership(event);
            }
        }
        for subscriber in self.subscribers.drain(..) {
            subscriber.drop_everywhere();
        }
    }

    /// Whether this node is `partition`'s writable primary now, and whether T1's queue is open
    /// (ruling B-4): R1 primary; L1 admitting; A1 admitting the adopted lineage; the generation
    /// marked activated, so its data is readable here; and the commit not `ReadOnly` (#110's
    /// cap). The same halves as [`NodeStatus::admits`] with `role == "primary"`, plus the mode.
    fn writable_primary(&self, partition: PartitionId, now: Tick) -> (bool, bool) {
        if self.fault.is_some() || self.replication.primary(self.node, partition).is_none() {
            return (false, false);
        }
        let adopted = self.adopted(partition);
        let lineage = Lineage {
            partition,
            generation: adopted.generation,
            owner_epoch: adopted.owner_epoch,
        };
        let l1_admits = self
            .l1
            .get(&partition)
            .and_then(|l1| l1.protection.admission_state(now))
            .is_some_and(|state| state.allow);
        let writable = l1_admits
            && self.authority.may_admit_at(lineage, now, &self.budgets) == Verdict::Admit
            && self.unactivated(partition).is_none()
            && !self.recovery_mode(partition);
        let queue_open = self
            .transaction
            .kernel(self.node, partition)
            .is_some_and(|kernel| matches!(kernel.mode(), QueueMode::Open));
        (writable, queue_open)
    }

    /// The public event for `step`, with the node and, for a deadline, the `Instant` of the
    /// deadline tick from a fresh reading of the host clock ([`HostClock::instant_at`]): never
    /// later than the tick, and not in the future once it has passed (#123 review).
    fn ownership_event(&self, partition: PartitionId, step: Step) -> OwnershipEvent {
        let node = self.node;
        match step {
            Step::Activated(token) => OwnershipEvent::Activated {
                node,
                partition,
                token,
            },
            Step::Deactivating(token, deadline) => OwnershipEvent::Deactivating {
                node,
                partition,
                token,
                deadline: self.clock.instant_at(deadline),
            },
            Step::Deactivated(token) => OwnershipEvent::Deactivated {
                node,
                partition,
                token,
            },
        }
    }

    /// `ownership_event{node, partition, state, generation, owner_epoch, tick, horizon, deadline,
    /// subscribers}` (the log layer redacts a field named `token`): `tick` is the host clock at the change, `horizon` A1's
    /// last view's `valid_through_tick` (0 at a stop, or with no view), `deadline` a
    /// `Deactivating`'s stop tick (0 otherwise).
    fn log_ownership_event(
        &self,
        event: &OwnershipEvent,
        step: Step,
        view: Option<&AuthorityView>,
    ) {
        let token = event.token();
        let deadline = match step {
            Step::Deactivating(_, deadline) => deadline.0,
            _ => 0,
        };
        tracing::info!(
            node = self.node.0,
            partition = event.partition().0,
            state = event.state(),
            generation = token.generation.0,
            owner_epoch = token.owner_epoch.0,
            tick = self.clock.now().0,
            horizon = view.map_or(0, |view| view.valid_through_tick.0),
            deadline,
            subscribers = self.subscribers.len(),
            "ownership_event"
        );
    }

    /// Send `event` to every subscriber; drop one that is full or gone, for every host, and log
    /// `ownership_subscriber_dropped{node, why}` (ruling B-5).
    fn publish_ownership(&mut self, event: OwnershipEvent) {
        let node = self.node;
        self.subscribers
            .retain(|subscriber| match subscriber.send(event) {
                Ok(()) => true,
                Err(why) => {
                    subscriber.drop_everywhere();
                    tracing::warn!(node = node.0, why, "ownership_subscriber_dropped");
                    false
                }
            });
    }

    /// #83: `subscriber` hears this node's current state first, an `Activated` or a
    /// `Deactivating` per partition that has one, then every change. The state is judged afresh
    /// first (#123 review): mail runs before the turn's duty, and a fault or a horizon passed
    /// since the last one must not be replayed as held.
    fn subscribe(&mut self, subscriber: Arc<Subscriber>) {
        self.ownership_duty();
        let now = self.clock.now();
        let current: Vec<(PartitionId, Step)> = self
            .own_states
            .iter()
            .filter_map(|(partition, state)| match state {
                OwnState::Inactive => None,
                OwnState::Active(token) => Some((*partition, Step::Activated(*token))),
                OwnState::Deactivating(token) => {
                    let after = self.judged_view(*partition).map_or(now, |view| {
                        Tick(view.valid_through_tick.0.saturating_add(1))
                    });
                    Some((*partition, Step::Deactivating(*token, after)))
                }
            })
            .collect();
        for (partition, step) in current {
            let event = self.ownership_event(partition, step);
            if let Err(why) = subscriber.send(event) {
                subscriber.drop_everywhere();
                tracing::warn!(node = self.node.0, why, "ownership_subscriber_dropped");
                return;
            }
        }
        tracing::info!(
            node = self.node.0,
            active = self.own_states.len(),
            "ownership_subscribed"
        );
        self.subscribers.push(subscriber);
    }

    /// The soonest tick an ownership state must be judged again on its own (ruling B-1).
    fn ownership_next_due(&self) -> Option<Tick> {
        let lead_millis = deactivating_lead_millis(&self.budgets);
        self.own_states
            .iter()
            .filter_map(|(partition, state)| {
                ownership_due(*state, self.authority_views.get(partition), lead_millis)
            })
            .min()
    }

    /// `authority_view`: A1 published `view` in the step at [`Self::stepped_at`], under `grant`.
    /// `fenced` when that step also fenced the view's partition ([`StepFences::covers`]): the view is
    /// the fence's, so the owner map drops it whatever its horizon (#84 review: a fence at tick
    /// 0 saturates its horizon to the fence tick).
    /// `renewed_at` is the dispatch tick of the last committed renewal, which the horizon is
    /// counted from, absent once the grant is no longer held. `margin_ms` is the time left to the horizon at
    /// publication, and `past_horizon` whether none was left. `would_fence_as` is the reason a
    /// check past the horizon would deny with (`AuthorityView::past_horizon`); it is not a state,
    /// and is set while the view is still valid. A healthy view mostly reads
    /// `ClockSampleStale` here, a reason that never fences (spec §7.2, M12 gate): read `past_horizon` for whether time ran out.
    fn report_view(&mut self, view: &AuthorityView, fenced: bool) {
        let at = self.stepped_at;
        let margin_ms = margin_ms(view.valid_through_tick, at);
        // Info only for a change of state (#158): the partition's first view, a new grant or
        // authority seq, a fence, or a view past its horizon. A renewal that moves only the
        // horizon is debug: each one was a line at info, about 40% of the bytes a write cost.
        let changed = fenced
            || margin_ms < 0
            || self
                .authority_views
                .get(&view.lineage.partition)
                .is_none_or(|previous| {
                    previous.grant_id != view.grant_id
                        || previous.authority_seq != view.authority_seq
                });
        macro_rules! authority_view {
            ($level:expr) => {
                tracing::event!(
                    target: WRITE_LOG_TARGET,
                    $level,
                    node = self.node.0,
                    partition = view.lineage.partition.0,
                    seq = view.authority_seq,
                    grant = view.grant_id.0,
                    renewed_at = self.authority.view().renewed_at.map(|tick| tick.0),
                    valid_through = view.valid_through_tick.0,
                    past_horizon = margin_ms < 0,
                    would_fence_as = ?view.past_horizon,
                    margin_ms,
                    at = at.0,
                    "authority_view"
                )
            };
        }
        if changed {
            authority_view!(tracing::Level::INFO);
        } else {
            authority_view!(tracing::Level::DEBUG);
        }
        self.authority_views.insert(view.lineage.partition, *view);
        if fenced || view.valid_through_tick < at {
            self.dead_views.insert(view.lineage.partition);
        } else {
            self.dead_views.remove(&view.lineage.partition);
        }
        self.owner_views.publish(*view, self.clock, at, fenced);
        // A-R399, critic-d3 A3: A1 holds a grant again, so what the last fence learned is
        // history; a later fence of either scope must not reuse it.
        if fence_of(self.authority.state()).is_none() && !self.owner_after_fence.is_empty() {
            tracing::info!(
                node = self.node.0,
                forgot = self.owner_after_fence.len(),
                "host_owner_forgotten"
            );
            self.owner_after_fence.clear();
        }
    }

    /// `txn_dispatch`: T1 hands `batch` to storage. The binding tick is `decided_at`, when A1
    /// allowed T1's step-14 `StorageDispatch` recheck (critic A2). `valid_through` is the
    /// horizon of the newest view at dispatch, and `margin_ms` the time from `decided_at` to it.
    /// That view can be newer than the one A1 decided on, so a judge of the binding tick joins
    /// on `node`, `partition` and `authority_seq` (`authority_view`'s `seq`; seqs repeat across
    /// nodes and partitions). Views that moved only `valid_through`
    /// share a seq, so take the last with that seq and `at` at or before `decided_at` (review
    /// F-005: this host keeps only the newest view, and finding the deciding one here would
    /// need a lookup it does not have).
    fn report_dispatch(&self, batch: &rdb_core::contracts::storage::Batch) {
        let inflight = self
            .transaction
            .kernel(self.node, batch.partition)
            .and_then(TxnKernel::inflight);
        let Some(Inflight::Dispatched {
            admitted,
            batch: id,
            seq,
            authority,
            ..
        }) = inflight
        else {
            tracing::warn!(
                node = self.node.0,
                partition = batch.partition.0,
                batch = batch.id.0,
                "txn_dispatch_unmatched"
            );
            return;
        };
        if *id != batch.id {
            tracing::warn!(
                node = self.node.0,
                partition = batch.partition.0,
                batch = batch.id.0,
                inflight = id.0,
                "txn_dispatch_unmatched"
            );
            return;
        }
        let view = self.authority_views.get(&batch.partition);
        tracing::debug!(
            target: WRITE_LOG_TARGET,
            node = self.node.0,
            partition = batch.partition.0,
            request = admitted.req.identity.request.0,
            seq = seq.0,
            decided_at = authority.decided_at.0,
            authority_seq = authority.authority_seq,
            valid_through = view.map(|view| view.valid_through_tick.0),
            margin_ms = view.map(|view| margin_ms(view.valid_through_tick, authority.decided_at)),
            "txn_dispatch"
        );
    }

    // ------------------------------------------------------------------ the loop

    fn push(&mut self, site: Site, kind: EventKind, routed: bool, addressed: Option<ModuleName>) {
        let queued = self.queued(site, kind, routed, addressed);
        self.queue.push_back(queued);
    }

    fn queued(
        &mut self,
        site: Site,
        kind: EventKind,
        routed: bool,
        addressed: Option<ModuleName>,
    ) -> Queued {
        let id = EventId(self.next_event);
        self.next_event += 1;
        Queued {
            fence: None,
            event: Event {
                id,
                at: self.clock.now(),
                node: self.node,
                boot: self.boot,
                partition: site.partition,
                correlation: site.correlation,
                kind,
            },
            routed,
            addressed,
        }
    }

    fn drain(&mut self) {
        while let Some(queued) = self.queue.pop_front() {
            if let Err(fault) = self.process(queued) {
                self.set_fault(fault);
                return;
            }
        }
    }

    /// Offer one event, as the sim's `Runner::run` does.
    fn process(&mut self, queued: Queued) -> Result<(), Fault> {
        let Queued {
            fence,
            event,
            routed,
            addressed,
        } = queued;
        #[cfg(test)]
        let event = self.deny_reply_check(event);
        #[cfg(test)]
        let event = self.deny_next_publication_check(event);
        self.revocation_persisted = match &event.kind {
            EventKind::Kernel(KernelEvent::Authority(
                AuthorityEvent::EpochRevocationPersisted { epoch, .. },
            )) => Some(*epoch),
            _ => None,
        };
        if let EventKind::Kernel(KernelEvent::Recovery(RecoveryEvent::Plan(plan))) = &event.kind {
            self.plans.insert(event.partition, (**plan).clone());
        }
        if let EventKind::Kernel(KernelEvent::Recovery(RecoveryEvent::FenceProven(proof))) =
            &event.kind
        {
            self.fences.insert(event.partition, (**proof).clone());
        }
        // D8 (A-R337): an inventory answer to an older run's ask, which the link held while the
        // copy was down, never reaches F1's current run: as Reported it reads `StaleLineage`,
        // as Failed it drops the copy, and either shuts out a copy the current ask may admit.
        if let Some(asked) = self.answer_stamps.remove(&event.id) {
            let plan = self.plans.get(&event.partition).map(|plan| plan.anchor);
            if plan != Some(asked) {
                tracing::info!(
                    node = self.node.0,
                    partition = event.partition.0,
                    failed = matches!(
                        event.kind,
                        EventKind::Kernel(KernelEvent::Recovery(
                            RecoveryEvent::InventoryFailed { .. }
                        ))
                    ),
                    seen_gen = asked.lineage.generation.0,
                    plan_gen = plan.map(|anchor| anchor.lineage.generation.0),
                    "inventory_answer_late"
                );
                return Ok(());
            }
        }
        let arm = match &event.kind {
            EventKind::Kernel(kernel) => Arm::of(kernel),
            _ => None,
        };
        let order = route::offer_order(arm);
        let offers: Vec<ModuleName> = match addressed {
            Some(module) => vec![module],
            None => order.to_vec(),
        };
        self.answering = self.statuses.remove(&event.id);
        for module in offers {
            let started = Instant::now();
            let stepped = match self.offer(module, &event, fence) {
                Ok(effects) => {
                    tracing::trace!(node = self.node.0, module = ?module, event = event_name(&event.kind), effects = effects.len(), "step");
                    self.deliver(&effects)
                }
                Err(StepError::Module(error @ RdbError::Unavailable { .. })) => {
                    if (routed && route::edge(arm, module) == Edge::Named) || addressed.is_some() {
                        Err(Fault::from(format!(
                            "{module:?} declined {} it must answer: {error}",
                            event_name(&event.kind)
                        )))
                    } else {
                        Ok(())
                    }
                }
                Err(StepError::Module(error)) => Err(Fault::from(format!(
                    "{module:?} failed on {}: {error}",
                    event_name(&event.kind)
                ))),
                Err(StepError::Host(detail)) => Err(detail),
            };
            // PR #60 review F9: timed whatever the offer answered, a decline or a failure too.
            self.slow_step(
                "module",
                || format!("{module:?} on {}", event_name(&event.kind)),
                started,
            );
            stepped?;
        }
        self.watch_dedup_fill(event.partition);
        // P1 answers a status query in the step that takes it, START_RECORD included.
        if let Some((identity, reply)) = self.answering.take() {
            return Err(fail_waiter(
                &self.owner_views,
                &reply,
                format!(
                    "no module answered request {}'s status query",
                    identity.request.0
                ),
            ));
        }
        Ok(())
    }

    /// [`Self::deny_reply_checks`]: A1's answer to P1's Reply check, turned into a deny.
    #[cfg(test)]
    fn deny_reply_check(&self, mut event: Event) -> Event {
        use rdb_core::contracts::authority::{AuthorityEvent, Checkpoint};
        if let EventKind::Kernel(KernelEvent::Authority(AuthorityEvent::Answer(answer))) =
            &mut event.kind
        {
            if self.deny_reply_checks && answer.checkpoint == Checkpoint::Reply {
                answer.verdict = Verdict::Deny(DenyReason::Expired);
            }
        }
        event
    }

    /// [`Self::deny_next_publication_check`]: A1's next answer to P1's Publication check, turned
    /// into a deny.
    #[cfg(test)]
    fn deny_next_publication_check(&mut self, mut event: Event) -> Event {
        use rdb_core::contracts::authority::{AuthorityEvent, Checkpoint};
        if let EventKind::Kernel(KernelEvent::Authority(AuthorityEvent::Answer(answer))) =
            &mut event.kind
        {
            if self.deny_next_publication_check && answer.checkpoint == Checkpoint::Publication {
                answer.verdict = Verdict::Deny(DenyReason::Expired);
                self.deny_next_publication_check = false;
            }
        }
        event
    }

    /// Step `module` with the adopted triple, and T1 and P1 with the step view.
    fn offer(
        &mut self,
        module: ModuleName,
        event: &Event,
        fence: Option<OwnerToken>,
    ) -> Result<Vec<Effect>, StepError> {
        #[cfg(test)]
        std::thread::sleep(self.step_pause);
        let partition = event.partition;
        let adopted = self.adopted(partition);
        let reads_storage = matches!(module, ModuleName::Transaction | ModuleName::Publication);
        if reads_storage {
            self.refresh_view(partition, adopted.generation)
                .map_err(StepError::Host)?;
        }
        let now = self.clock.now();
        // No kernel steps at tick 0 (issue #130). There A1's "already past" view saturates to
        // the step tick itself, so check 6 would admit a view A1 denies. `HostClock` counts
        // Unix-epoch ms, so only its dev hooks (`--clock-step-file`, `--clock-offset-ms`)
        // can reach 0, and a fault is the honest answer to that clock.
        if now == Tick::ZERO {
            return Err(StepError::Host(Fault::from(format!(
                "{module:?} not stepped: the host clock reads tick 0"
            ))));
        }
        if let (
            ModuleName::Transaction,
            EventKind::Client(ClientEvent::Submit(request)),
            Some(token),
        ) = (module, &event.kind, fence)
        {
            if let Some(error) = self.local_fence_refusal(partition, token, now) {
                let identity = request.identity;
                // An expired waiter may already have released a different send of this identity.
                let Entry::Occupied(waiter) = self.pending.entry(identity) else {
                    return Ok(Vec::new());
                };
                if waiter.get().event != event.id {
                    return Ok(Vec::new());
                }
                let pending = waiter.remove();
                self.note_refusal(partition, identity, error.kind);
                let _ = pending.reply.send(Answer::Error {
                    error,
                    request: None,
                });
                self.release_queued(identity).map_err(StepError::Host)?;
                return Ok(Vec::new());
            }
        }
        self.stepped_at = now;
        let empty = EmptyView;
        let snapshot: &dyn SnapshotRead = match (self.views.get(&partition), reads_storage) {
            (Some((_, view)), true) => view,
            _ => &empty,
        };
        let ctx = StepCtx {
            now,
            control_time: self.clock.sample(now, &self.budgets),
            node: self.node,
            boot: self.boot,
            partition,
            generation: adopted.generation,
            owner_epoch: adopted.owner_epoch,
            config_version: adopted.config_version,
            snapshot,
            budgets: &self.budgets,
        };
        let answer = match module {
            ModuleName::Authority => self.authority.step(&ctx, event),
            ModuleName::Transaction => self.transaction.step(&ctx, event),
            ModuleName::Replication => self.replication.step(&ctx, event),
            ModuleName::Publication => match self.replication.primary(self.node, partition) {
                Some(primary) => {
                    let view: &dyn ReplicationView = primary.tracker();
                    self.publication.step_with(&ctx, event, Some(view))
                }
                None => self.publication.step(&ctx, event),
            },
            ModuleName::Protection => step_l1(&mut self.l1, &ctx, event),
            // F1 writes layout 3 for the instance this copy is bound to (M10, arch R3b).
            ModuleName::Recovery => self
                .recoveries
                .entry(partition)
                .or_insert_with(|| Recovery::bound_to(self.engine.instance()))
                .step(&ctx, event),
        };
        // A step that read a faulted view decided on reads that were not whole (A-R164): its
        // effects are dropped and the node fails.
        if reads_storage {
            if let Some((_, view)) = self.views.get(&partition) {
                view_whole(view, &format!("{module:?} step")).map_err(StepError::Host)?;
            }
        }
        // Issue #61 (design section 3.4): a `Recovered` builds or re-anchors R1's sides from
        // the kernel's own state; they are aligned to this engine's trim floor in the same step.
        if module == ModuleName::Replication {
            if let EventKind::Kernel(KernelEvent::Recovered(result)) = &event.kind {
                self.align_ladders(partition);
                // Issue #61 S3 (design 3.1 m2): a primary this `Recovered` left in place has
                // heard no copy since it, so its window waits for their acks.
                if answer.is_ok() {
                    self.begin_grace(partition, result.new_generation);
                }
            }
        }
        answer.map_err(StepError::Module)
    }

    fn adopted(&self, partition: PartitionId) -> Adopted {
        self.adopted.get(&partition).copied().unwrap_or_default()
    }

    /// §4.3: one view per `(partition, generation, applied)`, rebuilt after a commit or inherit.
    fn refresh_view(
        &mut self,
        partition: PartitionId,
        generation: Generation,
    ) -> Result<(), Fault> {
        #[cfg(test)]
        if std::mem::take(&mut self.fail_step_view) {
            return Err(Fault::from(format!(
                "step view of p{} g{}: injected",
                partition.0, generation.0
            )));
        }
        let applied = self.engine.buffered_applied(partition, generation);
        let key = (generation, applied);
        if self
            .views
            .get(&partition)
            .is_some_and(|(held, _)| *held == key)
        {
            return Ok(());
        }
        let started = Instant::now();
        let view = self
            .engine
            .snapshot(partition, generation, STEP_VIEW)
            .map_err(|fault| {
                format!("step view of p{} g{}: {fault:?}", partition.0, generation.0)
            })?;
        tracing::debug!(
            target: WRITE_LOG_TARGET,
            node = self.node.0,
            partition = partition.0,
            generation = generation.0,
            applied = applied.0,
            // No record count: a lazy view's `len` reads the whole lineage (dev-w2, 9531f6a).
            // The depth instead (S1-8 D2): the levels each read walks, O(1).
            depth = view.depth(),
            millis = millis(started),
            "step_view"
        );
        self.views.insert(partition, (key, view));
        Ok(())
    }

    // ------------------------------------------------------------------ effects

    fn deliver(&mut self, effects: &[Effect]) -> Result<(), Fault> {
        let fences = StepFences::of(effects);
        for effect in effects {
            let site = Site {
                partition: effect.partition,
                correlation: effect.correlation,
            };
            match &effect.kind {
                EffectKind::AdoptAuthority {
                    partition,
                    generation,
                    owner_epoch,
                    config_version,
                } => {
                    tracing::info!(
                        node = self.node.0,
                        from = ?effect.from,
                        partition = partition.0,
                        generation = generation.0,
                        owner_epoch = owner_epoch.0,
                        config_version = config_version.0,
                        "adopt_authority"
                    );
                    self.adopted.insert(
                        *partition,
                        Adopted {
                            generation: *generation,
                            owner_epoch: *owner_epoch,
                            config_version: *config_version,
                        },
                    );
                }
                EffectKind::Control(control) => {
                    self.control.submit(
                        self.node,
                        self.boot,
                        effect.partition,
                        effect.correlation,
                        control.clone(),
                    );
                }
                EffectKind::Reply(reply) => self.reply(effect.partition, reply)?,
                EffectKind::Send(SendEffect::Unicast { to, frame }) => {
                    self.send(*to, frame.clone(), site);
                }
                EffectKind::Store(store) => self.store(effect.from, store, site)?,
                EffectKind::Timer(TimerEffect::Arm { id, version, at }) => {
                    if let Some((armed, _, _)) = self.timers.get(id) {
                        if version <= armed {
                            return Err(Fault::from(format!(
                                "{:?} armed timer {} at version {} over version {}",
                                effect.from, id.0, version.0, armed.0
                            )));
                        }
                    }
                    self.timers.insert(*id, (*version, *at, site));
                }
                EffectKind::Timer(TimerEffect::Cancel { id, version }) => {
                    if self.timers.get(id).map(|(armed, _, _)| *armed) == Some(*version) {
                        self.timers.remove(id);
                    }
                }
                EffectKind::Kernel(kernel) => {
                    self.kernel(effect.from, kernel, site, effects, &fences)?;
                }
            }
        }
        self.answer_own_asks();
        self.report_unproven();
        Ok(())
    }

    /// D10 (A-R196(1)): this node's own answers last, once every ask to a peer is sent, so
    /// its own fsync never delays theirs.
    fn answer_own_asks(&mut self) {
        for (site, ask) in std::mem::take(&mut self.own_asks) {
            if let Some(answer) = self.answer(site.partition, &ask, Reply::Here(site)) {
                self.answer_here(site, answer);
            }
        }
    }

    fn send(&mut self, to: NodeId, frame: Frame, site: Site) {
        let id = frame.id;
        let msg = Msg::Frame {
            partition: site.partition,
            correlation: site.correlation,
            from: PeerLabel {
                node: self.node,
                boot: self.boot,
                authenticated: true,
            },
            frame,
        };
        if let Err(fault) = self.links.send(self.node, to, msg) {
            tracing::info!(node = self.node.0, to = to.0, ?fault, "send_failed");
            let kind = EventKind::Transport(TransportEvent::SendFailed { id, fault });
            self.push(site, kind, false, None);
        }
    }

    fn store(&mut self, from: ModuleName, store: &StoreEffect, site: Site) -> Result<(), Fault> {
        let kind = match store {
            StoreEffect::Commit(batch) => {
                if from == ModuleName::Transaction {
                    self.report_dispatch(batch);
                }
                match self.engine.commit(batch.clone()) {
                    Ok(applied) => StorageEvent::Committed {
                        batch: batch.id,
                        applied,
                    },
                    Err(fault) => {
                        tracing::error!(
                            node = self.node.0,
                            partition = batch.partition.0,
                            seq = batch.seq.0,
                            ?fault,
                            "commit_failed"
                        );
                        StorageEvent::CommitFailed {
                            batch: batch.id,
                            fault,
                        }
                    }
                }
            }
            // F4 (A-R317): on the syncer; `Flushed` goes out when a sync that began after this
            // effect returns.
            StoreEffect::Flush { ticket, captured } => {
                return self.request_sync(AfterSync::Flush {
                    ticket: *ticket,
                    captured: captured.clone(),
                    site,
                });
            }
            // A handle still bound is refused, never rebound (the sim's rule).
            StoreEffect::Snapshot { handle, partition } => {
                if self.bound.contains_key(handle) {
                    return Err(Fault::from(format!(
                        "{from:?} asked to bind snapshot {} twice",
                        handle.0
                    )));
                }
                let generation = self.adopted(*partition).generation;
                let view = self
                    .engine
                    .snapshot(*partition, generation, *handle)
                    .map_err(|fault| format!("snapshot {}: {fault:?}", handle.0))?;
                let at = view.at();
                self.bound.insert(*handle, view);
                let kind = EventKind::Storage(StorageEvent::SnapshotReady {
                    handle: *handle,
                    at,
                });
                self.push(site, kind, false, Some(from));
                return Ok(());
            }
            StoreEffect::Release { handle } => {
                return self.bound.remove(handle).map(drop).ok_or_else(|| {
                    format!("{from:?} released unbound snapshot {}", handle.0).into()
                });
            }
            // #42 (A-R249): a synced write, then A1 hears it is durable, as the sim routes it.
            // A failed write faults the node: no `DrainProof` may stand on a revocation that a
            // restart would forget.
            // F4 (A-R317): staged here, and A1 hears it is persisted only when a sync that
            // began after the write returns ([`Self::synced`]), so this thread never waits on
            // that fsync.
            StoreEffect::PersistEpochRevocation { partition, epoch } => {
                if let Err(fault) = self.engine.stage_epoch_revocation(*partition, *epoch) {
                    tracing::error!(
                        node = self.node.0,
                        partition = partition.0,
                        epoch = epoch.0,
                        ?fault,
                        "persist_epoch_revocation_failed"
                    );
                    return Err(Fault::from(format!(
                        "persist epoch {} revocation of partition {}: {fault:?}",
                        epoch.0, partition.0
                    )));
                }
                tracing::info!(
                    node = self.node.0,
                    partition = partition.0,
                    epoch = epoch.0,
                    "epoch_revocation_staged"
                );
                return self.request_sync(AfterSync::Revocation {
                    partition: *partition,
                    epoch: *epoch,
                    site,
                });
            }
        };
        self.push(site, EventKind::Storage(kind), false, None);
        Ok(())
    }

    /// One kernel effect: recorded, routed, served, or refused by name (the sim's `kernel`).
    fn kernel(
        &mut self,
        from: ModuleName,
        kernel: &KernelEffect,
        site: Site,
        step: &[Effect],
        fences: &StepFences,
    ) -> Result<(), Fault> {
        let node = self.node.0;
        match kernel {
            KernelEffect::Ignored { reason } => {
                tracing::debug!(node, from = ?from, ?reason, "ignored");
                if from == ModuleName::Replication {
                    self.forget_refused_catch_ups(site, reason);
                }
            }
            KernelEffect::Alert { reason } => {
                tracing::warn!(node, from = ?from, ?reason, "alert");
            }
            KernelEffect::Authority(AuthorityEffect::Fact(fact)) => {
                tracing::info!(node, ?fact, "authority_fact");
                if *fact == AuthorityFact::DrainProof && !self.lose_drain_proof(site) {
                    self.drained(site, self.revocation_persisted)?;
                }
            }
            KernelEffect::Authority(AuthorityEffect::PublishAuthorityView(view)) => {
                self.report_view(view, fences.covers(view.lineage.partition));
            }
            KernelEffect::Authority(AuthorityEffect::Fence { scope, reason }) => {
                tracing::warn!(
                    node,
                    partition = site.partition.0,
                    scope = ?scope,
                    reason = ?reason,
                    at = self.stepped_at.0,
                    "authority_fence"
                );
                // A node fence is every served partition's, wherever A1 sited it: the ones A1
                // views in this step and a T1 or P1 serves (A-R324, A-R331).
                let sites = route::node_fence_sites(kernel, site.partition, step, |partition| {
                    self.transaction.kernel(self.node, partition).is_some()
                        || self.publication.kernel(self.node, partition).is_some()
                });
                for &partition in &sites {
                    let event = KernelEvent::Authority(AuthorityEvent::Fence {
                        scope: *scope,
                        reason: *reason,
                    });
                    let at = Site { partition, ..site };
                    self.push(at, EventKind::Kernel(event), true, None);
                }
                if *scope == FenceScope::Node {
                    self.schedule_acquire_after_fence(site);
                    // A-R399: what each fenced partition's record names now, for the
                    // refusals alone; a new fence forgets the last answer and reads again, and
                    // a read begun under an earlier fence is dropped when it answers. Every
                    // served partition, not the fence's own site alone: A1 may site a node fence
                    // at partition 0, which no T1 or P1 serves, and the fan-out leaves the site
                    // out.
                    let mut fenced = sites;
                    if self.transaction.kernel(self.node, site.partition).is_some()
                        || self.publication.kernel(self.node, site.partition).is_some()
                    {
                        fenced.push(site.partition);
                    }
                    fenced.sort_unstable();
                    fenced.dedup();
                    self.owner_fence += 1;
                    for partition in fenced {
                        self.owner_after_fence.remove(&partition);
                        self.control.read_owner_after_fence(
                            self.node,
                            self.boot,
                            partition,
                            self.owner_fence,
                            std::time::Duration::ZERO,
                        );
                    }
                }
            }
            KernelEffect::SetAdmission(state) => {
                tracing::info!(node, partition = site.partition.0, allow = state.allow, reason = ?state.reason, "set_admission");
            }
            KernelEffect::ProtectionWarn {
                oldest_unsafe_seq,
                age_ms,
            } => {
                tracing::warn!(
                    node,
                    oldest_unsafe_seq = oldest_unsafe_seq.0,
                    age_ms,
                    "protection_warn"
                );
            }
            KernelEffect::Recovery(effect) => return self.recovery_effect(effect, site),
            KernelEffect::Recovered(result) => self.recovered(result, site)?,
            KernelEffect::SnapshotCatchupRequired { copy, barrier } => {
                self.snapshot_catchup(site.partition, *copy, *barrier);
                return Ok(());
            }
            KernelEffect::CopyAheadOnControl { copy } => {
                self.copy_ahead(site.partition, *copy);
                return Ok(());
            }
            KernelEffect::Publication(effect) => {
                return match effect {
                    PublicationEffect::Snapshot { identity, handle } => {
                        self.previous_answer(site.partition, *identity, *handle)
                    }
                    // A status is published every step (#158): debug. A mode change or a
                    // quarantine is a change of state: info.
                    PublicationEffect::Status(_) => {
                        tracing::debug!(target: WRITE_LOG_TARGET, node, ?effect, "publication_fact");
                        Ok(())
                    }
                    PublicationEffect::Mode { .. } | PublicationEffect::Quarantined { .. } => {
                        tracing::info!(target: WRITE_LOG_TARGET, node, ?effect, "publication_fact");
                        Ok(())
                    }
                    _ => Err(unsupported(self.node, "publication_effect")),
                };
            }
            KernelEffect::SendEnvelopes {
                copy,
                from: first,
                through,
            } => return self.send_envelopes(*copy, *first, *through, site),
            KernelEffect::SendRecoveryEnvelopes {
                copy,
                from: first,
                through,
                credential,
            } => return self.send_recovery_envelopes(*copy, (*first, *through), credential, site),
            KernelEffect::CopyCaughtUp { copy, head, digest } => {
                tracing::info!(node, copy = copy.0, seq = head.0, "copy_caught_up");
                self.shadow_at_head(site.partition, *copy);
                // Issue #61 rev 5b: the copy is caught up, so a hold its offer refusal left
                // here has ended.
                if let Some(holds) = self.offer_holds.get_mut(&site.partition) {
                    holds.remove(copy);
                }
                self.end_transfer(
                    site.partition,
                    *copy,
                    "caught_up",
                    "snapshot_transfer_released",
                );
                self.repair_on_caught_up(site.partition, *copy);
                // A catch-up this node sourced for another node's F1 reports there (B-R59).
                if let Some((asker, correlation)) = self.catch_ups.remove(&(site.partition, *copy))
                {
                    if asker != self.node {
                        let msg = Msg::Routed {
                            partition: site.partition,
                            correlation,
                            kind: KernelEvent::Recovery(RecoveryEvent::CopyCaughtUp {
                                copy: *copy,
                                head: *head,
                                digest: *digest,
                            }),
                        };
                        if let Err(fault) = self.links.send(self.node, asker, msg) {
                            tracing::warn!(
                                node,
                                asker = asker.0,
                                ?fault,
                                "peer_answer_unreachable"
                            );
                        }
                        return Ok(());
                    }
                    let site = Site {
                        partition: site.partition,
                        correlation,
                    };
                    if let Some(event) = route::event_for(kernel) {
                        self.push(site, EventKind::Kernel(event), true, None);
                    }
                    return Ok(());
                }
            }
            // Recorded for the trim duty, then routed to T1 below.
            KernelEffect::Published { lineage, seq, .. } => {
                let published = self.published_at.entry(lineage.partition).or_default();
                let (width, now) = (self.publish_bucket_millis, self.clock.now());
                record_published(published, width, lineage.generation, *seq, now);
            }
            // A1 refused a check. The refusal the client sees (`LEASE_EXPIRED` and the like) does
            // not say which conjunct denied, so name it here (U1, ruling A-R109). Still routed.
            KernelEffect::Authority(AuthorityEffect::Answer(decision)) => {
                if let Verdict::Deny(reason) = decision.verdict {
                    tracing::info!(
                        node,
                        partition = site.partition.0,
                        checkpoint = ?decision.checkpoint,
                        reason = ?reason,
                        grant = decision.grant.0,
                        authority_seq = ?decision.authority_seq,
                        at = self.stepped_at.0,
                        "authority_check_denied"
                    );
                } else {
                    tracing::debug!(
                        target: "rdb_api::authority_check",
                        node,
                        partition = site.partition.0,
                        checkpoint = ?decision.checkpoint,
                        "authority_check_admitted"
                    );
                }
            }
            _ => {}
        }
        if let Some(event) = route::event_for(kernel) {
            self.push(site, EventKind::Kernel(event), true, None);
            return Ok(());
        }
        if matches!(
            kernel,
            KernelEffect::Ignored { .. }
                | KernelEffect::Alert { .. }
                | KernelEffect::Authority(AuthorityEffect::Fact(_))
                | KernelEffect::ProtectionWarn { .. }
        ) {
            return Ok(());
        }
        Err(unsupported(
            self.node,
            &format!("kernel_effect {}", kernel_name(kernel)),
        ))
    }

    /// F1 committed a recovery here: inherit, tell the other members, wake A1 if primary.
    fn recovered(&mut self, result: &RecoveryResult, site: Site) -> Result<(), Fault> {
        let partition = site.partition;
        #[cfg(test)]
        let armed = {
            let mut armed = FAULT_NEXT_COMMIT
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let at = armed
                .iter()
                .position(|dir| self.engine.path().starts_with(dir));
            at.map(|at| armed.remove(at)).map(|_| AfterCommit::Fault)
        };
        #[cfg(not(test))]
        let armed = None;
        if let Some(what) = self.after_commit.or(armed) {
            tracing::warn!(
                node = self.node.0,
                partition = partition.0,
                generation = result.new_generation.0,
                what = ?what,
                "after_commit_hook"
            );
            match what {
                AfterCommit::Abort => {
                    std::process::abort();
                }
                #[cfg(test)]
                AfterCommit::Fault => {
                    return Err(Fault::from(format!(
                        "after-commit hook: generation {} committed and not linked",
                        result.new_generation.0
                    )))
                }
            }
        }
        tracing::info!(
            node = self.node.0,
            partition = partition.0,
            generation = result.new_generation.0,
            cutoff = result.selected.cutoff_seq.0,
            mode = ?result.mode,
            "recovered"
        );
        self.end_barriers_below(partition, result.new_generation);
        // #177: a promote planned with a possible loss lands its record with its switch.
        let mark = self
            .possible_loss_planned
            .remove(&partition)
            .filter(|(generation, _)| *generation == result.new_generation)
            .map(|(generation, reason)| PossibleLossMark {
                generation,
                applied: result.selected.cutoff_seq.0,
                cause: reason.cause(),
            });
        self.inherit(partition, result, false, mark)?;
        if let Some(mark) = mark {
            tracing::info!(
                target: FAILOVER_TARGET,
                partition = partition.0,
                copy = self.node.0,
                generation = mark.generation.0,
                applied = mark.applied,
                reason = PossibleLossReason::from_cause(mark.cause).as_str(),
                "failover_possible_loss_recorded"
            );
        }
        self.note_left_out(partition, result);
        self.note_startup_placement(partition, result);
        self.committed.insert(partition, Box::new(result.clone()));
        // Issue #61 rev 5b: a copy pinned as a regular member again is back in the re-plan's
        // inventory, so no offer hold stands for it.
        if let Some(holds) = self.offer_holds.get_mut(&partition) {
            holds.retain(|copy, _| {
                !result.committed.pinned_config.members.iter().any(|member| {
                    member.copy == *copy && member.role == ReplicaRole::RegularSecondary
                })
            });
        }
        self.committed_correlation
            .insert(partition, (site.correlation, self.live_readd.on));
        if self.landed.insert((partition, result.new_generation)) {
            self.stamp_retirement(partition, result.new_generation);
        }
        self.restore_marks(partition, result.new_generation)?;
        // In-process fan-out (lead ruling, 2026-10-07, under Decision 1): the result reaches the
        // other members as the control plane's watch of `partitions/{id}` would. M10 replaces it
        // with that watch.
        let members: BTreeSet<NodeId> = result
            .committed
            .pinned_config
            .members
            .iter()
            .map(|member| member.node)
            .filter(|node| *node != self.node)
            .collect();
        tracing::info!(
            node = self.node.0,
            partition = partition.0,
            generation = result.new_generation.0,
            members = ?members.iter().map(|n| n.0).collect::<Vec<_>>(),
            "recovery_fanout"
        );
        let not_before = self.clock.now().plus_millis(CONTROL_WATCH_MILLIS);
        for member in members {
            let msg = Msg::Landed {
                result: Box::new(result.clone()),
                partition,
                correlation: site.correlation,
                emitter: self.node,
                not_before,
                owner_live_readd: self.live_readd.on,
            };
            if let Err(fault) = self.links.post(member, msg) {
                tracing::warn!(
                    node = self.node.0,
                    member = member.0,
                    ?fault,
                    "recovery_fanout_unreachable"
                );
            }
        }
        self.acquire_after_link(result, site);
        self.watch_rebuild(result, partition);
        // A membership commit restarts a reachable copy's drop clock (A-R282 N1); a member
        // counted unreachable keeps its count ([`Self::count_unreachable`], #67).
        self.blamed.remove(&partition);
        self.rejoin_committed(partition, result.new_generation);
        Ok(())
    }

    /// #42 (A-R249): peer `node` started again as `boot`. Each partition with a commit here is
    /// checked; only its pinned primary acts (arch-s2: the record owner always heals).
    fn peer_booted(&mut self, node: NodeId, boot: BootId) {
        let link_boot = self.links.boot_of(node).map(|boot| boot.0);
        tracing::info!(
            node = self.node.0,
            peer = node.0,
            boot = boot.0,
            link_boot = ?link_boot,
            "peer_booted"
        );
        self.transfers_peer_booted(node);
        if self.committed.is_empty() {
            tracing::info!(
                node = self.node.0,
                peer = node.0,
                boot = boot.0,
                why = "no recovery has committed on this node",
                "peer_booted_ignored"
            );
            return;
        }
        let partitions: Vec<PartitionId> = self.committed.keys().copied().collect();
        for partition in partitions {
            if let Some(why) = self.rejoin_if_stale(partition) {
                tracing::info!(
                    node = self.node.0,
                    peer = node.0,
                    boot = boot.0,
                    partition = partition.0,
                    why,
                    "peer_booted_ignored"
                );
            }
        }
    }

    /// Start the restart re-plan when this node is `partition`'s pinned primary and a member's
    /// link reports a newer boot than the commit pinned: ask A1 to revoke the committed epoch,
    /// whose `DrainProof` [`Self::drained`] plans from. `Some(why)` when nothing was started.
    /// A re-plan already running is left alone: one still revoking plans at the live boots,
    /// and one already planned is checked again at its commit ([`Self::rejoin_committed`]),
    /// unless the plan pinned a member at an older boot than its link now reports
    /// ([`Self::boot_while_planned`], #67).
    fn rejoin_if_stale(&mut self, partition: PartitionId) -> Option<&'static str> {
        let Some(committed) = self.committed.get(&partition) else {
            return Some("no commit for this partition");
        };
        let config = &committed.committed.pinned_config;
        let owner = config
            .members
            .iter()
            .any(|member| member.node == self.node && member.role == ReplicaRole::Primary);
        if !owner {
            return Some("not the partition's pinned primary");
        }
        let stale: Vec<(u32, u64, u64)> = config
            .members
            .iter()
            .filter(|member| member.node != self.node)
            .filter_map(|member| {
                let live = self.links.boot_of(member.node)?;
                (live > member.boot).then_some((member.node.0, member.boot.0, live.0))
            })
            .collect();
        let readd = if stale.is_empty() {
            self.readd_candidate(partition, config)
        } else {
            None
        };
        if stale.is_empty() && readd.is_none() {
            return Some("every member's pinned boot is current");
        }
        if let Some(rejoin) = self.rejoins.get(&partition).copied() {
            tracing::info!(
                node = self.node.0,
                partition = partition.0,
                rejoin = ?rejoin,
                stale = ?stale,
                readd = ?readd.map(|member| member.node.0),
                "rejoin_pending"
            );
            if let Rejoin::Planned { generation, replan } = rejoin {
                self.boot_while_planned(partition, generation, replan);
            }
            return None;
        }
        let epoch = committed.selected.root.owner_epoch;
        tracing::info!(
            node = self.node.0,
            partition = partition.0,
            generation = committed.new_generation.0,
            epoch = epoch.0,
            stale = ?stale,
            readd = ?readd.map(|member| member.node.0),
            "rejoin_revoke"
        );
        let rejoiner = stale
            .first()
            .map(|&(node, _, _)| NodeId(node))
            .or(readd.map(|member| member.node));
        self.revoke(partition, epoch, None, rejoiner);
        None
    }

    /// #67 Wait 2 (A-R433, A-R434): a member the planned re-plan pinned at an older boot than
    /// its link reports now has restarted, so F1 cannot complete that plan: the member's new
    /// process answers with a new boot (`barrier_boot_changed`) and F1 blocks naming nobody to
    /// leave out, which [`Self::retry_blocked_rejoin`] would only send again after
    /// `peer_drop_after_millis`. F1 already blocked: re-plan now. Not yet blocked (the boot is
    /// heard first, as the walk saw): mark the plan, and the drop check that finds F1 blocked
    /// on that same plan re-plans ([`Self::replan_on_boot`]). A re-plan at the live boots, not
    /// a drop: the plan's own `drop` and `rejoiner` are kept.
    fn boot_while_planned(
        &mut self,
        partition: PartitionId,
        generation: Generation,
        replan: Replan,
    ) {
        let Some(plan) = self.plans.get(&partition) else {
            return;
        };
        let member = plan
            .config
            .members
            .iter()
            .filter(|member| member.node != self.node)
            .find(|member| {
                self.links
                    .boot_of(member.node)
                    .is_some_and(|live| live > member.boot)
            })
            .map(|member| member.node);
        let Some(member) = member else {
            return;
        };
        let mark = BootMark {
            generation,
            since: replan.since,
            member,
        };
        if self.f1_blocked(partition) {
            self.replan_for_boot(partition, mark, replan, self.clock.now());
            return;
        }
        tracing::info!(
            node = self.node.0,
            partition = partition.0,
            generation = generation.0,
            member = member.0,
            "rejoin_boot_marked"
        );
        self.boot_seen_while_planned.insert(partition, mark);
    }

    /// Whether F1's run for `partition` ended `Blocked`.
    fn f1_blocked(&self, partition: PartitionId) -> bool {
        self.recoveries
            .get(&partition)
            .is_some_and(|f1| matches!(f1.phase(), RecoveryPhase::Blocked(_)))
    }

    /// The drop check's half of [`Self::boot_while_planned`]: a mark for the plan still planned
    /// re-plans once F1 is blocked on it; a mark for any other plan, or with no plan, goes.
    /// Also notes when F1 was first seen blocked on the planned re-plan, for `blocked_ms`.
    fn replan_on_boot(&mut self, partition: PartitionId, now: Tick) {
        let Some(Rejoin::Planned { generation, replan }) = self.rejoins.get(&partition).copied()
        else {
            self.boot_seen_while_planned.remove(&partition);
            self.blocked_seen.remove(&partition);
            return;
        };
        let blocked = self.f1_blocked(partition);
        let plan = (generation, replan.since);
        match self.blocked_seen.get(&partition) {
            Some(&(seen_generation, seen_since, _))
                if blocked && (seen_generation, seen_since) == plan => {}
            _ if blocked => {
                self.blocked_seen
                    .insert(partition, (generation, replan.since, now));
            }
            _ => {
                self.blocked_seen.remove(&partition);
            }
        }
        let Some(mark) = self.boot_seen_while_planned.get(&partition).copied() else {
            return;
        };
        if (mark.generation, mark.since) != plan {
            tracing::info!(
                node = self.node.0,
                partition = partition.0,
                marked = mark.generation.0,
                planned = generation.0,
                member = mark.member.0,
                "rejoin_boot_mark_dropped"
            );
            self.boot_seen_while_planned.remove(&partition);
            return;
        }
        if blocked {
            self.replan_for_boot(partition, mark, replan, now);
        }
    }

    /// Send the planned re-plan `mark` names again at once, as [`Self::retry_blocked_rejoin`]
    /// does after its wait: the same `drop` and `rejoiner`, planned at the live boots.
    fn replan_for_boot(
        &mut self,
        partition: PartitionId,
        mark: BootMark,
        replan: Replan,
        now: Tick,
    ) {
        let Some(committed) = self.committed.get(&partition) else {
            return;
        };
        let epoch = committed.selected.root.owner_epoch;
        let blocked_ms = self
            .blocked_seen
            .get(&partition)
            .filter(|&&(generation, since, _)| (generation, since) == (mark.generation, mark.since))
            .map(|&(_, _, at)| HostClock::millis_until(at, now));
        tracing::info!(
            node = self.node.0,
            partition = partition.0,
            generation = mark.generation.0,
            member = mark.member.0,
            blocked_ms = ?blocked_ms,
            waited_ms = HostClock::millis_until(replan.since, now),
            dropped = ?replan.drop.map(|node| node.0),
            "rejoin_replan_on_boot"
        );
        self.boot_seen_while_planned.remove(&partition);
        self.blocked_seen.remove(&partition);
        self.start_revoke(
            partition,
            epoch,
            Replan {
                since: now,
                ..replan
            },
        );
        self.boot_replans.insert(partition, now);
    }

    /// #202: whether this node is re-planning `partition` at a restarted copy's new boot (the
    /// #67 Wait 2 case, A-R433, A-R434): a boot mark held for the plan that is planned now, or
    /// the partition's rejoin (revoking or planned) is the re-plan [`Self::replan_for_boot`]
    /// started. `Db::wait_ready` waits on a `Blocked` owner it runs only while this holds
    /// (A-R196 narrowed by the lead, 2026-11-21). Any other re-plan, a
    /// [`Self::retry_blocked_rejoin`] included, is not one.
    pub(crate) fn boot_replan_pending(&self, partition: PartitionId) -> bool {
        match self.rejoins.get(&partition) {
            Some(Rejoin::Planned { generation, replan }) => {
                self.boot_seen_while_planned
                    .get(&partition)
                    .is_some_and(|mark| {
                        (mark.generation, mark.since) == (*generation, replan.since)
                    })
                    || self.boot_replans.contains_key(&partition)
            }
            Some(Rejoin::Revoking { .. }) => self.boot_replans.contains_key(&partition),
            None => false,
        }
    }

    /// A-R329: a member a drop left out of `partition` that started again since, while `config`
    /// (the commit's) pins fewer regular copies than rf3. The restart re-plan pins it again as
    /// a shadow, which L1 never counts and R1 catches up by its probe and catch-up cursor; [`Self::shadow_duty`]
    /// promotes it once it reaches the cutoff. A member pinned in any role, a shadow included,
    /// is already re-added. Only a boot newer than the one the drop recorded counts. That is the
    /// committed boot, so a copy dropped after a restart the commit never pinned (b10's
    /// rejoiner) is re-added at once, and a copy dropped at its live boot waits for a restart.
    /// A left-out entry at `UNLINKED_BOOT` is no proof of a restart and is skipped (S4-20).
    /// #107: the one exception is the partition and node [`Self::live_readd_duty`] armed for its
    /// own call, which may be re-added at the boot it was left out at.
    fn readd_candidate(&self, partition: PartitionId, config: &PartitionConfig) -> Option<Member> {
        self.left_out.get(&partition)?.iter().copied().find(|left| {
            // An `admin rebuild` waiting on this drop is not undone by a re-add: the node
            // comes back only once restarted on its wiped folder (M11, b3).
            let rebuilding = self.rebuild_asks.values().any(|ask| ask.node == left.node);
            // S4-20: `UNLINKED_BOOT` is what a promote pins a copy at when it could not see
            // the copy's boot. No process runs at it, so any live boot is "newer" and the
            // comparison would prove nothing. [`Self::restore_left_out`] records the live boot
            // at first sight, and only a boot newer than that re-adds.
            // #107: the boot it was left out at, too, for the one partition and node
            // [`Self::live_readd_duty`] armed around its own call.
            let armed = self.live_readd.armed == Some((partition, left.node));
            left.boot != crate::admin::UNLINKED_BOOT
                && Self::readd_slot_available(&config.members, left)
                && !rebuilding
                && self
                    .links
                    .boot_of(left.node)
                    .is_some_and(|live| live > left.boot || (armed && live == left.boot))
        })
    }

    /// A shadow occupies a slot. Refills can also take the excluded node's copy identity.
    fn readd_slot_available(pinned: &[Member], left: &Member) -> bool {
        pinned.len() < crate::admin::RF
            && !pinned
                .iter()
                .any(|member| member.node == left.node || member.copy == left.copy)
    }

    /// #80 S4 (S-2): whether a re-plan this owner builds may pin `node` as a new member: `node` is
    /// a live member of this process's `Net`, which its `nodes/` watcher keeps the live records
    /// ([`crate::net::Net::set_members`]). Not, and it is left out, logged
    /// `replan_member_not_live`. In-process links have no `Net` and no records: always.
    fn pinnable(&self, partition: PartitionId, node: NodeId) -> bool {
        let Some(net) = self.links.net() else {
            return true;
        };
        if net.members().contains(&node) {
            return true;
        }
        #[cfg(test)]
        if self.pin_anyway(partition, node) {
            return true;
        }
        tracing::warn!(
            node = self.node.0,
            partition = partition.0,
            member = node.0,
            members_revision = net.members_revision(),
            "replan_member_not_live"
        );
        false
    }

    /// [`ReplanHold::pin_once`]: the first re-plan of this instance to ask pins `node` although
    /// it is not live, as a re-plan built before the remove would (the plan-to-CAS window).
    #[cfg(test)]
    fn pin_anyway(&self, partition: PartitionId, node: NodeId) -> bool {
        let Some(instance) = self.instance else {
            return false;
        };
        let mut once = PIN_ONCE
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let before = once.len();
        once.retain(|armed| *armed != (instance, node));
        if once.len() == before {
            return false;
        }
        tracing::warn!(
            node = self.node.0,
            partition = partition.0,
            member = node.0,
            "test_pinned_not_live"
        );
        true
    }

    /// [`ReplanHold`]: a re-plan of this instance that re-adds the held node waits here, before
    /// it reads anything, until the row releases it. A hold never released faults this host
    /// after [`REPLAN_HOLD_PATIENCE`], naming the hook, so the row fails instead of hanging.
    #[cfg(test)]
    fn replan_hold(&self, partition: PartitionId, rejoiner: Option<NodeId>) -> Result<(), Fault> {
        let (Some(instance), Some(rejoiner)) = (self.instance, rejoiner) else {
            return Ok(());
        };
        let hold = REPLAN_HOLDS
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .find(|hold| hold.instance == instance && hold.rejoiner == rejoiner)
            .cloned();
        let Some(hold) = hold else {
            return Ok(());
        };
        hold.reached
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        tracing::info!(
            node = self.node.0,
            partition = partition.0,
            rejoiner = rejoiner.0,
            "test_replan_held"
        );
        let patience = test_patience(REPLAN_HOLD_PATIENCE);
        let deadline = Instant::now() + patience;
        while !hold.released.load(std::sync::atomic::Ordering::SeqCst) {
            if Instant::now() >= deadline {
                tracing::error!(
                    node = self.node.0,
                    partition = partition.0,
                    rejoiner = rejoiner.0,
                    "test_replan_hold_never_released"
                );
                return Err(Fault::from(format!(
                    "test hook: node {}'s re-plan of partition {} re-adding node {} was held \
                     {patience:?} and never released (ReplanHold::release)",
                    self.node.0, partition.0, rejoiner.0
                )));
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        Ok(())
    }

    /// D10 (A-R398): each member the commit this node knew pinned and `result` (committed here)
    /// does not, at the boot it was pinned at, is left out, as [`Self::drained`] records a
    /// drop. That covers a drop this node never planned: a promote's plan pins only the members
    /// it keeps, so without this the owner a promote dropped is never a [`Self::readd_candidate`]
    /// and stays out for good.
    fn note_left_out(&mut self, partition: PartitionId, result: &RecoveryResult) {
        let Some(prior) = self.committed.get(&partition) else {
            return;
        };
        let pinned = &result.committed.pinned_config.members;
        let gone: Vec<Member> = prior
            .committed
            .pinned_config
            .members
            .iter()
            .filter(|member| member.node != self.node)
            .filter(|member| !pinned.iter().any(|pin| pin.node == member.node))
            .copied()
            .collect();
        if gone.is_empty() {
            return;
        }
        tracing::info!(
            node = self.node.0,
            partition = partition.0,
            generation = result.new_generation.0,
            left_out = ?gone.iter().map(|member| (member.node.0, member.boot.0)).collect::<Vec<_>>(),
            "commit_left_out"
        );
        // #107: the cause this node's own plan for this commit carried for the copy it drops.
        // Any other way out (an operator's drop, a promote, a give-up, a commit planned
        // elsewhere) makes the copy restart-only again.
        let cause = match self.rejoins.get(&partition) {
            Some(Rejoin::Planned { generation, replan })
                if *generation == result.new_generation =>
            {
                replan.drop.zip(replan.cause)
            }
            _ => None,
        };
        for left in &gone {
            let key = (partition, left.node);
            match cause.filter(|(dropped, _)| *dropped == left.node) {
                Some((_, why)) => {
                    tracing::info!(
                        node = self.node.0,
                        partition = partition.0,
                        generation = result.new_generation.0,
                        left_out = left.node.0,
                        boot = left.boot.0,
                        clock = why.clock.name(),
                        link_lost = why.link_lost,
                        "drop_clocked_recorded"
                    );
                    self.live_readd.clocked.insert(key, why);
                }
                None => {
                    self.live_readd.clocked.remove(&key);
                }
            }
            self.live_readd.links.remove(&key);
        }
        let entry = self.left_out.entry(partition).or_default();
        for left in gone {
            entry.retain(|member| member.node != left.node);
            entry.push(left);
        }
    }

    /// D9 (A-R398, arch-s2 S2-4): the restarted regular secondary a restart re-plan pins again
    /// as a shadow. A restarted copy is behind by whatever it missed, and a wiped one holds
    /// nothing; pinned regular, L1 counts it and refuses writes until it has caught up, for as
    /// long as the copy takes. As a shadow L1 never counts it and F1's barrier skips it, so
    /// writes go on with the two regular copies while R1 catches it up, and
    /// [`Self::shadow_duty`] promotes it once it reaches the cutoff (two short re-plans, the
    /// `behind` case's). Only from an `Active` commit, for a plain restart (no drop, not the
    /// promote), and only when two regular copies whose pinned boot is current, and which
    /// this owner can reach (ADV-2, A-R406: a held peer would leave a read-only plan), stay
    /// pinned: otherwise the rejoiner stays regular, as before.
    fn restart_shadowed(&self, committed: &RecoveryResult, replan: Replan) -> Option<NodeId> {
        if !self.restart_shadow
            || replan.promote
            || replan.drop.is_some()
            || committed.mode != PartitionMode::Active
        {
            return None;
        }
        let rejoiner = replan.rejoiner?;
        let members = &committed.committed.pinned_config.members;
        let restarted = members.iter().find(|member| {
            member.node == rejoiner
                && member.node != self.node
                && member.role == ReplicaRole::RegularSecondary
                && self
                    .links
                    .boot_of(member.node)
                    .is_some_and(|live| live > member.boot)
        })?;
        let current = members
            .iter()
            .filter(|member| member.node != restarted.node && member.role != ReplicaRole::Shadow)
            .filter(|member| {
                member.node == self.node
                    || (self.linked(member.node)
                        && self
                            .links
                            .boot_of(member.node)
                            .is_some_and(|live| live == member.boot))
            })
            .count();
        (current >= 2).then_some(restarted.node)
    }

    /// Ask A1 to revoke `partition`'s committed `epoch`, whose `DrainProof` [`Self::drained`]
    /// plans the next generation from, without `drop` when one is named. `rejoiner` is the
    /// restarted member the plan links again, if it is for one.
    fn revoke(
        &mut self,
        partition: PartitionId,
        epoch: OwnerEpoch,
        drop: Option<NodeId>,
        rejoiner: Option<NodeId>,
    ) {
        let replan = Replan {
            drop,
            rejoiner,
            promote: false,
            since: self.clock.now(),
            release: TailRelease::default(),
            cause: None,
        };
        self.start_revoke(partition, epoch, replan);
    }

    /// Ask A1 to revoke `partition`'s committed `epoch` for `replan`.
    fn start_revoke(&mut self, partition: PartitionId, epoch: OwnerEpoch, replan: Replan) {
        // #202: a re-plan with another `since` is not the boot re-plan any more (a T7 re-ask
        // keeps the `since`, and stays it).
        if self.boot_replans.get(&partition) != Some(&replan.since) {
            self.boot_replans.remove(&partition);
        }
        self.rejoins
            .insert(partition, Rejoin::Revoking { epoch, replan });
        if self.authority.state().is_held() {
            self.revoke_unheld.remove(&partition);
        } else {
            tracing::info!(
                node = self.node.0,
                partition = partition.0,
                epoch = epoch.0,
                "revoke_asked_unheld"
            );
            self.revoke_unheld.insert(partition);
        }
        let revoke = AuthorityEvent::RevokeEpochRequested { partition, epoch };
        self.push(
            Site {
                partition,
                correlation: REJOIN,
            },
            EventKind::Kernel(KernelEvent::Authority(revoke)),
            false,
            None,
        );
    }

    /// A1's `DrainProof`: the epoch the re-plan revoked is durable, so no write is admitted
    /// under it again. Plan the next generation with every member at the boot its link reports
    /// now, fenced by the drain at the commit's revision (#42; the sim's `reinspect_now`). A
    /// member the re-plan drops is left out (M10 S2 part (b)). `proved` is the epoch whose
    /// persisted revocation A1 answered; a proof for any other epoch plans nothing (A-R321).
    fn drained(&mut self, site: Site, proved: Option<OwnerEpoch>) -> Result<(), Fault> {
        let partition = site.partition;
        let Some(proved) = proved else {
            return Err(Fault::from(format!(
                "drain proof for partition {} outside an EpochRevocationPersisted step",
                partition.0
            )));
        };
        let Some(Rejoin::Revoking { epoch, replan }) = self.rejoins.get(&partition).copied() else {
            tracing::warn!(
                node = self.node.0,
                partition = partition.0,
                rejoin = ?self.rejoins.get(&partition),
                "drain_proof_unasked"
            );
            return Ok(());
        };
        if proved != epoch {
            tracing::warn!(
                node = self.node.0,
                partition = partition.0,
                proved = proved.0,
                revoking = epoch.0,
                "drain_proof_stale"
            );
            return Ok(());
        }
        let committed = self.committed.get(&partition).ok_or_else(|| {
            Fault::from(format!(
                "drain proof for partition {} with no commit to plan from",
                partition.0
            ))
        })?;
        let root = committed.selected.root;
        if root.owner_epoch != epoch {
            return Err(Fault::from(format!(
                "drain proof for partition {}: epoch {} was revoked but the commit now serves \
                 epoch {}",
                partition.0, epoch.0, root.owner_epoch.0
            )));
        }
        // R8-3: the held note only for the generation this plan supersedes. Any other, and the
        // plan could write an older note than the record's, so it waits for the record's.
        let generation = committed.new_generation;
        match self.without.get(&partition) {
            Some((held, _, note)) if *held == generation => {
                let note = note.clone();
                self.rejoin_plan(partition, replan, note)
            }
            // An unbound F1 fires no note and its layout carries none: nothing to read or to lose.
            None if self.instance.is_none() => {
                self.rejoin_plan(partition, replan, CommittedWithout::default())
            }
            held => {
                tracing::info!(
                    node = self.node.0,
                    partition = partition.0,
                    generation = generation.0,
                    held = ?held.map(|(held, _, _)| held.0),
                    "replan_note_reread"
                );
                self.control
                    .read_replan_note(self.node, self.boot, partition, epoch, generation);
                Ok(())
            }
        }
    }

    /// The record's note, read for a re-plan whose held one was behind: the re-plan goes on
    /// when it is still the one that asked.
    fn replan_note_read(
        &mut self,
        partition: PartitionId,
        epoch: OwnerEpoch,
        generation: Generation,
        note: CommittedWithout,
    ) -> Result<(), Fault> {
        let replan = match self.rejoins.get(&partition).copied() {
            Some(Rejoin::Revoking {
                epoch: revoking,
                replan,
            }) if revoking == epoch
                && self
                    .committed
                    .get(&partition)
                    .is_some_and(|committed| committed.new_generation == generation) =>
            {
                replan
            }
            other => {
                tracing::info!(
                    node = self.node.0,
                    partition = partition.0,
                    generation = generation.0,
                    rejoin = ?other,
                    "replan_note_stale"
                );
                return Ok(());
            }
        };
        self.rejoin_plan(partition, replan, note)
    }

    /// The re-plan of a drained epoch, carrying `note` (#80 S5n): `Plan` and the fence to a
    /// fresh F1.
    fn rejoin_plan(
        &mut self,
        partition: PartitionId,
        replan: Replan,
        note: CommittedWithout,
    ) -> Result<(), Fault> {
        #[cfg(test)]
        self.replan_hold(partition, replan.rejoiner)?;
        let committed = self.committed.get(&partition).ok_or_else(|| {
            Fault::from(format!(
                "re-plan of partition {} with no commit to plan from",
                partition.0
            ))
        })?;
        let root = committed.selected.root;
        let anchor = LineageAnchor {
            lineage: root,
            base_seq: committed.selected.cutoff_seq,
            base_digest: committed.selected.cutoff_digest,
        };
        let pinned = &committed.committed.pinned_config;
        let prior = PriorRecord {
            members: Some(pinned.members.iter().map(PriorMember::of).collect()),
            note,
            ledger: committed.ledger.clone(),
        };
        let shadowed = self.restart_shadowed(committed, replan);
        let mut members: Vec<Member> = pinned
            .members
            .iter()
            .filter(|member| Some(member.node) != replan.drop)
            .map(|member| {
                let boot = if member.node == self.node {
                    self.boot
                } else {
                    // A member with no link keeps the boot it was pinned at: F1 then cannot
                    // reach it, which its barrier names.
                    self.links.boot_of(member.node).unwrap_or(member.boot)
                };
                // A-R329, A-R366: only `Self::shadow_duty`'s re-plan promotes its shadow; a
                // restarted shadow stays a shadow at its live boot.
                let promoted = replan.promote
                    && member.role == ReplicaRole::Shadow
                    && Some(member.node) == replan.rejoiner;
                let role = if promoted {
                    ReplicaRole::RegularSecondary
                } else if Some(member.node) == shadowed {
                    ReplicaRole::Shadow
                } else {
                    member.role
                };
                Member {
                    boot,
                    role,
                    ..*member
                }
            })
            .collect();
        // A-R329: a rejoiner that is not pinned is a member a drop left out, linked again as a
        // shadow at the boot its link reports. L1 never counts a shadow, and R1 feeds it by its
        // probe and catch-up cursor; [`Self::shadow_duty`] promotes it once it reaches the cutoff.
        let readded = replan.rejoiner.and_then(|node| {
            let left = self
                .left_out
                .get(&partition)?
                .iter()
                .find(|left| left.node == node)?;
            let free = !pinned
                .members
                .iter()
                .any(|member| member.node == node || member.copy == left.copy);
            free.then(|| Member {
                boot: self.links.boot_of(node).unwrap_or(left.boot),
                role: ReplicaRole::Shadow,
                ..*left
            })
        });
        // M11 D1: a left-out target is the re-add above too; it is pinned once, as that.
        let joining = readded
            .is_none()
            .then(|| self.move_shadow(partition, replan, &pinned.members))
            .flatten()
            .or_else(|| {
                readded
                    .is_none()
                    .then(|| self.refill_shadow(partition, replan, &pinned.members))
                    .flatten()
            });
        // #80 S4 (S-2): a re-add or a move's target is pinned only while its record is live,
        // read at the commit, so a re-add held across `admin::remove_node` pins nothing.
        let readded = readded.filter(|member| self.pinnable(partition, member.node));
        let joining = joining.filter(|member| self.pinnable(partition, member.node));
        for member in readded.into_iter().chain(joining) {
            members.push(member);
            members.sort_by_key(|member| member.copy);
        }
        if let Some(left) = replan
            .drop
            .and_then(|node| pinned.members.iter().find(|member| member.node == node))
        {
            let entry = self.left_out.entry(partition).or_default();
            entry.retain(|member| member.node != left.node);
            entry.push(*left);
        }
        // A1's own view when it published one; the plan's otherwise. A1 replaces it at the
        // install after commit either way (as `admin::heal`).
        let (view, view_source) = match self.authority_views.get(&partition) {
            Some(view) => (view, "published"),
            None => (&committed.committed.authority_view, "committed"),
        };
        let revision = committed.committed.revision;
        let version = ConfigVersion(pinned.config_version.0 + 1);
        let generation = root.generation.next();
        let boots: Vec<(u32, u64)> = members.iter().map(|m| (m.node.0, m.boot.0)).collect();
        // PR #74 F-001 (ruling A-R477): a promote that leaves a copy out (a move's source) commits
        // only with its rejoiner, the move's target, in the barrier. Otherwise F1 blocks naming
        // it, and [`Self::move_blocked`] gives the move up with the source kept.
        let must_hold: BTreeSet<CopyId> = replan
            .rejoiner
            .filter(|_| replan.promote && replan.drop.is_some())
            .and_then(|node| members.iter().find(|member| member.node == node))
            .map(|member| member.copy)
            .into_iter()
            .collect();
        let mut plan = crate::admin::recovery_plan(
            anchor,
            version,
            members,
            self.boot,
            view.grant_id,
            view.authority_generation,
            prior,
        );
        plan.must_hold = must_hold;
        plan.release = replan.release;
        let fence = FencingProof {
            partition,
            prior_generation: root.generation,
            prior_owner_epoch: root.owner_epoch,
            prior_grant_id: view.grant_id,
            prior_boot_id: self.boot,
            revocation: Revocation::DurableDrain {
                ack_revision: revision,
            },
            control_revision: revision,
            decision_tick: self.clock.now(),
        };
        tracing::info!(
            node = self.node.0,
            partition = partition.0,
            generation = generation.0,
            config_version = version.0,
            control_revision = revision.0,
            view_source,
            boots = ?boots,
            dropped = ?replan.drop.map(|node| node.0),
            rejoiner = ?replan.rejoiner.map(|node| node.0),
            readded = ?readded.map(|member| member.node.0),
            joining = ?joining.map(|member| member.node.0),
            shadowed = ?shadowed.map(|node| node.0),
            must_hold = ?plan.must_hold.iter().map(|copy| copy.0).collect::<Vec<_>>(),
            release_through = ?plan.release.through.map(|seq| seq.0),
            release_no_intact_copy = plan.release.no_intact_copy,
            "rejoin_plan"
        );
        self.rejoins
            .insert(partition, Rejoin::Planned { generation, replan });
        for event in [
            RecoveryEvent::Plan(Box::new(plan)),
            RecoveryEvent::FenceProven(Box::new(fence)),
        ] {
            self.push(
                Site {
                    partition,
                    correlation: REJOIN,
                },
                EventKind::Kernel(KernelEvent::Recovery(event)),
                false,
                None,
            );
        }
        Ok(())
    }

    /// The commit that ends a restart re-plan. A peer that restarted again while it ran was
    /// pinned at its older boot, so the partition is checked once more: a newer boot supersedes
    /// (arch-s2).
    fn rejoin_committed(&mut self, partition: PartitionId, generation: Generation) {
        if let (Some(left), Some(committed)) = (
            self.left_out.get_mut(&partition),
            self.committed.get(&partition),
        ) {
            let pinned = &committed.committed.pinned_config.members;
            left.retain(|member| !pinned.iter().any(|pin| pin.node == member.node));
            // #107: a copy pinned regular again has returned; its drop is spent.
            self.live_readd.clocked.retain(|(at, node), _| {
                *at != partition
                    || !pinned
                        .iter()
                        .any(|pin| pin.node == *node && pin.role == ReplicaRole::RegularSecondary)
            });
        }
        // M3 exit: a re-added shadow promoted, left out or restarted (a newer boot pinned) is
        // no longer held; its clock and blocks belonged to the process the re-add pinned.
        if let Some(committed) = self.committed.get(&partition) {
            let pinned = &committed.committed.pinned_config.members;
            self.live_readd.shadows.retain(|(at, node), held| {
                *at != partition
                    || pinned.iter().any(|pin| {
                        pin.node == *node
                            && pin.role == ReplicaRole::Shadow
                            && pin.boot == held.boot
                    })
            });
        }
        let Some(Rejoin::Planned {
            generation: planned,
            replan,
        }) = self.rejoins.get(&partition).copied()
        else {
            return;
        };
        if generation < planned {
            return;
        }
        self.rejoins.remove(&partition);
        self.boot_replans.remove(&partition);
        self.readd_shadow_pinned(partition, generation, replan);
        let waited_ms = HostClock::millis_until(replan.since, self.clock.now());
        self.move_committed(partition, generation, waited_ms);
        self.refill_committed(partition, generation, waited_ms);
        tracing::info!(
            node = self.node.0,
            partition = partition.0,
            generation = generation.0,
            "rejoin_committed"
        );
        if let Some(why) = self.rejoin_if_stale(partition) {
            tracing::info!(
                node = self.node.0,
                partition = partition.0,
                why,
                "rejoin_current"
            );
        }
    }

    /// M10 S2 part (b): re-plan a partition without a copy. Two clocks:
    /// - Unreachable (#67, A-R435; D1, #93), `unreachable_drop_after_millis`: a regular
    ///   secondary this owner has had no link to for the clock ([`Self::count_unreachable`])
    ///   goes first, when every member the drop keeps is linked
    ///   ([`Self::unreachable_past_clock`]), while [`Self::may_drop_unreachable`] holds, so an
    ///   idle partition too. A rejoin or a commit does not restart it.
    /// - Paused (rulings A-R281 M1, A-R282 N1), `peer_drop_after_millis`: only while writes are
    ///   paused now ([`Self::holding_up`]), a reachable copy's clock, for the copy L1
    ///   refuses writes on account of. It starts again on an admit, a membership commit, a
    ///   different blamed copy, or that copy's durable sequence advancing, so a copy still
    ///   catching up is never dropped.
    ///
    /// After every partition, #107's [`Self::live_readd_duty`]: with `Timeouts::live_readd` on,
    /// a copy either clock dropped here (the paused one only with the link seen down) is
    /// re-added at the boot it still runs once its link is back, one due copy per check. Off,
    /// it does nothing and a dropped copy returns only at its restart.
    fn drop_duty(&mut self, now: Tick) {
        let partitions: Vec<PartitionId> = self.committed.keys().copied().collect();
        for partition in partitions {
            self.replan_on_boot(partition, now);
            self.retry_blocked_rejoin(partition, now);
            self.repair_duty(partition, now);
            self.shadow_duty(partition, now);
            self.shadow_give_up_duty(partition, now);
            self.live_readd_shadow_duty(partition, now);
            self.move_target_lost_duty(partition);
            // G6: counted before the early return, so it runs through a rejoin.
            self.count_unreachable(partition, now);
            self.warn_lagging(partition, now);
            self.restore_left_out(partition);
            self.warn_left_out(partition, now);
            // D1 (#93): ahead of the gate below, so an idle partition, which L1 never pauses,
            // drops a dead copy too.
            if self.may_drop_unreachable(partition, now) {
                if let Some((blame, unreachable_ms)) = self.unreachable_past_clock(partition, now) {
                    self.drop_copy(partition, blame, unreachable_ms, DropClock::Unreachable);
                    continue;
                }
            }
            // A lagging clock starts no earlier than its copy's Warn (#249 review): a blame
            // kept from a pause on the same copy at the same durable sequence would otherwise
            // drop a linked copy well short of `peer_drop_after_millis` after it is warned.
            let (copy, durable, clock, not_before) = match self.holding_up(partition, now) {
                Some((copy, durable)) => (copy, durable, DropClock::Paused, None),
                None => match self.lagging_past_pause(partition, now) {
                    Some((copy, durable, warned_at)) => {
                        (copy, durable, DropClock::Lagging, Some(warned_at))
                    }
                    None => {
                        self.blamed.remove(&partition);
                        continue;
                    }
                },
            };
            let unlinked = self
                .committed
                .get(&partition)
                .and_then(|committed| holder_of(&committed.committed.pinned_config.members, copy))
                .is_some_and(|node| !self.linked(node));
            let mut blame = Blame::next(self.blamed.get(&partition), copy, durable, now)
                .seen_unlinked(unlinked);
            if let Some(warned_at) = not_before {
                blame.since = blame.since.max(warned_at);
            }
            self.blamed.insert(partition, blame);
            let blamed_ms = HostClock::millis_until(blame.since, now);
            if blamed_ms >= self.peer_drop_after_millis {
                self.drop_copy(partition, blame, blamed_ms, clock);
            }
        }
        self.live_readd_duty(now);
    }

    /// #107 slice 2a: re-add, at the boot it still runs, a copy this owner's own drop clock left
    /// out ([`LiveReadd::clocked`]), once its link is back. `Links::install` tells nobody of a
    /// same-boot reconnect, so this runs at every drop check, and ends in the restart path's
    /// [`Self::rejoin_if_stale`]: the copy is pinned again as a shadow, caught up by R1's probe
    /// and catch-up cursor, and promoted by [`Self::shadow_duty`] when its catch-up arrives
    /// ([`Self::shadow_at_head`]) or at a drop duty. With `live_readd` off it does nothing.
    ///
    /// The gate ([`Self::live_readd_refusal`]): this node is the pinned primary, no re-plan
    /// runs, the committed mode takes writes (`Active` or `DegradedRf2`, the test
    /// `Decided::ledger_for` sets L by), a slot is free, no rebuild or live move is under way on
    /// the partition, and the copy is left out at the boot its link reports. Then its link
    /// must have stayed up for `live_readd_hold_millis`, and it must answer an `Inspect` within
    /// one check with no fault. Rev 5 m4: one due copy per check, the one linked longest, so
    /// at most one probe per check reaches a peer's Host thread. A copy whose probe is not
    /// sent or not answered, or answers a fault, sits out a whole hold again
    /// ([`Self::live_readd_unanswered`]), so it cannot keep the other due copies from a probe.
    ///
    /// One attempt per drop: the plan's start spends the entry, so a re-add F1 blocks, or a
    /// shadow given up, leaves the copy restart-only. Slice 3 replaces this with a schedule.
    ///
    /// Protocol (Rev 5 m5, #107 slice 2b, ADR-rdb-0009 section 7): every peer that completes a
    /// handshake at [`crate::net::PROTOCOL_VERSION`] 10 or later has check A in [`Self::land_link`] (a
    /// refused landing in a commit that takes writes drops the live receiver), check B
    /// (`from_has_no_floor`) and the refusal mark (`AppendReceiver::refuse_landing`), which a
    /// `ReadOnly` return needs. A peer at 9 never links, so it is never probed or re-added
    /// here. The copy marks by this owner's setting, carried on the `Landed`, not by its own.
    /// Any change that weakens check A takes a bump.
    fn live_readd_duty(&mut self, now: Tick) {
        // A node no longer the pinned primary forgets its entries, so ownership coming back
        // later revives none. R5 (PR #181): a partition with no commit here yet is the reopen's
        // heal still committing, after its `HealLeftOut` and before its `Plan` lands; its
        // entries wait for that commit instead of being forgotten in the gap.
        let pending: BTreeSet<PartitionId> = self
            .live_readd
            .clocked
            .keys()
            .map(|(partition, _)| *partition)
            .filter(|partition| !self.committed.contains_key(partition))
            .collect();
        let owned: BTreeSet<PartitionId> = self
            .live_readd
            .clocked
            .keys()
            .map(|(partition, _)| *partition)
            .filter(|partition| pending.contains(partition) || self.is_pinned_primary(*partition))
            .collect();
        let live = &mut self.live_readd;
        live.clocked
            .retain(|(partition, _), _| owned.contains(partition));
        let keys: Vec<(PartitionId, NodeId)> = live
            .clocked
            .keys()
            .copied()
            .filter(|(partition, _)| !pending.contains(partition))
            .collect();
        live.links.retain(|key, _| keys.contains(key));
        live.refusals_logged
            .retain(|(partition, node, _)| keys.contains(&(*partition, *node)));
        if !live.on {
            live.probe = None;
            return;
        }
        for &key in &keys {
            self.live_readd_link_seen(key, now);
        }
        // Rev 5 m4: the due copy linked longest; on a tie, the lowest partition, then node.
        let mut due: Option<((PartitionId, NodeId), u64)> = None;
        for &key in &keys {
            if let Some(reason) = self.live_readd_refusal(key.0, key.1) {
                if self
                    .live_readd
                    .refusals_logged
                    .insert((key.0, key.1, reason))
                {
                    tracing::info!(
                        node = self.node.0,
                        partition = key.0 .0,
                        left_out = key.1 .0,
                        reason,
                        "live_readd_refused"
                    );
                }
                continue;
            }
            let Some(LinkSeen::Up { since, .. }) = self.live_readd.links.get(&key).copied() else {
                continue;
            };
            let linked_ms = HostClock::millis_until(since, now);
            if linked_ms >= self.live_readd.hold_millis
                && due.is_none_or(|(_, longest)| linked_ms > longest)
            {
                due = Some((key, linked_ms));
            }
        }
        let Some(((partition, node), linked_ms)) = due else {
            self.live_readd.probe = None;
            return;
        };
        // Last check's probe, when it was of this same copy.
        let probe = match self.live_readd.probe.take() {
            Some((sent, probed, (probed_node, answer)))
                if (probed, probed_node) == (partition, node) =>
            {
                Some((sent, answer))
            }
            _ => None,
        };
        let Some((sent, answer)) = probe else {
            let (reply, answer) = mpsc::channel();
            let probe = Msg::Inspect { partition, reply };
            if self.links.send(self.node, node, probe).is_err() {
                self.live_readd_unanswered(partition, node, now, "send_failed");
                return;
            }
            tracing::info!(
                node = self.node.0,
                partition = partition.0,
                probed = node.0,
                linked_ms,
                "live_readd_probed"
            );
            self.live_readd.probe = Some((now, partition, (node, answer)));
            return;
        };
        // Its answer, within one check.
        let dropped = self.links.dropped();
        let Some(status) = inspect_answer(sent, now, (node, self.node), &dropped, &answer) else {
            self.live_readd_unanswered(partition, node, now, "no_answer");
            return;
        };
        if let Some(fault) = status.fault {
            tracing::warn!(
                node = self.node.0,
                partition = partition.0,
                left_out = node.0,
                reason = "faulted",
                fault = %fault,
                retry_in_ms = self.live_readd.hold_millis,
                "live_readd_refused"
            );
            self.live_readd_sit_out((partition, node), now);
            return;
        }
        self.live_readd.armed = Some((partition, node));
        let why = self.rejoin_if_stale(partition);
        self.live_readd.armed = None;
        let started = matches!(
            self.rejoins.get(&partition),
            Some(Rejoin::Revoking { replan, .. }) if replan.rejoiner == Some(node)
        );
        if !started {
            // `rejoin_if_stale` answers `None` when it started a re-plan: here, one for another
            // member (one at a newer boot than its pin, which the restart path takes first).
            let why = why.unwrap_or("a re-plan for another member started");
            tracing::info!(
                node = self.node.0,
                partition = partition.0,
                left_out = node.0,
                why,
                retry_in_ms = self.live_readd.hold_millis,
                "live_readd_not_planned"
            );
            // Review: as for a fault, a whole hold before the copy is probed again.
            self.live_readd_sit_out((partition, node), now);
            return;
        }
        let key = (partition, node);
        if let Some(boot) = self.links.boot_of(node) {
            self.live_readd.readding.insert(partition, (node, boot));
        }
        let cause = self.live_readd.clocked.remove(&key);
        self.live_readd.links.remove(&key);
        self.live_readd
            .refusals_logged
            .retain(|(at, left, _)| (*at, *left) != key);
        tracing::info!(
            node = self.node.0,
            partition = partition.0,
            readded = node.0,
            boot = ?self.links.boot_of(node).map(|boot| boot.0),
            clock = ?cause.map(|cause| cause.clock.name()),
            link_lost = ?cause.map(|cause| cause.link_lost),
            linked_ms,
            "live_readd_planned"
        );
    }

    /// #107: record how the link to `key`'s copy stands at `now` ([`LinkSeen`]). The hold
    /// starts when the link is seen up, and starts again when it is seen down or on another
    /// connection (review: a same-boot close and reconnect between two checks is a new link,
    /// which `Links::install` tells nobody of).
    fn live_readd_link_seen(&mut self, key: (PartitionId, NodeId), now: Tick) {
        let conn = if self.linked(key.1) {
            self.links.connection(self.node, key.1)
        } else {
            None
        };
        let seen = self.live_readd.links.get(&key).copied();
        let next = match (conn, seen) {
            (Some(conn), Some(LinkSeen::Up { conn: was, .. })) if was == conn => return,
            (Some(conn), was) => {
                if let Some(LinkSeen::Up { since, conn: old }) = was {
                    tracing::info!(
                        node = self.node.0,
                        partition = key.0 .0,
                        left_out = key.1 .0,
                        old_conn = old,
                        conn,
                        held_ms = HostClock::millis_until(since, now),
                        "live_readd_hold_restarted"
                    );
                }
                LinkSeen::Up { since: now, conn }
            }
            (None, Some(LinkSeen::Down { .. })) => return,
            (None, _) => LinkSeen::Down { since: now },
        };
        self.live_readd.links.insert(key, next);
    }

    /// #107: `key`'s copy is probed again only after a whole hold from `now`. A link that is
    /// down needs that anyway.
    fn live_readd_sit_out(&mut self, key: (PartitionId, NodeId), now: Tick) {
        if let Some(LinkSeen::Up { since, .. }) = self.live_readd.links.get_mut(&key) {
            *since = now;
        }
    }

    /// #107 (review blocker 1): the probe of a due copy went unsent or unanswered, so the copy
    /// sits out a whole link hold from `now` before it is probed again. Without that it stays
    /// the copy linked longest, and every check probes it again while no other due copy, on any
    /// partition, is ever probed.
    fn live_readd_unanswered(
        &mut self,
        partition: PartitionId,
        node: NodeId,
        now: Tick,
        why: &'static str,
    ) {
        // Review round 2: a warning, so a copy whose link is up but whose host never answers
        // stays visible while it keeps the restart warning ([`Self::warn_left_out`]) hidden.
        tracing::warn!(
            node = self.node.0,
            partition = partition.0,
            left_out = node.0,
            why,
            retry_in_ms = self.live_readd.hold_millis,
            "live_readd_unanswered"
        );
        self.live_readd_sit_out((partition, node), now);
    }

    /// #107: why [`Self::live_readd_duty`] may not re-add `node` to `partition` now, or `None`.
    /// Everything but the link hold and the probe. The slot, rebuild and pinned checks are
    /// [`Self::readd_candidate`]'s own, so a copy the gate passes is one the re-add takes: a
    /// gate looser than the candidate probed the copy and planned nothing at every hold.
    fn live_readd_refusal(&self, partition: PartitionId, node: NodeId) -> Option<&'static str> {
        if !self.is_pinned_primary(partition) {
            return Some("not_owner");
        }
        if self.rejoins.contains_key(&partition) {
            return Some("replan_running");
        }
        let committed = self.committed.get(&partition)?;
        // Rev 5 m1: the test `Decided::ledger_for` sets L by. `Blocked` never passes.
        if !matches!(
            committed.mode,
            PartitionMode::Active | PartitionMode::DegradedRf2
        ) {
            return Some("read_only");
        }
        let members = &committed.committed.pinned_config.members;
        if members.len() >= crate::admin::RF {
            return Some("no_free_slot");
        }
        // A rebuild of this partition, or of this node on any partition (the candidate's).
        if self.rebuild_asks.contains_key(&partition)
            || self.rebuild_asks.values().any(|ask| ask.node == node)
        {
            return Some("rebuild");
        }
        if self
            .moves
            .get(&partition)
            .is_some_and(|mv| mv.abandoned.is_none())
        {
            return Some("move");
        }
        let left = self
            .left_out
            .get(&partition)
            .and_then(|left| left.iter().find(|left| left.node == node));
        let Some(left) = left else {
            return Some("not_left_out");
        };
        if members
            .iter()
            .any(|member| member.node == node || member.copy == left.copy)
        {
            return Some("pinned");
        }
        // A newer boot is a restart, which the restart path re-adds.
        if self.links.boot_of(node) != Some(left.boot) {
            return Some("boot_changed");
        }
        None
    }

    /// Whether this node's last commit of `partition` pins it primary.
    fn is_pinned_primary(&self, partition: PartitionId) -> bool {
        self.committed.get(&partition).is_some_and(|committed| {
            committed
                .committed
                .pinned_config
                .members
                .iter()
                .any(|member| member.node == self.node && member.role == ReplicaRole::Primary)
        })
    }

    /// D1 (#93): whether the unreachable clock may drop a copy of `partition` now. Writes need
    /// not be paused, but it never runs through a rejoin, on a `ReadOnly` commit (A-R381), or
    /// when L1 refuses for anything but a pause, such as a divergence.
    fn may_drop_unreachable(&self, partition: PartitionId, now: Tick) -> bool {
        if self.rejoins.contains_key(&partition) || !self.is_pinned_primary(partition) {
            return false;
        }
        if self
            .committed
            .get(&partition)
            .is_none_or(|committed| committed.mode == PartitionMode::ReadOnly)
        {
            return false;
        }
        self.l1
            .get(&partition)
            .and_then(|l1| l1.protection.admission_state(now))
            .is_some_and(|state| state.allow || state.reason == Some(ErrorKind::ProtectionPaused))
    }

    /// S4a: rebuild what `left_out`, memory only, lost in a restart of this owner, and give a
    /// `UNLINKED_BOOT` entry its first real boot (S4-20). The boot recorded is always a live
    /// one, so [`Self::readd_candidate`]'s `live > left.boot` still means a real restart: a
    /// node up now waits for its next restart, which the runbook says to do after the owner
    /// is up.
    fn restore_left_out(&mut self, partition: PartitionId) {
        self.record_left_out_boots(partition, None);
    }

    fn note_startup_placement(&mut self, partition: PartitionId, result: &RecoveryResult) {
        if self.partition_count == 1
            && partition == crate::admin::PARTITION
            && self.committed.get(&partition).is_none_or(|before| {
                before.new_generation != result.new_generation
                    || before.committed.revision != result.committed.revision
            })
        {
            self.startup_placement_at = Some(Instant::now());
        }
    }

    /// Record just the current authenticated boot of an eligible, excluded peer. This
    /// advances the existing periodic observation before replying to the peer's status
    /// request. Re-admission still requires the normal fresh boot and recovery.
    fn observe_startup_peer(
        &mut self,
        partition: PartitionId,
        peer: NodeId,
        connection: u64,
        received: Instant,
        status: &NodeStatus,
    ) -> Option<BootId> {
        if self.partition_count != 1
            || partition != crate::admin::PARTITION
            || self.startup_placement_at.is_none_or(|at| received <= at)
            || status.admits != Some(true)
            || !self.is_pinned_primary(partition)
            || status.pinned.iter().any(|member| member.node == peer)
            || !crate::admin::placed(&self.nodes, partition, BOOT)
                .iter()
                .any(|seat| seat.node == peer)
            || self.rejoins.contains_key(&partition)
            || self.rebuild_asks.contains_key(&partition)
            || self.rebuild_asks.values().any(|ask| ask.node == peer)
            || self
                .moves
                .get(&partition)
                .is_some_and(|mv| mv.abandoned.is_none())
        {
            return None;
        }
        let boot = self
            .links
            .net()
            .and_then(|net| net.live_peer_boot(peer, connection))?;
        self.record_left_out_boots(partition, Some((peer, boot)));
        // A previous drop may already have recorded an earlier real boot. In either case
        // a boot newer than the authenticated one will pass readd_candidate's restart test.
        self.left_out
            .get(&partition)?
            .iter()
            .any(|left| {
                left.node == peer
                    && left.boot != crate::admin::UNLINKED_BOOT
                    && left.boot <= boot
                    && Self::readd_slot_available(&status.pinned, left)
            })
            .then_some(boot)
    }

    fn record_left_out_boots(
        &mut self,
        partition: PartitionId,
        observed: Option<(NodeId, BootId)>,
    ) {
        let links = &self.links;
        let live_boot = |node| match observed {
            Some((peer, boot)) => (peer == node).then_some(boot),
            None => links.boot_of(node),
        };
        for left in self.left_out.get_mut(&partition).into_iter().flatten() {
            if left.boot != crate::admin::UNLINKED_BOOT {
                continue;
            }
            if let Some(live) = live_boot(left.node) {
                tracing::info!(
                    node = self.node.0,
                    partition = partition.0,
                    left_out = left.node.0,
                    boot = live.0,
                    startup_inspection = observed.is_some(),
                    "left_out_boot_recorded"
                );
                left.boot = live;
            }
        }
        if self.rejoins.contains_key(&partition) || !self.is_pinned_primary(partition) {
            return;
        }
        let Some(committed) = self.committed.get(&partition) else {
            return;
        };
        let members = &committed.committed.pinned_config.members;
        // #80 S1b: the seats are where the partition was first placed over the declared nodes,
        // not nodes 1 to 3: a partition on {2, 3, 4} never re-seats node 1.
        let seats = crate::admin::placed(&self.nodes, partition, BOOT);
        if members.len() >= seats.len() {
            return;
        }
        let left_out = self.left_out.entry(partition).or_default();
        for seat in seats {
            let taken = members
                .iter()
                .chain(left_out.iter())
                .any(|member| member.node == seat.node || member.copy == seat.copy);
            if taken {
                continue;
            }
            let Some(live) = live_boot(seat.node) else {
                continue;
            };
            tracing::info!(
                node = self.node.0,
                partition = partition.0,
                left_out = seat.node.0,
                copy = seat.copy.0,
                boot = live.0,
                startup_inspection = observed.is_some(),
                "left_out_restored"
            );
            left_out.push(Member {
                boot: live,
                role: ReplicaRole::RegularSecondary,
                ..seat
            });
        }
    }

    /// S4a: say once per partition, node and boot that a left-out copy with a free slot stays
    /// out until it is restarted. Not for a boot [`Self::readd_candidate`] takes (the re-add is
    /// coming), an `admin rebuild`'s node, or a boot not yet seen. #107: nor for a copy with a
    /// live re-add still to come ([`LiveReadd::clocked`]), unless [`Self::live_readd_duty`] has
    /// seen its link down for `unreachable_drop_after_millis` (review: a link that never
    /// returns), as long again as the clock that dropped it.
    fn warn_left_out(&mut self, partition: PartitionId, now: Tick) {
        if !self.is_pinned_primary(partition) {
            return;
        }
        let Some(committed) = self.committed.get(&partition) else {
            return;
        };
        let members = &committed.committed.pinned_config.members;
        if members.len() >= crate::admin::RF {
            return;
        }
        let Some(left_out) = self.left_out.get(&partition) else {
            return;
        };
        for left in left_out {
            let pinned = members.iter().any(|member| member.node == left.node);
            let rebuilding = self.rebuild_asks.values().any(|ask| ask.node == left.node);
            let restarted = self
                .links
                .boot_of(left.node)
                .is_some_and(|live| live > left.boot);
            // #107: a copy with a live re-add still to come is not told to restart, until its
            // link has stayed down for the unreachable clock.
            let key = (partition, left.node);
            let gone = matches!(
                self.live_readd.links.get(&key),
                Some(LinkSeen::Down { since })
                    if HostClock::millis_until(*since, now) >= self.unreachable_drop_after_millis
            );
            let returning = self.live_readd.clocked.contains_key(&key) && !gone;
            if pinned
                || rebuilding
                || restarted
                || returning
                || left.boot == crate::admin::UNLINKED_BOOT
                || !self
                    .left_out_warned
                    .insert((partition, left.node, left.boot))
            {
                continue;
            }
            tracing::warn!(
                node = self.node.0,
                partition = partition.0,
                left_out = left.node.0,
                copy = left.copy.0,
                boot = left.boot.0,
                generation = committed.new_generation.0,
                owner_boot = self.boot.0,
                placement_revision = committed.committed.revision.0,
                action = %format!("restart node {} to bring it back", left.node.0),
                "copy_left_out_until_restart"
            );
        }
    }

    /// Issue #79 (option A, owner ruling 2026-11-20): L1 reads the durable quorum floor, the
    /// primary capped by its `min_regular_acks` most-durable regular secondaries, so a third copy
    /// that stops making records durable no longer pauses writes. This is the signal that
    /// replaces the pause: a regular secondary that stays below the floor of the pinned
    /// predicate for `pause_age_millis`, where L1 used to start refusing, is logged once at
    /// Warn as `copy_durable_lagging`. Its entry clears, with Info `copy_durable_lag_cleared`
    /// when it had warned, once the copy is durable through the floor it was first found below,
    /// or the current floor if that is lower,
    /// and is re-armed at once if it is still below the floor then. In RF2 no copy can sit
    /// below the floor, so it never fires there.
    ///
    /// It runs only while this node is the pinned primary and no rejoin runs. An entry goes
    /// silently when its copy leaves the pinned regular secondaries, or this node stops being
    /// the pinned primary (`membership_drop_planned` says why).
    fn warn_lagging(&mut self, partition: PartitionId, now: Tick) {
        if self.rejoins.contains_key(&partition) {
            return;
        }
        let tracker = self
            .is_pinned_primary(partition)
            .then(|| self.replication.primary(self.node, partition))
            .flatten()
            .map(|primary| primary.tracker());
        let Some(tracker) = tracker else {
            self.lagging.retain(|(at, _), _| *at != partition);
            return;
        };
        let pinned = tracker.config();
        let floor = tracker
            .durable_per_predicate()
            .into_iter()
            .find(|(version, _)| *version == pinned.config_version)
            .map_or(DurableSeq(0), |(_, floor)| floor);
        let generation = tracker.lineage().generation;
        let copies: Vec<(CopyId, NodeId, DurableSeq)> = tracker
            .regular_secondaries()
            .into_iter()
            .filter_map(|copy| {
                let peer = tracker.peer(copy)?;
                Some((copy, peer.node, peer.progress.durable))
            })
            .collect();
        self.lagging.retain(|(at, copy), _| {
            *at != partition || copies.iter().any(|(kept, _, _)| kept == copy)
        });
        for (copy, holder, durable) in copies {
            let key = (partition, copy);
            if let Some(entry) = self.lagging.get(&key).copied() {
                // Caught up with the floor it lagged, or with today's floor if that is lower
                // (#249 review: a floor that fell, as across a re-plan, must not keep it warned).
                if durable.0 >= entry.target.0.min(floor.0) {
                    self.lagging.remove(&key);
                    if entry.warned {
                        tracing::info!(
                            node = self.node.0,
                            partition = partition.0,
                            copy = copy.0,
                            durable = durable.0,
                            lagged_ms = HostClock::millis_until(entry.since, now),
                            "copy_durable_lag_cleared"
                        );
                    }
                }
            }
            if durable.0 < floor.0 {
                self.lagging.entry(key).or_insert(Lagging {
                    since: now,
                    target: floor,
                    warned: false,
                    warned_at: now,
                });
            }
            let Some(entry) = self.lagging.get_mut(&key) else {
                continue;
            };
            let lagging_ms = HostClock::millis_until(entry.since, now);
            if entry.warned || lagging_ms < self.budgets.pause_age_millis {
                continue;
            }
            entry.warned = true;
            entry.warned_at = now;
            let linked = self.linked(holder);
            let unreachable_ms = self
                .unreachable
                .get(&(partition, holder))
                .map(|count| HostClock::millis_until(count.since, now));
            tracing::warn!(
                node = self.node.0,
                partition = partition.0,
                generation = generation.0,
                copy = copy.0,
                holder = holder.0,
                durable = durable.0,
                floor = floor.0,
                behind = floor.0.saturating_sub(durable.0),
                lagging_ms,
                linked,
                unreachable_ms,
                "copy_durable_lagging"
            );
        }
    }

    /// #67 (A-R435 G1, G2): per pinned regular secondary of a partition this node is the
    /// pinned primary of, since when this owner has had no link to it ([`Self::linked`]). The
    /// count starts again when the member is linked at a check or reports another boot, and
    /// goes when the member leaves the commit or this node stops being its pinned primary. A
    /// half-open link counts as linked, so such a member keeps the paused clock only.
    fn count_unreachable(&mut self, partition: PartitionId, now: Tick) {
        let tracked: Vec<NodeId> = self
            .committed
            .get(&partition)
            .map(|committed| &committed.committed.pinned_config.members)
            .filter(|members| {
                members
                    .iter()
                    .any(|member| member.node == self.node && member.role == ReplicaRole::Primary)
            })
            .map(|members| {
                members
                    .iter()
                    .filter(|member| {
                        member.node != self.node && member.role == ReplicaRole::RegularSecondary
                    })
                    .map(|member| member.node)
                    .collect()
            })
            .unwrap_or_default();
        self.unreachable
            .retain(|(at, node), _| *at != partition || tracked.contains(node));
        for node in tracked {
            if self.linked(node) {
                self.unreachable.remove(&(partition, node));
                continue;
            }
            let boot = self.links.boot_of(node);
            if self
                .unreachable
                .get(&(partition, node))
                .is_some_and(|count| count.boot == boot)
            {
                continue;
            }
            tracing::info!(
                node = self.node.0,
                partition = partition.0,
                member = node.0,
                boot = ?boot.map(|boot| boot.0),
                "member_unreachable"
            );
            self.unreachable
                .insert((partition, node), Unreachable { since: now, boot });
        }
    }

    /// #67 (A-R435 G3-G5): the copy to drop on the unreachable clock, with how long it has been
    /// unreachable. Called only while [`Self::may_drop_unreachable`] holds. The member unreachable longest past
    /// `unreachable_drop_after_millis` (a tie to the lower copy id), and only when every member the
    /// drop keeps is linked and [`drop_target`] takes it. Otherwise `None`, and the paused
    /// clock decides as before (two down, say).
    fn unreachable_past_clock(&self, partition: PartitionId, now: Tick) -> Option<(Blame, u64)> {
        let committed = self.committed.get(&partition)?;
        let members = &committed.committed.pinned_config.members;
        let (since, copy, node) = members
            .iter()
            .filter_map(|member| {
                let count = self.unreachable.get(&(partition, member.node))?;
                (HostClock::millis_until(count.since, now) >= self.unreachable_drop_after_millis)
                    .then_some((count.since, member.copy, member.node))
            })
            .min_by_key(|(since, copy, _)| (since.0, copy.0))?;
        let kept_linked = members
            .iter()
            .filter(|member| member.node != self.node && member.node != node)
            .all(|member| self.linked(member.node));
        if !kept_linked || drop_target(members, Some(node), self.node).0.is_err() {
            return None;
        }
        let durable = self
            .replication
            .primary(self.node, partition)
            .and_then(|primary| primary.tracker().peer(copy).map(|peer| peer.progress))
            .unwrap_or(ReplicaProgress::EMPTY)
            .durable;
        let blame = Blame {
            copy,
            since,
            durable,
            refused_logged: false,
            link_lost: true,
        };
        Some((blame, HostClock::millis_until(since, now)))
    }

    /// M3's repair half (critic-degraded M3, ruling A-R282): a `ReadOnly` commit whose pinned
    /// member outside the barrier has been linked again for L1's resume hold is re-planned
    /// with the same members, so the next generation can take writes. Nothing else ends it:
    /// the member is pinned at the boot it runs, and a read-only partition holds no write up.
    /// This only repairs; only [`Self::drop_copy`] drops. A member that is down is left alone.
    ///
    /// Bounded (A-R346 M1). A repair whose F1 run cannot take the member in (its inventory
    /// refused, say) commits `ReadOnly` again, and repeating it would fence the partition every
    /// hold for ever. So once a repair has run, the next one runs at once only when a member it
    /// was for has moved: a new boot, a higher durable sequence, or its link down and up again.
    /// Otherwise it waits (A-R353): [`REPAIR_RETRY_FIRST_MILLIS`] after the repair, doubling at
    /// each retry up to [`REPAIR_RETRY_CAP_MILLIS`], because F1 can also leave a member out for
    /// a reason that passes (a late inventory), and a bound with no retry would then keep the
    /// partition read-only for good. A movement or a commit that is not `ReadOnly` starts the
    /// wait again from the first. A held repair is logged once per wait,
    /// `membership_repair_held`. While F1's rebuild is pinned nothing runs until F1's deadline
    /// reports a stall, and then only when no copy that latest stall named answers (A-R383,
    /// A-R426 M8): at cutoff 0 the pin is set on every commit, so a dead copy would otherwise
    /// hold a `ReadOnly` partition for good. A stalled copy whose status reports a tail above the
    /// pinned cutoff counts as not answering (issue #106), and S4d's tail hold decides instead.
    /// For a recorded tail, [`Self::sync_answer`] withholds the copy's proof (it reads only the
    /// recorded refusals), so the rebuild can never finish on it. An interrupted copy, read from
    /// staging, is not withheld there; S4d holds it as it holds any interrupted copy. The hold's
    /// start and end are logged at info, `membership_repair_rebuild_hold_started` and `_ended`,
    /// both naming the stalled nodes in `waits_on`. It ends when no member is outside
    /// (`no_member_outside`, or `not_read_only` once the commit is not `ReadOnly`), when the pin
    /// changes (`rebuild_not_pinned`), when no outside member is linked (`no_member_linked`),
    /// when a probe is read with no answer (`stalled_copy_silent`), or when the stalled copies
    /// stop holding at a check that heard answers.
    ///
    /// Answered (A-R350). Once the hold has passed, a check sends each linked member an
    /// `Inspect` and the next check reads the answers: an answer must arrive within one check.
    /// The repair runs for the members that answered, and the rest are probed again. A
    /// half-open link never repairs, so it never fences reads for nothing.
    ///
    /// Held (#79 S4d, widened by #105). When any member that answered reports [`TailRefused`], a
    /// repair cannot take that copy back: `land_link` and `survivor` would refuse it again, and
    /// F1 caps every commit to `ReadOnly` while its tail is held, so the loop would never end
    /// even with other members answering clean. Nothing is planned, the copies and reasons are
    /// logged `membership_repair_held` once per change, and the check runs again a hold later.
    /// Other refusals keep the back-off above.
    fn repair_duty(&mut self, partition: PartitionId, now: Tick) {
        #[cfg(test)]
        if self.hold_repairs {
            return;
        }
        let read_only = self
            .committed
            .get(&partition)
            .is_some_and(|committed| committed.mode == PartitionMode::ReadOnly);
        if !read_only {
            self.repaired.remove(&partition);
            self.tail_holds.remove(&partition);
        }
        let outside = self.read_only_outside(partition);
        // A-R383 as ruled by critic-bb (A-R426 M8): while F1's rebuild is pinned and F1 has
        // reported no stall for it, nothing repairs and nothing is probed
        // ([`rebuild_holds_repair`] with no answers).
        let pinned = self
            .rebuilds
            .get(&partition)
            .filter(|watch| watch.pinned)
            .map(|watch| watch.generation);
        let members: Vec<Member> = self
            .committed
            .get(&partition)
            .map(|committed| committed.committed.pinned_config.members.clone())
            .unwrap_or_default();
        if outside.is_empty() {
            // Rejoin, or this node no longer primary, empties the outside set of a partition that
            // is still read-only: name that, not a mode change.
            let reason = if read_only {
                "no_member_outside"
            } else {
                "not_read_only"
            };
            self.end_rebuild_hold(partition, reason);
        } else if self
            .rebuild_hold
            .get(&partition)
            .is_some_and(|(held, _)| pinned != Some(*held))
        {
            self.end_rebuild_hold(partition, "rebuild_not_pinned");
        }
        let latest = self.latest_stall.get(&partition);
        if outside.is_empty() || rebuild_holds_repair(pinned, latest, &[], &members) {
            self.repair_since.remove(&partition);
            self.repair_probes.remove(&partition);
            return;
        }
        let linked: Vec<NodeId> = outside
            .into_iter()
            .filter(|node| self.linked(*node))
            .collect();
        if linked.is_empty() {
            // Down: the next link is a new one, so the next repair may run. No stalled copy is
            // linked, so none can hold the repair (A-R383): the hold has ended.
            self.end_rebuild_hold(partition, "no_member_linked");
            self.repair_since.remove(&partition);
            self.repaired.remove(&partition);
            self.repair_probes.remove(&partition);
            return;
        }
        let since = *self.repair_since.entry(partition).or_insert(now);
        let linked_ms = HostClock::millis_until(since, now);
        if linked_ms < self.budgets.resume_hold_millis {
            return;
        }
        let Some(committed) = self.committed.get(&partition) else {
            return;
        };
        let generation = committed.new_generation;
        let epoch = committed.selected.root.owner_epoch;
        let marks = self.repair_marks(partition, &linked);
        // A-R353: with nothing moved, the next repair waits out the last one's wait, then runs
        // with the wait doubled; a movement runs it at once with the first wait.
        let mut wait_millis = self.repair_retry_first_millis;
        if let Some(last) = self.repaired.get_mut(&partition) {
            if !last.moved(&marks) {
                let waited = HostClock::millis_until(last.at, now);
                if waited < last.wait_millis {
                    if !last.logged {
                        last.logged = true;
                        tracing::info!(
                            node = self.node.0,
                            partition = partition.0,
                            generation = generation.0,
                            marks = ?marks,
                            retry_in_ms = last.wait_millis - waited,
                            "membership_repair_held"
                        );
                    }
                    return;
                }
                wait_millis = last.next_wait();
            }
        }
        // A-R350: a link that is up is not a member that answers. The repair runs only for a
        // member that answered an `Inspect` the previous check sent it; one that did not (a
        // half-open link, a stalled process) is probed again, and nothing is fenced for it. In
        // this process the answer comes back over its own channel, not over `Links`, so a member
        // whose direction back to this node is dropped is counted as not answering (A-R353).
        // `probe_read`: this check read the answers to a probe the previous check sent, so an
        // empty `answers` then means nobody answered, not that no probe was out yet.
        let (probe_read, answers): (bool, Vec<(NodeId, NodeStatus)>) =
            match self.repair_probes.remove(&partition) {
                Some((sent, probes))
                    if HostClock::millis_until(sent, now) <= 2 * DROP_CHECK_EVERY_MILLIS =>
                {
                    let dropped = self.links.dropped();
                    let answers = probes
                        .into_iter()
                        .filter(|(node, _)| linked.contains(node))
                        .filter_map(|(node, answer)| {
                            inspect_answer(sent, now, (node, self.node), &dropped, &answer)
                                .map(|status| (node, status))
                        })
                        .collect();
                    (true, answers)
                }
                _ => (false, Vec::new()),
            };
        let answered: Vec<NodeId> = answers.iter().map(|(node, _)| *node).collect();
        // Issue #105 unit 2 (design section 8.2): A-R383's first exception. A stalled copy that
        // reports an adoptable tail holds nothing, since the re-plan this repair starts is what
        // adopts it; holding would keep it `ReadOnly` for good (walk A).
        let adoptable = |node: &NodeId| {
            answers.iter().any(|(answered, status)| {
                answered == node
                    && status
                        .tail_refused
                        .is_some_and(|tail| tail.adoption.is_adoptable())
            })
        };
        // Issue #106: nor does a stalled copy whose status reports a tail above the pinned
        // cutoff. That status is one of two things, held for different reasons:
        // - A recorded tail (`Host.tail_refused`, from a landing or inventory). `sync_answer`
        //   reads only that map and withholds the copy's post-commit proof (`sync_withheld`,
        //   `reason=tail_held`), so it can never prove the rebuild A-R383 waits for.
        // - An interrupted copy (`interrupted_copy`, read from staging by `tail_refused_of`).
        //   `sync_answer` does not withhold for it; S4d's tail hold below holds it, as it holds
        //   any interrupted copy, so A-R383's hold would only hide it from `forget-tail`.
        // Either way S4d's tail hold below decides for it.
        let cutoff = self
            .rebuilds
            .get(&partition)
            .filter(|watch| watch.pinned)
            .map(|watch| watch.cutoff);
        let withholds = |node: &NodeId| {
            answers.iter().any(|(answered, status)| {
                answered == node
                    && status
                        .tail_refused
                        .zip(cutoff)
                        .is_some_and(|(tail, cutoff)| tail.head > cutoff)
            })
        };
        let holding: Vec<NodeId> = answered
            .iter()
            .copied()
            .filter(|node| !adoptable(node) && !withholds(node))
            .collect();
        if answered.is_empty() {
            // A probe read with no answer: no stalled copy answers, so none holds the repair
            // (A-R383). A check that only sends the first probe has heard nothing yet, and the
            // hold stands.
            if probe_read {
                self.end_rebuild_hold(partition, "stalled_copy_silent");
            }
            let probes: Vec<RepairProbe> = linked
                .iter()
                .filter_map(|&node| {
                    let (reply, answer) = mpsc::channel();
                    let probe = Msg::Inspect { partition, reply };
                    self.links
                        .send(self.node, node, probe)
                        .ok()
                        .map(|()| (node, answer))
                })
                .collect();
            tracing::debug!(
                node = self.node.0,
                partition = partition.0,
                generation = generation.0,
                probed = ?probes.iter().map(|(node, _)| node.0).collect::<Vec<_>>(),
                "membership_repair_probed"
            );
            self.repair_probes.insert(partition, (now, probes));
            return;
        }
        if rebuild_holds_repair(
            pinned,
            self.latest_stall.get(&partition),
            &holding,
            &members,
        ) {
            let stalled = self
                .latest_stall
                .get(&partition)
                .map(|(_, copies)| copies.clone())
                .unwrap_or_default();
            let waits_on: Vec<NodeId> = holding
                .iter()
                .copied()
                .filter(|node| {
                    members
                        .iter()
                        .any(|member| member.node == *node && stalled.contains(&member.copy))
                })
                .collect();
            if let Some(pinned) = pinned {
                let hold = (pinned, waits_on);
                if self.rebuild_hold.get(&partition) != Some(&hold) {
                    tracing::info!(
                        node = self.node.0,
                        partition = partition.0,
                        generation = pinned.0,
                        waits_on = ?hold.1.iter().map(|node| node.0).collect::<Vec<_>>(),
                        reason = "stalled_copy_answers",
                        "membership_repair_rebuild_hold_started"
                    );
                    self.rebuild_hold.insert(partition, hold);
                }
            }
            tracing::debug!(
                node = self.node.0,
                partition = partition.0,
                generation = generation.0,
                answered = ?answered.iter().map(|node| node.0).collect::<Vec<_>>(),
                "membership_repair_waits_on_rebuild"
            );
            return;
        }
        let ended = self.rebuild_hold.get(&partition).map(|(_, waits_on)| {
            if waits_on.iter().any(withholds) {
                "stalled_copy_withholds_proof"
            } else if waits_on.iter().any(adoptable) {
                "stalled_copy_tail_adoptable"
            } else {
                "stalled_copy_silent"
            }
        });
        if let Some(reason) = ended {
            self.end_rebuild_hold(partition, reason);
        }
        // #79 S4d, widened by #105: a member that answered holds a tail or an interrupted copy,
        // which no repair can take back. F1 caps any commit while that tail is held, so a repair
        // would only commit `ReadOnly` again, however many other members answer clean. It waits
        // another hold. Issue #105 unit 2: a repair runs when every tail held is adoptable, since
        // the re-plan's inventory adopts them (design section 10); one that is not holds it.
        let holds: Vec<TailHold> = answers
            .iter()
            .filter_map(|(node, status)| {
                let refused = status.tail_refused?;
                let copy = members.iter().find(|member| member.node == *node)?.copy;
                Some(TailHold {
                    node: *node,
                    copy,
                    refused,
                })
            })
            .collect();
        if !holds.is_empty()
            && !holds
                .iter()
                .all(|hold| hold.refused.adoption.is_adoptable())
        {
            self.hold_for_tails(partition, generation, holds);
            self.repair_since.insert(partition, now);
            return;
        }
        self.tail_holds.remove(&partition);
        self.repair_since.remove(&partition);
        self.repaired.insert(
            partition,
            RepairHeld {
                marks,
                at: now,
                wait_millis,
                logged: false,
            },
        );
        tracing::info!(
            node = self.node.0,
            partition = partition.0,
            generation = generation.0,
            epoch = epoch.0,
            outside = ?answered.iter().map(|node| node.0).collect::<Vec<_>>(),
            linked_ms,
            next_wait_ms = wait_millis,
            "membership_repair_planned"
        );
        self.revoke(partition, epoch, None, None);
    }

    /// Issue #61 R26 (b): `copy` caught up. When it is a member this node's `ReadOnly` commit
    /// left outside and F1 armed no rebuild (a two-copy plan never arms one, arch-s2 R2-M2),
    /// nothing else ends the window: the repair would first wait for the member's link to age
    /// `resume_hold_millis`. A caught-up copy has just proved it answers, so that wait is
    /// skipped: the next check probes it, and the one after re-plans (A-R350's probe still
    /// applies). Logged `read_only_repair_on_caught_up`.
    fn repair_on_caught_up(&mut self, partition: PartitionId, copy: CopyId) {
        let Some((generation, node)) = self.committed.get(&partition).and_then(|committed| {
            committed
                .committed
                .pinned_config
                .members
                .iter()
                .find(|member| member.copy == copy)
                .map(|member| (committed.new_generation, member.node))
        }) else {
            return;
        };
        if !self.read_only_outside(partition).contains(&node) {
            return;
        }
        let armed = self
            .recoveries
            .get(&partition)
            .is_some_and(|f1| f1.phase() == RecoveryPhase::Rebuilding);
        if armed {
            return;
        }
        let now = self.clock.now();
        let aged = Tick(now.0.saturating_sub(self.budgets.resume_hold_millis));
        let since = self.repair_since.entry(partition).or_insert(aged);
        *since = (*since).min(aged);
        self.caught_up_outside
            .insert(partition, (generation, copy, node));
        tracing::info!(
            node = self.node.0,
            partition = partition.0,
            generation = generation.0,
            copy = copy.0,
            holder = node.0,
            "read_only_repair_on_caught_up"
        );
    }

    /// Issue #106: the A-R383 hold [`Self::repair_duty`] logged as started has ended, for
    /// `reason`: logged once, `membership_repair_rebuild_hold_ended`. Nothing when none was held.
    fn end_rebuild_hold(&mut self, partition: PartitionId, reason: &'static str) {
        if let Some((generation, waits_on)) = self.rebuild_hold.remove(&partition) {
            tracing::info!(
                node = self.node.0,
                partition = partition.0,
                generation = generation.0,
                waits_on = ?waits_on.iter().map(|node| node.0).collect::<Vec<_>>(),
                reason,
                "membership_repair_rebuild_hold_ended"
            );
        }
    }

    /// A repair is held because every member that answered reports a [`TailRefused`] (#79 S4d):
    /// log `membership_repair_held` for each copy, once per change of what is held.
    fn hold_for_tails(
        &mut self,
        partition: PartitionId,
        generation: Generation,
        holds: Vec<TailHold>,
    ) {
        if self.tail_holds.get(&partition) == Some(&holds) {
            return;
        }
        for hold in &holds {
            tracing::warn!(
                node = self.node.0,
                partition = partition.0,
                generation = generation.0,
                copy = hold.copy.0,
                copy_node = hold.node.0,
                head = hold.refused.head.0,
                base = hold.refused.base.0,
                reason = hold.refused.reason,
                adoption = ?hold.refused.adoption,
                "membership_repair_held"
            );
        }
        self.tail_holds.insert(partition, holds);
    }

    /// [`RepairMark`]s for `nodes` of `partition`, as this node sees them now.
    fn repair_marks(&self, partition: PartitionId, nodes: &[NodeId]) -> Vec<RepairMark> {
        let tracker = self
            .replication
            .primary(self.node, partition)
            .map(|primary| primary.tracker());
        nodes
            .iter()
            .map(|&node| RepairMark {
                node,
                boot: self.links.boot_of(node),
                durable: tracker
                    .and_then(|tracker| {
                        tracker
                            .peers()
                            .find(|(_, peer)| peer.node == node)
                            .and_then(|(copy, _)| tracker.known(copy))
                    })
                    .map_or(DurableSeq(0), |known| known.durable),
            })
            .collect()
    }

    /// M11 thin slice: move the copy on `from` to `to`, or say where that move stands. Only the
    /// pinned primary takes it. The move is two re-plans through the restart machinery: the
    /// first pins `to` as a shadow (R1 catches it up by its probe and catch-up cursor, from seq 1), and once it
    /// reaches the cutoff [`Self::shadow_duty`] pins it regular and leaves `from` out in one
    /// commit. Membership changes only by those commits. Asking again resumes: the intent is
    /// in memory, and once `to` is pinned as a shadow the pin itself says what is moving (D2).
    /// Every refusal changes nothing and names the next step.
    fn move_step(
        &mut self,
        partition: PartitionId,
        from: NodeId,
        to: NodeId,
    ) -> Result<MoveAnswer, ApiError> {
        let step = crate::db::error::MOVE_STEP;
        let refuse = |detail: String| Err(ApiError::invalid(format!("{detail}; {step}")));
        let wait = |detail: String| {
            let mut error = ApiError::new(ErrorKind::Unavailable, format!("{detail}; {step}"));
            error.no_mutation = true;
            Err(error)
        };
        let Some(committed) = self.committed.get(&partition) else {
            return wait(format!(
                "node {} has committed no generation of partition {} yet: run the move again \
                 once it serves",
                self.node.0, partition.0
            ));
        };
        let members = committed.committed.pinned_config.members.clone();
        let generation = committed.new_generation;
        let mode = committed.mode.clone();
        let epoch = committed.selected.root.owner_epoch;
        let owner = members
            .iter()
            .find(|member| member.role == ReplicaRole::Primary)
            .map(|member| member.node);
        self.answers_as_owner(partition, owner)?;
        if from == to {
            return refuse(format!(
                "node {} is both the source and the target: name two different nodes",
                from.0
            ));
        }
        if from == self.node {
            // D3: the owner's copy moves only after the ownership does.
            return refuse(format!(
                "node {} owns partition {}: move the ownership first with `admin promote <other \
                 node> --drop {}`, then move its copy",
                from.0, partition.0, from.0
            ));
        }
        // #80 S4: a copy moves only onto a live member, the set this process's `Net` takes links
        // from (`Net::set_members`). In-process links have no `Net` and no records to check.
        if let Some(net) = self.links.net().filter(|net| !net.members().contains(&to)) {
            tracing::warn!(
                node = self.node.0,
                partition = partition.0,
                to = to.0,
                members_revision = net.members_revision(),
                "move_target_not_live"
            );
            return refuse(format!(
                "node {} is not a live member: no nodes/ record for it has reached node {}; add \
                 it with `admin add-node` and wait for its record, then move",
                to.0, self.node.0
            ));
        }
        let role = |node: NodeId| {
            members
                .iter()
                .find(|member| member.node == node)
                .map(|member| member.role)
        };
        let mut asked = self.moves.get(&partition).cloned();
        // Another ask that was given up, or whose move the commit shows done, is over.
        let over = |mv: &CopyMove| {
            mv.abandoned.is_some()
                || (role(mv.from).is_none() && role(mv.to) == Some(ReplicaRole::RegularSecondary))
        };
        if asked
            .as_ref()
            .is_some_and(|mv| over(mv) && (mv.from, mv.to) != (from, to))
        {
            self.moves.remove(&partition);
            asked = None;
        }
        let mut ours = asked
            .as_ref()
            .is_some_and(|mv| (mv.from, mv.to) == (from, to));
        if let Some((why, filled, lagged)) = asked
            .as_ref()
            .filter(|_| ours)
            .and_then(|mv| mv.abandoned.clone().map(|why| (why, mv.filled, mv.lagged)))
        {
            self.moves.remove(&partition);
            if filled {
                // A-R457 (a): the move pinned the target regular in a free slot and kept the
                // source; that is what it did, so the answer does not say it did nothing.
                let mut error = ApiError::new(
                    ErrorKind::Unavailable,
                    format!("{why}; {}", crate::db::error::MOVE_ENDED),
                );
                error.no_mutation = true;
                return Err(error);
            }
            // T9: once the give-up has committed and the target is reachable again, the re-run
            // starts the move afresh instead of repeating why the last one was given up.
            let back = role(to).is_none()
                && !self.rejoins.contains_key(&partition)
                && self.linked(to)
                && self.links.boot_of(to).is_some();
            // A-R459: a move given up for lag had its target reachable throughout, so `back`
            // would hold at once and the reason would never be said. It is said once; the entry
            // is gone, so the next ask starts the move afresh.
            if lagged || !back {
                return wait(why);
            }
            tracing::info!(
                node = self.node.0,
                partition = partition.0,
                from = from.0,
                to = to.0,
                "move_given_up_cleared"
            );
            asked = None;
            ours = false;
        }
        match (role(from), role(to)) {
            // A-R452: `moved` answers the ask this owner ran, or replays the move that last
            // committed here (amendment). The record cannot tell a source a move left out from
            // one that never held a copy (T1), so any other ask is refused.
            (None, Some(ReplicaRole::RegularSecondary))
                if ours || self.moved.get(&partition) == Some(&(from, to)) =>
            {
                if ours {
                    self.moves.remove(&partition);
                }
                return Ok(MoveAnswer {
                    done: true,
                    line: format!(
                        "moved: node {} regular, node {} left out; partition {} is at \
                         generation {} now",
                        to.0, from.0, partition.0, generation.0
                    ),
                });
            }
            // T1: a source with no copy is refused unless this owner ran that move.
            (None, _) => {
                return refuse(format!(
                    "node {} holds no copy of partition {} (members: {}): run `admin status` to \
                     see whether a move already took it, or name a member as the source",
                    from.0,
                    partition.0,
                    member_list(&members)
                ));
            }
            (_, Some(ReplicaRole::Primary)) => {
                return refuse(format!(
                    "node {} already holds partition {}'s copy as its owner: name a node with \
                     no copy as the target",
                    to.0, partition.0
                ));
            }
            // T7 paper cut: both still hold copies, so no move between them runs here; one asked
            // of an earlier owner was lost with it.
            (Some(_), Some(ReplicaRole::RegularSecondary)) => {
                return refuse(format!(
                    "node {} already holds a regular copy of partition {}, and node {} still \
                     holds its copy: no move between them runs on node {} (the owner); one \
                     asked of an earlier owner was lost with it. Name a node with no copy as \
                     the target",
                    to.0, partition.0, from.0, self.node.0
                ));
            }
            (Some(ReplicaRole::Shadow), _) => {
                return refuse(format!(
                    "node {} is a shadow of partition {}, not a regular copy: wait until it is \
                     regular, then move it",
                    from.0, partition.0
                ));
            }
            _ => {}
        }
        let shadow = role(to) == Some(ReplicaRole::Shadow);
        let regular = members
            .iter()
            .filter(|member| member.role != ReplicaRole::Shadow)
            .count();
        let rf = crate::admin::RF;
        // A-R457 (a): below rf regular copies the promote fills the free slot and keeps the
        // source, so the line says that instead of "leaving node N out".
        let fills = regular < rf;
        let progress = |replanning: bool| {
            let line = match (shadow, replanning) {
                (true, _) if fills => format!(
                    "moving: node {} catching up as a shadow; only {regular} of {rf} copies are \
                     regular (members: {}), so once it is caught up node {} fills the free slot \
                     and node {} keeps its copy; node {} then holds a regular copy too, so to \
                     move node {}'s copy afterwards, name a node with no copy: `admin move {} \
                     <node with no copy>`",
                    to.0,
                    member_list(&members),
                    to.0,
                    from.0,
                    to.0,
                    from.0,
                    from.0
                ),
                (false, _) => format!("moving: node {} joining as a shadow", to.0),
                (true, false) => format!("moving: node {} catching up as a shadow", to.0),
                (true, true) => format!(
                    "moving: node {} caught up; pinning it regular and leaving node {} out",
                    to.0, from.0
                ),
            };
            Ok(MoveAnswer { done: false, line })
        };
        if self.rejoins.contains_key(&partition) {
            if ours {
                return progress(true);
            }
            return wait(format!(
                "a re-plan of partition {} is running: run the move again once it commits",
                partition.0
            ));
        }
        if let Some(other) = asked.filter(|_| !ours) {
            return wait(format!(
                "the move of node {} to node {} is still running: run `admin move {} {}` to \
                 follow it, then this one",
                other.from.0, other.to.0, other.from.0, other.to.0
            ));
        }
        if let Some(other) = members
            .iter()
            .find(|member| member.role == ReplicaRole::Shadow && member.node != to)
        {
            let regular = members
                .iter()
                .filter(|member| member.role != ReplicaRole::Shadow)
                .count();
            // A-R455: "catching up" names only a shadow that holds a free slot.
            if regular < crate::admin::RF {
                return wait(format!(
                    "node {} is pinned as a shadow of partition {} and still catching up: run \
                     the move again once it is regular",
                    other.node.0, partition.0
                ));
            }
            return wait(format!(
                "node {} is pinned as a shadow of partition {} beside all {} regular copies: an \
                 earlier move onto it was not finished. Finish it with `admin move <source> {}`, \
                 then run this move",
                other.node.0, partition.0, regular, other.node.0
            ));
        }
        if role(to) == Some(ReplicaRole::Shadow) && !self.linked(to) {
            // T4: the pin stays, so the move goes on by itself once the target is back.
            return wait(format!(
                "node {} is pinned as this move's shadow but is not reachable from node {} (the \
                 owner): start it (`lr start {}`) and the move goes on; unreachable for {} ms \
                 in all, the move is given up, node {} is left out and node {} keeps its copy",
                to.0, self.node.0, to.0, self.peer_drop_after_millis, to.0, from.0
            ));
        }
        if ours && shadow && fills {
            return progress(false);
        }
        if !self.linked(to) || self.links.boot_of(to).is_none() {
            return wait(format!(
                "node {} is not reachable from node {} (the owner): start it (`lr start {}`), or \
                 name a node that runs, and run the move again",
                to.0, self.node.0, to.0
            ));
        }
        if regular < rf && members.len() < rf {
            // A-R456: a copy is missing and a slot is free; the way back is a rebuild onto a
            // spare, which `to` is.
            return wait(format!(
                "partition {} serves {mode:?} with {regular} regular copies (members: {}): a move \
                 needs all {rf} serving. A copy is missing: run `admin rebuild {}` to pin node {} \
                 in the free slot, then run the move again",
                partition.0,
                member_list(&members),
                to.0,
                to.0
            ));
        }
        if mode != PartitionMode::Active || regular != rf {
            return wait(format!(
                "partition {} serves {mode:?} with {regular} regular copies (members: {}): a move \
                 needs all {rf} serving; run it again once they are",
                partition.0,
                member_list(&members)
            ));
        }
        let taken = move_copy_id(to)
            .is_none_or(|copy| !shadow && members.iter().any(|member| member.copy == copy));
        if taken {
            return refuse(format!(
                "node {}'s copy id is taken in partition {} (members: {}): name another node",
                to.0,
                partition.0,
                member_list(&members)
            ));
        }
        self.moves.insert(
            partition,
            CopyMove {
                from,
                to,
                abandoned: None,
                filled: false,
                lagged: false,
            },
        );
        if shadow {
            // Resumed (D2): the pin names the shadow; shadow_duty promotes it once caught up.
            tracing::info!(
                node = self.node.0,
                partition = partition.0,
                generation = generation.0,
                from = from.0,
                to = to.0,
                "move_resumed"
            );
            return progress(false);
        }
        tracing::info!(
            node = self.node.0,
            partition = partition.0,
            generation = generation.0,
            from = from.0,
            to = to.0,
            "move_started"
        );
        let replan = Replan {
            drop: None,
            rejoiner: Some(to),
            promote: false,
            since: self.clock.now(),
            release: TailRelease::default(),
            cause: None,
        };
        self.start_revoke(partition, epoch, replan);
        progress(false)
    }

    /// #80 S4 (A-R456 narrowed by the lead, 2026-11-21: refill): add a copy of `partition` on
    /// `to`, or say where that refill stands. Only the pinned primary takes it, and only while
    /// fewer than rf copies are regular. The refill is two re-plans, as a move's are: the first
    /// pins `to` as a shadow at its live boot ([`Self::refill_shadow`]), and once it is caught up
    /// [`Self::shadow_duty`] pins it regular in the free slot; no copy leaves and the owner
    /// stays. Given up as a move's shadow is: unreachable past the drop clock
    /// ([`Self::shadow_give_up_duty`]) or making no progress ([`Self::move_lag_duty`]); the next
    /// ask says why, once. Asking again resumes. Every refusal changes nothing, names the next
    /// step and is logged `refill_refused` with its `guard`.
    fn refill_step(&mut self, partition: PartitionId, to: NodeId) -> Result<MoveAnswer, ApiError> {
        let Some(committed) = self.committed.get(&partition) else {
            return Err(self.refill_refusal(
                partition,
                to,
                "no_generation",
                true,
                format!(
                    "node {} has committed no generation of partition {} yet: run the refill \
                     again once it serves",
                    self.node.0, partition.0
                ),
            ));
        };
        let members = committed.committed.pinned_config.members.clone();
        let generation = committed.new_generation;
        let epoch = committed.selected.root.owner_epoch;
        let owner = members
            .iter()
            .find(|member| member.role == ReplicaRole::Primary)
            .map(|member| member.node);
        self.answers_as_owner(partition, owner)?;
        let rf = crate::admin::RF;
        let role = |node: NodeId| {
            members
                .iter()
                .find(|member| member.node == node)
                .map(|member| member.role)
        };
        let regular = members
            .iter()
            .filter(|member| member.role != ReplicaRole::Shadow)
            .count();
        let asked = self.refills.get(&partition).cloned();
        if let Some(why) = asked
            .as_ref()
            .filter(|refill| refill.to == to)
            .and_then(|refill| refill.abandoned.clone())
        {
            // Said once; the entry goes, so the next ask starts afresh.
            self.refills.remove(&partition);
            return Err(self.refill_refusal(partition, to, "given_up", true, why));
        }
        let ours = asked
            .as_ref()
            .is_some_and(|refill| refill.to == to && refill.abandoned.is_none());
        match role(to) {
            Some(ReplicaRole::Primary) => {
                return Err(self.refill_refusal(
                    partition,
                    to,
                    "owner",
                    false,
                    format!(
                        "node {} owns partition {}: name a node with no copy",
                        to.0, partition.0
                    ),
                ));
            }
            Some(ReplicaRole::RegularSecondary) if ours => {
                self.refills.remove(&partition);
                return Ok(MoveAnswer {
                    done: true,
                    line: format!(
                        "refilled: node {} regular; partition {} is at generation {} with \
                         {regular} regular copies (members: {})",
                        to.0,
                        partition.0,
                        generation.0,
                        member_list(&members)
                    ),
                });
            }
            Some(ReplicaRole::RegularSecondary) => {
                return Err(self.refill_refusal(
                    partition,
                    to,
                    "member",
                    false,
                    format!(
                        "node {} already holds a regular copy of partition {} (members: {}): \
                         name a node with no copy",
                        to.0,
                        partition.0,
                        member_list(&members)
                    ),
                ));
            }
            _ => {}
        }
        let shadow = role(to) == Some(ReplicaRole::Shadow);
        let progress = |line: String| Ok(MoveAnswer { done: false, line });
        if self.rejoins.contains_key(&partition) {
            if ours {
                return progress(format!(
                    "refilling: node {} {} as a shadow",
                    to.0,
                    if shadow { "catching up" } else { "joining" }
                ));
            }
            return Err(self.refill_refusal(
                partition,
                to,
                "replanning",
                true,
                format!(
                    "a re-plan of partition {} is running: run the refill again once it commits",
                    partition.0
                ),
            ));
        }
        if let Some(mv) = self
            .moves
            .get(&partition)
            .filter(|mv| mv.abandoned.is_none())
        {
            let detail = format!(
                "the move of node {} to node {} is still running: run `admin move {} {}` to \
                 follow it, then this refill",
                mv.from.0, mv.to.0, mv.from.0, mv.to.0
            );
            return Err(self.refill_refusal(partition, to, "move_running", true, detail));
        }
        if regular >= rf {
            return Err(self.refill_refusal(
                partition,
                to,
                "full",
                false,
                format!(
                    "partition {} already has {regular} regular copies (members: {}): a refill \
                     only fills a missing copy; use `admin move` to place a copy elsewhere",
                    partition.0,
                    member_list(&members)
                ),
            ));
        }
        if shadow {
            // Resumed: the pin names the shadow; shadow_duty promotes it once caught up.
            self.refills.insert(
                partition,
                Refill {
                    to,
                    abandoned: None,
                },
            );
            if !ours {
                tracing::info!(
                    node = self.node.0,
                    partition = partition.0,
                    generation = generation.0,
                    to = to.0,
                    "refill_resumed"
                );
            }
            if !self.linked(to) {
                return progress(format!(
                    "refilling: node {} is pinned as a shadow but is not reachable from node {} \
                     (the owner): start it and the refill goes on; unreachable for {} ms in all, \
                     the refill is given up and node {} is left out",
                    to.0, self.node.0, self.peer_drop_after_millis, to.0
                ));
            }
            return progress(format!("refilling: node {} catching up as a shadow", to.0));
        }
        if self
            .left_out
            .get(&partition)
            .is_some_and(|left| left.iter().any(|member| member.node == to))
        {
            return Err(self.refill_refusal(
                partition,
                to,
                "left_out",
                false,
                format!(
                    "node {} was left out of partition {} and {} (or `admin rebuild {}`): name a \
                     node with no copy",
                    to.0,
                    partition.0,
                    crate::db::error::REFILL_LEFT_OUT,
                    to.0
                ),
            ));
        }
        if let Some(net) = self.links.net().filter(|net| !net.members().contains(&to)) {
            let detail = format!(
                "node {} is not a live member: no nodes/ record for it has reached node {} \
                 (members_revision {}); add it with `admin add-node` and wait for its record, \
                 then refill",
                to.0,
                self.node.0,
                net.members_revision()
            );
            return Err(self.refill_refusal(partition, to, "not_live", false, detail));
        }
        // The slot count, shadows counted (A-R455): pinned members, spares a rebuild noted that
        // are still left out (critic A5), and another refill this owner holds.
        let left = self.left_out.get(&partition);
        let noted = self
            .spare_notes
            .get(&partition)
            .into_iter()
            .flatten()
            .filter(|noted| left.is_some_and(|left| left.iter().any(|m| m.node == **noted)))
            .count();
        let other = usize::from(
            asked
                .as_ref()
                .is_some_and(|refill| refill.to != to && refill.abandoned.is_none()),
        );
        if members.len() + noted + other >= rf {
            let detail = format!(
                "partition {}'s free slot is taken (members: {}; {noted} rebuild spares noted; \
                 {other} other refill held): run the refill again once that copy is regular or \
                 given up",
                partition.0,
                member_list(&members)
            );
            return Err(self.refill_refusal(partition, to, "slot_taken", true, detail));
        }
        if !self.linked(to) || self.links.boot_of(to).is_none() {
            return Err(self.refill_refusal(
                partition,
                to,
                "unreachable",
                true,
                format!(
                    "node {} is not reachable from node {} (the owner): start it, or name a \
                     node that runs, and run the refill again",
                    to.0, self.node.0
                ),
            ));
        }
        if move_copy_id(to).is_none_or(|copy| members.iter().any(|member| member.copy == copy)) {
            return Err(self.refill_refusal(
                partition,
                to,
                "copy_id",
                false,
                format!(
                    "node {}'s copy id is taken in partition {} (members: {}): name another node",
                    to.0,
                    partition.0,
                    member_list(&members)
                ),
            ));
        }
        self.refills.insert(
            partition,
            Refill {
                to,
                abandoned: None,
            },
        );
        tracing::info!(
            node = self.node.0,
            partition = partition.0,
            generation = generation.0,
            to = to.0,
            regular,
            "refill_started"
        );
        let replan = Replan {
            drop: None,
            rejoiner: Some(to),
            promote: false,
            since: self.clock.now(),
            release: TailRelease::default(),
            cause: None,
        };
        self.start_revoke(partition, epoch, replan);
        progress(format!("refilling: node {} joining as a shadow", to.0))
    }

    /// A refill refusal: logged `refill_refused` with its `guard`, ending with
    /// [`crate::db::error::REFILL_STEP`]. `wait`: `Unavailable`, the same ask may pass later;
    /// otherwise invalid, it needs another target.
    fn refill_refusal(
        &self,
        partition: PartitionId,
        to: NodeId,
        guard: &'static str,
        wait: bool,
        detail: String,
    ) -> ApiError {
        tracing::warn!(
            node = self.node.0,
            partition = partition.0,
            to = to.0,
            guard,
            "refill_refused"
        );
        let detail = format!("{detail}; {}", crate::db::error::REFILL_STEP);
        if wait {
            let mut error = ApiError::new(ErrorKind::Unavailable, detail);
            error.no_mutation = true;
            error
        } else {
            ApiError::invalid(detail)
        }
    }

    /// #80 S4: the shadow a refill pins, when `replan` is that refill's first re-plan: `to` is
    /// the rejoiner, not pinned, and this owner holds the refill. As for [`Self::move_shadow`].
    fn refill_shadow(
        &self,
        partition: PartitionId,
        replan: Replan,
        pinned: &[Member],
    ) -> Option<Member> {
        let refill = self.refills.get(&partition)?;
        if replan.promote
            || refill.abandoned.is_some()
            || replan.rejoiner != Some(refill.to)
            || pinned.iter().any(|member| member.node == refill.to)
            || pinned.len() >= crate::admin::RF
        {
            return None;
        }
        let copy = move_copy_id(refill.to)?;
        if pinned.iter().any(|member| member.copy == copy) {
            return None;
        }
        Some(Member {
            copy,
            node: refill.to,
            boot: self.links.boot_of(refill.to)?,
            role: ReplicaRole::Shadow,
        })
    }

    /// #80 S4: a commit that ends one of a refill's re-plans, `waited_ms` after its revocation
    /// was asked. Logged `refill_committed` with the `phase` the commit shows `to` in; the entry
    /// stays until the next ask answers it.
    fn refill_committed(&mut self, partition: PartitionId, generation: Generation, waited_ms: u64) {
        let Some(refill) = self.refills.get(&partition) else {
            return;
        };
        let Some(committed) = self.committed.get(&partition) else {
            return;
        };
        let phase = match committed
            .committed
            .pinned_config
            .members
            .iter()
            .find(|member| member.node == refill.to)
            .map(|member| member.role)
        {
            Some(ReplicaRole::Shadow) => "shadow_pinned",
            Some(ReplicaRole::RegularSecondary) => "refilled",
            _ => "other",
        };
        tracing::info!(
            node = self.node.0,
            partition = partition.0,
            generation = generation.0,
            to = refill.to.0,
            phase,
            waited_ms,
            "refill_committed"
        );
    }

    /// M11: the shadow a move pins, when `replan` is that move's first re-plan: `to` is the
    /// rejoiner, not pinned, and this owner holds the move. It joins at its live boot under
    /// [`move_copy_id`]; R1 feeds it by its probe and catch-up cursor, and F1's barrier skips it.
    fn move_shadow(
        &self,
        partition: PartitionId,
        replan: Replan,
        pinned: &[Member],
    ) -> Option<Member> {
        let mv = self.moves.get(&partition)?;
        if replan.promote
            || mv.abandoned.is_some()
            || replan.rejoiner != Some(mv.to)
            || pinned.iter().any(|member| member.node == mv.to)
        {
            return None;
        }
        let copy = move_copy_id(mv.to)?;
        if pinned.iter().any(|member| member.copy == copy) {
            return None;
        }
        Some(Member {
            copy,
            node: mv.to,
            boot: self.links.boot_of(mv.to)?,
            role: ReplicaRole::Shadow,
        })
    }

    /// M11: a commit that ends one of a move's re-plans, `waited_ms` after its revocation was
    /// asked: the pause writes saw. Once `to` is regular and `from` is out, `from` is no longer
    /// a left-out member (T3); the ask is answered `moved` by the next `move_step`.
    fn move_committed(&mut self, partition: PartitionId, generation: Generation, waited_ms: u64) {
        let Some(mv) = self.moves.get(&partition).cloned() else {
            return;
        };
        let Some(committed) = self.committed.get(&partition) else {
            return;
        };
        let members = &committed.committed.pinned_config.members;
        let role = |node: NodeId| {
            members
                .iter()
                .find(|member| member.node == node)
                .map(|member| member.role)
        };
        let phase = match (role(mv.from), role(mv.to)) {
            (None, Some(ReplicaRole::RegularSecondary)) => "moved",
            (_, Some(ReplicaRole::Shadow)) => "shadow_pinned",
            (Some(_), Some(ReplicaRole::RegularSecondary)) if mv.abandoned.is_none() => "filled",
            _ => "other",
        };
        if phase == "filled" {
            // A-R457 (a): the promote found fewer than rf regular copies, so `shadow_duty` kept
            // the source: the target filled the free slot and the move ends here.
            let why = format!(
                "the move of node {} to node {} ended without leaving node {} out: when node {} \
                 caught up, too few copies were regular, so node {} filled the free slot at \
                 generation {} and node {} kept its copy (members: {}). To move node {}'s copy \
                 now, name a node with no copy: `admin move {} <node with no copy>`",
                mv.from.0,
                mv.to.0,
                mv.from.0,
                mv.to.0,
                mv.to.0,
                generation.0,
                mv.from.0,
                member_list(members),
                mv.from.0,
                mv.from.0
            );
            self.moves.insert(
                partition,
                CopyMove {
                    abandoned: Some(why),
                    filled: true,
                    ..mv.clone()
                },
            );
        }
        if phase == "moved" {
            // A-R462 (critic-s1b F1): the move is over; `moved` answers every later ask, so the
            // entry goes now. Kept, it read as a live move to `unwaited_shadows` and
            // `shadow_duty` once its target restarted as a shadow.
            self.moves.remove(&partition);
            self.moved.insert(partition, (mv.from, mv.to));
            // T3 (critic M4): the copy moved away; the source is a spare now, not a member a
            // drop left out, so its restart re-adds nothing.
            if let Some(left) = self.left_out.get_mut(&partition) {
                left.retain(|member| member.node != mv.from);
            }
        }
        tracing::info!(
            node = self.node.0,
            partition = partition.0,
            generation = generation.0,
            from = mv.from.0,
            to = mv.to.0,
            phase,
            waited_ms,
            "move_committed"
        );
    }

    /// M11 (critic M1): F1 blocked a move's re-plan on the target's copy. The move is given up
    /// and the commit's members are planned again without the target, so the source keeps its
    /// copy: the target, if already pinned as a shadow, is left out. `true` when it was.
    fn move_blocked(
        &mut self,
        partition: PartitionId,
        replan: Replan,
        reason: &BlockReason,
        members: &[Member],
        epoch: OwnerEpoch,
    ) -> bool {
        let Some(mv) = self.moves.get(&partition).cloned() else {
            return false;
        };
        if mv.abandoned.is_some() || replan.rejoiner != Some(mv.to) {
            return false;
        }
        let pinned = members.iter().find(|member| member.node == mv.to);
        let Some(copy) = pinned.map(|member| member.copy).or(move_copy_id(mv.to)) else {
            return false;
        };
        if named_by_block(reason, Some(copy)) != Some(copy) {
            return false;
        }
        tracing::warn!(
            node = self.node.0,
            partition = partition.0,
            from = mv.from.0,
            to = mv.to.0,
            waited_ms = HostClock::millis_until(replan.since, self.clock.now()),
            reason = ?reason,
            "move_abandoned"
        );
        let why = format!(
            "the move of node {} to node {} was given up: recovery could not reach node {}'s \
             copy ({reason:?}); node {} keeps its copy. Check node {} and run the move again",
            mv.from.0, mv.to.0, mv.to.0, mv.from.0, mv.to.0
        );
        self.moves.insert(
            partition,
            CopyMove {
                abandoned: Some(why),
                ..mv
            },
        );
        self.blamed.remove(&partition);
        self.revoke(partition, epoch, pinned.map(|member| member.node), None);
        true
    }

    /// M11 T4, A-R457 (b): a shadow this owner has had no link to for `peer_drop_after_millis`
    /// is given up, whatever the regular count: the owner re-plans without it, as
    /// [`Self::move_blocked`] does, and the source keeps its copy. A move this owner holds for it
    /// is marked given up, so its next ask says why. Without the bound a dead target held the
    /// pin, and every other move, for good. Logged `move_shadow_unreachable` when the clock
    /// starts and `move_given_up` when it ends.
    fn shadow_give_up_duty(&mut self, partition: PartitionId, now: Tick) {
        let target = self
            .committed
            .get(&partition)
            .filter(|_| !self.rejoins.contains_key(&partition))
            .and_then(|committed| {
                let members = &committed.committed.pinned_config.members;
                let owner = members
                    .iter()
                    .any(|member| member.node == self.node && member.role == ReplicaRole::Primary);
                // A-R457 (b): whatever the regular count. A shadow in a free slot (a spare's
                // rebuild, a re-add) that died for good held that slot, and so every rebuild
                // and move, until it came back.
                if !owner {
                    return None;
                }
                members
                    .iter()
                    .find(|member| member.role == ReplicaRole::Shadow)
                    .map(|member| (member.node, committed.selected.root.owner_epoch))
            })
            .filter(|(node, _)| !self.linked(*node));
        let Some((node, epoch)) = target else {
            self.shadow_unreachable.remove(&partition);
            return;
        };
        let since = match self.shadow_unreachable.get(&partition) {
            Some((counted, since)) if *counted == node => *since,
            _ => {
                tracing::info!(
                    node = self.node.0,
                    partition = partition.0,
                    shadow = node.0,
                    "move_shadow_unreachable"
                );
                self.shadow_unreachable.insert(partition, (node, now));
                return;
            }
        };
        let waited_ms = HostClock::millis_until(since, now);
        if waited_ms < self.peer_drop_after_millis {
            return;
        }
        self.shadow_unreachable.remove(&partition);
        let held = self
            .moves
            .get(&partition)
            .filter(|mv| mv.to == node && mv.abandoned.is_none())
            .cloned();
        tracing::warn!(
            node = self.node.0,
            partition = partition.0,
            shadow = node.0,
            from = ?held.as_ref().map(|mv| mv.from.0),
            waited_ms,
            "move_given_up"
        );
        if let Some(refill) = self
            .refills
            .get_mut(&partition)
            .filter(|refill| refill.to == node && refill.abandoned.is_none())
        {
            refill.abandoned = Some(format!(
                "the refill of node {} into partition {} was given up: node {} was unreachable \
                 from node {} (the owner) for {waited_ms} ms and is left out; start it, or name \
                 another node, and run the refill again",
                node.0, partition.0, node.0, self.node.0
            ));
        }
        if let Some(mv) = held {
            let why = format!(
                "the move of node {} to node {} was given up: node {} was unreachable from node \
                 {} (the owner) for {waited_ms} ms; node {} keeps its copy. Start node {} and \
                 run the move again",
                mv.from.0, mv.to.0, mv.to.0, self.node.0, mv.from.0, mv.to.0
            );
            self.moves.insert(
                partition,
                CopyMove {
                    abandoned: Some(why),
                    ..mv
                },
            );
        }
        self.blamed.remove(&partition);
        self.revoke(partition, epoch, Some(node), None);
    }

    /// M11 T10 (ruling A-R454): a move's promote whose target this owner has no link to while
    /// F1 waits on it before commit (`Synchronizing` or `Barrier`). F1 is told the target's
    /// copy is lost (`CopyLost`, to F1 alone), so it blocks on it at once rather than retrying
    /// the barrier for 2+4+8 discovery windows, and [`Self::move_blocked`] gives the move up
    /// with the source kept. Told once per plan; logged `move_target_lost`.
    fn move_target_lost_duty(&mut self, partition: PartitionId) {
        let Some(Rejoin::Planned { generation, replan }) = self.rejoins.get(&partition).copied()
        else {
            self.target_lost_told.remove(&partition);
            return;
        };
        let plan = (generation, replan.since);
        if !replan.promote || self.target_lost_told.get(&partition) == Some(&plan) {
            return;
        }
        let Some(to) = self
            .moves
            .get(&partition)
            .filter(|mv| mv.abandoned.is_none() && replan.rejoiner == Some(mv.to))
            .map(|mv| mv.to)
        else {
            return;
        };
        let waiting = matches!(
            self.recoveries.get(&partition).map(Recovery::phase),
            Some(RecoveryPhase::Synchronizing | RecoveryPhase::Barrier)
        );
        if !waiting || self.linked(to) {
            return;
        }
        let pinned = self.committed.get(&partition).and_then(|committed| {
            committed
                .committed
                .pinned_config
                .members
                .iter()
                .find(|member| member.node == to)
                .map(|member| member.copy)
        });
        let Some(copy) = pinned.or(move_copy_id(to)) else {
            return;
        };
        tracing::warn!(
            node = self.node.0,
            partition = partition.0,
            to = to.0,
            copy = copy.0,
            waited_ms = HostClock::millis_until(replan.since, self.clock.now()),
            "move_target_lost"
        );
        self.target_lost_told.insert(partition, plan);
        self.push(
            Site {
                partition,
                correlation: REJOIN,
            },
            EventKind::Kernel(KernelEvent::CopyLost { copy }),
            false,
            Some(ModuleName::Recovery),
        );
    }

    /// #107 M3 exit: the commit of this owner's re-plan `replan` for `generation`. When it is the
    /// live re-add's ([`LiveReadd::readding`]) and pins the node as a shadow at the boot the
    /// re-add saw, the shadow is held from now ([`LiveReadd::shadows`]). A restart's re-add pins
    /// a newer boot, so it is never held.
    fn readd_shadow_pinned(
        &mut self,
        partition: PartitionId,
        generation: Generation,
        replan: Replan,
    ) {
        let Some((node, boot)) = self.live_readd.readding.remove(&partition) else {
            return;
        };
        if replan.promote || replan.rejoiner != Some(node) {
            return;
        }
        let pinned = self.committed.get(&partition).is_some_and(|committed| {
            committed
                .committed
                .pinned_config
                .members
                .iter()
                .any(|member| {
                    member.node == node && member.role == ReplicaRole::Shadow && member.boot == boot
                })
        });
        if pinned {
            let since = self.clock.now();
            self.live_readd.shadows.insert(
                (partition, node),
                ReaddShadow {
                    generation,
                    since,
                    blocks: 0,
                    boot,
                },
            );
        }
    }

    /// #107 M3 exit: a promote re-plan `replan` ended without committing, at F1's block
    /// ([`Self::rejoin_blocked`]) or at a revocation A1 left unanswered
    /// ([`Self::retry_blocked_rejoin`]). For a shadow the live re-add pinned, it counts one
    /// block, and at [`LIVE_READD_SHADOW_GIVE_UP_BLOCKS`] the shadow is given up. `true` when
    /// it was, so the caller does nothing more.
    fn live_readd_promote_ended(
        &mut self,
        partition: PartitionId,
        replan: Replan,
        ended: &str,
    ) -> bool {
        let Some(node) = replan.rejoiner.filter(|_| replan.promote) else {
            return false;
        };
        let Some(held) = self.live_readd.shadows.get_mut(&(partition, node)) else {
            return false;
        };
        held.blocks += 1;
        let blocks = held.blocks;
        tracing::info!(
            node = self.node.0,
            partition = partition.0,
            shadow = node.0,
            blocks,
            ended,
            "live_readd_shadow_block"
        );
        if blocks < LIVE_READD_SHADOW_GIVE_UP_BLOCKS {
            return false;
        }
        let now = self.clock.now();
        self.live_readd_shadow_give_up(partition, node, now, "blocks");
        true
    }

    /// #107 M3 exit: a shadow the live re-add pinned that is still unpromoted
    /// [`LIVE_READD_SHADOW_GIVE_UP_MILLIS`] after its commit is given up. Only between re-plans,
    /// on the commit's pinned primary.
    fn live_readd_shadow_duty(&mut self, partition: PartitionId, now: Tick) {
        if self.rejoins.contains_key(&partition) {
            return;
        }
        let due = self
            .live_readd
            .shadows
            .iter()
            .find(|((at, _), held)| {
                *at == partition
                    && HostClock::millis_until(held.since, now) >= LIVE_READD_SHADOW_GIVE_UP_MILLIS
            })
            .map(|((_, node), _)| *node);
        if let Some(node) = due {
            self.live_readd_shadow_give_up(partition, node, now, "clock");
        }
    }

    /// #107 M3 exit: give up the shadow the live re-add pinned for `node`: re-plan without it,
    /// so it is left out at the boot it runs, with no cause, and only a restart re-adds it.
    /// Logged once, `live_readd_shadow_unpromoted` (warn), with `reason` (`clock` or `blocks`).
    fn live_readd_shadow_give_up(
        &mut self,
        partition: PartitionId,
        node: NodeId,
        now: Tick,
        reason: &str,
    ) {
        let Some(held) = self.live_readd.shadows.remove(&(partition, node)) else {
            return;
        };
        let Some(committed) = self.committed.get(&partition) else {
            return;
        };
        let owner = committed
            .committed
            .pinned_config
            .members
            .iter()
            .any(|member| member.node == self.node && member.role == ReplicaRole::Primary);
        if !owner {
            return;
        }
        let epoch = committed.selected.root.owner_epoch;
        let copy = committed
            .committed
            .pinned_config
            .members
            .iter()
            .find(|member| member.node == node)
            .map(|member| member.copy);
        let acked = copy.and_then(|copy| {
            let primary = self.replication.primary(self.node, partition)?;
            primary
                .tracker()
                .peer(copy)
                .map(|peer| peer.progress.buffered_applied.0)
        });
        tracing::warn!(
            node = self.node.0,
            partition = partition.0,
            shadow = node.0,
            generation = held.generation.0,
            held_ms = HostClock::millis_until(held.since, now),
            blocks = held.blocks,
            acked = ?acked,
            reason,
            "live_readd_shadow_unpromoted"
        );
        self.blamed.remove(&partition);
        self.revoke(partition, epoch, Some(node), None);
    }

    /// Issue #113 (owner's ruling 2026-11-15, promote at catch-up): `copy` sent `CopyCaughtUp`
    /// for `partition`, so if the commit pins it as the shadow, judge its promote now with
    /// [`Self::shadow_duty`] and every guard there: the owner, no re-plan running, the link,
    /// the move and member checks, and A-R442's lag bound. R1 feeds a shadow by its probe, not
    /// the stream, so between probes it trails by one probe interval of writes; judged only at
    /// the drop duty, a writer that never slows found it behind at every duty for good.
    fn shadow_at_head(&mut self, partition: PartitionId, copy: CopyId) {
        let shadow = self.committed.get(&partition).is_some_and(|committed| {
            committed
                .committed
                .pinned_config
                .members
                .iter()
                .any(|member| member.copy == copy && member.role == ReplicaRole::Shadow)
        });
        if shadow {
            let now = self.clock.now();
            self.shadow_duty(partition, now);
        }
    }

    /// A-R329's promote (arch-d8 option 3): once the shadow `partition`'s commit pins (a copy a
    /// drop left out and a restart re-added, [`Self::readd_candidate`]) has applied up to the
    /// commit's cutoff, as this primary's tracker last admitted it, the owner re-plans with it
    /// as the rejoiner, and [`Self::drained`] pins it as a regular secondary. That run's F1
    /// catches up what it still lacks and syncs it in the barrier before L1 counts it. Nothing
    /// while a re-plan runs, or on a node that is not the commit's pinned primary. Runs at each
    /// drop duty and when the shadow reports it caught up ([`Self::shadow_at_head`], #113).
    fn shadow_duty(&mut self, partition: PartitionId, now: Tick) {
        // A-R459: the lag clock runs only while each duty finds the move's shadow behind.
        let lagging = self.move_catching_up.remove(&partition);
        // A-R464 (critic-s1c R1): a duty that cannot judge the shadow puts the clock back, so a
        // re-plan or a link down for one duty does not start it again; only progress does.
        if self.rejoins.contains_key(&partition) {
            if let Some(clock) = lagging {
                self.move_catching_up.insert(partition, clock);
            }
            return;
        }
        let Some(committed) = self.committed.get(&partition) else {
            return;
        };
        let members = &committed.committed.pinned_config.members;
        let owner = members
            .iter()
            .any(|member| member.node == self.node && member.role == ReplicaRole::Primary);
        let Some(shadow) = members
            .iter()
            .find(|member| member.role == ReplicaRole::Shadow)
            .copied()
        else {
            return;
        };
        // T8: a shadow this owner has no link to is not promoted, however far it got: the
        // promote would leave the source out for a copy that may be gone. A move's shadow is
        // given up past the drop clock instead ([`Self::shadow_give_up_duty`]).
        if !owner {
            return;
        }
        if !self.linked(shadow.node) {
            if let Some(clock) = lagging {
                self.move_catching_up.insert(partition, clock);
            }
            return;
        }
        // M11: a shadow pinned beside all rf3 regular copies is a move's target. It is promoted
        // only for the move this owner holds, and the promote leaves the source out; with no
        // move held (this owner restarted or was promoted since), it waits for `admin move`
        // to be asked again (D2).
        let regular = members
            .iter()
            .filter(|member| member.role != ReplicaRole::Shadow)
            .count();
        let moving = self
            .moves
            .get(&partition)
            .filter(|mv| mv.to == shadow.node && mv.abandoned.is_none())
            .map(|mv| mv.from);
        if moving.is_none() && regular >= crate::admin::RF {
            return;
        }
        // A-R457 (a): below rf regular copies the shadow fills the free slot and the source
        // keeps its copy; dropping it would leave fewer copies than were reachable.
        let rf = crate::admin::RF;
        let drop = moving
            .filter(|from| regular >= rf && members.iter().any(|member| member.node == *from));
        let generation = committed.new_generation;
        let ladder_owner = Self::ladder_owner(&committed.committed.pinned_config);
        self.warm_dormant_ladder(partition, generation, ladder_owner);
        let Some(committed) = self.committed.get(&partition) else {
            return;
        };
        let Some(primary) = self.replication.primary(self.node, partition) else {
            return;
        };
        let acked = primary
            .tracker()
            .peer(shadow.copy)
            .map_or(0, |peer| peer.progress.buffered_applied.0);
        let cutoff = committed.selected.cutoff_seq;
        // Critic M2 (A-R442): the promote's barrier replays what the shadow still lacks inside
        // the fence, so writes pause for as long as that takes. Promote only once the shadow is
        // within PROMOTE_LAG_RECORDS of the head: the pause is bounded by that, not by how
        // many writes landed while it caught up.
        let head = primary.tracker().head().0;
        let epoch = committed.selected.root.owner_epoch;
        let behind = head.saturating_sub(acked);
        if acked < cutoff.0 || behind > PROMOTE_LAG_RECORDS {
            let refilling = self
                .refills
                .get(&partition)
                .is_some_and(|refill| refill.to == shadow.node && refill.abandoned.is_none());
            if moving.is_some() || refilling {
                let pulled = Self::transfer_pulled(
                    self.transfers
                        .iter()
                        .map(|(key, transfer)| (*key, transfer.node, transfer.pulled)),
                    (partition, shadow.copy),
                    shadow.node,
                );
                let seen = CatchUp {
                    to: shadow.node,
                    since: now,
                    low: behind,
                    acked,
                    pulled,
                };
                self.move_lag_duty(partition, lagging, seen, cutoff.0, epoch);
            }
            return;
        }
        tracing::info!(
            node = self.node.0,
            partition = partition.0,
            generation = committed.new_generation.0,
            shadow = shadow.node.0,
            copy = shadow.copy.0,
            acked,
            cutoff = cutoff.0,
            head,
            dropped = ?drop.map(|node| node.0),
            "shadow_promote"
        );
        let replan = Replan {
            drop,
            rejoiner: Some(shadow.node),
            promote: true,
            since: self.clock.now(),
            release: TailRelease::default(),
            cause: None,
        };
        self.start_revoke(partition, epoch, replan);
    }

    /// Issue #61 (design M5): the entries this owner's snapshot transfer to copy `at` on `node`
    /// has served, 0 with no such transfer or one to another node. Over `(key, node, pulled)`
    /// projections of the transfers, so a unit row needs no snapshot.
    fn transfer_pulled(
        transfers: impl IntoIterator<Item = ((PartitionId, CopyId), NodeId, u64)>,
        at: (PartitionId, CopyId),
        node: NodeId,
    ) -> u64 {
        transfers
            .into_iter()
            .find(|(key, to, _)| *key == at && *to == node)
            .map_or(0, |(_, _, pulled)| pulled)
    }

    /// A-R459, A-R463: a move's shadow (`seen.to`) that this owner found `seen.low` records
    /// behind its head, further than [`PROMOTE_LAG_RECORDS`], having acknowledged `seen.acked`.
    /// The clock starts at the first such duty and runs while no duty sees progress: a lag below
    /// every one seen since the clock began, or, below the pin's `cutoff`, the bulk copy
    /// advancing (`lagging` is the entry this duty took), or this owner's snapshot transfer to
    /// the shadow serving more entries (issue #61, M5). Any of them starts it again. Past
    /// `move_catch_up_millis` with no progress the move is given up as
    /// [`Self::shadow_give_up_duty`] gives one up: the owner re-plans without the shadow and the
    /// source keeps its copy, and the move's next ask says the copy made no progress. Logged
    /// `move_catch_up_given_up` (warn).
    fn move_lag_duty(
        &mut self,
        partition: PartitionId,
        lagging: Option<CatchUp>,
        seen: CatchUp,
        cutoff: u64,
        epoch: OwnerEpoch,
    ) {
        let (to, behind, now) = (seen.to, seen.low, seen.since);
        let clock = match lagging {
            Some(last) if last.to == to => {
                let progress = behind < last.low
                    || (last.acked < cutoff && seen.acked > last.acked)
                    || seen.pulled > last.pulled;
                CatchUp {
                    since: if progress { now } else { last.since },
                    low: last.low.min(behind),
                    ..seen
                }
            }
            _ => seen,
        };
        let waited_ms = HostClock::millis_until(clock.since, now);
        if waited_ms < self.move_catch_up_millis {
            self.move_catching_up.insert(partition, clock);
            return;
        }
        if let Some(refill) = self
            .refills
            .get_mut(&partition)
            .filter(|refill| refill.to == to && refill.abandoned.is_none())
        {
            tracing::warn!(
                node = self.node.0,
                partition = partition.0,
                to = to.0,
                behind,
                waited_ms,
                "refill_catch_up_given_up"
            );
            refill.abandoned = Some(format!(
                "the refill of node {} into partition {} was given up: node {} made no progress \
                 for {} s and was still {behind} records behind node {}'s head, and it is \
                 promoted only within {PROMOTE_LAG_RECORDS}: writes are arriving faster than the \
                 copy catches up, or its link from node {} is slow. Run the refill again onto \
                 another node, or when the write load drops",
                to.0,
                partition.0,
                to.0,
                waited_ms / 1_000,
                self.node.0,
                self.node.0
            ));
            self.blamed.remove(&partition);
            self.revoke(partition, epoch, Some(to), None);
            return;
        }
        let Some(mv) = self.moves.get(&partition).cloned() else {
            return;
        };
        tracing::warn!(
            node = self.node.0,
            partition = partition.0,
            from = mv.from.0,
            to = to.0,
            behind,
            waited_ms,
            "move_catch_up_given_up"
        );
        let why = format!(
            "the move of node {} to node {} was given up: node {} made no progress for {} s and \
             was still {behind} records behind node {}'s head, and it is promoted only within \
             {PROMOTE_LAG_RECORDS}: writes are arriving faster than the copy catches up, or its \
             link from node {} is slow. Node {} keeps its copy. Run the move again when the \
             write load drops or the link recovers",
            mv.from.0,
            to.0,
            to.0,
            waited_ms / 1_000,
            self.node.0,
            self.node.0,
            mv.from.0
        );
        self.moves.insert(
            partition,
            CopyMove {
                abandoned: Some(why),
                lagged: true,
                ..mv
            },
        );
        self.blamed.remove(&partition);
        self.revoke(partition, epoch, Some(to), None);
    }

    /// The regular secondaries `partition`'s commit pins, while that commit is `ReadOnly`, this
    /// node is its pinned primary and no re-plan runs for it. Empty otherwise. All of them are
    /// outside the barrier: a `ReadOnly` commit has one eligible regular copy holding it
    /// (`recovery::mode_for`), the primary's.
    fn read_only_outside(&self, partition: PartitionId) -> Vec<NodeId> {
        if self.rejoins.contains_key(&partition) {
            return Vec::new();
        }
        let Some(result) = self.committed.get(&partition) else {
            return Vec::new();
        };
        let members = &result.committed.pinned_config.members;
        let owner = members
            .iter()
            .any(|member| member.node == self.node && member.role == ReplicaRole::Primary);
        if result.mode != PartitionMode::ReadOnly || !owner {
            return Vec::new();
        }
        regular_secondaries(members)
    }

    /// Whether this node has a link to `node` now: in this process, registered and not held;
    /// otherwise its process link is up. A link is not an answer (A-R350): a dropped direction,
    /// like a half-open connection, still counts here, and only the repair's `Inspect` probe
    /// says whether `node` answers ([`Self::repair_duty`]).
    fn linked(&self, node: NodeId) -> bool {
        if !self.links.knows(node) {
            return self.links.net().is_some_and(|net| {
                matches!(net.states().get(&node), Some(crate::net::LinkState::Up(_)))
            });
        }
        let me = self.node;
        let pair = if me.0 <= node.0 {
            (me, node)
        } else {
            (node, me)
        };
        !self.links.held().contains(&pair)
    }

    /// A-R460: the shadows of `partition`'s plan whose inventory F1 is told failed at once
    /// instead of asked for: a move's target, and a copy this plan adds that the committed
    /// configuration does not pin (a join or a rebuild's re-add). F1 waits for every copy it
    /// asks until its window's deadline, so a held or slow target paused writes for the whole
    /// 2 s at a join (tester walk at 6c93326). Such a copy holds nothing a write was acked on:
    /// a shadow never counts, and the owner holds everything the shadow could have been sent.
    /// A shadow the plan keeps from the committed configuration that is not a move's target,
    /// a restarted regular among them, is still asked: its report can name a divergence (B3).
    /// A refill's target (#80 S4) is not asked either. A-R462: a given-up move's entry names no target, and with no committed record yet (a
    /// reopen, before `Recovered`) nothing is known to be new, so every shadow is asked.
    fn unwaited_shadows(&self, partition: PartitionId, members: &[Member]) -> BTreeSet<NodeId> {
        let Some(committed) = self.committed.get(&partition) else {
            return BTreeSet::new();
        };
        let pinned = committed.committed.pinned_config.members.as_slice();
        let target = self
            .moves
            .get(&partition)
            .filter(|mv| mv.abandoned.is_none())
            .map(|mv| mv.to);
        // #80 S4: a refill's target is a new copy, as a move's is.
        let refill = self
            .refills
            .get(&partition)
            .filter(|refill| refill.abandoned.is_none())
            .map(|refill| refill.to);
        members
            .iter()
            .filter(|member| member.role == ReplicaRole::Shadow)
            .filter(|member| {
                Some(member.node) == target
                    || Some(member.node) == refill
                    || !pinned.iter().any(|kept| kept.node == member.node)
            })
            .map(|member| member.node)
            .collect()
    }

    /// Issue #79 (Q1, default (a)): under the quorum floor a linked copy that stays behind no
    /// longer pauses L1, so [`Self::holding_up`]'s clock never starts for it, and without this
    /// the partition would run at RF2 with nothing to say so but a Warn. This names, for the
    /// same drop clock, the most-behind regular secondary that warned `copy_durable_lagging`
    /// ([`Self::warn_lagging`]): the blame starts at the Warn, at `pause_age_millis`, where the
    /// paused clock used to start. The gates are [`Self::holding_up`]'s.
    fn lagging_past_pause(
        &self,
        partition: PartitionId,
        now: Tick,
    ) -> Option<(CopyId, DurableSeq, Tick)> {
        if self.rejoins.contains_key(&partition) {
            return None;
        }
        let committed = self.committed.get(&partition)?;
        if committed.mode == PartitionMode::ReadOnly || !self.is_pinned_primary(partition) {
            return None;
        }
        // L1 blocking for an operator (a divergence, spec §8.1) is no drop clock's to clear,
        // as in `holding_up`; only a pause on lag hands over to it there.
        let blocked = self
            .l1
            .get(&partition)
            .and_then(|l1| l1.protection.admission_state(now))
            .is_some_and(|state| !state.allow && state.reason != Some(ErrorKind::ProtectionPaused));
        if blocked {
            return None;
        }
        let tracker = self.replication.primary(self.node, partition)?.tracker();
        self.lagging
            .iter()
            .filter(|((at, _), entry)| *at == partition && entry.warned)
            .filter_map(|((_, copy), entry)| {
                tracker
                    .peer(*copy)
                    .map(|peer| (*copy, peer.progress.durable, entry.warned_at))
            })
            .min_by_key(|(copy, durable, _)| (durable.0, copy.0))
    }

    /// The copy L1 pauses `partition`'s writes on account of, with that copy's durable
    /// sequence, while this node is the partition's pinned primary and runs no re-plan for it:
    /// the regular copy with the lowest durable sequence below L1's resume barrier, else L1's
    /// `stalest_copy`. `None` while L1 admits, is not live here, or blocks for an operator,
    /// which no re-plan may clear (spec §8.1).
    ///
    /// A re-plan holds nothing up while it runs. F1 ends every run it is given, committed or
    /// `Blocked`, and [`Self::rejoin_blocked`] and [`Self::retry_blocked_rejoin`] act on a block
    /// (ruling A-R316). This clock cannot see a rejoiner catch up: its catch-up runs from a
    /// source with no tracker, so this primary's view of it does not move (critic-degraded M-1).
    fn holding_up(&self, partition: PartitionId, now: Tick) -> Option<(CopyId, DurableSeq)> {
        if self.rejoins.contains_key(&partition) {
            return None;
        }
        let committed = self.committed.get(&partition)?;
        // A-R381 (critic-w9r "Q read-only drop"): no drop clock while the commit is `ReadOnly`.
        // Every regular copy is outside its barrier there, so a blame picks a copy close to
        // arbitrarily, the healthy one included, and the mode refuses every write anyway. The
        // repair ([`Self::repair_duty`]) ends it; the clock runs again from `DegradedRf2`.
        if committed.mode == PartitionMode::ReadOnly {
            return None;
        }
        let owner = committed
            .committed
            .pinned_config
            .members
            .iter()
            .any(|member| member.node == self.node && member.role == ReplicaRole::Primary);
        if !owner {
            return None;
        }
        let state = self.l1.get(&partition)?.protection.admission_state(now)?;
        if state.allow || state.reason != Some(ErrorKind::ProtectionPaused) {
            return None;
        }
        let tracker = self.replication.primary(self.node, partition)?.tracker();
        let durable = |copy: CopyId| {
            tracker
                .peer(copy)
                .map_or(ReplicaProgress::EMPTY, |peer| peer.progress)
                .durable
        };
        // D1 (critic-degraded): the copy furthest below the barrier, when one is. A copy that
        // acks keepalives moves `stalest_copy` away from itself at each ACK, so blamed by lag
        // alone it would never be blamed for long, however far behind it stays.
        let behind = tracker
            .config()
            .members
            .iter()
            .filter(|member| {
                member.role == ReplicaRole::RegularSecondary
                    && !state.lost_copies.contains(&member.copy)
            })
            .map(|member| (member.copy, durable(member.copy)))
            .filter(|(_, at)| at.0 < state.resume_barrier.0)
            .min_by_key(|(copy, at)| (at.0, copy.0));
        let copy = behind.map_or(state.stalest_copy, |(copy, _)| Some(copy))?;
        Some((copy, durable(copy)))
    }

    /// Start the re-plan that drops `blame`'s copy, unless the plan would keep fewer than two
    /// copies: spec §8.3 has no one-copy fallback, so writes stay paused and that is logged once.
    /// `blamed_ms` is the age of the `clock` that fired; `unreachable_ms` is logged beside it
    /// whenever the copy's member is counted unreachable (#67, A-R435).
    fn drop_copy(
        &mut self,
        partition: PartitionId,
        blame: Blame,
        blamed_ms: u64,
        clock: DropClock,
    ) {
        let Some(committed) = self.committed.get(&partition) else {
            return;
        };
        let members = &committed.committed.pinned_config.members;
        let holder = holder_of(members, blame.copy);
        let (target, kept) = drop_target(members, holder, self.node);
        let generation = committed.new_generation;
        let epoch = committed.selected.root.owner_epoch;
        let dropped = match target {
            Ok(node) => node,
            Err(why) => {
                if !blame.refused_logged {
                    tracing::warn!(
                        node = self.node.0,
                        partition = partition.0,
                        generation = generation.0,
                        copy = blame.copy.0,
                        holder = ?holder.map(|node| node.0),
                        kept,
                        blamed_ms,
                        why,
                        "membership_drop_refused"
                    );
                    if let Some(blame) = self.blamed.get_mut(&partition) {
                        blame.refused_logged = true;
                    }
                }
                return;
            }
        };
        let unreachable_since = self
            .unreachable
            .get(&(partition, dropped))
            .map(|count| count.since);
        let unreachable_ms =
            unreachable_since.map(|since| HostClock::millis_until(since, self.clock.now()));
        tracing::info!(
            node = self.node.0,
            partition = partition.0,
            generation = generation.0,
            epoch = epoch.0,
            copy = blame.copy.0,
            dropped = dropped.0,
            blamed_ms,
            clock = clock.name(),
            unreachable_ms = ?unreachable_ms,
            unreachable_since = ?unreachable_since.map(|since| since.0),
            durable = blame.durable.0,
            // #107 review: a field only with the live re-add on, so the line is unchanged off.
            link_lost = self.live_readd.on.then_some(blame.link_lost),
            "membership_drop_planned"
        );
        self.blamed.remove(&partition);
        // #107 (Rev 5 M1): a copy this clock dropped may return at its live boot when the
        // unreachable clock fired, or the paused one with the link seen down. A paused drop on
        // a link that stayed up (a sick disk, say) stays restart-only in slice 2a.
        let cause = (self.live_readd.on && (clock == DropClock::Unreachable || blame.link_lost))
            .then_some(LiveReturn {
                clock,
                durable: Some(blame.durable),
                link_lost: blame.link_lost,
            });
        let replan = Replan {
            drop: Some(dropped),
            rejoiner: None,
            promote: false,
            since: self.clock.now(),
            release: TailRelease::default(),
            cause,
        };
        self.start_revoke(partition, epoch, replan);
    }

    /// A-R306: F1 ended `Blocked` on this owner's re-plan, so the commit that would end it is
    /// not coming, and writes and reads stay refused under the revoked epoch until something
    /// replaces it. When the block names a copy ([`named_by_block`]), the plan is replaced at
    /// once without that copy's member, never down to one copy or without this node
    /// ([`drop_target`], A-R290). Otherwise (ruling A-R316) nobody is left out, and
    /// [`Self::retry_blocked_rejoin`] sends the same plan again after `peer_drop_after_millis`.
    /// A member left out stays out until M3's add half links it again.
    fn rejoin_blocked(&mut self, partition: PartitionId, reason: &BlockReason) {
        let Some(Rejoin::Planned {
            generation: planned,
            replan,
        }) = self.rejoins.get(&partition).copied()
        else {
            return;
        };
        let Some(committed) = self.committed.get(&partition) else {
            return;
        };
        let members = committed.committed.pinned_config.members.clone();
        let members = &members;
        let epoch = committed.selected.root.owner_epoch;
        if self.move_blocked(partition, replan, reason, members, epoch) {
            return;
        }
        if self.live_readd_promote_ended(partition, replan, "f1_blocked") {
            return;
        }
        let waited_ms = HostClock::millis_until(replan.since, self.clock.now());
        // A-R329: a re-add F1 blocks on is given up, and the commit's members are planned
        // again. The member stays left out at the boot it was planned at, so only another
        // restart re-adds it, never a loop of re-adds.
        let readd = replan
            .rejoiner
            .filter(|node| !members.iter().any(|member| member.node == *node))
            .and_then(|node| {
                self.left_out
                    .get(&partition)?
                    .iter()
                    .find(|left| left.node == node)
                    .copied()
            });
        if let Some(left) = readd.filter(|left| named_by_block(reason, Some(left.copy)).is_some()) {
            tracing::warn!(
                node = self.node.0,
                partition = partition.0,
                planned = planned.0,
                readd = left.node.0,
                waited_ms,
                reason = ?reason,
                "rejoin_readd_abandoned"
            );
            let live = self.links.boot_of(left.node).unwrap_or(left.boot);
            if let Some(entry) = self
                .left_out
                .get_mut(&partition)
                .and_then(|entry| entry.iter_mut().find(|member| member.node == left.node))
            {
                entry.boot = live;
            }
            self.blamed.remove(&partition);
            self.revoke(partition, epoch, None, None);
            return;
        }
        let candidate = block_leaves_out(reason, replan, members);
        let verdict = candidate.map(|node| drop_target(members, Some(node), self.node).0);
        let dropped = match verdict {
            Some(Ok(node)) => node,
            other => {
                let why = match other {
                    Some(Err(why)) => why,
                    _ => "the block names no member to leave out",
                };
                tracing::warn!(
                    node = self.node.0,
                    partition = partition.0,
                    planned = planned.0,
                    reason = ?reason,
                    candidate = ?candidate.map(|node| node.0),
                    why,
                    waited_ms,
                    "rejoin_blocked"
                );
                return;
            }
        };
        tracing::warn!(
            node = self.node.0,
            partition = partition.0,
            planned = planned.0,
            rejoiner = ?replan.rejoiner.map(|node| node.0),
            dropped = dropped.0,
            waited_ms,
            reason = ?reason,
            "rejoin_abandoned"
        );
        self.blamed.remove(&partition);
        self.revoke(partition, epoch, Some(dropped), None);
    }

    /// Whether this `DrainProof` is lost on purpose ([`Host::drain_proofs_to_lose`]).
    #[cfg(test)]
    fn lose_drain_proof(&mut self, site: Site) -> bool {
        if self.drain_proofs_to_lose == 0 {
            return false;
        }
        self.drain_proofs_to_lose -= 1;
        tracing::warn!(
            node = self.node.0,
            partition = site.partition.0,
            "drain_proof_lost_for_test"
        );
        true
    }

    #[cfg(not(test))]
    #[allow(clippy::unused_self)]
    fn lose_drain_proof(&mut self, _site: Site) -> bool {
        false
    }

    /// A-R303: a re-plan F1 ended `Blocked` on that [`Self::rejoin_blocked`] could not replace
    /// is sent again with the same members once it is `peer_drop_after_millis` old, so a block
    /// that clears (a control-store outage, a copy that comes back) does not hold the partition
    /// for ever.
    ///
    /// A revocation A1 has not answered with a `DrainProof` within `peer_drop_after_millis`
    /// is asked again (ruling A-R316, critic-degraded A-2): A1 persists a repeated request
    /// again, and answers it with the proof once the revocation is held.
    fn retry_blocked_rejoin(&mut self, partition: PartitionId, now: Tick) {
        let (planned, replan) = match self.rejoins.get(&partition).copied() {
            None => return,
            Some(Rejoin::Planned { generation, replan }) => (generation, replan),
            Some(Rejoin::Revoking { epoch, replan }) => {
                let waited_ms = HostClock::millis_until(replan.since, now);
                // T7: asked before A1 held a grant, so no proof is coming; ask again now that
                // it holds one. `since` stays, so the pause counts from the first ask.
                if self.authority.state().is_held() && self.revoke_unheld.contains(&partition) {
                    tracing::info!(
                        node = self.node.0,
                        partition = partition.0,
                        epoch = epoch.0,
                        waited_ms,
                        "rejoin_revoke_reasked_held"
                    );
                    self.start_revoke(partition, epoch, replan);
                    return;
                }
                if waited_ms >= self.peer_drop_after_millis {
                    if self.live_readd_promote_ended(partition, replan, "revoke_unanswered") {
                        return;
                    }
                    tracing::warn!(
                        node = self.node.0,
                        partition = partition.0,
                        epoch = epoch.0,
                        dropped = ?replan.drop.map(|node| node.0),
                        rejoiner = ?replan.rejoiner.map(|node| node.0),
                        waited_ms,
                        "rejoin_revoke_retry"
                    );
                    self.start_revoke(
                        partition,
                        epoch,
                        Replan {
                            since: now,
                            ..replan
                        },
                    );
                }
                return;
            }
        };
        let blocked = self
            .recoveries
            .get(&partition)
            .is_some_and(|f1| matches!(f1.phase(), RecoveryPhase::Blocked(_)));
        let waited_ms = HostClock::millis_until(replan.since, now);
        if !blocked || waited_ms < self.peer_drop_after_millis {
            return;
        }
        let Some(committed) = self.committed.get(&partition) else {
            return;
        };
        let epoch = committed.selected.root.owner_epoch;
        tracing::warn!(
            node = self.node.0,
            partition = partition.0,
            planned = planned.0,
            dropped = ?replan.drop.map(|node| node.0),
            rejoiner = ?replan.rejoiner.map(|node| node.0),
            waited_ms,
            "rejoin_retry"
        );
        self.start_revoke(
            partition,
            epoch,
            Replan {
                since: now,
                ..replan
            },
        );
    }

    /// [`Msg::Fork`]: rewrite this copy's head `History` record of `(partition, generation)`
    /// as another validly chained record at the same seq, with its progress record, in one
    /// synced batch. Only the bytes on disk change; this node's kernel still holds the old head
    /// until it restarts, which is when a row or walk forks a copy (debug builds only).
    #[cfg(debug_assertions)]
    fn fork_head(&mut self, partition: PartitionId, generation: Generation) -> Result<Seq, String> {
        use rdb_core::contracts::storage::{Batch, Write};
        let seq = Seq(self.engine.buffered_applied(partition, generation).0);
        if seq.0 == 0 {
            return Err(format!(
                "generation {} holds no record to fork",
                generation.0
            ));
        }
        let (record, _) = self
            .engine
            .history_at(partition, generation, seq)
            .map_err(|fault| format!("history read failed: {fault:?}"))?
            .ok_or_else(|| format!("no record at seq {}", seq.0))?;
        let mut envelope = ReplicationEnvelope::decode(&record)
            .map_err(|error| format!("the head record does not decode: {error:?}"))?;
        // The node is in the preimage, so two forked copies differ from each other too.
        envelope.request_digest = Digest::of(
            Domain::Record,
            &[
                b"rebuild fork",
                &self.node.0.to_le_bytes(),
                &seq.0.to_le_bytes(),
            ],
        );
        envelope.record_digest = envelope
            .compute_record_digest()
            .map_err(|error| format!("digest: {error:?}"))?;
        let forked = envelope
            .encode()
            .map_err(|error| format!("encode: {error:?}"))?;
        let mut progress = seq.0.to_le_bytes().to_vec();
        progress.extend_from_slice(&envelope.record_digest.0);
        let batch = Batch {
            id: rdb_core::contracts::ids::BatchId(u64::MAX),
            partition,
            generation,
            seq,
            writes: vec![
                Write {
                    ns: Namespace::History,
                    key: Bytes::copy_from_slice(&seq.0.to_be_bytes()),
                    value: Some(forked),
                },
                Write {
                    ns: Namespace::Progress,
                    key: Bytes::from_static(rdb_core::replication::append::PROGRESS_KEY),
                    value: Some(Bytes::from(progress)),
                },
            ],
        };
        self.engine
            .commit(batch)
            .map_err(|fault| format!("commit failed: {fault:?}"))?;
        Ok(seq)
    }

    /// #65 (critic-bb §3): `admin rebuild node`. Checks the guards on this node's newest
    /// commit ([`crate::admin::rebuild::decide`]) and answers at once for mode A. Mode B asks a
    /// re-plan without `node`, as [`Self::drop_copy`] does; mode C first replaces the
    /// quarantined F1 with a fresh one, then does the same; with no commit here (a reopen's F1
    /// quarantined first), the guards read the quarantined run's plan, and the fresh run plans
    /// from it ([`Self::replan_quarantined`]). [`Self::rebuild_duty`] answers those. A refusal
    /// changes nothing.
    fn rebuild_asked(
        &mut self,
        partition: PartitionId,
        node: NodeId,
        within: Duration,
        reply: RebuildReply,
    ) {
        use crate::admin::rebuild::{decide, kept, Asked, Ready, RebuildMode, Refused};
        let me = self.node;
        let refuse = |reply: &RebuildReply, refused: Refused| {
            tracing::warn!(
                node = me.0,
                partition = partition.0,
                rebuild = node.0,
                guard = refused.guard,
                detail = %refused.detail,
                "rebuild_refused"
            );
            reply.send(Err(crate::admin::rebuild::Unready::Refused(refused)));
        };
        let quarantined = self
            .recoveries
            .get(&partition)
            .is_some_and(|f1| matches!(f1.phase(), RecoveryPhase::Quarantined));
        // Revobot #73 finding 1: after a reopen, F1 can quarantine before anything commits here.
        // Mode C then plans from that run's own plan and fence ([`Self::quarantined_basis`]).
        let (members, generation, basis) = match self.committed.get(&partition) {
            Some(committed) => (
                committed.committed.pinned_config.members.clone(),
                committed.new_generation,
                RebuildBasis::Committed(committed.selected.root.owner_epoch),
            ),
            None => match self.quarantined_basis(partition).filter(|_| quarantined) {
                Some((plan, fence)) => (
                    plan.config.members.clone(),
                    plan.anchor.lineage.generation,
                    RebuildBasis::Quarantined(Box::new((plan, fence))),
                ),
                // M-MC2 (final walk 7b4762b), A-R465: asked straight after a reopen, the owner is
                // still recovering, so "ask the node that owns it" pointed at itself. The text
                // names what this branch holds: no commit since this node started, and no
                // quarantined run to rebuild from, said per F1 phase.
                None => {
                    let phase = self.recoveries.get(&partition).map(Recovery::phase);
                    return refuse(
                        &reply,
                        crate::admin::rebuild::no_commit_refusal(
                            self.node,
                            partition,
                            phase.as_ref(),
                        ),
                    );
                }
            },
        };
        let members = &members;
        let primary = members
            .iter()
            .find(|member| member.role == ReplicaRole::Primary)
            .map(|member| member.node);
        if primary != Some(self.node) {
            return refuse(
                &reply,
                Refused {
                    guard: "owner",
                    detail: format!(
                        "node {} does not own partition {} (its newest commit names node {}): \
                         ask the owner",
                        self.node.0,
                        partition.0,
                        primary.map_or(0, |node| node.0)
                    ),
                },
            );
        }
        let mut known: Vec<NodeId> = crate::admin::members().iter().map(|m| m.node).collect();
        // A-R456 (T12): a spare, configured and not pinned, is a node a rebuild may pin. This
        // owner counts one configured when it holds a link to it at a boot.
        let pinned = members.iter().any(|member| member.node == node);
        let spare = !pinned
            && (1..=crate::db::MAX_NODES).contains(&node.0)
            && self.links.boot_of(node).is_some();
        if spare && !known.contains(&node) {
            known.push(node);
        }
        let asked = Asked {
            node,
            owner: self.node,
            members,
            known: &known,
            // G3. The `rebuild_asks` half is defence in depth (A-R441 closure): a second ask
            // normally meets the first's drop re-plan in `rejoins`; this half covers only the
            // tick between that commit and `rebuild_duty`'s answer, and no row reaches it.
            rejoin: self.rejoins.contains_key(&partition)
                || self.rebuild_asks.contains_key(&partition),
            quarantine: quarantined.then(|| self.quarantines.get(&partition)),
        };
        let current = |member: &Member| {
            member.node == self.node
                || (self.linked(member.node)
                    && self.links.boot_of(member.node) == Some(member.boot))
        };
        let mode = match decide(&asked, current) {
            Ok(mode) => mode,
            Err(refused) => return refuse(&reply, refused),
        };
        let boot = self.links.boot_of(node);
        tracing::info!(
            node = self.node.0,
            partition = partition.0,
            rebuild = node.0,
            mode = mode.letter(),
            generation = generation.0,
            boot = ?boot.map(|boot| boot.0),
            "rebuild_asked"
        );
        if mode == RebuildMode::NotPinned {
            let left = self
                .left_out
                .get(&partition)
                .is_some_and(|left| left.iter().any(|member| member.node == node));
            if !left {
                let pinned_now = members.to_vec();
                if let Err(refused) = self.rebuild_spare(partition, node, &pinned_now) {
                    return refuse(&reply, refused);
                }
            }
            let members = &self.committed[&partition].committed.pinned_config.members;
            reply.send(Ok(Ready {
                mode,
                generation,
                kept: kept(members, node),
            }));
            return;
        }
        if mode == RebuildMode::Quarantined {
            // Phase::Quarantined stays terminal in the kernel: the host drops that F1, and the
            // plan below makes a fresh one, which inventories only the copies it keeps.
            self.recoveries.remove(&partition);
            // The dropped F1's discovery timer goes with it: the fresh F1 arms the same id from
            // version 1, which the host refuses over a live higher version.
            let timer = rdb_core::recovery::discovery_timer(partition);
            if self
                .timers
                .get(&timer)
                .is_some_and(|(_, _, site)| site.partition == partition)
            {
                self.timers.remove(&timer);
            }
            self.quarantines.remove(&partition);
            self.rejoins.remove(&partition);
            self.boot_replans.remove(&partition);
            tracing::warn!(
                node = self.node.0,
                partition = partition.0,
                rebuild = node.0,
                "rebuild_quarantine_reset"
            );
        }
        let now = self.clock.now();
        let within = u64::try_from(within.as_millis()).unwrap_or(u64::MAX);
        self.rebuild_asks.insert(
            partition,
            RebuildAsk {
                node,
                mode,
                from: generation,
                deadline: now.plus_millis(within),
                reply,
            },
        );
        self.blamed.remove(&partition);
        match basis {
            RebuildBasis::Committed(epoch) => self.revoke(partition, epoch, Some(node), None),
            RebuildBasis::Quarantined(run) => {
                let (plan, fence) = *run;
                self.replan_quarantined(partition, node, &plan, fence);
            }
        }
    }

    /// Revobot #73 finding 1: the plan and fence of `partition`'s newest F1 run, when this node
    /// has no commit of it and that run's fence proves the plan's lineage. A reopen's F1 can
    /// quarantine before anything commits; the fence still holds then, since nothing committed
    /// over `partitions/{p}` after it was proved, and a fresh run's CAS checks that again.
    fn quarantined_basis(&self, partition: PartitionId) -> Option<(RecoveryPlan, FencingProof)> {
        if self.committed.contains_key(&partition) {
            return None;
        }
        let plan = self.plans.get(&partition)?;
        let fence = self.fences.get(&partition)?;
        let fenced = fence.prior_generation == plan.anchor.lineage.generation
            && fence.prior_owner_epoch == plan.anchor.lineage.owner_epoch;
        fenced.then(|| (plan.clone(), fence.clone()))
    }

    /// Revobot #73 finding 1: mode C with no commit here. Offer the fresh F1 the quarantined
    /// run's plan without `node`, at each kept member's live boot, and the same fence, as the
    /// heal that started that run did. `node` is noted left out, so its restart is re-added
    /// as a shadow, as after [`Self::drained`]'s drop. [`Self::rebuild_duty`] answers once the
    /// commit lands, or when the fresh run quarantines again.
    fn replan_quarantined(
        &mut self,
        partition: PartitionId,
        node: NodeId,
        plan: &RecoveryPlan,
        fence: FencingProof,
    ) {
        let members: Vec<Member> = plan
            .config
            .members
            .iter()
            .filter(|member| member.node != node)
            .map(|member| Member {
                boot: if member.node == self.node {
                    self.boot
                } else {
                    self.links.boot_of(member.node).unwrap_or(member.boot)
                },
                ..*member
            })
            .collect();
        if let Some(left) = plan.config.members.iter().find(|m| m.node == node) {
            let entry = self.left_out.entry(partition).or_default();
            entry.retain(|member| member.node != left.node);
            entry.push(*left);
        }
        let version = ConfigVersion(plan.config.config_version.0 + 1);
        let boots: Vec<(u32, u64)> = members.iter().map(|m| (m.node.0, m.boot.0)).collect();
        let fresh = crate::admin::recovery_plan(
            plan.anchor,
            version,
            members,
            self.boot,
            plan.authority_view.grant_id,
            plan.authority_view.authority_generation,
            plan.prior.clone(),
        );
        tracing::info!(
            node = self.node.0,
            partition = partition.0,
            dropped = node.0,
            generation = plan.anchor.lineage.generation.0,
            config_version = version.0,
            control_revision = fence.control_revision.0,
            boots = ?boots,
            "rebuild_quarantine_replan"
        );
        for event in [
            RecoveryEvent::Plan(Box::new(fresh)),
            RecoveryEvent::FenceProven(Box::new(fence)),
        ] {
            self.push(
                Site {
                    partition,
                    correlation: REJOIN,
                },
                EventKind::Kernel(KernelEvent::Recovery(event)),
                false,
                None,
            );
        }
    }

    /// M11 critic A4: an admin call (`move_step`, `rebuild_from_app`) is answered only by the
    /// owner its last commit names, and only while it holds the grant. A deposed owner's commit
    /// is stale: it is refused `NotPrimary`, naming no node, changing nothing.
    fn answers_as_owner(
        &self,
        partition: PartitionId,
        owner: Option<NodeId>,
    ) -> Result<(), ApiError> {
        let held = self.authority.state().is_held();
        if owner == Some(self.node) && held {
            return Ok(());
        }
        let mut error = ApiError::from_kernel(&RdbError::NotPrimary {
            partition,
            hint: if held { owner } else { None },
        });
        error.no_mutation = true;
        Err(error)
    }

    /// Issue #105 (design section 8.1): `admin forget-tail`. Only the pinned primary takes it.
    /// Accepted, it re-plans the partition with `release` for that one run, and answers at once
    /// with what is given up; the commit follows as any re-plan's does. Refused, nothing changes:
    ///
    /// - `--through H` at or below the committed cutoff, or with no held tail to give up;
    /// - `--through H` while a live copy reports a tail above the cutoff that could come back
    ///   ([`TailAdoption::needs_give_up_flag`]: adoptable, not ready yet, unchecked, or trimmed), unless
    ///   `give_up_live_copy`. A tail whose adoption proof failed needs no flag. A holder the
    ///   committed ledger marks that no probe has reported on yet counts as unchecked;
    /// - `--no-intact-copy` when the intact rule did not cap this owner's last commit;
    /// - while another re-plan runs.
    fn forget_tail_asked(
        &mut self,
        partition: PartitionId,
        release: TailRelease,
        give_up_live_copy: bool,
    ) -> Result<String, ApiError> {
        let me = self.node.0;
        let refuse = |kind: rdb_core::contracts::errors::ErrorKind, detail: String| {
            tracing::warn!(
                node = me,
                partition = partition.0,
                through = ?release.through.map(|seq| seq.0),
                no_intact_copy = release.no_intact_copy,
                give_up_live_copy,
                %detail,
                "forget_tail_refused"
            );
            let mut error = ApiError::new(
                kind,
                format!("{detail}; {}", crate::db::error::FORGET_TAIL_STEP),
            );
            error.no_mutation = true;
            Err(error)
        };
        use rdb_core::contracts::errors::ErrorKind::{InvalidArgument, Unavailable};
        if release.through.is_none() && !release.no_intact_copy {
            return refuse(
                InvalidArgument,
                "forget-tail names what it gives up: --through H or --no-intact-copy".to_owned(),
            );
        }
        let Some(committed) = self.committed.get(&partition) else {
            return refuse(
                Unavailable,
                format!(
                    "node {me} has no commit of partition {} to plan from: ask again once it \
                     has recovered",
                    partition.0
                ),
            );
        };
        let owner = committed
            .committed
            .pinned_config
            .members
            .iter()
            .find(|member| member.role == ReplicaRole::Primary)
            .map(|member| member.node);
        self.answers_as_owner(partition, owner)?;
        if self.rejoins.contains_key(&partition) {
            return refuse(
                Unavailable,
                format!(
                    "a re-plan of partition {} is running: ask again once it commits",
                    partition.0
                ),
            );
        }
        let cutoff = committed.selected.cutoff_seq;
        let generation = committed.new_generation;
        let epoch = committed.selected.root.owner_epoch;
        // The tails live copies report above the cutoff: members a repair probe heard, and
        // this node's own, each with where it stands against adoption.
        let mut live: Vec<(NodeId, Seq, TailAdoption)> = self
            .tail_holds
            .get(&partition)
            .into_iter()
            .flatten()
            .map(|hold| (hold.node, hold.refused.head, hold.refused.adoption))
            .chain(
                self.tail_refused
                    .get(&partition)
                    .map(|refused| (self.node, refused.head, refused.adoption)),
            )
            .filter(|(_, head, _)| *head > cutoff)
            .collect();
        // PR #110 review blocker 1: a holder the committed ledger marks, that no probe has
        // reported on yet (a partial Replay failed, and repair's first probe has not run), is
        // `Unchecked`. Counting only the status cache would give its tail up unasked. A probe's
        // answer, `Refused` included, stands over the ledger's mark.
        for held in &committed.ledger.held {
            if held.head > cutoff && !live.iter().any(|(node, _, _)| *node == held.node) {
                live.push((held.node, held.head, TailAdoption::Unchecked));
            }
        }
        // Issue #61 rev 5b: a copy that refused this primary's snapshot offer for a held tail
        // is counted too, unchecked: nothing has run its adoption proofs for this generation.
        live.extend(
            self.offer_holds
                .get(&partition)
                .into_iter()
                .flatten()
                .filter(|(_, hold)| hold.head > cutoff)
                .map(|(_, hold)| (hold.node, hold.head, TailAdoption::Unchecked)),
        );
        live.sort_unstable_by_key(|(node, head, _)| (*node, *head));
        live.dedup_by_key(|(node, head, _)| (*node, *head));
        let mut given_up = Vec::new();
        if let Some(through) = release.through {
            if through <= cutoff {
                return refuse(
                    InvalidArgument,
                    format!(
                        "--through {} is at or below partition {}'s cutoff {} at generation {}: \
                         no seq above the cutoff would be given up",
                        through.0, partition.0, cutoff.0, generation.0
                    ),
                );
            }
            let marked = committed.ledger.held.iter().any(|held| held.head > cutoff);
            if !marked && live.is_empty() {
                return refuse(
                    InvalidArgument,
                    format!(
                        "no copy of partition {} holds a tail above its cutoff {} at generation \
                         {}: there is nothing for --through to give up",
                        partition.0, cutoff.0, generation.0
                    ),
                );
            }
            // Unit 2 (lead ruling on the narrowing): only a tail that could come back, adoptable
            // or not ready yet, needs giving up named. One whose adoption proof failed can
            // restore nothing.
            // Lead ruling R8: the refusal says what is true of the tail's state.
            let restorable = live
                .iter()
                .find(|(_, _, adoption)| adoption.needs_give_up_flag());
            if let Some((node, head, adoption)) = restorable.filter(|_| !give_up_live_copy) {
                // An Unchecked holder may be one only the ledger names, possibly down, so its
                // refusal says it holds the seqs, not that a live copy does.
                // Lead rulings R10 and R16: a trimmed tail cannot come back, and its text says
                // so, naming the whole command.
                if matches!(adoption, TailAdoption::Trimmed(_)) {
                    return refuse(
                        InvalidArgument,
                        format!(
                            "node {} holds seqs {} to {} of partition {}; they cannot come back: \
                             the history needed to adopt them is trimmed. To give them up \
                             anyway, for good, run {}",
                            node.0,
                            cutoff.0 + 1,
                            head.0,
                            partition.0,
                            snapshot::forget_tail_command(partition, *head)
                        ),
                    );
                }
                let state = if matches!(adoption, TailAdoption::Unchecked) {
                    "; it has not been checked whether that copy can bring them back"
                } else {
                    " on a live copy and can bring them back; no operator action is needed"
                };
                return refuse(
                    InvalidArgument,
                    format!(
                        "node {} holds seqs {} to {} of partition {}{state}. To give them up \
                         anyway, for good, add --give-up-live-copy",
                        node.0,
                        cutoff.0 + 1,
                        head.0,
                        partition.0
                    ),
                );
            }
            given_up.push(format!(
                "seqs up to {} on every copy that holds them are given up, for good",
                through.0
            ));
        }
        // Every check runs before any hold is released, so a refused
        // combination leaves the held-copy warning standing.
        if release.no_intact_copy {
            let capped = self
                .recoveries
                .get(&partition)
                .and_then(Recovery::intact_rule_capped);
            if capped != Some(true) {
                return refuse(
                    InvalidArgument,
                    format!(
                        "the intact rule is not what holds partition {} at generation {}: some \
                         copy of the last writable generation answered, or the rule did not \
                         apply, so --no-intact-copy would give up nothing it names",
                        partition.0, generation.0
                    ),
                );
            }
        }
        let mut offered = Vec::new();
        if let Some(through) = release.through {
            // Rev 5b, lead ruling R18: a copy whose offer was held is no longer; the re-plan's
            // writable commit supersedes its tail for the next ordinary offer.
            for (copy, node, head) in self.offer_holds_released(partition, through) {
                offered.push(format!(
                    "copy {} on node {}: seqs {}..={} given up for good",
                    copy.0,
                    node.0,
                    cutoff.0 + 1,
                    head.0
                ));
            }
        }
        given_up.extend(offered);
        if release.no_intact_copy {
            given_up.push(
                "no copy of the last writable generation has answered; records confirmed in \
                 that generation, up to an amount the system cannot see, are given up, for \
                 good, including any a silent copy still holds"
                    .to_owned(),
            );
        }
        tracing::warn!(
            node = me,
            partition = partition.0,
            generation = generation.0,
            cutoff = cutoff.0,
            through = ?release.through.map(|seq| seq.0),
            no_intact_copy = release.no_intact_copy,
            give_up_live_copy,
            live = ?live
                .iter()
                .map(|(node, head, adoption)| (node.0, head.0, *adoption))
                .collect::<Vec<_>>(),
            "forget_tail_planned"
        );
        let replan = Replan {
            drop: None,
            rejoiner: None,
            promote: false,
            since: self.clock.now(),
            release,
            cause: None,
        };
        self.start_revoke(partition, epoch, replan);
        Ok(format!(
            "forget-tail: partition {} re-plans from generation {}: {}",
            partition.0,
            generation.0,
            given_up.join("; ")
        ))
    }

    /// M11 T12 over processes (lead ruling on dev-a item 1, tester T13): `admin rebuild node`
    /// sent by an app with no node of its own. Only the pinned primary answers, as a move. A node
    /// this commit pins is refused with nothing changed: dropping it is mode B or C, which needs
    /// the owner's own process. Otherwise [`Self::rebuild_asked`] answers in this step (mode A):
    /// a spare is noted for the free slot ([`Self::rebuild_spare`]), and a copy already left out
    /// is answered as it is. Each answer names what the operator does next.
    fn rebuild_from_app(
        &mut self,
        partition: PartitionId,
        node: NodeId,
    ) -> Result<String, ApiError> {
        let process = |detail: String| {
            Err(crate::db::rebuild_refused(crate::admin::rebuild::Refused {
                guard: "process",
                detail,
            }))
        };
        if let Some(committed) = self.committed.get(&partition) {
            let members = &committed.committed.pinned_config.members;
            let owner = members
                .iter()
                .find(|member| member.role == ReplicaRole::Primary)
                .map(|member| member.node);
            self.answers_as_owner(partition, owner)?;
            // A-R457 (c): a shadow is given up by the drop clock alone, not by a write.
            if members
                .iter()
                .any(|member| member.node == node && member.role == ReplicaRole::Shadow)
            {
                return process(format!(
                    "node {} is pinned as a shadow, catching up into a free slot: wait until it \
                     is regular (`admin status` shows it). If node {} is lost, stop it (`lr stop \
                     {}`): the owner gives up a shadow it cannot reach after {} ms, with no write \
                     needed; then rebuild it; nothing was done",
                    node.0, node.0, node.0, self.peer_drop_after_millis
                ));
            }
            if members.iter().any(|member| member.node == node) {
                return process(format!(
                    "node {} is still pinned; under --nodes the owner cannot be asked to drop it: \
                     stop it (`lr stop {}`), then send one write: the owner drops a stopped copy \
                     about 10 s after a write finds it gone; then rebuild it; nothing was done",
                    node.0, node.0
                ));
            }
        }
        if self
            .recoveries
            .get(&partition)
            .is_some_and(|f1| matches!(f1.phase(), RecoveryPhase::Quarantined))
        {
            return process(format!(
                "node {} (the owner) is quarantined; rebuilding out of a quarantine needs the \
                 owner's own process (`admin rebuild {}` there); nothing was done",
                self.node.0, node.0
            ));
        }
        // A spare this owner noted is answered as a spare again: a re-run is safe (critic A5).
        let noted = self
            .spare_notes
            .get(&partition)
            .is_some_and(|notes| notes.contains(&node));
        let left = !noted
            && self
                .left_out
                .get(&partition)
                .is_some_and(|left| left.iter().any(|member| member.node == node));
        // Tester walk at d6483cc: the owner re-adds a left-out copy only into a free slot
        // (shadows counted, A-R455). With every slot full a rebuild would wipe it for nothing
        // and say it comes back, so it is refused before anything is stopped.
        let full = self.committed.get(&partition).and_then(|committed| {
            let members = &committed.committed.pinned_config.members;
            (members.len() >= crate::admin::RF).then(|| member_list(members))
        });
        if let Some(list) = full.filter(|_| left) {
            return Err(crate::db::rebuild_refused(crate::admin::rebuild::Refused {
                guard: "slot",
                detail: format!(
                    "node {} is left out and every slot is full (members: {list}): the owner \
                     takes a left-out copy back only into a free slot, so a rebuild would not \
                     bring it back. To use node {}, move a copy onto it: `admin move <source> \
                     {}`; nothing was done",
                    node.0, node.0, node.0
                ),
            }));
        }
        let (tx, answer) = mpsc::channel();
        self.rebuild_asked(partition, node, Duration::ZERO, RebuildReply(tx));
        match answer.try_recv() {
            Ok(Ok(ready)) if left => Ok(format!(
                "rebuild: node {} is left out by node {} (the owner) at generation {} (mode A); \
                 restart it and the owner takes it back",
                node.0, self.node.0, ready.generation.0
            )),
            Ok(Ok(ready)) => Ok(format!(
                "rebuild: node {} is not pinned; node {} (the owner) noted it for the free slot at \
                 generation {} (mode A), while node {} stays the owner (a new owner forgets the \
                 note: run the rebuild again); restart it and the owner takes it back, first \
                 as a shadow, then regular",
                node.0, self.node.0, ready.generation.0, self.node.0
            )),
            Ok(Err(crate::admin::rebuild::Unready::Refused(refused))) => {
                Err(crate::db::rebuild_refused(refused))
            }
            Ok(Err(crate::admin::rebuild::Unready::Failed(failed))) => {
                Err(crate::db::rebuild_failed(failed))
            }
            Err(_) => Err(ApiError::host(&format!(
                "node {}'s rebuild of node {} was not answered in its step",
                self.node.0, node.0
            ))),
        }
    }

    /// M11 A-R456 (T12): `admin rebuild node` onto a spare, a node no commit pins and no drop
    /// left out, is the way back from two copies. With a free slot (fewer members than rf3,
    /// shadows counted, A-R455) and its copy id free, `node` is noted as left out at its live
    /// boot, so once it restarts the re-add pins it as a shadow through the same commit CAS
    /// (A-R450), and [`Self::shadow_duty`] promotes it. Refused, with nothing noted, otherwise.
    fn rebuild_spare(
        &mut self,
        partition: PartitionId,
        node: NodeId,
        members: &[Member],
    ) -> Result<(), crate::admin::rebuild::Refused> {
        let rf = crate::admin::RF;
        let list = member_list(members);
        if members.len() >= rf {
            return Err(crate::admin::rebuild::Refused {
                guard: "slot",
                detail: format!(
                    "partition {} has no free slot for node {} (members: {list}): a rebuild \
                     onto a spare fills a missing copy; to replace a copy, run `admin move \
                     <source> {}`",
                    partition.0, node.0, node.0
                ),
            });
        }
        // Critic A5: one note per free slot. A note is pending while its node is left out.
        let left = self.left_out.get(&partition);
        let pending: Vec<NodeId> = self
            .spare_notes
            .get(&partition)
            .into_iter()
            .flatten()
            .copied()
            .filter(|noted| *noted != node)
            .filter(|noted| left.is_some_and(|left| left.iter().any(|m| m.node == *noted)))
            .collect();
        if let Some(noted) = pending
            .first()
            .filter(|_| members.len() + pending.len() >= rf)
        {
            return Err(crate::admin::rebuild::Refused {
                guard: "slot",
                detail: format!(
                    "partition {}'s free slot is taken: node {} is already noted for it \
                     (members: {list}); restart node {} and the owner pins it, then run \
                     `admin move <source> {}` to replace a copy",
                    partition.0, noted.0, noted.0, node.0
                ),
            });
        }
        let copy = move_copy_id(node).filter(|copy| !members.iter().any(|m| m.copy == *copy));
        let Some(copy) = copy else {
            return Err(crate::admin::rebuild::Refused {
                guard: "slot",
                detail: format!(
                    "node {}'s copy id is taken in partition {} (members: {list}): name another \
                     node",
                    node.0, partition.0
                ),
            });
        };
        let Some(boot) = self.links.boot_of(node) else {
            return Err(crate::admin::rebuild::Refused {
                guard: "slot",
                detail: format!(
                    "node {} is not reachable from node {} (the owner): start it, then rebuild \
                     it",
                    node.0, self.node.0
                ),
            });
        };
        tracing::info!(
            node = self.node.0,
            partition = partition.0,
            spare = node.0,
            copy = copy.0,
            boot = boot.0,
            "rebuild_spare_noted"
        );
        self.left_out.entry(partition).or_default().push(Member {
            copy,
            node,
            boot,
            role: ReplicaRole::RegularSecondary,
        });
        self.spare_notes.entry(partition).or_default().insert(node);
        Ok(())
    }

    /// #65: answer each `admin rebuild` waiting on a re-plan without its node: G5 once a newer
    /// commit lands, a refusal when F1 quarantines again (the kept copies still diverge) or the
    /// wait runs out. Nothing is wiped here; the answer lets `Db::rebuild` go on. A no-op while
    /// no rebuild waits.
    fn rebuild_duty(&mut self, now: Tick) {
        use crate::admin::rebuild::{drop_landed, kept, Ready, Refused};
        if self.rebuild_asks.is_empty() {
            return;
        }
        let partitions: Vec<PartitionId> = self.rebuild_asks.keys().copied().collect();
        for partition in partitions {
            let Some(ask) = self.rebuild_asks.get(&partition) else {
                continue;
            };
            let node = ask.node;
            let quarantined = self
                .recoveries
                .get(&partition)
                .is_some_and(|f1| matches!(f1.phase(), RecoveryPhase::Quarantined));
            let landed = self
                .committed
                .get(&partition)
                .filter(|committed| committed.new_generation > ask.from);
            let answer = if quarantined {
                Err(Refused {
                    guard: "quarantined",
                    detail: format!(
                        "the fresh recovery without node {} quarantined again: the copies it \
                         kept still diverge ({:?}). Node {} was not touched",
                        node.0,
                        self.quarantines.get(&partition),
                        node.0
                    ),
                })
            } else if let Some(committed) = landed {
                let members = &committed.committed.pinned_config.members;
                drop_landed(node, &committed.mode, members).map(|()| Ready {
                    mode: ask.mode,
                    generation: committed.new_generation,
                    kept: kept(members, node),
                })
            } else if now >= ask.deadline {
                Err(Refused {
                    guard: "timeout",
                    detail: format!(
                        "the re-plan without node {} did not commit in time, so node {} was \
                         not wiped; it may still commit and leave node {} out: restart node {} \
                         to re-add it",
                        node.0, node.0, node.0, node.0
                    ),
                })
            } else {
                continue;
            };
            let Some(ask) = self.rebuild_asks.remove(&partition) else {
                continue;
            };
            match &answer {
                Ok(ready) => tracing::info!(
                    node = self.node.0,
                    partition = partition.0,
                    rebuild = node.0,
                    mode = ready.mode.letter(),
                    generation = ready.generation.0,
                    kept = ?ready.kept.iter().map(|node| node.0).collect::<Vec<_>>(),
                    "rebuild_dropped"
                ),
                Err(refused) => tracing::warn!(
                    node = self.node.0,
                    partition = partition.0,
                    rebuild = node.0,
                    guard = refused.guard,
                    detail = %refused.detail,
                    "rebuild_refused"
                ),
            }
            ask.reply
                .send(answer.map_err(crate::admin::rebuild::Unready::Failed));
        }
    }

    /// D2: a commit below `Active` is watched until it activates. One F1 never pins within the
    /// wait is reported once (`recovery_rebuild_stalled`); once pinned, F1's own deadline names
    /// each copy that has not proved the point (`RebuildStalled`), and the host reports that.
    fn watch_rebuild(&mut self, result: &RecoveryResult, partition: PartitionId) {
        if result.mode == PartitionMode::Active {
            self.rebuilds.remove(&partition);
            self.stalled.remove(&partition);
            return;
        }
        let generation = result.new_generation;
        if self
            .rebuilds
            .get(&partition)
            .is_some_and(|watch| watch.generation == generation)
        {
            return;
        }
        let now = self.clock.now();
        let at = now.plus_millis(self.rebuild_pin_wait_millis);
        let required: Vec<CopyId> = self
            .plans
            .get(&partition)
            .map(|plan| plan.rebuild_required.iter().copied().collect())
            .unwrap_or_default();
        tracing::info!(
            node = self.node.0,
            partition = partition.0,
            generation = generation.0,
            mode = ?result.mode,
            at = at.0,
            kind = "rebuild_watch",
            "host_duty"
        );
        self.rebuilds.insert(
            partition,
            RebuildWatch {
                generation,
                mode: result.mode.clone(),
                cutoff: result.selected.cutoff_seq,
                required,
                since: now,
                pinned: false,
                unproven: BTreeSet::new(),
                unreported: false,
            },
        );
        self.stalled.remove(&partition);
        self.delay(
            at,
            Delayed::RebuildCheck {
                partition,
                generation,
            },
        );
    }

    fn rebuild_check(&mut self, partition: PartitionId, generation: Generation) {
        let Some(watch) = self
            .rebuilds
            .get(&partition)
            .filter(|watch| watch.generation == generation && !watch.pinned)
        else {
            return;
        };
        if rebuild_quiet(&watch.mode, self.admits(partition)) {
            tracing::info!(
                node = self.node.0,
                partition = partition.0,
                generation = generation.0,
                "rebuild_check_admitting"
            );
            return;
        }
        // A required copy this node is sending a snapshot to, with a
        // page pulled within `SNAPSHOT_IDLE_MILLIS`, is being rebuilt, not stalled: the check
        // waits another pin wait instead of naming a stall. A transfer left idle that long is
        // abandoned (`transfer_duty`), so a dead one still reaches the line.
        let now = self.clock.now();
        let live: Vec<(u8, u64)> = watch
            .required
            .iter()
            .filter_map(|copy| {
                self.transfers
                    .get(&(partition, *copy))
                    .filter(|transfer| {
                        HostClock::millis_until(transfer.touched, now)
                            < snapshot::SNAPSHOT_IDLE_MILLIS
                    })
                    .map(|transfer| (copy.0, transfer.pages))
            })
            .collect();
        if !live.is_empty() {
            tracing::info!(
                node = self.node.0,
                partition = partition.0,
                generation = generation.0,
                transfers = ?live,
                "rebuild_check_transfer_live"
            );
            self.delay(
                now.plus_millis(self.rebuild_pin_wait_millis),
                Delayed::RebuildCheck {
                    partition,
                    generation,
                },
            );
            return;
        }
        let waited_ms = now.0.saturating_sub(watch.since.0);
        let f1_phase = self.recoveries.get(&partition).map(|f1| f1.phase());
        let phase = f1_phase
            .as_ref()
            .map_or_else(|| "none".to_owned(), |phase| format!("{phase:?}"));
        let required: Vec<u8> = watch.required.iter().map(|copy| copy.0).collect();
        let mode = watch.mode.clone();
        let line = format!(
            "recovery_rebuild_stalled partition={} gen={} mode={:?} cutoff={} required={required:?} \
             waited_ms={waited_ms} phase={phase}{}, so the partition",
            partition.0,
            generation.0,
            watch.mode,
            watch.cutoff.0,
            unpinned_cause(f1_phase.as_ref()),
        );
        tracing::error!(
            node = self.node.0,
            partition = partition.0,
            generation = generation.0,
            mode = ?watch.mode,
            cutoff = watch.cutoff.0,
            required = ?required,
            waited_ms,
            phase = %phase,
            host_catch_up = "unsupported",
            "recovery_rebuild_stalled"
        );
        self.stalled.insert(partition, (line, mode));
    }

    /// F1's deadline passed with `copy` still short of the pinned point. The first time F1 names
    /// a copy it joins the stall line; a repeat changes nothing, so the line stays as printed.
    /// The line is written once the step's effects are all delivered (`report_unproven`).
    fn rebuild_stalled(&mut self, partition: PartitionId, copy: CopyId) {
        let Some(watch) = self.rebuilds.get_mut(&partition) else {
            tracing::warn!(
                node = self.node.0,
                partition = partition.0,
                copy = copy.0,
                "rebuild_stalled_unwatched"
            );
            return;
        };
        if watch.unproven.insert(copy) {
            watch.unreported = true;
        }
        self.stall_step.entry(partition).or_default().insert(copy);
    }

    /// PC15: F1 names every unproven copy at one deadline, in one step, so the stall line is
    /// written after the step with all of them, once, instead of once per copy.
    fn report_unproven(&mut self) {
        for (partition, copies) in std::mem::take(&mut self.stall_step) {
            if let Some(watch) = self.rebuilds.get(&partition) {
                self.latest_stall
                    .insert(partition, (watch.generation, copies));
            }
        }
        let due: Vec<PartitionId> = self
            .rebuilds
            .iter()
            .filter(|(_, watch)| watch.unreported)
            .map(|(partition, _)| *partition)
            .collect();
        for partition in due {
            let phase = self
                .recoveries
                .get(&partition)
                .map_or_else(|| "none".to_owned(), |f1| format!("{:?}", f1.phase()));
            let Some(mode) = self
                .rebuilds
                .get(&partition)
                .map(|watch| watch.mode.clone())
            else {
                continue;
            };
            let Some(watch) = self.rebuilds.get_mut(&partition) else {
                continue;
            };
            watch.unreported = false;
            let required: Vec<u8> = watch.required.iter().map(|copy| copy.0).collect();
            let unproven: Vec<u8> = watch.unproven.iter().map(|copy| copy.0).collect();
            let line = format!(
                "recovery_rebuild_stalled partition={} gen={} mode={:?} cutoff={} \
                 required={required:?} unproven={unproven:?} phase={phase}: F1 pinned its \
                 rebuild, but these copies have not proved it, so the partition",
                partition.0, watch.generation.0, watch.mode, watch.cutoff.0,
            );
            tracing::error!(
                node = self.node.0,
                partition = partition.0,
                generation = watch.generation.0,
                mode = ?watch.mode,
                cutoff = watch.cutoff.0,
                required = ?required,
                unproven = ?unproven,
                phase = %phase,
                "recovery_rebuild_stalled"
            );
            self.stalled.insert(partition, (line, mode));
        }
    }

    /// Whether L1 admits writes to `partition` now, when L1 is live here.
    fn admits(&self, partition: PartitionId) -> Option<bool> {
        self.l1
            .get(&partition)
            .and_then(|l1| l1.protection.admission_state(self.clock.now()))
            .map(|state| state.allow)
    }

    /// What a stalled rebuild leaves the partition as, now. PC17: in `DegradedRf2` an unheard
    /// copy blocks L1's resume (B-R38), so writes pause, and the line says so only while L1 does
    /// pause them. [`Self::status`] calls it each time it reads the line (F-012).
    fn stall_effect(&self, partition: PartitionId, mode: &PartitionMode) -> String {
        match mode {
            PartitionMode::DegradedRf2 if self.admits(partition) == Some(false) => {
                format!(
                    "stays {mode:?}, and its writes stay paused until the database is opened again"
                )
            }
            _ => format!("stays {mode:?} and does not activate"),
        }
    }

    /// A member hears a committed recovery (the sim's `run_due_watches`). `owner_live_readd` is
    /// the committing owner's setting, carried on the `Landed` (#107 slice 2b).
    fn land(
        &mut self,
        result: Box<RecoveryResult>,
        site: Site,
        emitter: NodeId,
        owner_live_readd: bool,
    ) -> Result<(), Fault> {
        let partition = site.partition;
        let landed_generation = result.new_generation;
        let first = self.landed.insert((partition, result.new_generation));
        let barrier = in_barrier(&result, self.node);
        tracing::info!(
            node = self.node.0,
            partition = partition.0,
            generation = result.new_generation.0,
            emitter = emitter.0,
            first,
            in_barrier = barrier,
            "recovered_landed"
        );
        // #90: outside the `first` guard: a landing repeats, and a barrier may start between.
        self.end_barriers_below(partition, landed_generation);
        if first && barrier {
            self.inherit(partition, &result, true, None)?;
            self.tail_refused.remove(&partition);
        }
        // Ruling A-R185 (critic-d7fix (c), C1): a copy outside the barrier links the new
        // generation now, before `Recovered` re-anchors its receiver, so it never carries an
        // unlinked generation into the next open.
        // A-R217: that link is synced before `schedule_acquire` below, as `inherit`'s is: the
        // acquire waits for the link's sync on the syncer (A-R326).
        let caught_up = if first && !barrier {
            let caught_up = self.land_link(partition, &result, owner_live_readd)?;
            self.sync_link(partition, result.new_generation)?;
            caught_up
        } else {
            None
        };
        if first {
            self.landing_scan(partition, &result);
            self.stamp_retirement(partition, result.new_generation);
        }
        self.restore_marks(partition, result.new_generation)?;
        // #59 item 4: the `CopyCaughtUp` below is kept for re-sending before the deferred
        // syncs are answered, so a post-commit sync F1 sent before this landing ends it too
        // (A-R422).
        if first {
            self.caught_up_resends
                .retain(|(p, g), _| *p != partition || *g >= landed_generation);
        }
        if let Some(event) = &caught_up {
            self.track_caught_up(&result, event, emitter, site);
        }
        self.answer_deferred_syncs(partition, result.new_generation);
        self.acquire_after_link(&result, site);
        self.note_startup_placement(partition, &result);
        self.committed.insert(partition, result.clone());
        self.committed_correlation
            .insert(partition, (site.correlation, owner_live_readd));
        self.push(
            site,
            EventKind::Kernel(KernelEvent::Recovered(result)),
            true,
            None,
        );
        // Then it reports itself caught up at the cutoff to the F1 that committed, in B-R59's
        // shape; F1's `Committed` arm pins it and syncs it like any required copy.
        // #59 item 4: a lost one is re-sent on a backoff until F1's post-commit sync for this
        // generation reaches this copy ([`Self::resend_caught_up`]); a newer landing ends it.
        if let Some(event) = caught_up {
            #[cfg(test)]
            {
                let mut dropped = DROP_CAUGHT_UP
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if let Some(at) = dropped
                    .iter()
                    .position(|dir| self.engine.path().starts_with(dir))
                {
                    dropped.remove(at);
                    tracing::info!(
                        node = self.node.0,
                        partition = partition.0,
                        "test_caught_up_dropped"
                    );
                    return Ok(());
                }
            }
            let msg = Msg::Routed {
                partition,
                correlation: site.correlation,
                kind: KernelEvent::Recovery(event),
            };
            if let Err(fault) = self.links.send(self.node, emitter, msg) {
                tracing::warn!(
                    node = self.node.0,
                    emitter = emitter.0,
                    ?fault,
                    "peer_answer_unreachable"
                );
            }
        }
        Ok(())
    }

    /// Ruling A-R185 (critic-d7fix (c), C2, C3, C6): this copy landed `result` outside its
    /// barrier, so it does not hold the new generation. When it holds its newest older
    /// generation exactly through the cutoff, with the cutoff digest there, it links the new
    /// generation onto it at the cutoff ([`Self::land_at`]), and answers the `CopyCaughtUp` to
    /// send: caught up at the cutoff, nothing to copy. When it holds less (arm 3, A-R224 item
    /// 3) it links at its own head, logged `land_link_behind`, gets a receiver there, and
    /// answers nothing: its `Recovered` asks the primary for the rest. Linked either way, a live
    /// receiver it already holds is kept only at the linked head or while quarantined, and is
    /// replaced at the link otherwise (check A, issue #105 unit 1). Either arm links only onto a
    /// lineage that reaches its floor (seq 1, or its trim floor, issue #61), or one that applied
    /// nothing (check B, #107, in [`Self::land_at`] after its depth guard; only the record at
    /// the floor is read): a holed one is refused `from_has_no_floor`, and one whose floor read
    /// fails `history_read_failed`.
    ///
    /// Otherwise it links nothing, sends nothing and logs `land_link_refused{reason}`. A copy
    /// refused `not_a_member` or `held_at_or_above_generation` is refused before any receiver
    /// handling and keeps whatever receiver it holds. For the refusals after those, in a commit
    /// that takes writes it also drops any live receiver it holds (check A), so it walks up from
    /// seq 1 and no hole forms under the new generation; in a `ReadOnly` commit the receiver
    /// stays, as the held tail does; with `owner_live_readd` on (the committing owner's
    /// `live_readd`, #107 slice 2b) it is marked so it never anchors below
    /// the cutoff on this generation's `Recovered` (`AppendReceiver::refuse_landing`, #107 row
    /// 31b): at the cutoff it holds, or at the root, so it is never walked from inside the new
    /// prefix. Every landing reaches here through `Msg::Landed`, which carries that flag; a
    /// future path that lands from the stored `partitions/{id}` record would have to carry it
    /// on the record. A copy
    /// refused past the cutoff whose tail is
    /// stamped below the last writable generation holds nothing (issue #105) and does not stall
    /// writes: the drop duty leaves it out, and it is re-added as a shadow and walked up from the
    /// root once it restarts (#59,
    /// `m10_s2_59_a_copy_past_the_cutoff_is_added_back_and_ends_caught_up`), or, with
    /// `live_readd` on and the owner's own clock having dropped it, at the boot it still runs
    /// once its link is back ([`Self::live_readd_duty`], #107). That same-boot landing keeps this
    /// process's receiver, which is why check A must drop it here. One whose tail is
    /// stamped by the last writable generation can hold the partition `ReadOnly` until that
    /// tail is adopted ([`Self::adoption`]) or given up (`forget-tail`). Called once per
    /// (partition, generation): `landed` dedups the landing.
    ///
    /// # Errors
    ///
    /// A `land_link_receiver_refused` fault when the link is made but the pin's own copy cannot
    /// hold a receiver (review-r185 ADV2).
    fn land_link(
        &mut self,
        partition: PartitionId,
        result: &RecoveryResult,
        owner_live_readd: bool,
    ) -> Result<Option<RecoveryEvent>, Fault> {
        // The new generation's lineage, spelled once (review-r185 ADV1).
        let lineage = result.selected.root;
        let generation = lineage.generation;
        let cutoff = result.selected.cutoff_seq;
        let digest = result.selected.cutoff_digest;
        let node = self.node.0;
        // Every reason is a copy that cannot catch up here, so warn. A copy holding no lineage
        // of the partition links as an empty one (#69, `land_at`), so review-r185 ADV3's
        // info-level `anchor_generation_absent` no longer reaches this.
        let refused = |reason: &str| {
            tracing::warn!(
                node,
                partition = partition.0,
                generation = generation.0,
                cutoff = cutoff.0,
                reason,
                "land_link_refused"
            );
            Ok(None)
        };
        let Some(copy) = result
            .committed
            .pinned_config
            .members
            .iter()
            .find(|member| member.node == self.node)
            .map(|member| member.copy)
        else {
            return refused("not_a_member");
        };
        if self
            .engine
            .lineages()
            .iter()
            .any(|(p, g)| *p == partition && *g >= generation)
        {
            return refused("held_at_or_above_generation");
        }
        // R1 builds a copy outside the barrier a receiver at the root, which only a catch-up
        // fills; linked here, the copy holds the cutoff, so it gets a receiver at the cutoff, as a
        // barrier copy gets (`proved_head`; ruling A-R185a).
        let anchor = LineageAnchor {
            lineage,
            base_seq: cutoff,
            base_digest: digest,
        };
        match self.land_at(partition, anchor) {
            Ok((from, head, at)) => {
                self.tail_refused.remove(&partition);
                self.land_linked.insert((partition, generation));
                // Arm 3 (arch-s2, A-R224 item 3): behind the cutoff, linked at its own head.
                let behind = head < cutoff;
                if behind {
                    tracing::info!(
                        node,
                        partition = partition.0,
                        from = from.0,
                        to = generation.0,
                        head = head.0,
                        base = cutoff.0,
                        "land_link_behind"
                    );
                } else {
                    tracing::info!(
                        node,
                        partition = partition.0,
                        from = from.0,
                        to = generation.0,
                        base = cutoff.0,
                        "land_link_inherited"
                    );
                }
                // No frame of the new generation reaches R1 before `Recovered` (pushed after
                // this), so the receiver installed here sees nothing before it re-anchors.
                let held = self.replication.receiver(self.node, partition);
                // Check A (`ws-readd-architect.md` 2.3, issue #105 unit 1): a live receiver is
                // kept only at the linked head, where it re-anchors itself on `Recovered` from its
                // own ladder, or while quarantined, which it must stay. Anywhere else its records
                // above the link would sit over a hole, so it is replaced at the link below.
                let linked = Head {
                    seq: head,
                    digest: at,
                };
                if let Some(kept) = held.filter(|held| {
                    !held.is_dormant()
                        && (held.quarantine().is_some() || held.applied_head() == linked)
                }) {
                    tracing::info!(
                        node,
                        partition = partition.0,
                        generation = generation.0,
                        kept_generation = kept.lineage().generation.0,
                        quarantined = kept.quarantine().is_some(),
                        "land_receiver_kept"
                    );
                } else if result
                    .committed
                    .pinned_config
                    .member(copy)
                    .is_some_and(|member| member.role == ReplicaRole::Primary)
                {
                    // The pin's primary appends rather than receives. It holds no live receiver,
                    // though a primary promoted from a secondary may still hold that side's
                    // retired one (D10, A-R398; see `Self::restore_receiver`). Linked, nothing to send
                    // (#59 item 5: before, `AppendReceiver::new` refused it, logged as an error).
                    tracing::info!(
                        node,
                        partition = partition.0,
                        generation = generation.0,
                        "land_receiver_primary"
                    );
                    return Ok(None);
                } else {
                    // Claims nothing durable, as a dormant receiver does: F1's sync proves the
                    // cutoff, and the next flush raises it (critic-d7fix follow-up A1).
                    let durable = 0;
                    let receiver = AppendReceiver::new(ReceiverInit {
                        config: result.committed.pinned_config.clone(),
                        own: copy,
                        lineage,
                        head: Head {
                            seq: head,
                            digest: at,
                        },
                        durable: DurableSeq(durable),
                    });
                    match receiver {
                        Ok(receiver) => {
                            self.replication.install_receiver(receiver);
                            tracing::info!(
                                node,
                                partition = partition.0,
                                generation = generation.0,
                                head = head.0,
                                durable,
                                "land_receiver_installed"
                            );
                        }
                        // review-r185 ADV2, #59: a member the pin names as a secondary that a
                        // receiver still refuses (a root and a pin of different partitions) is a
                        // broken commit, not a copy that cannot catch up: the node faults by
                        // name, as `inherit` does.
                        Err(error) => {
                            return Err(Fault::from(format!(
                                "land_link_receiver_refused p{} g{}: {error:?}",
                                partition.0, generation.0
                            )));
                        }
                    }
                }
                // Behind, it is not caught up: its `Recovered` re-anchors the receiver at its
                // head under the root and R1 sends the rest, older-stamped, then reports it.
                Ok((!behind).then_some(RecoveryEvent::CopyCaughtUp {
                    copy,
                    head: cutoff,
                    digest,
                }))
            }
            Err(reason) => {
                // Check A (`ws-readd-architect.md` 2.3, issue #105 unit 1): a copy refused in a
                // commit that takes writes keeps no live receiver, so it walks up from seq 1 and
                // no hole forms under the new generation. In a `ReadOnly` commit nothing is
                // written, and the receiver stays, as the held tail does.
                if result.mode != PartitionMode::ReadOnly {
                    let live = self
                        .replication
                        .receiver(self.node, partition)
                        .filter(|held| !held.is_dormant())
                        .map(|held| held.quarantine().is_some());
                    if let Some(quarantined) = live {
                        self.replication.remove_receiver(self.node, partition);
                        tracing::warn!(
                            node,
                            partition = partition.0,
                            generation = generation.0,
                            mode = ?result.mode,
                            reason,
                            quarantined,
                            "land_receiver_dropped"
                        );
                    }
                }
                // #107 slice 2a (lead ruling on row 31b, narrowed): a receiver kept past a
                // refusal never anchors below this generation's cutoff on its `Recovered`: it
                // anchors at the cutoff it holds, or at the root, as a restarted copy's fresh
                // receiver does, so R1 never walks it from inside the new generation's prefix.
                // Which of the two is known only at the `Recovered`, so the line says marked,
                // not where it anchors. Review round 2: only with `live_readd` on. Off, nothing
                // new happens here, and the receiver anchors as before slice 2a. Slice 2b: the
                // setting is the committing owner's, carried on the landing, since only that
                // owner re-adds a copy at the boot it still runs. This copy's own setting does
                // not count (ADR-rdb-0009 section 7).
                if owner_live_readd
                    && self
                        .replication
                        .refuse_landing(self.node, partition, generation)
                {
                    tracing::info!(
                        node,
                        partition = partition.0,
                        generation = generation.0,
                        reason,
                        "land_receiver_marked_refused"
                    );
                }
                refused(reason)
            }
        }
    }

    /// D7: `generation` just landed, so the sync deferred for it is answered now, and one
    /// deferred for an older generation of the partition never will be: it is dropped.
    fn answer_deferred_syncs(&mut self, partition: PartitionId, generation: Generation) {
        let due: Vec<(PartitionId, Generation)> = self
            .deferred_syncs
            .keys()
            .filter(|(p, g)| *p == partition && *g <= generation)
            .copied()
            .collect();
        for key in due {
            let Some((asker, correlation, ask)) = self.deferred_syncs.remove(&key) else {
                continue;
            };
            if key.1 == generation {
                self.answer_peer(asker, partition, correlation, &ask);
            } else {
                self.drop_deferred_sync(key, asker, "newer_generation_landed");
            }
        }
    }

    fn drop_deferred_sync(
        &self,
        (partition, generation): (PartitionId, Generation),
        asker: NodeId,
        reason: &'static str,
    ) {
        tracing::warn!(
            node = self.node.0,
            partition = partition.0,
            generation = generation.0,
            asker = asker.0,
            reason,
            "sync_deferred_dropped"
        );
    }

    /// Link `result`'s generation onto its predecessor at the cutoff, as F1's commit and a
    /// barrier member's landing do. Any refusal faults the node, except one (issue #61, design
    /// section 1a): on a `landing`, a copied inherit whose scan met this copy's trim floor
    /// (`HistoryMissing{below_floor:..}`) cannot rebuild the parent as of the cutoff here. That
    /// copy links nothing, logs `land_inherit_refused{reason="inherit_below_floor"}` (warn),
    /// and marks its receiver refused for the generation ([`Replication::refuse_landing`]), so
    /// its `Recovered` anchors at the root and the copy is rebuilt by snapshot.
    ///
    /// Only when its receiver does not hold the cutoff with the
    /// cutoff's digest. A refused receiver that does still anchors at the cutoff (a proven
    /// prefix, `AppendReceiver::on_recovered`), and would then take the suffix into a
    /// generation this copy never linked, which holds none of the keys before the cutoff. That
    /// landing faults the node instead, with nothing linked or anchored: a stopped node is
    /// loud, lost keys are silent.
    ///
    /// Reachability, read from code and not shown to happen. The refusal needs a copied inherit
    /// with the copy's head past the cutoff (`held > base`; a flatten at `held == base` touches
    /// nothing and cannot refuse `below_floor`). F1 takes the cutoff as the longest verified
    /// head (`recovery::lineage::select_prefix`), and answering the inventory seals the
    /// receiver, which then refuses plain appends (`AppendReceiver::sealed`). So a barrier
    /// member is past the cutoff only if (a) a record already staged completes after the seal,
    /// or (b) a required copy proved the cutoff durable without reporting an inventory.
    ///
    /// After the fault, also read from code and not run: the landed set is in memory, so on
    /// reopen the owner re-plans rather than re-sending this landing. The copy's inventory
    /// links the missed generation by the same copy, which is refused again; that answers
    /// `InventoryFailed` (an expected `missed_generation_*` reason), the copy is left out, lands
    /// outside the barrier through `land_link`, and is expected to stay in #79's tail hold
    /// (`held_past_base`) until `forget-tail` or a snapshot rebuild. No crash loop is expected,
    /// since the fault is reached only from an in-barrier landing.
    ///
    /// `mark`, when given, is written in the same batch as the link (#177).
    fn inherit(
        &mut self,
        partition: PartitionId,
        result: &RecoveryResult,
        landing: bool,
        mark: Option<PossibleLossMark>,
    ) -> Result<(), Fault> {
        self.views.remove(&partition);
        let generation = result.new_generation;
        match self.engine.inherit_marked(
            partition,
            result.retained_status_map.predecessor_generation,
            generation,
            result.selected.cutoff_seq,
            mark,
        ) {
            Ok(_) => {}
            Err(InheritError::HistoryMissing { at })
                if landing && at.starts_with("below_floor") =>
            {
                let holds_cutoff =
                    self.replication
                        .receiver(self.node, partition)
                        .is_some_and(|receiver| {
                            receiver
                                .history()
                                .lookup(result.selected.cutoff_seq, result.selected.cutoff_digest)
                                == DigestLookup::Match
                        });
                if holds_cutoff {
                    return Err(Fault::from(format!(
                        "inherit p{} to g{} at cutoff {}: {at}: this copy's trimmed history \
                         cannot rebuild its state at the cutoff, and it holds the cutoff, so it \
                         would serve the new generation without the keys written before it. \
                         Stopped instead. On reopen the copy is left out of the next plan and \
                         waits for `forget-tail` or a snapshot rebuild",
                        partition.0, generation.0, result.selected.cutoff_seq.0
                    )));
                }
                let marked = self
                    .replication
                    .refuse_landing(self.node, partition, generation);
                tracing::warn!(
                    node = self.node.0,
                    partition = partition.0,
                    generation = generation.0,
                    cutoff = result.selected.cutoff_seq.0,
                    at,
                    marked,
                    reason = "inherit_below_floor",
                    "land_inherit_refused"
                );
                return Ok(());
            }
            Err(e) => {
                return Err(Fault::from(format!(
                    "inherit p{} to g{}: {e}",
                    partition.0, generation.0
                )))
            }
        }
        self.sync_link(partition, generation)
    }

    /// Ruling A-R217 (review-s1 F-001): a generation's link is durable before anything can
    /// follow it. `inherit` writes the link unsynced, and [`Self::schedule_acquire`] may next
    /// ask the open counter to mark the generation activated. A power loss between the two
    /// would leave the counter naming a generation no copy holds, and every later open would
    /// be `Stale`. One sync per generation change; none when every write is synced already.
    /// A failed sync faults the node, so nothing follows the link.
    ///
    /// A-R326: the sync runs on the syncer, requested after the link is written, so it covers
    /// it. Until it returns the generation is in [`Self::link_pending`], and [`Self::land`]
    /// holds the acquire there instead of scheduling it; the node's thread never waits.
    fn sync_link(&mut self, partition: PartitionId, generation: Generation) -> Result<(), Fault> {
        if self.engine.wal_synced_through_latest() {
            return Ok(());
        }
        self.link_pending
            .insert((partition, generation), Vec::new());
        tracing::info!(
            node = self.node.0,
            partition = partition.0,
            generation = generation.0,
            "link_sync_requested"
        );
        self.request_sync(AfterSync::Link {
            partition,
            generation,
            started: Instant::now(),
        })
    }

    /// A-R217 and A-R326: [`Self::schedule_acquire`] once `result`'s generation is linked
    /// durably. While [`Self::sync_link`]'s sync is in flight the acquire waits in
    /// [`Self::link_pending`], and the `Link` continuation schedules it.
    fn acquire_after_link(&mut self, result: &RecoveryResult, site: Site) {
        let key = (site.partition, result.new_generation);
        let Some(waiting) = self.link_pending.get_mut(&key) else {
            self.schedule_acquire(result, site);
            return;
        };
        tracing::info!(
            node = self.node.0,
            partition = site.partition.0,
            generation = result.new_generation.0,
            "acquire_waits_on_link_sync"
        );
        waiting.push((Box::new(result.clone()), site));
    }

    /// §4.1: A1's first `AcquireDue`, on the pinned primary only (the lowering's rule: the dead
    /// prior owner acquiring would put its fenced identity back). Sooner after an `Active`
    /// commit: [`ACQUIRE_AFTER_ACTIVE_MILLIS`], else [`ACQUIRE_AFTER_RECOVERED_MILLIS`].
    ///
    /// Ruling A-R184: first the primary marks each newly committed generation activated in the
    /// open counter, every one this process hears, not only the first; the first acquire waits
    /// for its mark ([`Msg::Activated`]), and [`Self::unactivated`] refuses writes under a
    /// generation not yet marked, so a second recovery in one open is gated too.
    fn schedule_acquire(&mut self, result: &RecoveryResult, site: Site) {
        let primary = result
            .committed
            .pinned_config
            .members
            .iter()
            .any(|member| member.node == self.node && member.role == ReplicaRole::Primary);
        if !primary {
            return;
        }
        let generation = result.new_generation;
        if let Some(instance) = self.instance {
            let activation = self.activation.entry(site.partition).or_default();
            if activation.asked < generation {
                activation.asked = generation;
                tracing::info!(
                    node = self.node.0,
                    partition = site.partition.0,
                    kind = "activate",
                    generation = generation.0,
                    marked = activation.marked.0,
                    "host_duty"
                );
                self.control
                    .activate(self.node, self.boot, site.partition, instance, generation);
            }
        }
        if !self.acquire_scheduled.insert(site.partition) {
            return;
        }
        let wait = if result.mode == PartitionMode::Active {
            ACQUIRE_AFTER_ACTIVE_MILLIS
        } else {
            ACQUIRE_AFTER_RECOVERED_MILLIS
        };
        let at = self.clock.now().plus_millis(wait);
        if self.instance.is_some() {
            let activation = self.activation.entry(site.partition).or_default();
            if activation.marked < generation {
                tracing::info!(
                    node = self.node.0,
                    partition = site.partition.0,
                    generation = generation.0,
                    "acquire_waits_on_activation"
                );
                activation.acquire = Some((generation, site, at));
                return;
            }
        }
        self.acquire_at(site, at, wait);
    }

    /// Ruling A-R184: the open counter marks `generation` activated for `partition`. Starts the
    /// acquire that waited on it.
    fn activated(&mut self, partition: PartitionId, generation: Generation) {
        let activation = self.activation.entry(partition).or_default();
        activation.marked = activation.marked.max(generation);
        let marked = activation.marked;
        tracing::info!(
            node = self.node.0,
            partition = partition.0,
            generation = generation.0,
            marked = marked.0,
            "host_activated"
        );
        let due = match activation.acquire {
            Some((waits_for, _, _)) if waits_for <= marked => activation.acquire.take(),
            _ => None,
        };
        if let Some((_, site, at)) = due {
            let now = self.clock.now();
            self.acquire_at(site, at.max(now), HostClock::millis_until(now, at));
        }
    }

    /// Ruling A-R184: why a write to `partition` is refused here, when this primary has not yet
    /// heard that the open counter marks its adopted generation activated. `None` on an
    /// unbound engine, and on a node that is not the partition's primary, whose writes the
    /// kernel refuses on its own.
    fn unactivated(&self, partition: PartitionId) -> Option<ApiError> {
        self.instance?;
        self.replication.primary(self.node, partition)?;
        let generation = self.adopted(partition).generation;
        let marked = self
            .activation
            .get(&partition)
            .map_or(Generation(0), |activation| activation.marked);
        (generation.0 != 0 && marked < generation).then(|| ApiError {
            kind: ErrorKind::Unavailable,
            retry: rdb_core::RetryRule::BoundedJitter,
            no_mutation: true,
            detail: format!(
                "generation {} of partition {} on node {} is not yet marked activated in the \
                 open counter; nothing was sent",
                generation.0, partition.0, self.node.0
            ),
            retry_after: None,
            too_large: None,
            fenced_status_id: None,
            owner_fault: false,
        })
    }

    /// A1's first `AcquireDue` at `at`, `wait` from when it was asked for.
    fn acquire_at(&mut self, site: Site, at: Tick, wait: u64) {
        tracing::info!(
            node = self.node.0,
            partition = site.partition.0,
            kind = "acquire_due",
            at = at.0,
            wait_ms = wait,
            "host_duty"
        );
        let fired = TimerFired {
            id: AuthorityTimer::Acquire.id(),
            version: TimerVersion(0),
            scheduled_at: at,
        };
        let queued = self.queued(site, EventKind::Timer(fired), false, None);
        self.delay(at, Delayed::Event(queued));
    }

    /// A-R96 M3: after a node fence, fire A1's `Acquire` one `renew_millis` later, at the version
    /// A1 has it armed under. A1 arms no timer when it fences; this firing makes it read its own
    /// grant record, and from then on only that read's answer re-arms it. Without it a fenced
    /// node stays fenced. Logged as `host_duty{kind="acquire_after_fence"}`.
    fn schedule_acquire_after_fence(&mut self, site: Site) {
        let at = self.clock.now().plus_millis(self.budgets.renew_millis);
        let version = self.authority.timer_version(AuthorityTimer::Acquire);
        tracing::info!(
            node = self.node.0,
            partition = site.partition.0,
            kind = "acquire_after_fence",
            at = at.0,
            version = version.0,
            "host_duty"
        );
        let fired = TimerFired {
            id: AuthorityTimer::Acquire.id(),
            version,
            scheduled_at: at,
        };
        let queued = self.queued(site, EventKind::Timer(fired), false, None);
        self.delay(at, Delayed::Event(queued));
    }

    /// R1's `SendEnvelopes`: the stored records, checked, unicast in order; nothing past a gap.
    fn send_envelopes(
        &mut self,
        copy: CopyId,
        first: Seq,
        through: Seq,
        site: Site,
    ) -> Result<(), Fault> {
        let partition = site.partition;
        let Some(primary) = self.replication.primary(self.node, partition) else {
            return Err(Fault::from(format!(
                "send_envelopes with no primary for p{}",
                partition.0
            )));
        };
        let tracker = primary.tracker();
        let sender = tracker.lineage();
        let config = tracker.config().config_version;
        let acked = tracker
            .peer(copy)
            .map_or(ReplicaProgress::EMPTY, |peer| peer.progress);
        let to = tracker
            .config()
            .members
            .iter()
            .find(|member| member.copy == copy)
            .map(|member| member.node)
            .ok_or_else(|| format!("send_envelopes to copy {} not in the config", copy.0))?;
        let mut sent = 0u64;
        for seq in first.0..=through.0 {
            let Some(record) = self.stored_record(sender, Seq(seq)) else {
                break;
            };
            let frame = Frame {
                id: MessageId(self.next_frame),
                protocol: ENVELOPE_VERSION,
                config,
                sender,
                body: record,
            };
            self.next_frame = self.next_frame.wrapping_add(1).max(1);
            self.send(to, frame, site);
            sent += 1;
        }
        tracing::debug!(
            node = self.node.0,
            partition = partition.0,
            copy = copy.0,
            to = to.0,
            from = first.0,
            through = through.0,
            sent,
            "envelopes_sent"
        );
        self.count_resend(partition, sender.generation, copy, through, acked);
        Ok(())
    }

    /// R1's `SendRecoveryEnvelopes` (the sim's `send_recovery_envelopes`): this node's stored
    /// records of its receiver's generation, checked, each wrapped in the fence and unicast in
    /// order to `copy`'s member; nothing past a gap. The frame names the credential's prior
    /// lineage as its sender and the receiver's configuration.
    fn send_recovery_envelopes(
        &mut self,
        copy: CopyId,
        (first, through): (Seq, Seq),
        credential: &FenceCredential,
        site: Site,
    ) -> Result<(), Fault> {
        let partition = site.partition;
        let Some(receiver) = self.replication.receiver(self.node, partition) else {
            return Err(Fault::from(format!(
                "send_recovery_envelopes with no receiver for p{}",
                partition.0
            )));
        };
        let stored = receiver.lineage();
        let config = receiver.config().config_version;
        let to = receiver
            .config()
            .members
            .iter()
            .find(|member| member.copy == copy)
            .map(|member| member.node)
            .ok_or_else(|| {
                format!(
                    "send_recovery_envelopes to copy {} not in the config",
                    copy.0
                )
            })?;
        let sender = Lineage {
            partition: credential.partition,
            generation: credential.prior_generation,
            owner_epoch: credential.prior_owner_epoch,
        };
        #[cfg(test)]
        let cap = {
            let cap = CAP_RECOVERY_SEND
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .iter()
                .find(|(dir, _)| self.engine.path().starts_with(dir))
                .map(|(_, cap)| *cap);
            match cap {
                Some(cap) => {
                    tracing::warn!(
                        node = self.node.0,
                        partition = partition.0,
                        through = through.0,
                        cap = cap.0,
                        "recovery_send_capped"
                    );
                    Some((
                        cap,
                        Seq(self.engine.buffered_applied(partition, stored.generation).0),
                    ))
                }
                None => None,
            }
        };
        let mut sent = 0u64;
        for seq in first.0..=through.0 {
            #[cfg(test)]
            if cap.is_some_and(|(cap, head)| cap.0 < seq && seq < head.0) {
                continue;
            }
            let Some(record) = self.stored_record(stored, Seq(seq)) else {
                break;
            };
            let frame = Frame {
                id: MessageId(self.next_frame),
                protocol: ENVELOPE_VERSION,
                config,
                sender,
                body: wire::encode_recovery_append(credential, &record),
            };
            self.next_frame = self.next_frame.wrapping_add(1).max(1);
            self.send(to, frame, site);
            sent += 1;
        }
        tracing::info!(
            node = self.node.0,
            partition = partition.0,
            copy = copy.0,
            to = to.0,
            from = first.0,
            through = through.0,
            sent,
            "recovery_envelopes_sent"
        );
        Ok(())
    }

    /// A send that repeats the previous one to the same copy (same record, the copy's acked
    /// progress unmoved) while the copy's acked applied position is below this primary's applied
    /// head is a re-send to a copy that is behind. After `stuck_resends` of them the copy is not
    /// advancing: warn once for the episode. A send that changes the record or the progress, or
    /// finds the copy level with the head, sets the count back to 0, so an episode begins when
    /// the copy falls behind (D5: while L1 rejects, R1's keepalive re-sends the head, seq 1 at a
    /// start, to copies that hold it). The first send after the head moves past an unchanged copy
    /// repeats the last level one, so it is re-send 1; a send that changes the record or the
    /// progress is not counted.
    /// Nothing else changes; R1 keeps sending.
    fn count_resend(
        &mut self,
        partition: PartitionId,
        generation: Generation,
        copy: CopyId,
        through: Seq,
        acked: ReplicaProgress,
    ) {
        let head = self.engine.buffered_applied(partition, generation);
        let behind = acked.buffered_applied.0 < head.0;
        let fresh = Resends {
            generation,
            through,
            acked,
            resends: 0,
            reported: false,
        };
        let entry = match self.resends.entry((partition, copy)) {
            Entry::Occupied(slot)
                if behind && slot.get().episode() == (generation, through, acked) =>
            {
                slot.into_mut()
            }
            Entry::Occupied(mut slot) => {
                slot.insert(fresh);
                return;
            }
            Entry::Vacant(slot) => {
                slot.insert(fresh);
                return;
            }
        };
        entry.resends = entry.resends.saturating_add(1);
        if entry.resends < self.stuck_resends || entry.reported {
            return;
        }
        entry.reported = true;
        // The member the configuration pins to `copy`: a node restarted since then runs a
        // later boot than `copy_boot`, so its acknowledgements are refused (M9 S2b). Both are
        // left out when the copy is not in the configuration.
        let member = self
            .replication
            .primary(self.node, partition)
            .and_then(|primary| {
                primary
                    .tracker()
                    .config()
                    .members
                    .iter()
                    .find(|member| member.copy == copy)
                    .map(|member| (member.node.0, member.boot.0))
            });
        tracing::warn!(
            node = self.node.0,
            partition = partition.0,
            generation = generation.0,
            copy = copy.0,
            copy_node = member.map(|(node, _)| node),
            copy_boot = member.map(|(_, boot)| boot),
            through = through.0,
            head = head.0,
            resends = entry.resends,
            acked_applied = acked.buffered_applied.0,
            acked_durable = acked.durable.0,
            "replication_copy_not_advancing"
        );
    }

    /// The record at `seq` of `lineage`, checked; `None` with a `warn` when absent or bad.
    fn stored_record(&self, lineage: Lineage, seq: Seq) -> Option<Bytes> {
        let (partition, generation) = (lineage.partition, lineage.generation);
        match self.checked(partition, generation, seq) {
            Ok((record, _)) => Some(record),
            Err(why) => {
                tracing::warn!(
                    node = self.node.0,
                    partition = partition.0,
                    generation = generation.0,
                    seq = seq.0,
                    why,
                    "send: nothing sent"
                );
                None
            }
        }
    }

    /// The record at `seq` and its digest, verified: it decodes, names `seq`, its digest
    /// recomputes, and at the head it agrees with the progress record. Below the head RocksDB
    /// keeps no progress value for it (L-R182j), so only the head is checked against one.
    fn checked(
        &self,
        partition: PartitionId,
        generation: Generation,
        seq: Seq,
    ) -> Result<(Bytes, Digest), &'static str> {
        let (record, progress) = self
            .engine
            .history_at(partition, generation, seq)
            .map_err(|_| "history_read_failed")?
            .ok_or("no_record")?;
        let envelope = ReplicationEnvelope::decode(&record).map_err(|_| "undecodable")?;
        if envelope.header.seq != seq {
            return Err("wrong_seq");
        }
        match envelope.compute_record_digest() {
            Ok(digest) if digest == envelope.record_digest => {}
            _ => return Err("digest_mismatch"),
        }
        if self.engine.buffered_applied(partition, generation).0 == seq.0 {
            let mut expected = seq.0.to_le_bytes().to_vec();
            expected.extend_from_slice(&envelope.record_digest.0);
            if progress.as_deref() != Some(expected.as_slice()) {
                return Err("progress_mismatch");
            }
        }
        Ok((record, envelope.record_digest))
    }

    /// Issue #61 (design section 1a): the verified digest this copy holds at `seq` of
    /// `generation`'s lineage. [`Digest::ROOT`] at seq 0 while the lineage was never trimmed,
    /// the record's own digest ([`Self::checked`]) at or above its trim floor, and
    /// `below_floor` under it: History below the floor is gone, so nothing there is proved.
    /// The record **at** the floor is kept, so every head and cutoff read stays a record read.
    fn digest_at(
        &self,
        partition: PartitionId,
        generation: Generation,
        seq: Seq,
    ) -> Result<Digest, &'static str> {
        if seq < self.engine.floor_seq(partition, generation) {
            return Err("below_floor");
        }
        if seq == Seq::ZERO {
            return Ok(Digest::ROOT);
        }
        self.checked(partition, generation, seq)
            .map(|(_, digest)| digest)
    }

    /// Issue #61 (design section 3.4): the first rung any ladder of `generation` read from this
    /// engine starts at: `(0, ROOT)` while the lineage was never trimmed, else its trim floor
    /// and the digest of the record kept there.
    fn first_rung(
        &self,
        partition: PartitionId,
        generation: Generation,
    ) -> Result<(Seq, Digest), &'static str> {
        let floor = self.engine.floor_seq(partition, generation);
        Ok((floor, self.digest_at(partition, generation, floor)?))
    }

    /// The newest generation of `partition` this engine holds: a bounded lookup, never a copy
    /// of every lineage key (explicit status requests call it).
    fn newest_held(&self, partition: PartitionId) -> Option<Generation> {
        self.engine.newest_generation(partition)
    }

    /// Issue #61 (design section 3.4): R1's sides of `partition` hold no rung below this
    /// engine's trim floor. After a trim, a restore or a `Recovered`, a side whose ladder starts
    /// below the floor is trimmed to it, so a refused receiver's `at_or_below(cutoff)` finds no
    /// rung under F and re-anchors at the root (A3). A side whose head is below the floor (one
    /// anchored at the root, waiting for a snapshot) is left as it is: it holds nothing to trim.
    /// A refusal is logged `ladder_align_refused{reason}` (warn). A debug build then asserts it.
    fn align_ladders(&mut self, partition: PartitionId) {
        let Some(generation) = self.newest_held(partition) else {
            return;
        };
        let floor = self.engine.floor_seq(partition, generation);
        if floor == Seq::ZERO {
            return;
        }
        let below = |first: Option<Seq>, head: Seq| {
            first.is_some_and(|first| first < floor) && head >= floor
        };
        let sides = |host: &Self| {
            let primary = host
                .replication
                .primary(host.node, partition)
                .is_some_and(|side| below(side.tracker().history().floor(), side.tracker().head()));
            let receiver = host
                .replication
                .receiver(host.node, partition)
                .is_some_and(|side| below(side.history().floor(), side.applied_head().seq));
            primary || receiver
        };
        if !sides(self) {
            return;
        }
        let aligned = self
            .digest_at(partition, generation, floor)
            .and_then(|digest| {
                self.replication
                    .trim_history(self.node, partition, floor, digest)
                    .map_err(|_| "ladder_refused")
            });
        match aligned {
            Ok(()) => tracing::info!(
                node = self.node.0,
                partition = partition.0,
                generation = generation.0,
                floor = floor.0,
                "ladder_aligned"
            ),
            Err(reason) => tracing::warn!(
                node = self.node.0,
                partition = partition.0,
                generation = generation.0,
                floor = floor.0,
                reason,
                "ladder_align_refused"
            ),
        }
        debug_assert!(
            !sides(self),
            "p{} g{}: an R1 ladder holds a rung below the trim floor {}",
            partition.0,
            generation.0,
            floor.0
        );
    }

    /// Issue #61 (design section 2, A5): trim `partition`'s History on this copy to `through`,
    /// as `admin trim-history --through N` asks ([`Msg::TrimHistory`]). Answers the new floor.
    ///
    /// Refused, with nothing changed, when this node holds no lineage of the partition
    /// (`no_lineage`); while an inventory pin is held (`inventory_pinned`, rev 4 m-c); past the
    /// lowest `S` of a snapshot transfer this node serves (`transfer_pinned`, design 3.1); when the
    /// newest generation's root is unknown here (`root_unknown`: neither its commit nor a mark
    /// of its own names it); or when the record at `through` is not held (`digest_at`'s
    /// reason). Then in one step (design section 3.4): R1's ladders first
    /// ([`Replication::trim_history`]; a node holding no side has none to trim), then the
    /// engine ([`RocksEngine::stage_trim_history`], whose own refusal answers `engine:<reason>`
    /// and is logged `history_trim_refused`), then the kept ladders, then
    /// [`Self::align_ladders`]. Logged `host_history_trimmed`.
    fn trim_history_through(
        &mut self,
        partition: PartitionId,
        through: Seq,
    ) -> Result<Seq, String> {
        let generation = self.newest_held(partition).ok_or("no_lineage")?;
        let now = self.clock.now();
        if let Some(pin) = self.inventory_pins.get(&partition).copied() {
            if self.release_inventory_pin(partition, now) {
                tracing::info!(
                    node = self.node.0,
                    partition = partition.0,
                    generation = pin.generation.0,
                    through = through.0,
                    "history_trim_pinned"
                );
                return Err("inventory_pinned".to_owned());
            }
        }
        if let Some(pin) = self.transfer_pin(partition).filter(|pin| through > *pin) {
            tracing::info!(
                node = self.node.0,
                partition = partition.0,
                pin = pin.0,
                through = through.0,
                "history_trim_transfer_pinned"
            );
            return Err("transfer_pinned".to_owned());
        }
        let root = match self
            .committed
            .get(&partition)
            .filter(|result| result.new_generation == generation)
        {
            Some(result) => (result.selected.cutoff_seq, result.selected.cutoff_digest),
            None => match self
                .engine
                .floor(partition, generation)
                .filter(|(level, _)| *level == generation)
            {
                Some((_, mark)) => (mark.root_base, mark.root_digest),
                None => return Err("root_unknown".to_owned()),
            },
        };
        let digest = self.digest_at(partition, generation, through)?;
        match self
            .replication
            .trim_history(self.node, partition, through, digest)
        {
            Ok(()) | Err(RdbError::InvalidArgument { field: "side" }) => {}
            Err(error) => return Err(format!("ladder_refused: {error:?}")),
        }
        let levels = self
            .engine
            .stage_trim_history(
                partition,
                generation,
                TrimFloor {
                    seq: through,
                    root_base: root.0,
                    root_digest: root.1,
                },
            )
            .map_err(|refused| format!("engine:{}", refused.reason()))?;
        if self
            .engine
            .storage_options()
            .history_reclaim_max_sst_bytes
            .is_some()
        {
            // Publication views read User data at a recorded application position.
            // Refresh only the same position of the same current or still-sealed
            // lineage. Logical trim changes no User data, and the position proves
            // no newer application state has reached that lineage. A previous
            // view behind a live lineage's applied position retains its old pin.
            for (&handle, view) in &mut self.bound {
                let held = view.generation();
                if rdb_core::publication::kernel::is_publication_snapshot(handle, partition)
                    && (held == generation || self.engine.sealed_by(partition, held).is_some())
                    && view.at().0 == self.engine.buffered_applied(partition, held).0
                    && view.fault().is_none()
                {
                    *view = self
                        .engine
                        .snapshot(partition, held, handle)
                        .map_err(|fault| format!("trimmed_published_view:{fault:?}"))?;
                }
            }
            // These are the host's private step views, cached by applied sequence.
            // Trimming changes History without advancing that sequence. Recreate
            // only views still at their exact applied position so the cache does
            // not indefinitely pin the pre-trim RocksDB versions. Transfer and
            // other externally held snapshots remain untouched.
            for (&partition, ((generation, applied), view)) in &mut self.views {
                if self.engine.buffered_applied(partition, *generation) == *applied
                    && view.fault().is_none()
                {
                    *view = self
                        .engine
                        .snapshot(partition, *generation, STEP_VIEW)
                        .map_err(|fault| format!("trimmed_step_view:{fault:?}"))?;
                }
            }
        }
        for kept in [
            self.dormant_ladders.get_mut(&partition),
            self.inventory_ladders.get_mut(&partition),
        ]
        .into_iter()
        .flatten()
        {
            // Dense and ascending: find the cut by binary search and drop the prefix, so a
            // round looks at no rung it keeps (PR #240 r4).
            let expired = kept.rungs.partition_point(|(seq, _)| *seq < through);
            kept.rungs.drain(..expired);
        }
        self.dormant_ladders
            .retain(|p, ladder| *p != partition || !ladder.rungs.is_empty());
        self.inventory_ladders
            .retain(|p, ladder| *p != partition || !ladder.rungs.is_empty());
        self.align_ladders(partition);
        tracing::info!(
            node = self.node.0,
            partition = partition.0,
            generation = generation.0,
            floor = through.0,
            root_base = root.0 .0,
            levels,
            "host_history_trimmed"
        );
        Ok(through)
    }

    // ------------------------------------------------------------------ recovery providers

    fn recovery_effect(&mut self, effect: &RecoveryEffect, site: Site) -> Result<(), Fault> {
        let node = self.node.0;
        match effect {
            RecoveryEffect::RecordSourceUnavailable { .. }
            | RecoveryEffect::CloseWindow
            | RecoveryEffect::Selected(_)
            | RecoveryEffect::Quarantine(_) => {
                // #65: kept for `admin rebuild`'s G6 only; the arm does what it did.
                if let RecoveryEffect::Quarantine(evidence) = effect {
                    self.quarantines.insert(site.partition, *evidence);
                }
                tracing::info!(node, partition = site.partition.0, ?effect, "recovery_fact");
                Ok(())
            }
            // Whether the block lasts is F1's phase after the step that reported it, which is
            // the step just taken: its effects are delivered before anything else steps. The
            // reason alone cannot say: a control-store outage on the activation CAS resolves
            // (A-R102), on a bound F1's recovery CAS too (A-R182), and a held fence may re-enter
            // at once. `Blocked` lasts until a fresh fence, `Quarantined` for good.
            RecoveryEffect::BlockPromotion { reason } => {
                let phase = self.recoveries.get(&site.partition).map(Recovery::phase);
                let terminal = matches!(
                    phase,
                    Some(RecoveryPhase::Blocked(_) | RecoveryPhase::Quarantined)
                );
                tracing::info!(
                    node,
                    partition = site.partition.0,
                    ?effect,
                    terminal,
                    "recovery_fact"
                );
                // A re-plan F1 quarantined stays for the operator (spec §8.1).
                if matches!(phase, Some(RecoveryPhase::Blocked(_))) {
                    self.rejoin_blocked(site.partition, reason);
                }
                Ok(())
            }
            // #80 S5n: this recovery's own copies are named once, at error: the operator's line.
            // The note is held whole, so `status` can say it for every entry, empty included.
            RecoveryEffect::CommittedWithout {
                generation,
                instance,
                note,
            } => {
                let new = note.entries.iter().find(|e| e.generation == *generation);
                for (copy, missing) in new.iter().flat_map(|entry| &entry.copies) {
                    tracing::error!(
                        node,
                        partition = site.partition.0,
                        generation = generation.0,
                        cutoff = new.map_or(0, |entry| entry.cutoff.0),
                        copy = copy.0,
                        missing_node = missing.0,
                        "recovery_committed_without"
                    );
                }
                self.without.insert(
                    site.partition,
                    (*generation, *instance, note.as_ref().clone()),
                );
                Ok(())
            }
            RecoveryEffect::RebuildStalled { copy } => {
                tracing::info!(node, partition = site.partition.0, ?effect, "recovery_fact");
                self.rebuild_stalled(site.partition, *copy);
                Ok(())
            }
            RecoveryEffect::QueryInventory { copies } => {
                let Some(plan) = self.plans.get(&site.partition) else {
                    return Err(Fault::from(format!(
                        "QueryInventory for p{} with no plan",
                        site.partition.0
                    )));
                };
                let anchor = plan.anchor;
                let last_writable = plan.prior.ledger.last_writable;
                let release_through = plan.release.through;
                let holders: Vec<(CopyId, Option<NodeId>)> = copies
                    .iter()
                    .map(|copy| (*copy, holder_of(&plan.config.members, *copy)))
                    .collect();
                let unwaited = self.unwaited_shadows(site.partition, &plan.config.members);
                for (copy, holder) in holders {
                    match holder {
                        Some(holder) if unwaited.contains(&holder) => {
                            tracing::info!(
                                node,
                                partition = site.partition.0,
                                copy = copy.0,
                                holder = holder.0,
                                "inventory_not_waited"
                            );
                            self.answer_here(site, RecoveryEvent::InventoryFailed { copy });
                        }
                        Some(holder) => self.ask(
                            holder,
                            site,
                            PeerAsk::Inventory {
                                copy,
                                anchor,
                                last_writable,
                                release_through,
                            },
                        ),
                        None => self.answer_here(site, RecoveryEvent::InventoryFailed { copy }),
                    }
                }
                Ok(())
            }
            RecoveryEffect::SyncWalThrough { copy, cutoff } => {
                let (holder, generation, post_commit) = match self
                    .pinned_holder(site.partition, *copy)
                {
                    Some((holder, generation)) => (holder, generation, true),
                    None => {
                        let plan = self.plans.get(&site.partition);
                        let holder = plan.and_then(|plan| holder_of(&plan.config.members, *copy));
                        let generation =
                            plan.map_or(Generation(0), |plan| plan.anchor.lineage.generation);
                        (holder, generation, false)
                    }
                };
                let Some(holder) = holder else {
                    tracing::warn!(
                        node,
                        copy = copy.0,
                        cutoff = cutoff.0,
                        reason = "not_placed",
                        "sync_withheld"
                    );
                    return Ok(());
                };
                if post_commit {
                    tracing::info!(
                        node,
                        partition = site.partition.0,
                        copy = copy.0,
                        seq = cutoff.0,
                        "rebuild_pinned"
                    );
                    if let Some(watch) = self.rebuilds.get_mut(&site.partition) {
                        watch.pinned = true;
                    }
                }
                let ask = PeerAsk::Sync {
                    copy: *copy,
                    cutoff: *cutoff,
                    generation,
                    post_commit,
                };
                self.ask(holder, site, ask);
                Ok(())
            }
            RecoveryEffect::CatchUp {
                from,
                to,
                through,
                through_digest,
                credential,
            }
            | RecoveryEffect::CatchUpBeforeGrant {
                from,
                to,
                through,
                through_digest,
                credential,
            } => {
                self.route_catch_up(site, (*from, *to, *through, *through_digest), *credential);
                Ok(())
            }
            // Issue #61 (design rev 4 N4): asked of the copy's holder under the plan's anchor.
            // No holder gives no answer, logged `probe_unasked`: F1's probe deadline drops the
            // copy, as for a holder that is down.
            RecoveryEffect::ProbeDigestAt { copy, seq } => {
                let Some(plan) = self.plans.get(&site.partition) else {
                    return Err(Fault::from(format!(
                        "ProbeDigestAt for p{} with no plan",
                        site.partition.0
                    )));
                };
                let anchor = plan.anchor;
                match holder_of(&plan.config.members, *copy) {
                    Some(holder) => self.ask(
                        holder,
                        site,
                        PeerAsk::Probe {
                            copy: *copy,
                            anchor,
                            seq: *seq,
                        },
                    ),
                    None => tracing::warn!(
                        node,
                        partition = site.partition.0,
                        copy = copy.0,
                        seq = seq.0,
                        "probe_unasked"
                    ),
                }
                Ok(())
            }
            RecoveryEffect::QuarantineSuffix { .. } => {
                Err(unsupported(self.node, "recovery_quarantine_suffix"))
            }
            RecoveryEffect::RebuildFromAuthoritative { .. } => Err(unsupported(
                self.node,
                "recovery_rebuild_from_authoritative",
            )),
            _ => Err(unsupported(self.node, "recovery_effect")),
        }
    }

    /// Post-commit, the pinned configuration's holder of `copy` and the new generation.
    fn pinned_holder(
        &self,
        partition: PartitionId,
        copy: CopyId,
    ) -> Option<(Option<NodeId>, Generation)> {
        let phase = self.recoveries.get(&partition).map(Recovery::phase)?;
        if !matches!(
            phase,
            RecoveryPhase::Committed
                | RecoveryPhase::Rebuilding
                | RecoveryPhase::ActivationProposed
                | RecoveryPhase::ActivationUnresolved
        ) {
            return None;
        }
        let result = self.committed.get(&partition)?;
        let holder = holder_of(&result.committed.pinned_config.members, copy);
        Some((holder, result.new_generation))
    }

    /// Ask `holder` over the peer link (a hold delays it), or answer here when it is us.
    fn ask(&mut self, holder: NodeId, site: Site, ask: PeerAsk) {
        if holder == self.node {
            // D10: answered by `deliver` after the step's other effects, peer asks included.
            self.own_asks.push((site, ask));
            return;
        }
        let msg = Msg::PeerAsk {
            asker: self.node,
            partition: site.partition,
            correlation: site.correlation,
            ask: ask.clone(),
        };
        if let Err(fault) = self.links.send(self.node, holder, msg) {
            tracing::warn!(
                node = self.node.0,
                holder = holder.0,
                ?fault,
                "peer_ask_unreachable"
            );
            if let PeerAsk::Inventory { copy, .. } = ask {
                self.answer_here(site, RecoveryEvent::InventoryFailed { copy });
            }
        }
    }

    /// F1's catch-up (B-R59: the sim's `catch_up`). The target's node is told to restore its
    /// dormant receiver first, then the source's node gets the catch-up. Both seeds are the
    /// plan's configuration and the credential's lineage and revision: F1 minted that
    /// credential from the fence proof, the same `partitions/{id}` read (A-R173, critic-d7 F4).
    /// Unroutable is logged and left to F1's own deadline, which ends Blocked.
    fn route_catch_up(
        &mut self,
        site: Site,
        (from, to, through, through_digest): (CopyId, CopyId, Seq, Digest),
        credential: FenceCredential,
    ) {
        let Some(config) = self
            .plans
            .get(&site.partition)
            .map(|plan| plan.config.clone())
        else {
            tracing::warn!(
                node = self.node.0,
                partition = site.partition.0,
                reason = "no_plan",
                "catch_up_unroutable"
            );
            return;
        };
        let (Some(source), Some(target)) = (
            holder_of(&config.members, from),
            holder_of(&config.members, to),
        ) else {
            tracing::warn!(
                node = self.node.0,
                partition = site.partition.0,
                from = from.0,
                to = to.0,
                reason = "not_placed",
                "catch_up_unroutable"
            );
            return;
        };
        let seed = DormantSeed::new(config, &credential, (through, through_digest));
        tracing::info!(
            node = self.node.0,
            partition = site.partition.0,
            from = from.0,
            to = to.0,
            through = through.0,
            holder = source.0,
            target = target.0,
            "catch_up_routed"
        );
        if target == self.node {
            self.restore_dormant(site.partition, &seed, false);
        } else {
            let restore = Msg::Restore {
                partition: site.partition,
                seed: Box::new(seed.clone()),
            };
            self.to_peer(target, restore, site.partition);
        }
        if source == self.node {
            self.source_catch_up(self.node, site, (from, to, through), credential, &seed);
            return;
        }
        let msg = Msg::CatchUp {
            asker: self.node,
            partition: site.partition,
            correlation: site.correlation,
            from,
            to,
            through,
            credential,
            seed: Box::new(seed),
        };
        self.to_peer(source, msg, site.partition);
    }

    /// `msg` to `node` over the peer link; a link that cannot carry it is logged as
    /// `catch_up_unroutable{reason: link}`.
    fn to_peer(&self, node: NodeId, msg: Msg, partition: PartitionId) {
        if let Err(fault) = self.links.send(self.node, node, msg) {
            tracing::warn!(
                node = self.node.0,
                partition = partition.0,
                to_node = node.0,
                ?fault,
                reason = "link",
                "catch_up_unroutable"
            );
        }
    }

    /// A catch-up this node sources: restore its dormant receiver with the dense ladder the
    /// cursor needs, remember who asked, then hand R1 `KernelEvent::CatchUp`. A receiver that
    /// cannot be restored leaves R1 to refuse the catch-up `NotASource`.
    fn source_catch_up(
        &mut self,
        asker: NodeId,
        site: Site,
        (from, to, through): (CopyId, CopyId, Seq),
        credential: FenceCredential,
        seed: &DormantSeed,
    ) {
        self.restore_dormant(site.partition, seed, true);
        self.catch_ups
            .insert((site.partition, to), (asker, site.correlation));
        let kind = KernelEvent::CatchUp {
            from,
            to,
            through,
            through_digest: seed.cutoff.1,
            credential,
        };
        self.push(site, EventKind::Kernel(kind), true, None);
    }

    /// Restore R1's dormant receiver for this node's copy of `partition` (A-R173), from the
    /// engine's lineage at the seed's generation and the seed's epoch, revision and
    /// configuration. A node already running a live receiver keeps it, and a target restore
    /// (`with_history` false) hands any held receiver the seed as its recovery plan, so a
    /// restarted recoverer's boot is admitted under that recovery's credential (#79 S3b).
    /// `with_history` also gives
    /// the receiver its verified ladder, `(0, ROOT)` through its head, once (critic-d7 F2).
    ///
    /// A live primary is no reason to skip a source (A-R278, A-R314): a live owner re-planning
    /// around a restarted copy is F1's catch-up source, and R1 sources a catch-up from a receiver
    /// only. The dormant receiver sits beside the primary, refuses every plain append, and R1
    /// drops it at the next `Recovered`. A target restore (`with_history` false) beside a
    /// serving primary is refused `serving_primary`: the receiver there only sources (A-R323).
    ///
    /// Nothing here faults the node (critic-d7 F5): a copy that cannot be restored is logged
    /// `dormant_restore_refused{reason}` and holds no receiver, so its catch-up is refused and
    /// F1's deadline ends the recovery with a named `Blocked`.
    ///
    /// The plan is kept **after** the receiver half has run (issue #105 unit 2, critic-s15 B1):
    /// a target restore that installs or replaces a receiver would otherwise drop the plan it
    /// had just been given, and with it the plan's cutoff the historical rule reads. A live
    /// receiver keeps it too (#79 S3b). Never beside a serving primary: the plan would let
    /// recovery appends into its store (A-R314, A-R323).
    fn restore_dormant(&mut self, partition: PartitionId, seed: &DormantSeed, with_history: bool) {
        let node = self.node;
        let serving = self
            .replication
            .primary(node, partition)
            .is_some_and(|primary| !primary.tracker().retired());
        self.restore_receiver(partition, seed, (with_history, serving));
        if !with_history && !serving {
            let plan = CatchUpPlan {
                config: seed.config.clone(),
                lineage: seed.lineage,
                revision: seed.revision,
                cutoff: seed.cutoff,
            };
            self.replication.keep_recovery_plan(node, partition, plan);
        }
    }

    /// [`Self::restore_dormant`]'s receiver half: keep a live receiver, or install or replace a
    /// dormant one, and build a source's ladder.
    fn restore_receiver(
        &mut self,
        partition: PartitionId,
        seed: &DormantSeed,
        (with_history, serving): (bool, bool),
    ) {
        let node = self.node;
        let held = self.replication.receiver(node, partition);
        // D10 (A-R398): an owner promoted from a secondary still holds that side's receiver,
        // retired by the promote's `Recovered` (B-R58a). R1 sources no catch-up from a retired
        // receiver, so a source restore replaces it as if none were held. Issue #105 unit 2
        // (architect section 14, M3): a primary stood down when its epoch was revoked is no longer
        // serving, and the D10 owner is still that owner, so `stale` reads either.
        let stood_down = self
            .replication
            .primary(node, partition)
            .is_some_and(|primary| primary.tracker().stood_down().is_some());
        // A target restore beside a stood-down primary replaces it too: that owner is the copy a
        // catch-up must reach, and a retired receiver refuses every recovery append `NotAMember`
        // (observed: `wc3`, the W-C owner held its G2 secondary's receiver, retired at G3).
        let stale =
            held.is_some_and(AppendReceiver::retired) && (stood_down || (serving && with_history));
        let dormant = held.filter(|_| !stale).map(AppendReceiver::is_dormant);
        if dormant == Some(false) {
            return;
        }
        // Beside a serving primary the receiver only sources (A-R314, A-R323 A-6): a target
        // restore here would let recovery appends into the primary's own store.
        if serving && !with_history {
            tracing::warn!(
                node = node.0,
                partition = partition.0,
                generation = seed.lineage.generation.0,
                reason = "serving_primary",
                "dormant_restore_refused"
            );
            return;
        }
        if dormant.is_none() {
            match self.dormant_receiver(partition, seed) {
                Ok(receiver) => {
                    tracing::info!(
                        node = node.0,
                        partition = partition.0,
                        copy = receiver.copy().0,
                        generation = receiver.lineage().generation.0,
                        head = receiver.applied_head().seq.0,
                        revision = seed.revision.0,
                        "dormant_restored"
                    );
                    self.replication.install_receiver(receiver);
                    // A new dormant receiver holds no ladder yet, whatever an earlier one held.
                    self.ladders.remove(&partition);
                }
                Err(reason) => {
                    tracing::warn!(
                        node = node.0,
                        partition = partition.0,
                        generation = seed.lineage.generation.0,
                        reason,
                        "dormant_restore_refused"
                    );
                    return;
                }
            }
        }
        if with_history && !self.ladders.contains(&partition) {
            let started = Instant::now();
            match self.dormant_ladder(partition, seed) {
                Ok((how, rungs)) => {
                    self.ladders.insert(partition);
                    tracing::info!(
                        node = node.0,
                        partition = partition.0,
                        rungs,
                        how,
                        millis = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
                        "dormant_ladder_built"
                    );
                }
                Err(reason) => tracing::warn!(
                    node = node.0,
                    partition = partition.0,
                    reason,
                    "dormant_restore_refused"
                ),
            }
        }
    }

    /// The dormant receiver this node's engine supports for `seed`, or why there is none.
    fn dormant_receiver(
        &self,
        partition: PartitionId,
        seed: &DormantSeed,
    ) -> Result<AppendReceiver, &'static str> {
        let own = seed
            .config
            .members
            .iter()
            .find(|member| member.node == self.node)
            .ok_or("not_a_member")?;
        let generation = seed.lineage.generation;
        let lineages = self.engine.lineages();
        if lineages
            .iter()
            .any(|(p, g)| *p == partition && *g > generation)
        {
            return Err("copy_ahead_of_seed");
        }
        if !lineages.contains(&(partition, generation)) {
            return Err("seed_generation_absent");
        }
        let seq = Seq(self.engine.buffered_applied(partition, generation).0);
        let digest = if seq == Seq::ZERO {
            Digest::ROOT
        } else {
            self.checked(partition, generation, seq)?.1
        };
        AppendReceiver::dormant(
            ReceiverInit {
                config: seed.config.clone(),
                own: own.copy,
                lineage: seed.lineage,
                head: Head { seq, digest },
                // Claims nothing durable: the barrier's proofs come from `SyncWalThrough`.
                durable: DurableSeq(0),
            },
            seed.revision,
        )
        .map_err(|_| "receiver_refused")
    }

    /// Every verified digest from this copy's first rung ([`Self::first_rung`]: `(0, ROOT)`,
    /// or the trim floor, issue #61) through its head of `generation`. A record below the
    /// lineage's base is read through its parent, as `history_at` does.
    fn dormant_rungs(
        &self,
        partition: PartitionId,
        generation: Generation,
    ) -> Result<Vec<(Seq, Digest)>, &'static str> {
        let mut rungs = vec![self.first_rung(partition, generation)?];
        self.extend_rungs(partition, generation, &mut rungs, u64::MAX)?;
        Ok(rungs)
    }

    /// Append to `rungs`, whose last rung is its tip, the verified digests after the tip
    /// through this copy's head of `generation`, at most `most` of them.
    fn extend_rungs(
        &self,
        partition: PartitionId,
        generation: Generation,
        rungs: &mut Vec<(Seq, Digest)>,
        most: u64,
    ) -> Result<(), &'static str> {
        let tip = rungs.last().map_or(0, |(seq, _)| seq.0);
        let head = self
            .engine
            .buffered_applied(partition, generation)
            .0
            .min(tip.saturating_add(most));
        rungs.reserve(usize::try_from(head.saturating_sub(tip)).unwrap_or(0));
        for seq in tip + 1..=head {
            let (_, digest) = self.checked(partition, generation, Seq(seq))?;
            rungs.push((Seq(seq), digest));
        }
        Ok(())
    }

    /// A-R458: the kept dormant ladder of `partition` when its base still matches, or a new one
    /// holding only its first rung ([`Self::first_rung`]: `(0, ROOT)`, or the trim floor, issue
    /// #61), with which it is. The base is the generation, the plan's primary (node and boot),
    /// and a tip whose digest this engine still holds; anything else reads every record again.
    fn kept_ladder(
        &mut self,
        partition: PartitionId,
        generation: Generation,
        owner: Option<(NodeId, BootId)>,
    ) -> Result<(&'static str, KeptLadder), &'static str> {
        let kept = self.dormant_ladders.remove(&partition).filter(|ladder| {
            ladder.generation == generation
                && ladder.owner == owner
                && self.holds_tip(partition, generation, ladder)
        });
        Ok(match kept {
            Some(ladder) => ("extended", ladder),
            None => (
                "rebuilt",
                KeptLadder {
                    generation,
                    owner,
                    rungs: vec![self.first_rung(partition, generation)?],
                },
            ),
        })
    }

    /// Whether this engine holds `ladder`'s tip in `generation`, at or below its head and at the
    /// same digest. The digests chain, so that proves every rung below the tip too. Issue #61:
    /// a ladder whose first rung is below the engine's trim floor is not held either, so no
    /// kept ladder carries a rung the engine no longer has (design section 3.4).
    fn holds_tip(
        &self,
        partition: PartitionId,
        generation: Generation,
        ladder: &KeptLadder,
    ) -> bool {
        let head = self.engine.buffered_applied(partition, generation).0;
        let floor = self.engine.floor_seq(partition, generation);
        ladder
            .rungs
            .first()
            .is_some_and(|(first, _)| *first >= floor)
            && ladder.rungs.last().is_some_and(|&(seq, digest)| {
                seq.0 <= head
                    && self
                        .digest_at(partition, generation, seq)
                        .is_ok_and(|held| held == digest)
            })
    }

    /// A-R461: the kept inventory ladder of `partition`, extended through this copy's head of
    /// `generation` by at most `most` records, whether it was `extended` or `rebuilt` from
    /// `(0, ROOT)`, and how many records it read. Kept across generations: a new generation links
    /// the old one at its base, and the tip check ([`Self::holds_tip`]) reads through that link,
    /// so the ladder of the generation a commit replaced is extended, not read again. Not put
    /// back: the caller does that once it has used it, so a refused read drops it and the next
    /// one rebuilds.
    ///
    /// `floor` is the inventory's base (issue #105, design section 5.1, M1): a kept ladder is
    /// used only when its first rung is at or below it, and a cold one starts at the lower of
    /// the floor and the generation's link, so an adopted lineage linked above the base still
    /// reaches it. `ladder_duty`'s warm reads have no anchor and pass `None`. Issue #61: neither
    /// starts below the trim floor, so a cold ladder starts at `max(min(link, floor), F)` and a
    /// kept one is used when its first rung is at or below `max(floor, F)`.
    fn inventory_ladder(
        &mut self,
        partition: PartitionId,
        generation: Generation,
        most: u64,
        floor: Option<Seq>,
    ) -> Result<(&'static str, KeptLadder, u64), &'static str> {
        let trimmed = self.engine.floor_seq(partition, generation);
        let kept = self
            .inventory_ladders
            .remove(&partition)
            .filter(|ladder| self.holds_tip(partition, generation, ladder))
            .filter(|ladder| {
                floor.is_none_or(|floor| {
                    ladder
                        .rungs
                        .first()
                        .is_some_and(|(first, _)| *first <= floor.max(trimmed))
                })
            });
        let (how, mut ladder) = match kept {
            Some(ladder) => (
                "extended",
                KeptLadder {
                    generation,
                    ..ladder
                },
            ),
            // Critic-s1b A1: a cold ladder (every one after a reopen) starts at the generation's
            // link base, or at the inventory's floor when that is lower (issue #105 M1, an
            // adopted lineage linked above the anchor's base); below that it is never asked for.
            None => {
                let linked = self
                    .engine
                    .link(partition, generation)
                    .map_or(Seq::ZERO, |link| link.base);
                let base = floor.map_or(linked, |floor| floor.min(linked)).max(trimmed);
                let digest = self.digest_at(partition, generation, base)?;
                (
                    "rebuilt",
                    KeptLadder {
                        generation,
                        owner: None,
                        rungs: vec![(base, digest)],
                    },
                )
            }
        };
        let tip = ladder.rungs.len();
        self.extend_rungs(partition, generation, &mut ladder.rungs, most)?;
        let read = u64::try_from(ladder.rungs.len() - tip).unwrap_or(u64::MAX);
        Ok((how, ladder, read))
    }

    /// A-R461: read each held partition's inventory ladder ahead, at most [`WARM_RUNGS`]
    /// records a duty across all of them, so the inventory a join asks of every member reads
    /// only what arrived since instead of every record while writes are fenced. Each partition's
    /// newest held generation is read. A refused read drops that ladder and is logged
    /// `inventory_ladder_unwarmed{reason}`; the inventory then reads it whole, as before. Each
    /// pass starts one partition further on (critic-s1b A2), so none starves.
    fn ladder_duty(&mut self) {
        let mut newest: BTreeMap<PartitionId, Generation> = BTreeMap::new();
        for (partition, generation) in self.engine.lineages() {
            let at = newest.entry(partition).or_insert(generation);
            *at = (*at).max(generation);
        }
        self.inventory_ladders
            .retain(|partition, _| newest.contains_key(partition));
        let mut order: Vec<_> = newest.into_iter().collect();
        if !order.is_empty() {
            let by = self.ladder_passes % order.len();
            order.rotate_left(by);
        }
        self.ladder_passes = self.ladder_passes.wrapping_add(1);
        let mut budget = WARM_RUNGS;
        for (partition, generation) in order {
            if budget == 0 {
                break;
            }
            match self.inventory_ladder(partition, generation, budget, None) {
                Ok((_, ladder, read)) => {
                    budget = budget.saturating_sub(read);
                    self.inventory_ladders.insert(partition, ladder);
                }
                Err(reason) => tracing::warn!(
                    node = self.node.0,
                    partition = partition.0,
                    generation = generation.0,
                    reason,
                    "inventory_ladder_unwarmed"
                ),
            }
        }
    }

    /// The primary a configuration pins, node and boot: a kept ladder's owner.
    fn ladder_owner(config: &PartitionConfig) -> Option<(NodeId, BootId)> {
        config
            .members
            .iter()
            .find(|member| member.role == ReplicaRole::Primary)
            .map(|member| (member.node, member.boot))
    }

    /// A-R458: give this node's dormant receiver of `partition` its ladder, and say whether the
    /// kept one was `extended` or the ladder `rebuilt` from its first rung ([`Self::kept_ladder`],
    /// [`Self::first_rung`]: `(0, ROOT)`, or the trim floor, issue #61).
    /// The ladder is dropped when a read or the receiver refuses it, so the next restore
    /// rebuilds.
    fn dormant_ladder(
        &mut self,
        partition: PartitionId,
        seed: &DormantSeed,
    ) -> Result<(&'static str, usize), &'static str> {
        let generation = seed.lineage.generation;
        let (how, mut ladder) =
            self.kept_ladder(partition, generation, Self::ladder_owner(&seed.config))?;
        self.extend_rungs(partition, generation, &mut ladder.rungs, u64::MAX)?;
        self.replication
            .restore_history(self.node, partition, &ladder.rungs)
            .map_err(|_| "ladder_refused")?;
        let rungs = ladder.rungs.len();
        self.dormant_ladders.insert(partition, ladder);
        Ok((how, rungs))
    }

    /// A-R458: while a move's shadow catches up, the owner reads its dormant ladder ahead, at
    /// most [`WARM_RUNGS`] records a duty, so the promote re-plan's source restore reads only
    /// what arrived since instead of every record inside the fence. The promote's seed names
    /// this generation and this plan's primary, so the restore keeps what is read here. A
    /// refused read drops the ladder and is logged `dormant_ladder_unwarmed{reason}`; the
    /// restore then reads it whole, as before.
    fn warm_dormant_ladder(
        &mut self,
        partition: PartitionId,
        generation: Generation,
        owner: Option<(NodeId, BootId)>,
    ) {
        let warmed = self
            .kept_ladder(partition, generation, owner)
            .and_then(|(_, mut ladder)| {
                self.extend_rungs(partition, generation, &mut ladder.rungs, WARM_RUNGS)
                    .map(|()| ladder)
            });
        match warmed {
            Ok(ladder) => {
                self.dormant_ladders.insert(partition, ladder);
            }
            Err(reason) => tracing::warn!(
                node = self.node.0,
                partition = partition.0,
                generation = generation.0,
                reason,
                "dormant_ladder_unwarmed"
            ),
        }
    }

    /// A-R458's proof, for the rows: whether the kept dormant ladder of `partition` equals a
    /// full read of this engine at the same tip. `None` when no ladder is kept.
    #[cfg(test)]
    pub(crate) fn dormant_ladder_matches_rebuild(&self, partition: PartitionId) -> Option<bool> {
        let ladder = self.dormant_ladders.get(&partition)?;
        let full = self
            .dormant_rungs(partition, ladder.generation)
            .expect("a full read of the ladder's generation");
        Some(full.get(..ladder.rungs.len()) == Some(ladder.rungs.as_slice()))
    }

    /// A-R461's proof, for the rows: whether the kept inventory ladder of `partition` equals a
    /// full read of this engine at the same tip, and that tip. `None` when no ladder is kept.
    #[cfg(test)]
    pub(crate) fn inventory_ladder_matches_rebuild(
        &self,
        partition: PartitionId,
    ) -> Option<(bool, Seq)> {
        let ladder = self.inventory_ladders.get(&partition)?;
        let full = self
            .dormant_rungs(partition, ladder.generation)
            .expect("a full read of the ladder's generation");
        let tip = ladder.rungs.last().map_or(Seq::ZERO, |(seq, _)| *seq);
        // Issue #61: the full read starts at the trim floor, not at seq 0.
        let floor = full.first().map_or(0, |(seq, _)| seq.0);
        let first = ladder.rungs.first().map_or(0, |(seq, _)| seq.0) - floor;
        let first = usize::try_from(first).expect("a ladder index");
        Some((
            full.get(first..first + ladder.rungs.len()) == Some(ladder.rungs.as_slice()),
            tip,
        ))
    }

    /// H3 (I1, A-R254): R1's `CopyAheadOnControl`. `copy` answered `NeedLineage`, `NeedConfig`
    /// or `UnknownEpoch`, so it has not landed the root this node holds. Re-post that root to
    /// the copy's node as a landing, through [`Links::send`], which honours a hold or a drop
    /// exactly as any peer message does, so a held copy is not reached early. Logged
    /// `copy_ahead_reposted`. The cursor that emitted it stopped; the keepalive starts a new one
    /// once the copy has landed. The sim's twin is `copy_ahead` in `rdb-sim`'s dispatch.
    ///
    /// Never faults the node: no committed root here (a recovery source's cursor, whose answer
    /// is F1's) is logged `copy_ahead_unrouted`, a root whose pin has no such copy
    /// `copy_ahead_unknown_copy`, and an unreachable node `copy_ahead_unreachable` (all warn).
    fn copy_ahead(&mut self, partition: PartitionId, copy: CopyId) {
        let node = self.node.0;
        let (Some(result), Some(&(correlation, owner_live_readd))) = (
            self.committed.get(&partition),
            self.committed_correlation.get(&partition),
        ) else {
            tracing::warn!(
                node,
                partition = partition.0,
                copy = copy.0,
                "copy_ahead_unrouted"
            );
            return;
        };
        let Some((member, pinned_boot)) = result
            .committed
            .pinned_config
            .members
            .iter()
            .find(|member| member.copy == copy)
            .map(|member| (member.node, member.boot))
        else {
            tracing::warn!(
                node,
                partition = partition.0,
                copy = copy.0,
                "copy_ahead_unknown_copy"
            );
            return;
        };
        let generation = result.new_generation.0;
        // Issue #250: a member whose link reports a boot other than the one this root pins
        // has restarted since, possibly on an empty disk. The root is not its to land: landing
        // it inherits from a parent the new boot may not hold, which faults the host. Its
        // restart is the owner's to re-plan (`PeerBooted`), so nothing is re-posted.
        if let Some(boot) = self.links.boot_of(member) {
            if boot != pinned_boot {
                tracing::info!(
                    node,
                    partition = partition.0,
                    copy = copy.0,
                    member = member.0,
                    generation,
                    boot = boot.0,
                    pinned_boot = pinned_boot.0,
                    "copy_ahead_rebooted"
                );
                return;
            }
        }
        let msg = Msg::Landed {
            result: result.clone(),
            partition,
            correlation,
            emitter: self.node,
            not_before: self.clock.now().plus_millis(CONTROL_WATCH_MILLIS),
            // The committing owner's setting as heard, never this node's (#107 slice 2b).
            owner_live_readd,
        };
        match self.links.send(self.node, member, msg) {
            Ok(()) => tracing::info!(
                node,
                partition = partition.0,
                copy = copy.0,
                member = member.0,
                generation,
                "copy_ahead_reposted"
            ),
            Err(fault) => tracing::warn!(
                node,
                partition = partition.0,
                copy = copy.0,
                member = member.0,
                ?fault,
                "copy_ahead_unreachable"
            ),
        }
    }

    /// R1 answered under a catch-up's correlation and runs no source for its copy: it refused
    /// the catch-up, or its cursor stopped. Forget the asker, as the sim does, so a later
    /// `CopyCaughtUp` for that copy never reaches a stale F1; the asker's own deadline re-asks.
    fn forget_refused_catch_ups(&mut self, site: Site, reason: &KernelIgnoredReason) {
        let (node, partition) = (self.node, site.partition);
        let refused: Vec<CopyId> = self
            .catch_ups
            .iter()
            .filter(|(&(p, to), &(_, correlation))| {
                p == partition
                    && correlation == site.correlation
                    && self.replication.source(node, partition, to).is_none()
            })
            .map(|(&(_, to), _)| to)
            .collect();
        for to in refused {
            let asker = self
                .catch_ups
                .remove(&(partition, to))
                .map(|(asker, _)| asker);
            tracing::warn!(
                node = node.0,
                partition = partition.0,
                to = to.0,
                asker = asker.map(|asker| asker.0),
                ?reason,
                "catch_up_refused"
            );
        }
    }

    fn answer_here(&mut self, site: Site, answer: RecoveryEvent) {
        self.push(
            site,
            EventKind::Kernel(KernelEvent::Recovery(answer)),
            true,
            None,
        );
    }

    /// A peer's F1 asked about a copy here: answer it over the peer link.
    fn answer_peer(
        &mut self,
        asker: NodeId,
        partition: PartitionId,
        correlation: CorrelationId,
        ask: &PeerAsk,
    ) {
        #[cfg(test)]
        if let PeerAsk::Inventory { .. } = ask {
            let pause = {
                let mut pauses = PAUSE_BEFORE_INVENTORY
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let at = pauses
                    .iter()
                    .position(|(dir, _)| self.engine.path().starts_with(dir));
                at.map(|at| pauses.remove(at).1)
            };
            if let Some(pause) = pause {
                tracing::info!(
                    node = self.node.0,
                    millis = pause.as_millis(),
                    "test_inventory_paused"
                );
                std::thread::sleep(pause);
            }
        }
        if let PeerAsk::Sync {
            copy,
            generation,
            post_commit: true,
            ..
        } = *ask
        {
            if !self.landed.contains(&(partition, generation)) {
                let replaced = self
                    .deferred_syncs
                    .insert((partition, generation), (asker, correlation, ask.clone()))
                    .is_some();
                tracing::info!(
                    node = self.node.0,
                    partition = partition.0,
                    generation = generation.0,
                    copy = copy.0,
                    asker = asker.0,
                    replaced,
                    "sync_deferred"
                );
                return;
            }
        }
        let reply = Reply::Peer { asker, correlation };
        let Some(answer) = self.answer(partition, ask, reply) else {
            return;
        };
        // An inventory goes back stamped with the anchor it answers, checked against the plan
        // current when it is offered. A sync's answer leaves after its sync returns, through
        // `send_answer` (A-R326), so `answer` never returns one here.
        let PeerAsk::Inventory { anchor, .. } = *ask else {
            self.send_answer(reply, partition, answer);
            return;
        };
        let msg = Msg::Answered {
            partition,
            correlation,
            asked: anchor,
            kind: KernelEvent::Recovery(answer),
        };
        if let Err(fault) = self.links.send(self.node, asker, msg) {
            tracing::warn!(
                node = self.node.0,
                asker = asker.0,
                ?fault,
                "peer_answer_unreachable"
            );
        }
    }

    /// Send `answer` where `reply` says.
    fn send_answer(&mut self, reply: Reply, partition: PartitionId, answer: RecoveryEvent) {
        match reply {
            Reply::Here(site) => self.answer_here(site, answer),
            // #90: `sync_answer` passed it, so the proof goes out; the event it built is F1's.
            Reply::Barrier { asker, proof } => self.send_proof(partition, asker, proof),
            Reply::Peer { asker, correlation } => {
                let msg = Msg::Routed {
                    partition,
                    correlation,
                    kind: KernelEvent::Recovery(answer),
                };
                if let Err(fault) = self.links.send(self.node, asker, msg) {
                    tracing::warn!(
                        node = self.node.0,
                        asker = asker.0,
                        ?fault,
                        "peer_answer_unreachable"
                    );
                }
            }
        }
    }

    /// The answer to `ask` now, or `None` when there is none yet: a `PeerAsk::Sync` is
    /// answered to `reply` once its sync returns (A-R326).
    fn answer(
        &mut self,
        partition: PartitionId,
        ask: &PeerAsk,
        reply: Reply,
    ) -> Option<RecoveryEvent> {
        match *ask {
            PeerAsk::Inventory {
                copy,
                anchor,
                last_writable,
                release_through,
            } => {
                let answer =
                    self.inventory(partition, copy, anchor, last_writable, release_through);
                // Issue #61 (design section 3.5): what this answer reported stays provable until
                // the plan's run lands, so this node's History is not trimmed under it.
                if !matches!(answer, RecoveryEvent::InventoryFailed { .. }) {
                    self.inventory_pins.insert(
                        partition,
                        InventoryPin {
                            generation: anchor.lineage.generation,
                            since: self.clock.now(),
                        },
                    );
                }
                Some(answer)
            }
            PeerAsk::Sync {
                copy,
                cutoff,
                generation,
                post_commit,
            } => {
                self.request_holder_sync(partition, copy, cutoff, generation, post_commit, reply);
                None
            }
            PeerAsk::DurableThrough {
                copy,
                through,
                generation,
                barrier,
            } => {
                let asker = match reply {
                    Reply::Peer { asker, .. } | Reply::Barrier { asker, .. } => asker,
                    Reply::Here(_) => self.node,
                };
                let proof = BarrierProof {
                    partition,
                    barrier,
                    copy,
                    generation,
                    through,
                };
                self.durable_through(partition, asker, proof);
                None
            }
            PeerAsk::Probe { copy, anchor, seq } => self.probe(partition, copy, anchor, seq),
        }
    }

    /// Issue #61 (design rev 4 N4 and m-a, rev 5e): F1's `ProbeDigestAt` of `copy` at `seq`,
    /// answered in the anchor's generation, the one this copy's inventory reported (as the
    /// sim's `current_inventory` does), never in a newer one it landed since.
    ///
    /// * `ProbeAnswered` with the digest this copy holds at `seq` ([`Self::digest_at`]).
    /// * `ProbeUnavailable` when it holds no record there: below its trim floor, or above its
    ///   head. F1 then drops the shorter copies of a pair probe below this copy's head (A4).
    /// * No answer when it does not hold the anchor's generation, or its read fails, logged
    ///   `probe_unanswered{reason}` (warn): F1's probe deadline drops this copy, as for a holder
    ///   that is down. A fault never stands for "not held".
    fn probe(
        &self,
        partition: PartitionId,
        copy: CopyId,
        anchor: LineageAnchor,
        seq: Seq,
    ) -> Option<RecoveryEvent> {
        let generation = anchor.lineage.generation;
        let unanswered = |reason: &str| {
            tracing::warn!(
                node = self.node.0,
                partition = partition.0,
                copy = copy.0,
                generation = generation.0,
                seq = seq.0,
                reason,
                "probe_unanswered"
            );
            None
        };
        if !self.engine.lineages().contains(&(partition, generation))
            || self.engine.staging(partition, generation).is_some()
        {
            return unanswered("anchor_generation_not_held");
        }
        let floor = self.engine.floor_seq(partition, generation);
        let head = Seq(self.engine.buffered_applied(partition, generation).0);
        let answer = if seq < floor || seq > head {
            RecoveryEvent::ProbeUnavailable { copy, seq }
        } else {
            match self.digest_at(partition, generation, seq) {
                Ok(digest) => RecoveryEvent::ProbeAnswered { copy, seq, digest },
                Err(reason) => return unanswered(reason),
            }
        };
        tracing::info!(
            node = self.node.0,
            partition = partition.0,
            copy = copy.0,
            generation = generation.0,
            seq = seq.0,
            floor = floor.0,
            head = head.0,
            answered = matches!(answer, RecoveryEvent::ProbeAnswered { .. }),
            "probe_answered"
        );
        Some(answer)
    }

    /// What this copy reports for a plan anchored at `anchor`.
    ///
    /// * An anchor at generation 0 (the first open's bootstrap): an empty copy reports the
    ///   anchor at the root, and a copy holding anything answers `InventoryFailed`, since an
    ///   invented empty inventory would drop what it holds.
    /// * An anchor at a later generation (a reopen, M10): the copy reports from its own engine
    ///   ([`Self::survivor`]): the anchor, its applied head and every stored record digest from
    ///   the base through the head. Anything it cannot prove from what it stores answers
    ///   `InventoryFailed`, logged as `inventory_failed{reason}`, never an invented ladder.
    ///   A copy that missed the anchor's generation while it was silent links it first, when
    ///   it holds the base exactly ([`Self::inherit_missed_link`], A-R177), and only onto a
    ///   lineage that reaches its floor (seq 1, or its trim floor, issue #61) or applied nothing
    ///   (check B, #107, after the depth guard; only the record at the floor is read). A holed
    ///   one answers `InventoryFailed` with `missed_generation_from_has_no_floor`, and one whose
    ///   floor read fails with
    ///   `missed_generation_history_read_failed`. When a tail above the base was released
    ///   (or adopted) for this ask, the same refusal answers `TailHeld` instead, with that
    ///   reason, logged `tail_release_refused` (or `tail_adopted_refused`), never a bare
    ///   `InventoryFailed` once a tail was found.
    fn inventory(
        &mut self,
        partition: PartitionId,
        copy: CopyId,
        anchor: LineageAnchor,
        last_writable: Option<Generation>,
        release_through: Option<Seq>,
    ) -> RecoveryEvent {
        if anchor.lineage.generation > Generation(0) {
            // #80 R4-1: first, so a failed inventory seals too. What this copy acknowledges
            // from here on would not be in the head it reports.
            self.replication
                .seal(self.node, partition, anchor.lineage.generation);
            // Issue #105: a tail above the base on another lineage speaks before any refusal. A
            // copy that answered `InventoryFailed` here was left out, and a commit then went on
            // at a cutoff below records writes may have been acknowledged on. A tail the
            // operator gave up for this run (design section 13) is not reported.
            //
            // Issue #105 unit 2 (design section 5.1): a tail not released is adopted when every
            // proof holds, and the copy then reports it as an ordinary longer survivor. One that
            // cannot be adopted answers `TailHeld`, with nothing written.
            //
            // Design section 16 G2: an ask behind a lineage this copy already holds is late. A
            // lineage at generation N is written only by an ask, landing or result at N, and
            // `new_root` makes N the prior generation's `next()` with its CAS made against the
            // prior, so a lineage above the anchor means this ask's CAS cannot succeed. No scan
            // and no adoption: `survivor` answers `copy_ahead_of_anchor`, logged
            // `inventory_late` below. This also stops a stale replay into a sealed lineage.
            let late = self
                .engine
                .newest_generation(partition)
                .is_some_and(|newest| newest > anchor.lineage.generation);
            let mut released = None;
            let mut adopted = None;
            let hit = if late {
                None
            } else {
                self.tail_scan(partition, anchor, last_writable)
            };
            if let Some(hit) = hit {
                match release_through.filter(|through| hit.head <= *through) {
                    Some(through) => {
                        self.tail_released(partition, copy, anchor, hit, through);
                        released = Some(hit);
                    }
                    None => match self.adopt(partition, copy, anchor, last_writable, hit) {
                        Ok(()) => adopted = Some(hit),
                        Err(refusal) => {
                            tracing::warn!(
                                node = self.node.0,
                                partition = partition.0,
                                copy = copy.0,
                                generation = anchor.lineage.generation.0,
                                from = hit.from.0,
                                head = hit.head.0,
                                stamp = hit.stamp.map(|stamp| stamp.0),
                                reason = refusal,
                                "tail_not_adoptable"
                            );
                            // A write that failed after the proofs held, or check B's
                            // refusal, proves nothing the wire can name: `of` holds it
                            // `Unchecked`. A trimmed-history reason stays `Trimmed`.
                            let adoption = TailAdoption::of::<()>(&Err(refusal));
                            return self.tail_held(partition, copy, anchor, hit, adoption);
                        }
                    },
                }
            }
            #[cfg(test)]
            let survived = if self.refuse_inventories {
                Err("refused_by_test")
            } else {
                self.survivor(partition, copy, anchor, release_through)
            };
            #[cfg(not(test))]
            let survived = self.survivor(partition, copy, anchor, release_through);
            // A released tail this copy cannot report past (digest at the base, history, a
            // sealed parent, depth) still holds: `TailHeld`, naming the refusal, so the
            // partition stays `ReadOnly` as without the release. Its status keeps the scan's
            // reason, one of `TAIL_REFUSED_REASONS`.
            // The same for an adopted tail the survivor then refuses (design section 3.3 item 3):
            // never a bare `InventoryFailed` once a tail was found.
            if let (Some(hit), Err(refusal)) = (adopted, &survived) {
                tracing::warn!(
                    node = self.node.0,
                    partition = partition.0,
                    copy = copy.0,
                    generation = anchor.lineage.generation.0,
                    from = hit.from.0,
                    head = hit.head.0,
                    reason = *refusal,
                    "tail_adopted_refused"
                );
                let refusal = (*refusal).to_owned();
                return match self.tail_held(partition, copy, anchor, hit, TailAdoption::Unchecked) {
                    RecoveryEvent::TailHeld {
                        copy, head, stamp, ..
                    } => RecoveryEvent::TailHeld {
                        copy,
                        head,
                        stamp,
                        reason: refusal,
                    },
                    other => other,
                };
            }
            if let (Some(hit), Err(refusal)) = (released, &survived) {
                tracing::warn!(
                    node = self.node.0,
                    partition = partition.0,
                    copy = copy.0,
                    generation = anchor.lineage.generation.0,
                    from = hit.from.0,
                    head = hit.head.0,
                    reason = *refusal,
                    "tail_release_refused"
                );
                let refusal = (*refusal).to_owned();
                return match self.tail_held(partition, copy, anchor, hit, TailAdoption::Unchecked) {
                    RecoveryEvent::TailHeld {
                        copy, head, stamp, ..
                    } => RecoveryEvent::TailHeld {
                        copy,
                        head,
                        stamp,
                        reason: refusal,
                    },
                    other => other,
                };
            }
            return match survived {
                Ok(mut inventory) => {
                    inventory.holds_last_writable =
                        self.holds_last_writable(partition, last_writable);
                    tracing::info!(
                        node = self.node.0,
                        partition = partition.0,
                        copy = copy.0,
                        generation = anchor.lineage.generation.0,
                        base = anchor.base_seq.0,
                        head = inventory.head.0 .0,
                        holds_last_writable = inventory.holds_last_writable,
                        "inventory_reported"
                    );
                    RecoveryEvent::InventoryReported(Box::new(inventory))
                }
                // C4 (A-R185): an ask that arrives after this copy linked a newer generation at
                // its landing is late, not a failure of the copy. Design section 16 G2 (F4): so
                // is one behind any newer lineage this copy holds.
                Err("copy_ahead_of_anchor")
                    if late
                        || self
                            .land_linked
                            .iter()
                            .any(|(p, g)| *p == partition && *g > anchor.lineage.generation) =>
                {
                    tracing::info!(
                        node = self.node.0,
                        partition = partition.0,
                        copy = copy.0,
                        generation = anchor.lineage.generation.0,
                        base = anchor.base_seq.0,
                        "inventory_late"
                    );
                    RecoveryEvent::InventoryFailed { copy }
                }
                Err(reason) if INVENTORY_FAILED_EXPECTED.contains(&reason) => {
                    tracing::info!(
                        node = self.node.0,
                        partition = partition.0,
                        copy = copy.0,
                        generation = anchor.lineage.generation.0,
                        base = anchor.base_seq.0,
                        reason,
                        "inventory_failed"
                    );
                    RecoveryEvent::InventoryFailed { copy }
                }
                // A copy installing a snapshot of this partition has wiped its
                // old lineages and links the new one only when the install finishes, so its own
                // unlinked anchor is the install's normal state, not a fault: the re-plan that
                // follows the install asks again.
                Err(reason @ "anchor_generation_unlinked")
                    if self.installs.contains_key(&partition) =>
                {
                    tracing::info!(
                        node = self.node.0,
                        partition = partition.0,
                        copy = copy.0,
                        generation = anchor.lineage.generation.0,
                        base = anchor.base_seq.0,
                        reason,
                        installing = true,
                        "inventory_failed"
                    );
                    RecoveryEvent::InventoryFailed { copy }
                }
                Err(reason) => {
                    tracing::error!(
                        node = self.node.0,
                        partition = partition.0,
                        copy = copy.0,
                        generation = anchor.lineage.generation.0,
                        base = anchor.base_seq.0,
                        reason,
                        "inventory_failed"
                    );
                    RecoveryEvent::InventoryFailed { copy }
                }
            };
        }
        let holds =
            self.engine.lineages().into_iter().any(|(p, g)| {
                p == partition && (g.0 > 0 || self.engine.buffered_applied(p, g).0 > 0)
            });
        if holds || anchor.base_seq != Seq::ZERO || anchor.base_digest != Digest::ROOT {
            tracing::error!(
                node = self.node.0,
                partition = partition.0,
                copy = copy.0,
                kind = "inventory_of_nonempty_copy",
                "host_unsupported"
            );
            return RecoveryEvent::InventoryFailed { copy };
        }
        tracing::info!(
            node = self.node.0,
            partition = partition.0,
            copy = copy.0,
            generation = anchor.lineage.generation.0,
            "inventory_reported_empty"
        );
        RecoveryEvent::InventoryReported(Box::new(SurvivorInventory {
            copy,
            anchor_seen: anchor,
            head: (Seq::ZERO, Digest::ROOT),
            ladder: vec![(Seq::ZERO, Digest::ROOT)],
            quarantined: None,
            holds_last_writable: false,
        }))
    }

    /// Issue #105 (design section 3.3): the tail this copy holds above `anchor`'s base on a
    /// lineage below the anchor's generation, the one a refusal or a landing would leave out.
    ///
    /// With the last writable generation L known, every such lineage is a candidate, whatever
    /// this copy's role, and a head counts only when its record is stamped L (current) or above
    /// L (impossible unless corrupt, logged at error). A head stamped below L is superseded and
    /// is today's path. Of the hits, the highest head is kept. A tie on the same record (the
    /// digest at the head) goes to the newer lineage, which a link or a flatten carried the
    /// tail onto (design section 16 G1); a tie on different records goes to the older
    /// generation, the writer's own lineage. With L unknown, only the newest lineage below the
    /// anchor is read, and its tail is treated as current: superseded tails stay on disk, so
    /// scanning every lineage with no stamp test would hold nearly every partition.
    ///
    /// Not a hit: a staged lineage (its own refusal, `interrupted_copy`), a head at or below
    /// the base, or the anchor's lineage already holding the same record at that head (the
    /// digest, not the head number: a holed lineage's head says nothing about seq 1). A head
    /// that cannot be read is a hit with no stamp (N5), never "no tail". A lineage above the
    /// anchor is not read: that copy is ahead of the plan, a late answer. One point read per
    /// candidate lineage with a tail; logged as `tail_scan` with its read count and micros.
    fn tail_scan(
        &self,
        partition: PartitionId,
        anchor: LineageAnchor,
        last_writable: Option<Generation>,
    ) -> Option<TailHit> {
        let started = Instant::now();
        let to = anchor.lineage.generation;
        let base = anchor.base_seq;
        let mut read = 0u32;
        let generations = self.engine.generations(partition);
        let holds_anchor = generations.contains(&to);
        let below = generations.iter().copied().filter(|g| *g < to);
        let candidates: Vec<Generation> = match last_writable {
            Some(_) => below.collect(),
            None => below.max().into_iter().collect(),
        };
        let mut best: Option<TailHit> = None;
        for from in candidates {
            if self.engine.staging(partition, from).is_some() {
                continue;
            }
            let head = Seq(self.engine.buffered_applied(partition, from).0);
            if head <= base {
                continue;
            }
            read += 1;
            let reason = if holds_anchor {
                "tail_on_older_lineage"
            } else {
                "missed_generation_held_past_base"
            };
            let hit = match self.checked(partition, from, head) {
                Err(_) => TailHit {
                    from,
                    head,
                    stamp: None,
                    digest: None,
                    reason: "tail_head_unreadable",
                },
                Ok((record, digest)) => {
                    let stamp = ReplicationEnvelope::decode(&record)
                        .ok()
                        .map(|envelope| envelope.header.generation);
                    match (last_writable, stamp) {
                        (Some(l), Some(stamp)) if stamp < l => continue,
                        (Some(l), Some(stamp)) if stamp > l => {
                            tracing::error!(
                                node = self.node.0,
                                partition = partition.0,
                                from = from.0,
                                head = head.0,
                                stamp = stamp.0,
                                last_writable = l.0,
                                "tail_stamp_above_last_writable"
                            );
                        }
                        _ => {}
                    }
                    if holds_anchor && self.engine.buffered_applied(partition, to).0 >= head.0 {
                        read += 1;
                        if self
                            .checked(partition, to, head)
                            .is_ok_and(|(_, at)| at == digest)
                        {
                            continue;
                        }
                    }
                    TailHit {
                        from,
                        head,
                        stamp,
                        digest: Some(digest),
                        reason,
                    }
                }
            };
            // Ascending generations: a later lineage replaces the kept hit when higher, or at the
            // same head holding the same record (design section 16 G1): the newer carries the
            // tail forward, and a link onto it can extend it, where its parent is sealed for it.
            let newer_same = |kept: &TailHit| {
                hit.head == kept.head && hit.digest.is_some() && hit.digest == kept.digest
            };
            if best
                .as_ref()
                .is_none_or(|kept| hit.head > kept.head || newer_same(kept))
            {
                best = Some(hit);
            }
        }
        tracing::info!(
            node = self.node.0,
            partition = partition.0,
            generation = to.0,
            base = base.0,
            last_writable = last_writable.map(|l| l.0),
            lineages = generations.len(),
            read,
            micros = u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX),
            hit = best.is_some(),
            "tail_scan"
        );
        best
    }

    /// Issue #105 (design section 3.3): the tail scan at a first landing, with L from the
    /// result's ledger. A hit marks this copy's status refused with `tail_on_older_lineage`,
    /// even when the landing itself linked: walk A's holder linked G5 at its walked head and
    /// reported nothing, while its tail stayed on G2. So the owner's repair holds and a client
    /// is told which copy holds the seqs. A writable commit moved L, so a tail it left behind
    /// is stamped below L and is not a hit.
    fn landing_scan(&mut self, partition: PartitionId, result: &RecoveryResult) {
        let anchor = LineageAnchor {
            lineage: result.selected.root,
            base_seq: result.selected.cutoff_seq,
            base_digest: result.selected.cutoff_digest,
        };
        let last_writable = result.ledger.last_writable;
        let Some(hit) = self.tail_scan(partition, anchor, last_writable) else {
            return;
        };
        // Issue #105 unit 2: whether the next inventory at this generation brings the tail
        // back. The owner's repair runs for an adoptable tail and holds for any other.
        let answer = self.adoption(partition, anchor, last_writable, hit);
        if let Err(refusal) = answer {
            tracing::info!(
                node = self.node.0,
                partition = partition.0,
                generation = anchor.lineage.generation.0,
                from = hit.from.0,
                head = hit.head.0,
                reason = refusal,
                "land_tail_not_adoptable"
            );
        }
        let adoption = TailAdoption::of(&answer);
        // A landing that refused already named this tail with its own reason
        // (`held_past_base`); that reason is the more exact one, so it stays.
        if let Some(refused) = self
            .tail_refused
            .get_mut(&partition)
            .filter(|refused| refused.generation == anchor.lineage.generation)
        {
            refused.adoption = adoption;
            return;
        }
        tracing::warn!(
            node = self.node.0,
            partition = partition.0,
            generation = anchor.lineage.generation.0,
            base = anchor.base_seq.0,
            from = hit.from.0,
            head = hit.head.0,
            stamp = hit.stamp.map(|stamp| stamp.0),
            reason = hit.reason,
            adoption = ?adoption,
            "land_tail_held"
        );
        self.tail_refused.insert(
            partition,
            TailRefused {
                generation: anchor.lineage.generation,
                head: hit.head,
                base: anchor.base_seq,
                reason: "tail_on_older_lineage",
                adoption,
            },
        );
    }

    /// Whether this copy holds the last writable generation `last_writable` intact (issue
    /// #105, design section 3.7): it holds lineage `(partition, L)`, not staging, and where
    /// that lineage applied above seq 0, the record at its floor (seq 1, or its trim floor,
    /// issue #61; [`Self::has_floor`]) is reachable through its chain.
    /// A wiped copy, a holed lineage or a copy rebuilt after L does not. F1 checks the node
    /// is one of L's regulars. `false` while L is unknown: F1 waives the rule then.
    fn holds_last_writable(
        &self,
        partition: PartitionId,
        last_writable: Option<Generation>,
    ) -> bool {
        let Some(l) = last_writable else {
            return false;
        };
        if !self.engine.generations(partition).contains(&l)
            || self.engine.staging(partition, l).is_some()
        {
            return false;
        }
        match self.has_floor(partition, l) {
            Ok(floor) => floor,
            Err(fault) => {
                tracing::error!(
                    node = self.node.0,
                    partition = partition.0,
                    last_writable = l.0,
                    ?fault,
                    "holds_last_writable_read_failed"
                );
                false
            }
        }
    }

    /// Whether `generation`'s lineage of `partition` reaches its floor through its chain, or
    /// applied nothing: the one read behind both the intact rule ([`Self::holds_last_writable`])
    /// and check B (`from_has_no_floor`, issue #107 slice 1), which refuses to link a new
    /// generation onto a lineage holed below its head. The floor is seq 1 while the lineage was
    /// never trimmed, else its trim floor F (issue #61, design section 1a): the record **at** F
    /// is kept, and nothing below it is meant to be. `history_at` walks the chain to the bottom,
    /// and `History` falls through a copied level, so one read answers for every level.
    fn has_floor(
        &self,
        partition: PartitionId,
        generation: Generation,
    ) -> Result<bool, StorageFault> {
        if self.engine.buffered_applied(partition, generation).0 == 0 {
            return Ok(true);
        }
        let floor = self.engine.floor_seq(partition, generation).max(Seq(1));
        Ok(self
            .engine
            .history_at(partition, generation, floor)?
            .is_some())
    }

    /// Answer `TailHeld` for `hit` (issue #105), and report the refusal in this node's status,
    /// as a refused link does, so the owner holds its repair and names the copy to a client.
    fn tail_held(
        &mut self,
        partition: PartitionId,
        copy: CopyId,
        anchor: LineageAnchor,
        hit: TailHit,
        adoption: TailAdoption,
    ) -> RecoveryEvent {
        tracing::warn!(
            node = self.node.0,
            partition = partition.0,
            copy = copy.0,
            generation = anchor.lineage.generation.0,
            base = anchor.base_seq.0,
            from = hit.from.0,
            head = hit.head.0,
            stamp = hit.stamp.map(|stamp| stamp.0),
            reason = hit.reason,
            adoption = ?adoption,
            "inventory_tail_held"
        );
        self.tail_refused.insert(
            partition,
            TailRefused {
                generation: anchor.lineage.generation,
                head: hit.head,
                base: anchor.base_seq,
                reason: hit.reason,
                adoption,
            },
        );
        RecoveryEvent::TailHeld {
            copy,
            head: hit.head,
            stamp: hit.stamp,
            reason: hit.reason.to_owned(),
        }
    }

    /// `hit` is at or below this ask's `release_through` (issue #105, design section 13): the
    /// operator gave it up for this run, so it is not reported. Nothing is written. A refusal
    /// this copy reported for that tail clears, so its status no longer holds the owner's
    /// repair and its post-commit proof is not withheld for it. If the run commits `ReadOnly`,
    /// L does not move, and the next scan without a release finds the tail current again.
    fn tail_released(
        &mut self,
        partition: PartitionId,
        copy: CopyId,
        anchor: LineageAnchor,
        hit: TailHit,
        through: Seq,
    ) {
        // Issue #61: an offer refusal this copy holds for that tail clears too.
        if self
            .offer_tail_held
            .get(&partition)
            .is_some_and(|held| held.head <= through)
        {
            self.offer_tail_held.remove(&partition);
        }
        tracing::warn!(
            node = self.node.0,
            partition = partition.0,
            copy = copy.0,
            generation = anchor.lineage.generation.0,
            base = anchor.base_seq.0,
            from = hit.from.0,
            head = hit.head.0,
            stamp = hit.stamp.map(|stamp| stamp.0),
            through = through.0,
            "tail_released"
        );
        if self
            .tail_refused
            .get(&partition)
            .is_some_and(|refused| refused.head <= through)
        {
            self.tail_refused.remove(&partition);
        }
    }

    /// Issue #105 unit 2 (design section 5.1): whether `hit` can be adopted onto `anchor`'s
    /// lineage, and how. Reads only; nothing is written. In order:
    ///
    /// * P3: L is known and the head record is stamped L. A head stamped otherwise, or
    ///   unreadable, or L unknown, is not usable.
    /// * Not set aside: a released run (section 13) sealed the tail's lineage under a `Copied`
    ///   child based below the head. The operator gave that tail up.
    /// * In the Replay shape (below), a gap over [`ADOPT_REPLAY_MAX`] is `tail_too_long`, decided
    ///   before P1 and P2 so that a tail the limit refuses is never walked.
    /// * P1: the digest at the anchor's base on the tail's chain is the anchor's.
    /// * P2: every record from the base through the head reads, verifies, and chains from that
    ///   digest ([`Self::chain`]).
    /// * No lineage at the anchor's generation, or one staging a copy of the whole tail (G4):
    ///   [`Adopt::Link`], or [`Adopt::Resume`], once check B and [`Self::link_preconditions`]
    ///   hold (G3). Check B (#121): the tail's lineage reaches seq 1 ([`Self::has_floor`]); a
    ///   hole is `tail_has_no_floor`, a failed seq 1 read `tail_history_read_failed`, logged
    ///   `adopt_floor_read_failed`. Neither is in [`ADOPTION_REFUSALS`], so
    ///   [`TailAdoption::of`] holds the tail `Unchecked`.
    ///   One held (walk A's shape):
    ///   [`Adopt::Replay`], only when it is linked and not staging, its head is at or above the
    ///   base and below the tail's, at most [`ADOPT_REPLAY_MAX`] records short, and the first
    ///   record replayed names its head's digest as `prev_digest` (N1). A lineage not yet linked
    ///   or below the base is `replay_not_ready`, which a later generation's landing can end.
    ///
    /// Issue #61: before P1, a tail lineage trimmed above the anchor's base is
    /// `tail_below_floor` (the history P1 and P2 read is gone; the copy is rebuilt by snapshot).
    /// That reason and [`Self::chain`]'s `base_below_floor` are [`ADOPTION_TRIMMED`], not
    /// [`ADOPTION_REFUSALS`]: they answer [`TailAdoption::Trimmed`] ([`TailAdoption::of`]), which
    /// crosses the wire from the protocol version #61 introduces (lead ruling R16). t4's check-B reasons stay
    /// [`TailAdoption::Unchecked`].
    fn adoption(
        &self,
        partition: PartitionId,
        anchor: LineageAnchor,
        last_writable: Option<Generation>,
        hit: TailHit,
    ) -> Result<Adopt, &'static str> {
        #[cfg(test)]
        if let Some(reason) = REFUSE_ADOPTION
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .find(|(dir, _)| self.engine.path().starts_with(dir))
            .map(|(_, reason)| *reason)
        {
            return Err(reason);
        }
        let l = last_writable.ok_or("last_writable_unknown")?;
        match hit.stamp {
            Some(stamp) if stamp == l => {}
            Some(_) => return Err("tail_not_last_writable"),
            None => return Err("tail_head_unreadable"),
        }
        if let Some(child) = self.engine.sealed_by(partition, hit.from) {
            if self
                .engine
                .link(partition, child)
                .is_some_and(|link| link.copied && link.base < hit.head)
            {
                return Err("tail_set_aside");
            }
        }
        let base = anchor.base_seq;
        let to = anchor.lineage.generation;
        // Issue #61 (design section 1a): the tail's lineage was trimmed above the anchor's base,
        // so neither P1 nor P2 can be proved. No adoption; the copy is rebuilt by snapshot.
        if self.engine.floor_seq(partition, hit.from) > base {
            return Err("tail_below_floor");
        }
        // PR #110 review blocker 2: a Replay gap over the limit is refused before P1 and P2, so
        // the node thread never walks a tail it would refuse anyway. Only the Replay shape: a
        // linked, settled lineage at the anchor's generation, replaying from at or above the base.
        if self.engine.generations(partition).contains(&to)
            && self.engine.staging(partition, to).is_none()
            && self.engine.link(partition, to).is_some()
        {
            let from = Seq(self.engine.buffered_applied(partition, to).0);
            if from >= base && from < hit.head && hit.head.0 - from.0 > ADOPT_REPLAY_MAX {
                return Err("tail_too_long");
            }
        }
        let at_base = self
            .digest_at(partition, hit.from, base)
            .map_err(|_| "base_digest_differs")?;
        if at_base != anchor.base_digest {
            return Err("base_digest_differs");
        }
        self.chain(partition, hit.from, base, anchor.base_digest, hit.head)?;
        // G4 (same anchor): a lineage at the anchor's generation staging a copy of the whole
        // tail is this adoption's own flatten, crashed part way; the same link resumes it.
        if !self.engine.generations(partition).contains(&to)
            || self.engine.staging(partition, to) == Some((hit.from, hit.head))
        {
            // Check B at adoption (#121, ADR-rdb-0026): a link or a resume puts the
            // anchor's generation onto the tail's lineage, so that lineage must reach seq 1, as
            // landing and the inventory link require. Neither reason is in
            // `ADOPTION_REFUSALS`, a wire vocabulary: `TailAdoption::of` holds the tail
            // `Unchecked`, at adoption and at a landing's scan alike.
            match self.has_floor(partition, hit.from) {
                Ok(true) => {}
                Ok(false) => return Err("tail_has_no_floor"),
                Err(fault) => {
                    tracing::error!(
                        node = self.node.0,
                        partition = partition.0,
                        from = hit.from.0,
                        to = to.0,
                        ?fault,
                        "adopt_floor_read_failed"
                    );
                    return Err("tail_history_read_failed");
                }
            }
            return self.link_preconditions(partition, to, hit);
        }
        if self.engine.staging(partition, to).is_some() || self.engine.link(partition, to).is_none()
        {
            return Err("replay_not_ready");
        }
        let from = Seq(self.engine.buffered_applied(partition, to).0);
        if from < base {
            return Err("replay_not_ready");
        }
        if from >= hit.head {
            return Err("anchor_lineage_differs");
        }
        let at_head = if from == Seq::ZERO {
            Digest::ROOT
        } else {
            self.checked(partition, to, from)
                .map_err(|_| "replay_not_ready")?
                .1
        };
        let (first, _) = self
            .checked(partition, hit.from, Seq(from.0 + 1))
            .map_err(|_| "tail_not_contiguous")?;
        let first = ReplicationEnvelope::decode(&first).map_err(|_| "tail_not_contiguous")?;
        if first.prev_digest != at_head {
            return Err("anchor_lineage_differs");
        }
        Ok(Adopt::Replay { from })
    }

    /// Design section 16 G3 and G4: what `inherit_inner` would refuse a link of `to` onto
    /// `hit.from` at its head on, checked first, in its order, so that `Adoptable` means the
    /// link will succeed. `ParentStaging` is not reachable: the scan skips a staging lineage.
    ///
    /// * Another child staging a copy of `hit.from` (`ParentHasStagingChild`): one below `to`
    ///   staging the whole tail, an earlier adoption's flatten that crashed, is finished, not
    ///   aborted ([`Adopt::Resume`], G4). Any other, a release set-aside below the head (section
    ///   13) whose run crashed, is `tail_parent_copying`: that release's same-arguments re-run
    ///   ends it.
    /// * `hit.from` sealed by a child other than `to` (`ParentSealedForOther`):
    ///   `tail_sealed_for_other`. A non-copied child holds a pointer, not the bytes, so this is a
    ///   hold, never a refusal. After G1 and G2 the scan does not reach it; it is a backstop.
    fn link_preconditions(
        &self,
        partition: PartitionId,
        to: Generation,
        hit: TailHit,
    ) -> Result<Adopt, &'static str> {
        let mut resume = None;
        for child in self.engine.generations(partition) {
            if child == to {
                continue;
            }
            match self.engine.staging(partition, child) {
                Some((parent, base)) if parent == hit.from => {
                    if base == hit.head && child < to && resume.is_none() {
                        resume = Some(child);
                    } else {
                        return Err("tail_parent_copying");
                    }
                }
                _ => {}
            }
        }
        if self
            .engine
            .sealed_by(partition, hit.from)
            .is_some_and(|child| child != to)
        {
            return Err("tail_sealed_for_other");
        }
        Ok(resume.map_or(Adopt::Link, |child| Adopt::Resume { child }))
    }

    /// Issue #105 unit 2 (design section 5.1): adopt `hit` onto `anchor`'s lineage when
    /// [`Self::adoption`] allows it, and log `tail_adopted`. A refusal answers its reason and
    /// writes nothing. [`Adopt::Link`] links the anchor's generation onto the tail's lineage at
    /// its head (`inherit` repeats as `AlreadyInherited`). [`Adopt::Replay`] appends each record
    /// after the anchor lineage's head as the receiver's own batch would
    /// ([`record_batch`]); a crash leaves a contiguous prefix and the next run resumes from it.
    /// [`Adopt::Resume`] re-runs the staged child's copy with its own arguments, then links the
    /// anchor's generation onto the child, logged `from` the child (design section 16 G4).
    /// At [`MAX_CHAIN_DEPTH`] the link is a flatten, a full copy run here on the host thread, so
    /// other partitions' events wait for it: accepted, at most one per 32 levels (section 16 F7,
    /// R4). `how` says `flatten` for it, and for a crashed flatten the same link resumes.
    /// Either way a receiver held here is removed (N2): a catch-up this copy sources then restores a
    /// dormant receiver with a full ladder from the engine.
    fn adopt(
        &mut self,
        partition: PartitionId,
        copy: CopyId,
        anchor: LineageAnchor,
        last_writable: Option<Generation>,
        hit: TailHit,
    ) -> Result<(), &'static str> {
        let how = self.adoption(partition, anchor, last_writable, hit)?;
        let to = anchor.lineage.generation;
        self.views.remove(&partition);
        let mut from = hit.from;
        let how = match how {
            // A link at the depth ceiling is a full copy (`Copied`): say so (lead ruling R8).
            Adopt::Link => match self.engine.inherit(partition, hit.from, to, hit.head) {
                Ok(Inherited::Copied { .. }) => "flatten",
                Ok(_) => "link",
                Err(_) => return Err("adopt_link_refused"),
            },
            Adopt::Resume { child } => {
                let linked = self
                    .engine
                    .inherit(partition, hit.from, child, hit.head)
                    .and_then(|_| self.engine.inherit(partition, child, to, hit.head));
                if linked.is_err() {
                    return Err("adopt_link_refused");
                }
                from = child;
                "resume"
            }
            Adopt::Replay { from } => {
                for seq in from.0 + 1..=hit.head.0 {
                    let (record, _) = self.checked(partition, hit.from, Seq(seq))?;
                    let envelope =
                        ReplicationEnvelope::decode(&record).map_err(|_| "undecodable")?;
                    let batch = record_batch(BatchId(0), partition, to, &envelope, record);
                    self.engine
                        .commit(batch)
                        .map_err(|_| "replay_write_failed")?;
                }
                "replay"
            }
        };
        // N2, for both branches: a receiver held here, live or dormant, was anchored at or below
        // the base (a `Recovered` re-anchors on `DigestLadder::at_or_below`), so it vouches for
        // nothing past it, and a catch-up this copy is asked to source through the adopted head
        // is refused `NotASource`. Removed, `source_catch_up` restores a dormant receiver with a
        // full ladder from the engine, which now holds the tail.
        let held = self
            .replication
            .receiver(self.node, partition)
            .map(AppendReceiver::is_dormant);
        if let Some(dormant) = held {
            self.replication.remove_receiver(self.node, partition);
            self.ladders.remove(&partition);
            tracing::info!(
                node = self.node.0,
                partition = partition.0,
                generation = to.0,
                dormant,
                "adopt_receiver_dropped"
            );
        }
        tracing::warn!(
            node = self.node.0,
            partition = partition.0,
            copy = copy.0,
            from = from.0,
            to = to.0,
            base = anchor.base_seq.0,
            head = hit.head.0,
            stamp = hit.stamp.map(|stamp| stamp.0),
            how,
            "tail_adopted"
        );
        self.tail_refused.remove(&partition);
        Ok(())
    }

    /// Verify the records after `base` through `head` on `generation`'s chain (issue #105, P2):
    /// each reads and verifies ([`Self::checked`]), and names the digest before it as its
    /// `prev_digest`, starting at `base_digest`. A gap, an unreadable record or a broken link is
    /// `tail_not_contiguous`.
    ///
    /// Issue #61: a base below `generation`'s trim floor is `base_below_floor`, before anything
    /// is read: the records after it are gone, so the walk cannot prove them.
    fn chain(
        &self,
        partition: PartitionId,
        generation: Generation,
        base: Seq,
        base_digest: Digest,
        head: Seq,
    ) -> Result<(), &'static str> {
        if base < self.engine.floor_seq(partition, generation) {
            return Err("base_below_floor");
        }
        let mut prev = base_digest;
        for seq in base.0 + 1..=head.0 {
            let (record, digest) = self
                .checked(partition, generation, Seq(seq))
                .map_err(|_| "tail_not_contiguous")?;
            let envelope =
                ReplicationEnvelope::decode(&record).map_err(|_| "tail_not_contiguous")?;
            if envelope.prev_digest != prev {
                return Err("tail_not_contiguous");
            }
            prev = digest;
        }
        Ok(())
    }

    /// The survivor inventory of a copy holding `anchor`'s generation: what `rdb_sim`'s
    /// `Dispatcher::current_inventory` reports, read from this engine alone.
    ///
    /// The copy must hold the anchor: the digest it stores at `anchor.base_seq` in `anchor`'s
    /// generation is `anchor.base_digest` (`Digest::ROOT` at seq 0). The digest chains every
    /// record before it, so a match there proves the prefix. A copy that linked the generation
    /// below the base (`land_link_behind`) and stored the base's record since holds the anchor
    /// too (D8, A-R337). A link above the base is an adopted tail's (issue #105 unit 2, design
    /// section 5.1, M1): it passes only when the chain from the base through the link verifies
    /// record by record from the anchor's digest ([`Self::chain`]), and is refused
    /// `base_differs` otherwise. A lineage a snapshot installed has no link: it answers when its
    /// own trim mark roots it at or below the anchor's base, and is refused
    /// `anchor_generation_unlinked` otherwise, as any other unlinked lineage (issue #61 R26). A
    /// copy missing the anchor's generation, or holding it staged under a release, links it
    /// first ([`Self::inherit_missed_link`]). A copy holding a newer generation of the partition
    /// is ahead of the plan and answers nothing; roll-forward is decided before the plan is
    /// made, never here. Its ladder is the kept one, extended through the head
    /// ([`Self::inventory_ladder`], A-R461), cut at the base.
    fn survivor(
        &mut self,
        partition: PartitionId,
        copy: CopyId,
        anchor: LineageAnchor,
        release_through: Option<Seq>,
    ) -> Result<SurvivorInventory, &'static str> {
        let generation = anchor.lineage.generation;
        let lineages = self.engine.lineages();
        if lineages
            .iter()
            .any(|(p, g)| *p == partition && *g > generation)
        {
            return Err("copy_ahead_of_anchor");
        }
        // A released copy that crashed part way through its copy holds the anchor's
        // generation staged: the same inherit again clears it and copies again (design
        // section 13). Without a release the guards below refuse it as before.
        let staged =
            release_through.is_some() && self.engine.staging(partition, generation).is_some();
        if !lineages.contains(&(partition, generation)) || staged {
            let from = self.inherit_missed_link(partition, anchor, release_through)?;
            tracing::info!(
                node = self.node.0,
                partition = partition.0,
                from = from.0,
                to = generation.0,
                base = anchor.base_seq.0,
                "inventory_link_inherited"
            );
        }
        // Issue #61 R26 (A8): a lineage a snapshot installed has no link (a link names an older
        // parent); its own trim mark roots it at the barrier instead (B1). It answers when that
        // mark is the anchor generation's own and is rooted at or below the anchor's base; the
        // base digest check below then proves the prefix as for any lineage. Anything else
        // unlinked is refused as before.
        let link = self.engine.link(partition, generation);
        if link.is_none()
            && !self
                .engine
                .floor(partition, generation)
                .is_some_and(|(level, mark)| {
                    level == generation && mark.root_base <= anchor.base_seq
                })
        {
            return Err("anchor_generation_unlinked");
        }
        // Issue #61 (design section 3.5, rev 4 m-e): History below the trim floor is gone, so a
        // base under it is proved by the mark the trim wrote, never by a record. The mark
        // counts only when it is the anchor generation's own and names the anchor's base as
        // its root; a parent's mark, or one rooted elsewhere, is `base_below_floor`. Before
        // the trim deleted anything, this copy checked it descends from that root, so a mark
        // naming the anchor's digest proves the prefix, an adopted tail's link included.
        let trimmed = self.engine.floor_seq(partition, generation);
        let root = if anchor.base_seq < trimmed {
            let (level, mark) = self
                .engine
                .floor(partition, generation)
                .ok_or("base_below_floor")?;
            if level != generation || mark.root_base != anchor.base_seq {
                return Err("base_below_floor");
            }
            if mark.root_digest != anchor.base_digest {
                return Err("base_digest_differs");
            }
            Some((anchor.base_seq, anchor.base_digest))
        } else {
            // Issue #105 unit 2 (design section 5.1, M1): a link above the base is an adopted
            // tail's. It passes only when the chain from the base through the link verifies,
            // record by record, from the anchor's digest; anything else is refused as before.
            if let Some(link) = link.filter(|link| link.base > anchor.base_seq) {
                self.chain(
                    partition,
                    generation,
                    anchor.base_seq,
                    anchor.base_digest,
                    link.base,
                )
                .map_err(|_| "base_differs")?;
            }
            if self.digest_at(partition, generation, anchor.base_seq)? != anchor.base_digest {
                return Err("base_digest_differs");
            }
            None
        };
        let head = Seq(self.engine.buffered_applied(partition, generation).0);
        if head < anchor.base_seq {
            return Err("head_below_base");
        }
        // A-R461: the kept ladder, extended through the head, not a fresh read of every record.
        let started = Instant::now();
        let (how, kept, read) =
            self.inventory_ladder(partition, generation, u64::MAX, Some(anchor.base_seq))?;
        let first = kept.rungs.first().map_or(0, |(seq, _)| seq.0);
        // Issue #61: dense from `max(base, F)`, with the root rung in front when the base is
        // below F: `verify_ancestry` finds the base rung, so no root probe is asked.
        let from = anchor
            .base_seq
            .max(trimmed)
            .0
            .checked_sub(first)
            .and_then(|from| usize::try_from(from).ok())
            .ok_or("base_out_of_range")?;
        let ladder: Vec<(Seq, Digest)> = match kept.rungs.get(from..) {
            Some(rungs) if rungs.last().map(|(seq, _)| *seq) == Some(head) => {
                root.into_iter().chain(rungs.iter().copied()).collect()
            }
            _ => return Err("ladder_short_of_head"),
        };
        tracing::info!(
            node = self.node.0,
            partition = partition.0,
            generation = generation.0,
            how,
            read,
            rungs = ladder.len(),
            millis = millis(started),
            "inventory_ladder"
        );
        self.inventory_ladders.insert(partition, kept);
        let head_digest = ladder.last().map_or(anchor.base_digest, |(_, d)| *d);
        Ok(SurvivorInventory {
            copy,
            anchor_seen: anchor,
            head: (head, head_digest),
            ladder,
            quarantined: None,
            holds_last_writable: false,
        })
    }

    /// A-R177 (critic-f5 option 1): this copy missed the anchor's generation, committed while
    /// it was silent and never landed here. When it holds its newest generation exactly through
    /// the anchor's base, with the verified digest there equal to the anchor's, the anchor's
    /// prefix is its own: it links the anchor's generation onto that one at the base, as a
    /// landing inherit would have, and then reports as a copy that landed it.
    ///
    /// Guards, in this order, before anything is written (C2): no generation above the anchor
    /// (checked by the caller); the newest held generation is below the anchor's; its head is
    /// the base exactly, never above (a tail above the base is uncertain data an ask must not
    /// truncate); its digest at the base is the anchor's. Then only a link (C1): a parent
    /// already at [`MAX_CHAIN_DEPTH`] levels would need a multi-batch copy inside the discovery
    /// window, so it is refused. Then check B (#107, after the depth guard): the parent's lineage
    /// must reach its floor (seq 1, or its trim floor, issue #61) through its chain
    /// ([`Self::has_floor`]), so the anchor's generation is never linked over a hole; a holed
    /// parent is refused `missed_generation_from_has_no_floor`. A lineage that applied nothing
    /// has no seq 1 and passes. Only the record at the floor is read: the read walks the chain,
    /// so it answers for every level. A read that fails refuses
    /// `missed_generation_history_read_failed`, logged first as
    /// `missed_generation_floor_read_failed` with the fault. A refusal writes nothing and names
    /// its reason.
    ///
    /// Issue #105 (design section 13): when this ask's `release_through` covers the head, the
    /// tail above the base was given up for this run. The same checks run in the same order,
    /// and then the engine's `Copied` inherit is the set-aside: the child gets the parent's
    /// state as of the base, and the parent keeps its tail, sealed, stamped below the L a
    /// writable commit then sets.
    fn inherit_missed_link(
        &mut self,
        partition: PartitionId,
        anchor: LineageAnchor,
        release_through: Option<Seq>,
    ) -> Result<Generation, &'static str> {
        let to = anchor.lineage.generation;
        let base = anchor.base_seq;
        let from = self
            .engine
            .lineages()
            .into_iter()
            .filter(|(p, g)| *p == partition && *g < to)
            .map(|(_, g)| g)
            .max()
            .ok_or("anchor_generation_absent")?;
        let head = Seq(self.engine.buffered_applied(partition, from).0);
        if head < base {
            return Err("missed_generation_held_below_base");
        }
        let released = head > base && release_through.is_some_and(|through| head <= through);
        if head > base && !released {
            self.tail_refused.insert(
                partition,
                TailRefused {
                    generation: to,
                    head,
                    base,
                    reason: "missed_generation_held_past_base",
                    adoption: TailAdoption::Unchecked,
                },
            );
            return Err("missed_generation_held_past_base");
        }
        let digest = self.digest_at(partition, from, base)?;
        if digest != anchor.base_digest {
            return Err("missed_generation_base_digest_differs");
        }
        if self.engine.chain_depth(partition, from) >= MAX_CHAIN_DEPTH {
            return Err("missed_generation_link_depth_ceiling");
        }
        // Check B (issue #107 slice 1): never link onto a lineage holed below its head.
        match self.has_floor(partition, from) {
            Ok(true) => {}
            Ok(false) => return Err("missed_generation_from_has_no_floor"),
            Err(fault) => {
                tracing::error!(
                    node = self.node.0,
                    partition = partition.0,
                    from = from.0,
                    to = to.0,
                    ?fault,
                    "missed_generation_floor_read_failed"
                );
                return Err("missed_generation_history_read_failed");
            }
        }
        self.views.remove(&partition);
        match self.engine.inherit(partition, from, to, base) {
            // Inventory cannot reach `AlreadyInherited`: once the link exists the anchor
            // generation is held, so `survivor` never calls here. Kept as success (A-R179).
            Ok(Inherited::Linked | Inherited::AlreadyInherited) => {
                self.tail_refused.remove(&partition);
                Ok(from)
            }
            Ok(Inherited::Copied { keys }) if released => {
                tracing::info!(
                    node = self.node.0,
                    partition = partition.0,
                    from = from.0,
                    to = to.0,
                    base = base.0,
                    head = head.0,
                    keys,
                    "inventory_tail_set_aside"
                );
                self.tail_refused.remove(&partition);
                Ok(from)
            }
            Ok(Inherited::Copied { .. }) => Err("missed_generation_copied"),
            Err(_) => Err("missed_generation_link_refused"),
        }
    }

    /// Where a copy that landed a commit outside its barrier links the new generation
    /// (arch-s2 `land_at`, A-R224): at its own head of its newest older generation, when that
    /// head is at or below the anchor's base. At the base, the digest there must be the
    /// anchor's (arm 2). Below it (arm 3), the digest at its head is not checked here: the
    /// `Recovered` that follows re-anchors the receiver at that head, and R1's prefix lookup
    /// answers `Match` (catch-up, older-stamped records) or `Differs` (named divergence, arm 6).
    /// Answers the generation linked from, the head and the digest there. A refusal writes
    /// nothing and names its reason, as [`Self::inherit_missed_link`] does; that one stays the
    /// survivor's exact-base guard (A-R177), and this one is never called from `survivor`.
    ///
    /// Choosing `from` can refuse first: `anchor_generation_absent` (lineages held, none below
    /// the anchor's generation), and for a copy holding no lineage of the partition
    /// `publish_marks_unreadable` or `publish_marks_held`. After choosing `from`, guards, in
    /// this order: the head at or below the base (`held_past_base`); the record at the
    /// head reads and verifies ([`Self::checked`]), and at the base its digest is the anchor's
    /// (`base_digest_differs`); the depth guard
    /// (`link_depth_ceiling`); then check B (#107): `from`'s lineage must reach its floor (seq 1,
    /// or its trim floor, issue #61) through its chain ([`Self::has_floor`]), so the new
    /// generation is never linked over a hole (`from_has_no_floor`). A lineage that applied
    /// nothing, as an empty copy's generation 0, has no seq 1 and passes. Only the record at the
    /// floor is read: the read walks the chain, so it answers for every level. A read that fails refuses `history_read_failed`, logged first as
    /// `land_floor_read_failed` with the fault.
    fn land_at(
        &mut self,
        partition: PartitionId,
        anchor: LineageAnchor,
    ) -> Result<(Generation, Seq, Digest), &'static str> {
        let to = anchor.lineage.generation;
        let base = anchor.base_seq;
        let held: Vec<Generation> = self
            .engine
            .lineages()
            .into_iter()
            .filter(|(p, _)| *p == partition)
            .map(|(_, g)| g)
            .collect();
        // #69 (critic-w9 "A-R383 re-plan" option (c)): a copy missed at formation holds no
        // lineage of the partition at all, so it holds no generation 0 to link from. It links
        // as head 0 at the root from generation 0, as the bootstrap's own inherit does and as
        // `inventory_reported_empty` reports it: arm 2 at base 0, arm 3 above it, where R1
        // catches it up from seq 1. Empty is (critic-bb M9, A-R426): no lineage of the partition
        // at any generation, which also rules out a staged copy (the engine keeps `staging` on
        // the lineage's marks), and no publish marks stored for it. A copy holding either is
        // refused. The instance guard is `Db::check`'s `another_database` refusal at open
        // (A-R424, critic-bb A2): this engine is bound to the instance the node serves before
        // the host starts, and `bind_instance` never rebinds.
        let from = match held.iter().filter(|g| **g < to).max() {
            Some(from) => *from,
            None if held.is_empty() => {
                let marks = self
                    .engine
                    .publish_marks(partition)
                    .map_err(|_| "publish_marks_unreadable")?;
                if !marks.is_empty() {
                    return Err("publish_marks_held");
                }
                if let (Some(served), Some(bound)) = (self.instance, self.engine.instance()) {
                    debug_assert_eq!(served, bound, "an empty copy of another instance");
                }
                Generation(0)
            }
            None => return Err("anchor_generation_absent"),
        };
        let head = Seq(self.engine.buffered_applied(partition, from).0);
        if head > base {
            self.tail_refused.insert(
                partition,
                TailRefused {
                    generation: to,
                    head,
                    base,
                    reason: "held_past_base",
                    adoption: TailAdoption::Unchecked,
                },
            );
            return Err("held_past_base");
        }
        let at = self.digest_at(partition, from, head)?;
        if head == base && at != anchor.base_digest {
            return Err("base_digest_differs");
        }
        if self.engine.chain_depth(partition, from) >= MAX_CHAIN_DEPTH {
            return Err("link_depth_ceiling");
        }
        // Check B (issue #107 slice 1): never link onto a lineage holed below its head.
        match self.has_floor(partition, from) {
            Ok(true) => {}
            Ok(false) => return Err("from_has_no_floor"),
            Err(fault) => {
                tracing::error!(
                    node = self.node.0,
                    partition = partition.0,
                    from = from.0,
                    to = to.0,
                    ?fault,
                    "land_floor_read_failed"
                );
                return Err("history_read_failed");
            }
        }
        self.views.remove(&partition);
        match self.engine.inherit(partition, from, to, head) {
            Ok(Inherited::Linked | Inherited::AlreadyInherited) => Ok((from, head, at)),
            Ok(Inherited::Copied { .. }) => Err("copied"),
            Err(_) => Err("link_refused"),
        }
    }

    /// `SyncWalThrough` on this holder's engine (the sim's `sync_wal_through`), on the syncer
    /// (A-R326): requested now, after the writes it must cover, and answered to `reply` by
    /// [`Self::sync_answer`] once it returns. A request the syncer cannot take faults the node.
    fn request_holder_sync(
        &mut self,
        partition: PartitionId,
        copy: CopyId,
        cutoff: Seq,
        generation: Generation,
        post_commit: bool,
        reply: Reply,
    ) {
        let node = self.node.0;
        if !post_commit {
            let pause = {
                let mut pauses = PAUSE_BEFORE_SYNC
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let at = pauses
                    .iter()
                    .position(|(dir, _)| self.engine.path().starts_with(dir));
                at.map(|at| pauses.remove(at).1)
            };
            if let Some(pause) = pause {
                let millis = u64::try_from(pause.as_millis()).unwrap_or(u64::MAX);
                tracing::info!(node, millis, "test_sync_paused");
                std::thread::sleep(pause);
            }
        }
        tracing::info!(
            node,
            partition = partition.0,
            copy = copy.0,
            cutoff = cutoff.0,
            generation = generation.0,
            post_commit,
            "holder_sync_requested"
        );
        // #59 item 4: F1 syncs this copy after the commit only once it has what it needs from
        // it, so the landing's `CopyCaughtUp` stops being re-sent.
        if post_commit {
            if let Some(resend) = self.caught_up_resends.remove(&(partition, generation)) {
                tracing::info!(
                    node,
                    partition = partition.0,
                    generation = generation.0,
                    attempts = resend.attempt,
                    "caught_up_resend_done"
                );
            }
        }
        let capture = CapturedPrefix {
            partition,
            generation,
            through: AppliedSeq(cutoff.0),
        };
        let requested = self.request_sync(AfterSync::Answer {
            reply,
            copy,
            post_commit,
            captured: [capture],
        });
        if let Err(fault) = requested {
            self.set_fault(fault);
        }
    }

    /// Crate rows: a holder's recovery sync on this thread, begun and finished at once, and
    /// its answer, as [`Self::request_holder_sync`] then the sync's return give it.
    #[cfg(test)]
    fn sync(
        &mut self,
        partition: PartitionId,
        copy: CopyId,
        cutoff: Seq,
        generation: Generation,
        post_commit: bool,
    ) -> Option<RecoveryEvent> {
        let capture = CapturedPrefix {
            partition,
            generation,
            through: AppliedSeq(cutoff.0),
        };
        let sync = self.engine.begin_sync(vec![capture]);
        let flushed = sync.flush();
        let synced = self.engine.finish_sync(sync, flushed).is_ok();
        self.sync_answer(capture, copy, post_commit, synced)
    }

    /// A holder's recovery sync returned (`synced` says whether it succeeded): the
    /// `DurableAt` proof, or `None`, a withheld answer, logged as `sync_withheld`: F1's own
    /// timer reports it.
    fn sync_answer(
        &mut self,
        capture: CapturedPrefix,
        copy: CopyId,
        post_commit: bool,
        synced: bool,
    ) -> Option<RecoveryEvent> {
        let node = self.node.0;
        let CapturedPrefix {
            partition,
            generation,
            through: AppliedSeq(cutoff),
        } = capture;
        let cutoff = Seq(cutoff);
        if !synced {
            tracing::warn!(
                node,
                copy = copy.0,
                cutoff = cutoff.0,
                reason = "failed",
                "sync_withheld"
            );
            return None;
        }
        // Issue #105 (design section 3.4, layer 2): a copy holding a tail above the cutoff does
        // not prove it after the commit, so a Rebuild that needs this copy stalls, named, and
        // never activates past a live holder's records.
        if let Some(held) = self
            .tail_refused
            .get(&partition)
            .filter(|held| post_commit && held.head > cutoff)
        {
            tracing::warn!(
                node,
                partition = partition.0,
                copy = copy.0,
                cutoff = cutoff.0,
                generation = generation.0,
                head = held.head.0,
                tail_reason = held.reason,
                reason = "tail_held",
                "sync_withheld"
            );
            return None;
        }
        let durable = self.engine.durable(partition, generation);
        if durable.0 < cutoff.0 {
            tracing::warn!(
                node,
                copy = copy.0,
                cutoff = cutoff.0,
                durable = durable.0,
                reason = "short",
                "sync_withheld"
            );
            return None;
        }
        // Seq 0 is the empty prefix: no record is stored there, and every lineage starts at
        // `Digest::ROOT`. This holder answers it after its own WAL sync, before and after commit
        // (D2 ruling, rule 3). Any other seq is the stored record's own digest, or nothing.
        // Issue #61: below this copy's trim floor nothing is proved ([`Self::digest_at`]).
        let digest = match self.digest_at(partition, generation, cutoff) {
            Ok(digest) => Some(digest),
            Err(why) => {
                tracing::warn!(
                    node,
                    copy = copy.0,
                    cutoff = cutoff.0,
                    why,
                    reason = "no_digest",
                    "sync_withheld"
                );
                None
            }
        }?;
        tracing::info!(
            node,
            partition = partition.0,
            copy = copy.0,
            cutoff = cutoff.0,
            durable = durable.0,
            generation = generation.0,
            post_commit,
            "sync_proven"
        );
        // The boot of this process, the one that synced (A-R239a). Links here are in-process,
        // so it is not the copy's claim; F1 counts it only if the plan names it.
        Some(RecoveryEvent::DurableAt(DurableProof {
            copy,
            partition,
            seq: DurableSeq(cutoff.0),
            digest,
            boot: self.boot,
        }))
    }

    // ------------------------------------------------------------------ clients

    fn local_fence_refusal(
        &self,
        partition: PartitionId,
        token: OwnerToken,
        now: Tick,
    ) -> Option<ApiError> {
        let current = self
            .transaction
            .kernel(self.node, partition)
            .map(|kernel| kernel.lineage());
        let adopted = self.adopted(partition);
        if adopted.generation == token.generation
            && adopted.owner_epoch == token.owner_epoch
            && current == Some(token.lineage(partition))
            && self.owner_views.owns_at(partition, token, now)
        {
            return None;
        }
        tracing::info!(target: WRITE_LOG_TARGET, node = self.node.0, partition = partition.0,
            %token, ?current, "local_write_fence_refused");
        let mut error = ApiError::from_kernel(&RdbError::NotPrimary {
            partition,
            hint: None,
        });
        error.no_mutation = true;
        Some(error)
    }

    fn client(&mut self, client: Client) -> Result<(), Fault> {
        self.client_with_fence(client, None)
    }

    fn client_with_fence(
        &mut self,
        client: Client,
        fence: Option<OwnerToken>,
    ) -> Result<(), Fault> {
        // One waiter per identity (F-002): a call under an identity whose earlier call still
        // waits is sent once that one is answered, never in its place. A compile waits on
        // nothing, so it never queues. Nor does a status query (F-014): P1 answers it in the
        // step that takes it, and it is how a caller resolves a put that may never be answered.
        let identity = match &client.call {
            ClientCall::Compile { .. }
            | ClientCall::Status { .. }
            | ClientCall::Move { .. }
            | ClientCall::Refill { .. }
            | ClientCall::Rebuild { .. }
            | ClientCall::ForgetTail { .. }
            | ClientCall::AckPossibleLoss { .. }
            | ClientCall::WaitDurable { .. }
            | ClientCall::Changes { .. } => None,
            ClientCall::Put { identity, .. }
            | ClientCall::Get { identity, .. }
            | ClientCall::GetPrevious { identity, .. } => Some(*identity),
            ClientCall::Resend { request } => Some(request.identity),
        };
        if let Some(identity) = identity.filter(|id| self.pending.contains_key(id)) {
            let queue = self.queued.entry(identity).or_default();
            if queue.len() >= MAX_QUEUED_PER_IDENTITY {
                tracing::warn!(
                    node = self.node.0,
                    request = identity.request.0,
                    queued = queue.len(),
                    "client_call_refused_queue_full"
                );
                let detail = format!(
                    "request {} already has {} calls waiting behind it; nothing was sent",
                    identity.request.0,
                    queue.len()
                );
                // A write past the bound is UNKNOWN_OUTCOME (round 2 R2): the call it queued
                // behind may yet publish, so the caller must ask `status`, never conclude.
                let answer = match client.call {
                    ClientCall::Resend { request } => Answer::Error {
                        error: ApiError::new(ErrorKind::UnknownOutcome, detail),
                        request: Some(request),
                    },
                    ClientCall::Put { .. } => Answer::Error {
                        error: ApiError::new(ErrorKind::UnknownOutcome, detail),
                        request: None,
                    },
                    _ => Answer::Error {
                        error: ApiError::invalid(detail),
                        request: None,
                    },
                };
                let _ = client.reply.send(answer);
                return Ok(());
            }
            queue.push_back((client, fence));
            tracing::info!(
                node = self.node.0,
                request = identity.request.0,
                queued = queue.len(),
                "client_call_queued"
            );
            return Ok(());
        }
        let Client {
            partition,
            call,
            reply,
        } = client;
        let was_resend = matches!(call, ClientCall::Resend { .. });
        let (identity, kind, pending) = match call {
            ClientCall::Put {
                identity,
                object,
                change,
                expect,
                remaining_millis,
            } => match self
                .compile(
                    partition,
                    identity,
                    &[PutOp {
                        group: AFFINITY,
                        object,
                        change,
                        expect,
                    }],
                    remaining_millis,
                )
                .map_err(|detail| fail_waiter(&self.owner_views, &reply, detail))?
            {
                Ok(Some(request)) => (
                    identity,
                    EventKind::Client(ClientEvent::Submit(request.clone())),
                    Some(PendingKind::Txn(request)),
                ),
                Ok(None) => {
                    let _ = reply.send(Answer::Unchanged);
                    return Ok(());
                }
                Err(error) => {
                    // Refused before anything was sent: counted, as a failed reply is (#158).
                    self.note_refusal(partition, identity, error.kind);
                    let _ = reply.send(self.redirect(
                        partition,
                        Answer::Error {
                            error,
                            request: None,
                        },
                    ));
                    return Ok(());
                }
            },
            ClientCall::Compile {
                identity,
                puts,
                remaining_millis,
            } => {
                let answer = match self
                    .compile(partition, identity, &puts, remaining_millis)
                    .map_err(|detail| fail_waiter(&self.owner_views, &reply, detail))?
                {
                    Ok(Some(request)) => Answer::Compiled(request),
                    Ok(None) => Answer::Unchanged,
                    Err(error) => Answer::Error {
                        error,
                        request: None,
                    },
                };
                let answer = match fence
                    .and_then(|token| self.local_fence_refusal(partition, token, self.clock.now()))
                {
                    Some(refused) => Answer::Error {
                        error: refused,
                        request: None,
                    },
                    None => answer,
                };
                // One per write, debug (#158). A refusal is also counted, so info carries its
                // key's first refusal and one summary per window, not one line per attempt.
                tracing::debug!(
                    target: WRITE_LOG_TARGET,
                    node = self.node.0,
                    partition = partition.0,
                    client = identity.client.0,
                    request = identity.request.0,
                    puts = puts.len(),
                    change = puts.first().map_or("none", |put| put.change.name()),
                    compiled = matches!(answer, Answer::Compiled(_)),
                    unchanged = matches!(answer, Answer::Unchanged),
                    // The kind only: a refusal's detail can name a map key or a path segment
                    // as text, and a log never carries a key's text (ADR-0013, A-R154).
                    kind = %match &answer { Answer::Error { error, .. } => error.name(), _ => String::new() },
                    "client_compile"
                );
                if let Answer::Error { error, .. } = &answer {
                    self.note_refusal(partition, identity, error.kind);
                }
                let _ = reply.send(self.redirect(partition, answer));
                return Ok(());
            }
            ClientCall::Resend { request } => (
                request.identity,
                EventKind::Client(ClientEvent::Submit(request.clone())),
                Some(PendingKind::Txn(request)),
            ),
            // M11: answered in this step; it waits on nothing.
            ClientCall::Move { from, to, .. } => {
                let answer = match self.move_step(partition, from, to) {
                    Ok(moved) => Answer::Moved(moved),
                    Err(error) => Answer::Error {
                        error,
                        request: None,
                    },
                };
                let _ = reply.send(answer);
                return Ok(());
            }
            // #80 S4: answered in this step, as a move is.
            ClientCall::Refill { to, .. } => {
                let answer = match self.refill_step(partition, to) {
                    Ok(refilled) => Answer::Moved(refilled),
                    Err(error) => Answer::Error {
                        error,
                        request: None,
                    },
                };
                let _ = reply.send(answer);
                return Ok(());
            }
            // M11 T12 over processes: answered in this step, as a move is.
            ClientCall::Rebuild { node, .. } => {
                let answer = match self.rebuild_from_app(partition, node) {
                    Ok(line) => Answer::Rebuilt(line),
                    Err(error) => Answer::Error {
                        error,
                        request: None,
                    },
                };
                let _ = reply.send(answer);
                return Ok(());
            }
            // #177: answered in this step, from this node's own store.
            ClientCall::AckPossibleLoss { generation, .. } => {
                let answer = match self.ack_possible_loss(partition, generation) {
                    Ok(line) => Answer::PossibleLossAcked(line),
                    Err(error) => Answer::Error {
                        error,
                        request: None,
                    },
                };
                let _ = reply.send(answer);
                return Ok(());
            }
            // Issue #105: answered in this step; the re-plan it starts runs on.
            ClientCall::ForgetTail {
                release,
                give_up_live_copy,
                ..
            } => {
                let answer = match self.forget_tail_asked(partition, release, give_up_live_copy) {
                    Ok(line) => Answer::TailForgotten(line),
                    Err(error) => Answer::Error {
                        error,
                        request: None,
                    },
                };
                let _ = reply.send(answer);
                return Ok(());
            }
            // #87: answered from this node's own copy, in this step or, on a secondary whose
            // control read is in flight, when that read lands ([`FeedFreshness::waiting`]).
            ClientCall::Changes {
                identity,
                from,
                max,
            } => {
                let waiter = FeedWaiter {
                    identity,
                    from,
                    max,
                    reply,
                    until: self.clock.now().plus_millis(FEED_READ_WAIT_MILLIS),
                };
                return self.answer_feed(partition, waiter, true);
            }
            // #90: recorded and left; nothing here waits, so a later write is never held.
            ClientCall::WaitDurable {
                generation,
                through,
                remaining_millis,
            } => {
                self.start_barrier(partition, generation, through, remaining_millis, reply);
                return Ok(());
            }
            ClientCall::Get {
                identity,
                group,
                object,
                look,
            } => {
                if let Some(error) = self.misrouted(partition, identity.tenant, group) {
                    let _ = reply.send(Answer::Error {
                        error,
                        request: None,
                    });
                    return Ok(());
                }
                let root = root_key(identity.tenant, group, &object);
                (
                    identity,
                    EventKind::Client(ClientEvent::Read {
                        identity,
                        key: root.to_bytes(),
                    }),
                    Some(PendingKind::Read(root, look)),
                )
            }
            ClientCall::GetPrevious { identity, object } => (
                identity,
                EventKind::Kernel(KernelEvent::Publication(PublicationEvent::ReadPrevious {
                    identity,
                })),
                Some(PendingKind::Previous(root_key(
                    identity.tenant,
                    AFFINITY,
                    &object,
                ))),
            ),
            // No pending waiter: bound to its own event, in `statuses`.
            ClientCall::Status {
                identity,
                generation,
            } => (
                identity,
                EventKind::Client(ClientEvent::Status {
                    identity,
                    generation,
                }),
                None,
            ),
        };
        // Ruling A-R184: no write goes out under a generation not yet marked activated.
        if let EventKind::Client(ClientEvent::Submit(request)) = &kind {
            if let Some(error) = self.unactivated(partition) {
                tracing::info!(
                    node = self.node.0,
                    partition = partition.0,
                    request = identity.request.0,
                    "client_call_refused_unactivated"
                );
                let _ = reply.send(Answer::Error {
                    error,
                    request: was_resend.then(|| request.clone()),
                });
                return Ok(());
            }
        }
        // The fence every sent put carries, so a log can show none goes out unfenced.
        let expected_generation = match &kind {
            EventKind::Client(ClientEvent::Submit(request)) => {
                request.expected_generation.map(|g| g.0)
            }
            _ => None,
        };
        tracing::debug!(
            target: WRITE_LOG_TARGET,
            node = self.node.0,
            partition = partition.0,
            client = identity.client.0,
            request = identity.request.0,
            call = match &kind {
                EventKind::Client(event) => client_name(event),
                _ => "read_previous",
            },
            expected_generation,
            "client_call"
        );
        let site = Site {
            partition,
            correlation: CorrelationId(identity.request.0),
        };
        let mut queued = self.queued(site, kind, false, None);
        queued.fence = fence;
        let event = queued.event.id;
        let since = queued.event.at;
        match pending {
            Some(kind) => {
                if let PendingKind::Txn(request) = &kind {
                    let at = since.plus_millis(
                        request
                            .remaining_millis
                            .saturating_add(TXN_WAITER_MARGIN_MILLIS),
                    );
                    self.delay(at, Delayed::TxnExpiry { identity, event });
                }
                // No waiter is replaced: a call under an identity that has one was queued above.
                self.pending.insert(
                    identity,
                    Pending {
                        reply,
                        kind,
                        event,
                        since,
                    },
                );
            }
            None => {
                self.statuses.insert(event, (identity, reply));
            }
        }
        self.queue.push_back(queued);
        Ok(())
    }

    /// Compile writes as one transaction against the step view. The outer error
    /// faults the node (the step view could not be built); the inner one is the caller's: the
    /// first put that does not compile refuses them all, named by its index, never its key.
    /// `None` is a compile with nothing to write, which is never sent. A compile that read a
    /// faulted view faults the node too (A-R164): its conditions were read from a view that was
    /// not whole.
    /// The refusal for a call in `group` addressed to `partition`, when the group does not map
    /// there (#79). Never at one partition. `None` is a call that may go on.
    fn misrouted(
        &self,
        partition: PartitionId,
        tenant: TenantId,
        group: AffinityId,
    ) -> Option<ApiError> {
        if self.partition_count <= 1 {
            return None;
        }
        let right = partition_of(affinity_hash(tenant, group), self.partition_count);
        if right == partition {
            return None;
        }
        tracing::warn!(
            node = self.node.0,
            partition = partition.0,
            right = right.0,
            group = group.0,
            "client_call_misrouted"
        );
        let mut error = ApiError::from_kernel(&RdbError::RouteChanged { partition });
        error.no_mutation = true;
        error.detail = format!(
            "group {} belongs to partition {}, not partition {}; nothing was sent",
            group.0, right.0, partition.0
        );
        Some(error)
    }

    /// #87: the page of `partition`'s committed transactions after `from` this copy may serve
    /// (design-87 section 2). The owner serves up to what P1 published; a regular secondary up to
    /// what it applied, while its own read of `partitions/{p}` is fresh ([`Self::feed_fresh`]).
    /// The cursor is checked against this copy's `Link` chain by [`feed::resume`]. Each record
    /// is one `History` read through the chain. The outer error faults the node: a read failed
    /// or a stored record does not decode.
    ///
    /// With `wait`, a secondary whose control read is in flight answers
    /// [`FeedCall::WaitForRead`] rather than refusing the call; without it, it refuses.
    fn changes(
        &mut self,
        partition: PartitionId,
        identity: RequestIdentity,
        from: FeedCursor,
        max: u32,
        wait: bool,
    ) -> Result<FeedCall, Fault> {
        let refused = |kind: ErrorKind, detail: String| {
            let mut error = ApiError::new(kind, detail);
            error.no_mutation = true;
            Ok(FeedCall::Answer(Err(error)))
        };
        let (node, p) = (self.node.0, partition.0);
        // A copy that holds no current copy of the partition: definitive, so the caller reads
        // another copy rather than calling this one again.
        let no_copy = |why: String| {
            Ok(FeedCall::Answer(Err(feed_no_copy(
                self.node, partition, &why,
            ))))
        };
        if max == 0 {
            return refused(
                ErrorKind::InvalidArgument,
                "max is 0: ask for at least one record".to_owned(),
            );
        }
        let Some(result) = self.committed.get(&partition) else {
            return no_copy("it holds no generation of it".to_owned());
        };
        let newest = result.new_generation;
        let role = result
            .committed
            .pinned_config
            .members
            .iter()
            .find(|member| member.node == self.node)
            .map(|member| member.role);
        if self.engine.staging(partition, newest).is_some() {
            return refused(
                ErrorKind::Unavailable,
                format!(
                    "node {node} is still copying generation {} of partition {p}",
                    newest.0
                ),
            );
        }
        // Mid-install the lineage is wiped and the floor reads 1, so a cursor
        // would be rewound to START over a history this node does not hold.
        if self.installs.contains_key(&partition) {
            return refused(
                ErrorKind::Unavailable,
                format!("node {node} is installing a snapshot of partition {p}"),
            );
        }
        let mut chain = vec![feed::Level {
            generation: newest,
            exit: None,
        }];
        let mut level = newest;
        while let Some(link) = self.engine.link(partition, level) {
            chain.push(feed::Level {
                generation: link.parent,
                exit: Some(link.base),
            });
            level = link.parent;
        }
        let (source, cap) = if let Some(primary) = self.replication.primary(self.node, partition) {
            // The grant bounds the owner's cap (design-87 section 2). A promote that leaves this
            // node out keeps its tracker here, fenced: it is refused as a write's admission
            // would be (`LEASE_EXPIRED` for a lost grant), with no redirect hint, which
            // `answer_feed` does not add. `Source::Owner` re-reads the owner route on
            // `LEASE_EXPIRED`.
            let lineage = primary.tracker().lineage();
            if let Verdict::Deny(reason) =
                self.authority
                    .may_admit_at(lineage, self.clock.now(), &self.budgets)
            {
                let mut error =
                    crate::db::refused_read(reason.client_error_kind(Boundary::PreApply));
                error.detail = format!(
                    "node {node} may not serve partition {p}'s feed now ({reason:?}); call the \
                     owner"
                );
                error.no_mutation = true;
                tracing::info!(node, partition = p, ?reason, "feed_owner_refused");
                return Ok(FeedCall::Answer(Err(error)));
            }
            if lineage.generation != newest {
                return refused(
                    ErrorKind::Unavailable,
                    format!(
                        "node {node} is landing generation {} of partition {p}",
                        newest.0
                    ),
                );
            }
            // Never applied-but-unpublished (spec section 5.3). A new owner's published position
            // may still name the generation it was promoted from, at or below the cutoff.
            let published = self
                .publication
                .kernel(self.node, partition)
                .map(|kernel| (kernel.published().generation, kernel.published().seq));
            let cap = published.and_then(|(generation, seq)| {
                let at = chain
                    .iter()
                    .position(|level| level.generation == generation)?;
                let exit = chain[1..=at].iter().filter_map(|level| level.exit).min();
                Some(exit.map_or(seq, |exit| seq.min(exit)))
            });
            let Some(cap) = cap else {
                return refused(
                    ErrorKind::Unavailable,
                    format!(
                        "node {node} has published nothing on generation {} of partition {p}",
                        newest.0
                    ),
                );
            };
            ("owner", cap)
        } else if let Some(receiver) = self.replication.receiver(self.node, partition) {
            // A shadow may yet become regular: transient. A copy the landed generation leaves
            // out holds no current copy.
            let Some(role) = role else {
                return no_copy(format!(
                    "generation {}, as it landed here, leaves it out",
                    newest.0
                ));
            };
            if role != ReplicaRole::RegularSecondary {
                return refused(
                    ErrorKind::Unavailable,
                    format!(
                        "node {node} holds no regular copy of partition {p} in generation {} \
                         ({role:?})",
                        newest.0,
                    ),
                );
            }
            if receiver.lineage().generation != newest {
                return refused(
                    ErrorKind::Unavailable,
                    format!(
                        "node {node} is landing generation {} of partition {p}",
                        newest.0
                    ),
                );
            }
            // A copy anchored at the root with no lineage of the newest generation (an aborted
            // install removed it, and the rebuild has not landed) holds none of its history: its
            // floor reads 1, so an older cursor would be rewound to START over records this copy
            // only lacks.
            if receiver.applied_head().seq == Seq::ZERO
                && self.engine.newest_generation(partition) != Some(newest)
            {
                return refused(
                    ErrorKind::Unavailable,
                    format!("node {node} holds none of partition {p} yet: it is being rebuilt"),
                );
            }
            match self.feed_fresh(partition, newest, wait) {
                Freshness::Fresh => {}
                Freshness::Reading => return Ok(FeedCall::WaitForRead),
                Freshness::Refused(error) => {
                    tracing::info!(
                        node,
                        partition = p,
                        why = %error.detail,
                        retry = ?error.retry,
                        "feed_secondary_refused"
                    );
                    return Ok(FeedCall::Answer(Err(error)));
                }
            }
            (
                "secondary",
                Seq(self.engine.buffered_applied(partition, newest).0),
            )
        } else {
            return no_copy("it serves none".to_owned());
        };
        let engine = &self.engine;
        // Stored damage faults the node as any history read that finds it does, typed
        // `CORRUPT_HISTORY` (review r1). Only a feed caller's answer carries the feed's step,
        // read another copy ([`Fault::feed_error`]); a put, a get or a status read hears the
        // owner-fault step (review r3/r4). Any other storage fault stays a generic host fault.
        let read = |seq: Seq| -> Result<Option<(ReplicationEnvelope, usize)>, Fault> {
            let Some((_, _, record)) = engine
                .get(partition, newest, Namespace::History, &seq.0.to_be_bytes())
                .map_err(|fault| {
                    feed_storage_fault(format!("feed: history read at seq {}", seq.0), fault)
                })?
            else {
                return Ok(None);
            };
            let envelope = ReplicationEnvelope::decode(&record).map_err(|error| {
                feed_damage(format!(
                    "feed: the record at seq {} does not decode: {error:?}",
                    seq.0
                ))
            })?;
            // Damage that still decodes (review r2): a record stored under another seq, or one
            // whose content no longer hashes to its digest, is not served, and a cursor naming
            // it hears damage, not divergence.
            if envelope.header.seq != seq {
                return Err(feed_damage(format!(
                    "feed: the record stored at seq {} names seq {}",
                    seq.0, envelope.header.seq.0
                )));
            }
            match envelope.compute_record_digest() {
                Ok(digest) if digest == envelope.record_digest => {}
                computed => {
                    // Both digests go to this local line only, never into the fault's
                    // detail. That detail is shared: every later call and every status read,
                    // over the links too, carries it, and the admin gate guards only `Changes`.
                    tracing::error!(
                        node,
                        partition = p,
                        seq = seq.0,
                        stored = %envelope.record_digest,
                        computed = %computed.as_ref().map_or_else(
                            |error| format!("{error:?}"),
                            ToString::to_string
                        ),
                        "feed_record_digest_mismatch"
                    );
                    return Err(feed_damage(format!(
                        "feed: the record at seq {} does not match its digest",
                        seq.0
                    )));
                }
            }
            Ok(Some((envelope, record.len())))
        };
        let floor = engine
            .history_floor(partition, newest)
            .map_err(|fault| feed_storage_fault("feed: history floor".to_owned(), fault))?;
        let resumed = feed::resume(from, &chain, cap, floor, |seq| {
            Ok::<_, Fault>(
                read(seq)?
                    .map(|(envelope, _)| (envelope.header.generation, envelope.record_digest)),
            )
        })?;
        let after = match resumed {
            feed::Resume::Serve(after) => after,
            feed::Resume::Answer(page) => {
                tracing::info!(
                    node,
                    partition = p,
                    client = identity.client.0,
                    source,
                    from_generation = from.generation.0,
                    from_seq = from.seq.0,
                    cap = cap.0,
                    floor = floor.0,
                    answer = ?page,
                    "feed_answered"
                );
                return Ok(FeedCall::Answer(Ok(page)));
            }
            // The cursor's record is held at its seq with another digest. That can be the
            // caller's cursor (from another partition's history), copies whose histories
            // diverged, or damage that decodes and still matches its own digest; this node
            // cannot tell which. Refused to this caller without faulting the node, and logged
            // at warn.
            feed::Resume::Diverged { seq, held } => {
                tracing::warn!(
                    node,
                    partition = p,
                    client = identity.client.0,
                    generation = from.generation.0,
                    seq = seq.0,
                    cursor_digest = %from.digest,
                    held_digest = %held,
                    why = "the cursor may not belong to this partition's history, or the \
                           histories diverged",
                    "feed_cursor_diverged"
                );
                return refused(
                    ErrorKind::CorruptHistory,
                    format!(
                        "the cursor's record at seq {} of generation {} has another digest on \
                         node {node}: the cursor may not belong to partition {p}'s history, or \
                         the histories diverged; next: {FEED_HISTORY_STEP}",
                        seq.0, from.generation.0
                    ),
                );
            }
        };
        // A hole below the cap faults the node, as any history read that finds damage does; a
        // key that does not parse is refused to the caller.
        let page = feed::page(after, cap, max, |seq| {
            let Some((envelope, bytes)) = read(seq).map_err(Err)? else {
                return Err(Err(feed_damage(format!(
                    "feed: no record at seq {} below the cap {} of generation {}",
                    seq.0, cap.0, newest.0
                ))));
            };
            let record = feed::record_of(&envelope, identity.tenant).map_err(Ok)?;
            Ok(feed::Scanned {
                at: FeedCursor::after(&envelope),
                bytes,
                record,
            })
        });
        let page = match page {
            Ok(page) => page,
            Err(Ok(detail)) => {
                return refused(
                    ErrorKind::CorruptHistory,
                    format!("{detail}; next: {FEED_HISTORY_STEP}"),
                )
            }
            Err(Err(fault)) => return Err(fault),
        };
        if let FeedPage::Records {
            records,
            next,
            more,
        } = &page
        {
            tracing::debug!(
                node,
                partition = p,
                client = identity.client.0,
                source,
                from_seq = from.seq.0,
                records = records.len(),
                next_generation = next.generation.0,
                next_seq = next.seq.0,
                more,
                cap = cap.0,
                "feed_page"
            );
        }
        Ok(FeedCall::Answer(Ok(page)))
    }

    /// Answer `waiter`'s feed call, or, with `wait`, park it on the control read in flight
    /// ([`FeedFreshness::waiting`]). A fault answers the caller with it and faults the node.
    fn answer_feed(
        &mut self,
        partition: PartitionId,
        waiter: FeedWaiter,
        wait: bool,
    ) -> Result<(), Fault> {
        // The caller hears the fault now, with the feed's step; `fail_waiter` is the shared form
        // without it.
        let call = self
            .changes(partition, waiter.identity, waiter.from, waiter.max, wait)
            .inspect_err(|fault| {
                self.owner_views.revoke();
                let _ = waiter.reply.send(Answer::Error {
                    error: fault.feed_error(),
                    request: None,
                });
            })?;
        match call {
            FeedCall::Answer(answer) => {
                let answer = match answer {
                    Ok(page) => Answer::Changes(page),
                    Err(error) => Answer::Error {
                        error,
                        request: None,
                    },
                };
                let _ = waiter.reply.send(answer);
            }
            FeedCall::WaitForRead => {
                // Info: at most one per call that finds no read within the grant, and the
                // event a row waits on (review r2).
                tracing::info!(
                    node = self.node.0,
                    partition = partition.0,
                    client = waiter.identity.client.0,
                    "feed_waits_for_control_read"
                );
                self.feed_reads
                    .entry(partition)
                    .or_default()
                    .waiting
                    .push(waiter);
            }
        }
        Ok(())
    }

    /// Answer every feed call waiting on `partition`'s control read, without waiting again. A
    /// fault answering one puts the rest back in [`FeedFreshness::waiting`], where the caller's
    /// [`Self::set_fault`] answers them with that fault (review r1): none is dropped unanswered.
    fn answer_feed_waiters(
        &mut self,
        partition: PartitionId,
        due: impl Fn(&FeedWaiter) -> bool,
    ) -> Result<(), Fault> {
        let Some(entry) = self.feed_reads.get_mut(&partition) else {
            return Ok(());
        };
        let (answer, keep): (Vec<_>, Vec<_>) = std::mem::take(&mut entry.waiting)
            .into_iter()
            .partition(&due);
        entry.waiting = keep;
        let mut answer = answer.into_iter();
        while let Some(waiter) = answer.next() {
            if let Err(fault) = self.answer_feed(partition, waiter, false) {
                self.feed_reads
                    .entry(partition)
                    .or_default()
                    .waiting
                    .extend(answer);
                return Err(fault);
            }
        }
        Ok(())
    }

    /// A clean stop's answer to every feed call parked on a control read (review r3/r4/r5):
    /// `UNAVAILABLE`, nothing written, naming the stop. Its rule is `RetryAfterRecovery` and its
    /// step [`FEED_STOPPED_STEP`]: another copy now, or this node once it has restarted. Not the
    /// other-copy step, which says this copy holds no current copy and calling it again will
    /// not help, nor `BoundedJitter`, which says a retry here soon is fine. Sent
    /// before the stop waits on the disk, so a stuck disk cannot delay it. It does not fault the
    /// node: a healthy node that stops is not damaged. Logged `feed_waiter_stopped` per call.
    fn stop_feed_waiters(&mut self) {
        let node = self.node;
        for (partition, entry) in &mut self.feed_reads {
            for waiter in std::mem::take(&mut entry.waiting) {
                tracing::info!(
                    node = node.0,
                    partition = partition.0,
                    client = waiter.identity.client.0,
                    "feed_waiter_stopped"
                );
                let mut error = ApiError::new(
                    ErrorKind::Unavailable,
                    format!(
                        "node {} is stopping: this feed call waited on its control read of \
                         partitions/{}, which it no longer waits for; nothing was read or \
                         written; next: {FEED_STOPPED_STEP}",
                        node.0, partition.0
                    ),
                );
                error.retry = rdb_core::RetryRule::RetryAfterRecovery;
                error.no_mutation = true;
                let _ = waiter.reply.send(Answer::Error {
                    error,
                    request: None,
                });
            }
        }
    }

    /// #87: the feed calls whose control read has not landed by their `until` are answered
    /// now, refused "call again" ([`FEED_READ_WAIT_MILLIS`]).
    fn feed_duty(&mut self, now: Tick) -> Result<(), Fault> {
        let due: Vec<PartitionId> = self
            .feed_reads
            .iter()
            .filter(|(_, entry)| entry.waiting.iter().any(|waiter| waiter.until <= now))
            .map(|(partition, _)| *partition)
            .collect();
        for partition in due {
            self.answer_feed_waiters(partition, |waiter| waiter.until <= now)?;
        }
        Ok(())
    }

    /// #87 (R2): whether this secondary may serve `partition`'s feed in `newest`. It may while
    /// its own read of `partitions/{p}`, begun within `grant_millis`, names `newest` with this
    /// node pinned regular. A deposed owner cannot keep that read fresh: a promote elsewhere
    /// commits a newer generation to the record. A read older than half the grant starts the
    /// next one, at most one in flight per partition, and the call is answered from the cache
    /// meanwhile. Partitions no feed call asks about are never read.
    ///
    /// With no read within the grant, `wait` answers [`Freshness::Reading`]: the call waits for
    /// the read just started or in flight. A record that leaves this node out, of `newest` or
    /// of a newer generation, is definitive ([`feed_no_copy`]); a newer generation that still
    /// pins it is one this copy has yet to land, and is refused "call again".
    fn feed_fresh(&mut self, partition: PartitionId, newest: Generation, wait: bool) -> Freshness {
        let now = self.clock.now();
        let grant = self.budgets.grant_millis;
        let entry = self.feed_reads.entry(partition).or_default();
        let age = entry
            .read
            .as_ref()
            .map(|(started, _)| now.0.saturating_sub(started.0));
        if age.is_none_or(|age| age >= grant / 2) && !entry.in_flight {
            entry.in_flight = true;
            self.control
                .read_partition_for_feed(self.node, self.boot, partition, now);
        }
        let (node, p) = (self.node, partition.0);
        let transient = |detail: String| {
            let mut error = ApiError::new(
                ErrorKind::Unavailable,
                format!("node {}, partition {p}: {detail}", node.0),
            );
            error.no_mutation = true;
            Freshness::Refused(error)
        };
        let entry = &self.feed_reads[&partition];
        let Some((_, read)) = entry
            .read
            .as_ref()
            .filter(|_| age.is_some_and(|age| age < grant))
        else {
            if wait {
                return Freshness::Reading;
            }
            let failed = entry.failed.as_ref().map_or_else(String::new, |failed| {
                format!("; the last read failed: {failed}")
            });
            return transient(format!(
                "no control read of partitions/{p} within the grant ({grant} ms); one is under \
                 way, so call again{failed}"
            ));
        };
        // `None`: a layout that pins no members leaves the landed configuration as the only
        // membership, which the caller checked.
        let pinned = read.members.as_ref().map(|members| {
            members
                .iter()
                .any(|member| member.node == node && member.role == ReplicaRole::RegularSecondary)
        });
        if pinned == Some(false) && read.generation >= newest {
            return Freshness::Refused(feed_no_copy(
                node,
                partition,
                &format!(
                    "it is left out at generation {} of partitions/{p} (owner node {})",
                    read.generation.0, read.owner.0
                ),
            ));
        }
        if read.generation != newest {
            return transient(format!(
                "the partition is at generation {}, not {} landed here",
                read.generation.0, newest.0
            ));
        }
        Freshness::Fresh
    }

    /// [`Msg::FeedRead`]: keep a read that answered, newest start first, then answer the feed
    /// calls waiting on it.
    fn feed_read(
        &mut self,
        partition: PartitionId,
        started: Tick,
        read: Result<FeedControlRead, String>,
    ) -> Result<(), Fault> {
        let entry = self.feed_reads.entry(partition).or_default();
        entry.in_flight = false;
        match read {
            Ok(read) => {
                tracing::debug!(
                    node = self.node.0,
                    partition = partition.0,
                    generation = read.generation.0,
                    owner = read.owner.0,
                    started = started.0,
                    "feed_control_read"
                );
                if entry.read.as_ref().is_none_or(|(at, _)| *at <= started) {
                    entry.read = Some((started, read));
                }
                entry.failed = None;
            }
            Err(error) => {
                tracing::warn!(
                    node = self.node.0,
                    partition = partition.0,
                    %error,
                    "feed_control_read_failed"
                );
                let mut bounded: String = error.chars().take(FEED_READ_FAILURE_CHARS).collect();
                if bounded.len() < error.len() {
                    bounded.push_str("...");
                }
                entry.failed = Some(bounded);
            }
        }
        self.answer_feed_waiters(partition, |_| true)
    }

    fn compile(
        &mut self,
        partition: PartitionId,
        identity: RequestIdentity,
        puts: &[PutOp],
        remaining_millis: u64,
    ) -> Result<Result<Option<TxnRequest>, ApiError>, Fault> {
        let compiled = self.compile_unchecked(partition, identity, puts, remaining_millis);
        if let Some((_, view)) = self.views.get(&partition) {
            view_whole(view, "compile")?;
        }
        compiled
    }

    fn compile_unchecked(
        &mut self,
        partition: PartitionId,
        identity: RequestIdentity,
        puts: &[PutOp],
        remaining_millis: u64,
    ) -> Result<Result<Option<TxnRequest>, ApiError>, Fault> {
        if let Some(error) = puts
            .first()
            .and_then(|put| self.misrouted(partition, identity.tenant, put.group))
        {
            return Ok(Err(error));
        }
        // A node that knows it is a secondary (it receives this partition's appends and is not
        // its primary) sends the caller to the owner: `NOT_PRIMARY`, before the guard below,
        // which would otherwise answer a retryable `UNAVAILABLE` and keep an app routed here
        // (ruling A-R233). Never sent, so nothing mutated.
        if self.replication.primary(self.node, partition).is_none()
            && self.replication.receiver(self.node, partition).is_some()
        {
            tracing::info!(
                node = self.node.0,
                partition = partition.0,
                "client_compile_not_primary"
            );
            let mut error = ApiError::from_kernel(&RdbError::NotPrimary {
                partition,
                hint: None,
            });
            error.no_mutation = true;
            error.detail = format!(
                "node {} is a secondary of partition {}, not its owner; nothing was sent",
                self.node.0, partition.0
            );
            return Ok(Err(error));
        }
        let generation = self.adopted(partition).generation;
        // Generation 0 is no lineage: nothing adopted yet, so nothing to fence the put with.
        // Refused here and never sent (lead ruling on D1, 2026-10-07). The owner before it is
        // ready keeps this answer (A-R233).
        if generation.0 == 0 {
            return Ok(Err(ApiError::not_adopted(self.node, partition)));
        }
        self.refresh_view(partition, generation)?;
        let Some((_, view)) = self.views.get(&partition) else {
            return Err(Fault::from("step view missing after refresh".to_owned()));
        };
        // What P1 has published here, as `status` reads it: a publish answers unchanged only
        // at or below it (C-3). Read from the kernel, never its whole view: that clones the
        // status index on every put (A-R174).
        let published = self
            .publication
            .kernel(self.node, partition)
            .map(|kernel| (kernel.published().generation, kernel.published().seq));
        // The first put's group is the request's affinity. A put in another group is refused
        // here, before anything is sent, as the kernel's check 3 would refuse it (PR #36 F-001).
        let affinity = puts.first().map_or(AFFINITY, |put| put.group);
        let (mut conditions, mut mutations) = (Vec::new(), Vec::new());
        for (index, put) in puts.iter().enumerate() {
            if put.group != affinity {
                let mut refused = ApiError::from_kernel(&RdbError::CrossAffinity {
                    expected: affinity,
                    found: put.group,
                });
                refused.detail = format!("op {index}: {}", refused.detail);
                return Ok(Err(refused));
            }
            let root = root_key(identity.tenant, put.group, &put.object);
            let expected = put.expect.unwrap_or_else(|| {
                view.version(Namespace::User, root.as_bytes())
                    .map_or(Expected::Absent, Expected::Version)
            });
            // The damaged chunk a Chunk or Publish arm met, with its upload, for the log (A-R132).
            let mut chunk = None;
            let compiled = match &put.change {
                Change::Doc(delta) => rdb_value::compile(view, &root, expected, delta)
                    .map_err(|e| compile_error(&root, &e)),
                Change::Map(ops) => rdb_value::collection::compile_collection(
                    view,
                    &root,
                    CollectionKind::Map,
                    expected,
                    ops,
                )
                .map_err(|e| compile_error(&root, &e)),
                Change::Set(ops) => rdb_value::collection::compile_collection(
                    view,
                    &root,
                    CollectionKind::Set,
                    expected,
                    ops,
                )
                .map_err(|e| compile_error(&root, &e)),
                Change::List(edits) => list_compile(view, &root, expected, edits),
                Change::Chunk { .. } | Change::Gc { .. } | Change::Clear
                    if put.expect.is_some() =>
                {
                    Err(ApiError::invalid(format!(
                        "a {} takes no expect: it is guarded by what it reads",
                        put.change.name()
                    )))
                }
                Change::Gc { floor } => rdb_value::blob::collect_garbage(view, &root, *floor)
                    .map_err(|e| compile_error(&root, &e)),
                Change::Clear => self.clear(partition, identity, &root, view, published),
                Change::Delete => match put.expect {
                    Some(Expected::Absent) => Err(ApiError::invalid(
                        "a delete takes no absent expect: deleting nothing is not a write",
                    )),
                    Some(Expected::Version(version)) => {
                        self.delete(partition, &root, view, published, Some(version))
                    }
                    None => self.delete(partition, &root, view, published, None),
                },
                Change::Chunk {
                    upload,
                    index,
                    bytes,
                } => rdb_value::blob::put_chunk(view, &root, upload, *index, bytes).map_err(|e| {
                    chunk = damaged_chunk(&e).map(|index| (*upload, index));
                    compile_error(&root, &e)
                }),
                // `serving` is the adopted generation the request will be fenced with
                // (ADR-rdb-0014 §6 check 0).
                Change::Publish {
                    upload,
                    size,
                    chunk_size,
                    sha256,
                } => rdb_value::blob::publish(
                    view,
                    &root,
                    expected,
                    upload,
                    *size,
                    *chunk_size,
                    sha256,
                    generation,
                )
                .map_err(|e| {
                    chunk = damaged_chunk(&e).map(|index| (*upload, index));
                    compile_error(&root, &e)
                })
                .and_then(|compiled| {
                    if compiled.mutations.is_empty() {
                        self.read_admitted(partition, "the publish is not confirmed")?;
                        already_published(view, &root, published)?;
                    }
                    Ok(compiled)
                }),
            };
            match compiled {
                Ok(compiled) => {
                    conditions.extend(compiled.conditions);
                    mutations.extend(compiled.mutations);
                }
                Err(mut refused) => {
                    log_stored_damage(self.node, &root, &refused, None, chunk);
                    refused.detail = format!("op {index}: {}", refused.detail);
                    return Ok(Err(refused));
                }
            }
        }
        // Puts with nothing to write: never sent, since the kernel refuses an empty request (S4
        // guard 7). No puts at all is still sent, for the kernel to refuse as malformed.
        if mutations.is_empty() && !puts.is_empty() {
            return Ok(Ok(None));
        }
        Ok(Ok(Some(TxnRequest {
            api_version: API_VERSION,
            identity,
            affinity,
            expected_generation: Some(view.generation()),
            remaining_millis,
            conditions,
            mutations,
            acked_below: None,
            pinned: Vec::new(),
        })))
    }

    /// "Already published" is a read (ADR-rdb-0014 O9), so it is given only while A1 admits a
    /// read: A1's verdict on the adopted lineage, the one it answers P1's read check with. A deny
    /// is refused as a read refused for it is (review F1). `unconfirmed` says what the refusal
    /// leaves unsaid, for the detail.
    fn read_admitted(&self, partition: PartitionId, unconfirmed: &str) -> Result<(), ApiError> {
        let adopted = self.adopted(partition);
        let lineage = Lineage {
            partition,
            generation: adopted.generation,
            owner_epoch: adopted.owner_epoch,
        };
        match self
            .authority
            .may_admit_at(lineage, self.clock.now(), &self.budgets)
        {
            Verdict::Admit => Ok(()),
            Verdict::Deny(reason) => {
                let mut refused =
                    crate::db::refused_read(reason.client_error_kind(Boundary::PreApply));
                refused.detail = format!("a read is refused now ({reason:?}), so {unconfirmed}");
                // Nothing was sent: this gate refuses before any send.
                refused.no_mutation = true;
                Err(refused)
            }
        }
    }

    /// The `Clear` arm (M9 S6): one batch of the clear, or one of the answers it gives without
    /// sending. Both of those are reads, so each passes A1's read check first (C-2): "not
    /// damaged" and "nothing to clear". Each also needs the view published
    /// ([`view_published`]): a write applied and not yet published may still be lost, an
    /// earlier clear or a repair (review R-2).
    fn clear(
        &self,
        partition: PartitionId,
        identity: RequestIdentity,
        root: &RootKey,
        view: &RocksSnapshot,
        published: Option<(Generation, Seq)>,
    ) -> Result<Compiled, ApiError> {
        match rdb_value::repair::clear_object(view, root) {
            Ok(Some(cleared)) => {
                log_clear(self.node, identity, root, &cleared);
                Ok(cleared.compiled)
            }
            Ok(None) => {
                self.read_admitted(partition, "nothing to clear is not confirmed")?;
                view_published(
                    view,
                    published,
                    "nothing to clear",
                    "if an earlier clear sent deletes, ask its status",
                )?;
                Ok(Compiled {
                    mutations: Vec::new(),
                    conditions: Vec::new(),
                })
            }
            Err(error @ ValueError::Apply(ApplyError::NotDamaged | ApplyError::OnlyChunks)) => {
                self.read_admitted(partition, "\"not damaged\" is not confirmed")?;
                view_published(
                    view,
                    published,
                    "not damaged",
                    "a write applied since may still be lost; clear again once it is published",
                )?;
                Err(compile_error(root, &error))
            }
            // No read gate (A-R139): none of these says the object is healthy or that nothing
            // is stored, and no_mutation=true holds on any view: INCOMPATIBLE_VERSION, a chunk
            // record at the root key (`KindMismatch`), a batch over the size limit, or
            // CORRUPT_HISTORY for a stored version with no value (`VersionWithoutValue`).
            Err(error) => {
                let mut refused = compile_error(root, &error);
                if refused.kind == ErrorKind::IncompatibleVersion {
                    refused.detail.push_str("; not cleared");
                }
                Err(refused)
            }
        }
    }

    /// The `Delete` arm (#147): one batch, or "nothing to delete", which is a read and so
    /// passes A1's read check and needs the view published, as Clear's "nothing to clear" does.
    fn delete(
        &self,
        partition: PartitionId,
        root: &RootKey,
        view: &RocksSnapshot,
        published: Option<(Generation, Seq)>,
        expect: Option<u64>,
    ) -> Result<Compiled, ApiError> {
        match rdb_value::repair::delete_object(view, root, expect) {
            Ok(Some(compiled)) => Ok(compiled),
            Ok(None) => {
                self.read_admitted(partition, "nothing to delete is not confirmed")?;
                view_published(
                    view,
                    published,
                    "nothing to delete",
                    "if an earlier delete sent deletes, ask its status",
                )?;
                Ok(Compiled {
                    mutations: Vec::new(),
                    conditions: Vec::new(),
                })
            }
            Err(error) => Err(compile_error(root, &error)),
        }
    }

    fn reply(&mut self, partition: PartitionId, reply: &ReplyEffect) -> Result<(), Fault> {
        let identity = match reply {
            ReplyEffect::Transaction { identity, .. }
            | ReplyEffect::Status { identity, .. }
            | ReplyEffect::Failed { identity, .. }
            | ReplyEffect::Read { identity, .. } => *identity,
        };
        // Every reply is one line per request, at debug (#158). A refusal is also counted, so
        // info carries its key's first refusal and one summary per window, not one line each.
        tracing::debug!(target: WRITE_LOG_TARGET, node = self.node.0, request = identity.request.0, reply = reply_name(reply), detail = ?reply, "reply");
        if let ReplyEffect::Failed { error, .. } = reply {
            self.note_refusal(partition, identity, error.kind());
        }
        // A status query's answer, or its refusal, goes to the query being stepped, never to a
        // write waiting under the same identity (F-014). Only those two replies can answer a
        // status query, so a transaction or read reply never reaches its waiter: it has no
        // `status_answer` and goes on to the pending table below (issue #130).
        let status_answer = match reply {
            ReplyEffect::Status { status, .. } => Some(Answer::Status(*status)),
            ReplyEffect::Failed { error, .. } => Some(Answer::Error {
                error: ApiError::from_kernel(error),
                request: None,
            }),
            ReplyEffect::Transaction { .. } | ReplyEffect::Read { .. } => None,
        };
        if let Some(answer) = status_answer {
            if let Some((_, waiter)) = self.answering.take_if(|(asked, _)| *asked == identity) {
                let _ = waiter.send(answer);
                return Ok(());
            }
        }
        if let ReplyEffect::Status { .. } = reply {
            return Err(Fault::from(format!(
                "a status answer for request {} with no status query being stepped",
                identity.request.0
            )));
        }
        let Some(pending) = self.pending.remove(&identity) else {
            tracing::debug!(
                node = self.node.0,
                request = identity.request.0,
                "reply_unclaimed"
            );
            return Ok(());
        };
        let answer = match (reply, pending.kind) {
            (ReplyEffect::Transaction { result, .. }, PendingKind::Txn(request)) => Answer::Txn {
                result: *result,
                request,
            },
            // No request on a refusal: the only product client, the `Db`, sends a put as a
            // `Resend` and already holds what it sent (mutant W3 guards that side).
            (ReplyEffect::Failed { error, .. }, _) => Answer::Error {
                error: self.refusal(partition, error),
                request: None,
            },
            (ReplyEffect::Read { outcome, value, .. }, PendingKind::Read(root, look)) => self
                .read_answer(partition, *outcome, *value, &root, &look)
                .map_err(|detail| fail_waiter(&self.owner_views, &pending.reply, detail))?
                .in_mode(self.recovery_mode(partition)),
            (reply, kind) => {
                return Err(fail_waiter(
                    &self.owner_views,
                    &pending.reply,
                    format!(
                        "reply {} does not answer a pending {kind:?}",
                        reply_name(reply)
                    ),
                ));
            }
        };
        let answer = self.redirect(partition, answer);
        // The caller stopped waiting, at its own deadline, before the answer came: the answer is
        // lost here. A write's caller then holds `UNKNOWN_OUTCOME`, which `status` settles.
        if pending.reply.send(answer).is_err() {
            tracing::info!(
                node = self.node.0,
                request = identity.request.0,
                reply = reply_name(reply),
                "reply_undelivered"
            );
        }
        self.release_queued(identity)
    }

    /// Send the next call queued under `identity`, now that its waiter is answered (F-002). A
    /// call answered without waiting (a refused compile) leaves the identity free again, so
    /// the one after it follows at once. A queued call whose caller has given up is still
    /// sent: its caller holds `UNKNOWN_OUTCOME` or `UNAVAILABLE`, which allow that, and the
    /// kernel de-duplicates a request sent twice.
    fn release_queued(&mut self, identity: RequestIdentity) -> Result<(), Fault> {
        loop {
            if self.pending.contains_key(&identity) {
                return Ok(());
            }
            let Some(queue) = self.queued.get_mut(&identity) else {
                return Ok(());
            };
            let next = queue.pop_front();
            let left = queue.len();
            if left == 0 {
                self.queued.remove(&identity);
            }
            let Some((next, fence)) = next else {
                return Ok(());
            };
            tracing::info!(
                node = self.node.0,
                request = identity.request.0,
                left,
                "client_call_dequeued"
            );
            self.client_with_fence(next, fence)?;
        }
    }

    /// P1's answer to a `ReadPrevious`: the kept view it handed out, read for the asked object,
    /// or why there is none. A handle storage never bound is a host fault.
    /// `partition` is the site whose P1 answered, so `recovery_mode` reads that partition.
    fn previous_answer(
        &mut self,
        partition: PartitionId,
        identity: RequestIdentity,
        handle: Result<SnapshotHandle, ErrorKind>,
    ) -> Result<(), Fault> {
        tracing::info!(
            node = self.node.0,
            request = identity.request.0,
            ?handle,
            "read_previous_answer"
        );
        let Some(pending) = self.pending.remove(&identity) else {
            tracing::debug!(
                node = self.node.0,
                request = identity.request.0,
                "reply_unclaimed"
            );
            return Ok(());
        };
        let PendingKind::Previous(root) = pending.kind else {
            return Err(fail_waiter(
                &self.owner_views,
                &pending.reply,
                format!(
                    "a previous-view answer for request {} that asked {:?}",
                    identity.request.0, pending.kind
                ),
            ));
        };
        let answer = match handle {
            Err(kind) => Answer::Read {
                outcome: ReadServiceOutcome::Rejected(kind),
                seen: Seen::Absent,
                generation: Generation(0),
                at: Seq::ZERO,
                recovery_mode: false,
            },
            Ok(handle) => {
                let view = self.bound.get(&handle).ok_or_else(|| {
                    fail_waiter(
                        &self.owner_views,
                        &pending.reply,
                        format!("previous view {} is not bound", handle.0),
                    )
                })?;
                object_answer(
                    self.node,
                    view,
                    &root,
                    &Look::Doc,
                    ReadServiceOutcome::Served,
                )
                .map_err(|detail| fail_waiter(&self.owner_views, &pending.reply, detail))?
                .in_mode(self.recovery_mode(partition))
            }
        };
        let answer = self.redirect(partition, answer);
        let _ = pending.reply.send(answer);
        self.release_queued(identity)
    }

    /// Whether this node's last committed recovery of `partition` is `ReadOnly`: its reads then
    /// serve a lone copy's declared cutoff (spec §8.4 step 4, A-R402).
    fn recovery_mode(&self, partition: PartitionId) -> bool {
        self.committed
            .get(&partition)
            .is_some_and(|committed| committed.mode == PartitionMode::ReadOnly)
    }

    /// §4.2: the bytes come from the step view P1 just answered from, re-checked against the
    /// reply's version and digest. A mismatch is a host fault, never a retry.
    fn read_answer(
        &self,
        partition: PartitionId,
        outcome: ReadServiceOutcome,
        value: Option<(u64, Digest)>,
        root: &RootKey,
        look: &Look,
    ) -> Result<Answer, Fault> {
        let Some((_, view)) = self.views.get(&partition) else {
            return Err(Fault::from("read reply with no step view".to_owned()));
        };
        let (generation, at) = (view.generation(), view.at());
        if matches!(look, Look::Values { .. })
            && !matches!(outcome, ReadServiceOutcome::Rejected(_))
        {
            return Ok(Answer::View(LentView {
                view: view.clone(),
                _lent: self.lent.clone(),
            }));
        }
        if matches!(
            look,
            Look::List { .. } | Look::Versions { .. } | Look::VersionsOf { .. }
        ) {
            return list_answer(self.node, view, root, look, outcome);
        }
        let Some((version, digest)) = value else {
            return Ok(Answer::Read {
                outcome,
                seen: Seen::Absent,
                generation,
                at,
                recovery_mode: false,
            });
        };
        let key = root.as_bytes();
        let stored = view.get(Namespace::User, key);
        let matches = view.version(Namespace::User, key) == Some(version)
            && stored
                .as_ref()
                .is_some_and(|bytes| Digest::of(Domain::ReadValue, &[key, bytes]) == digest);
        // Unreachable today, kept as defence in depth (A-R164): P1 read these bytes through
        // this view, and the fault is sticky, so the check after its step fails the node first.
        view_whole(view, "read reply check")?;
        if !matches {
            return Err(Fault::from(format!(
                "read reply v{version} does not match the step view it came from"
            )));
        }
        if matches!(rdb_value::read(view, root), Ok(None)) {
            return Err(Fault::from(
                "read reply names a value the step view does not decode".to_owned(),
            ));
        }
        object_answer(self.node, view, root, look, outcome)
    }

    // ------------------------------------------------------------------ inspection

    /// Why a repair cannot take this copy back now (#79 S4d): an interrupted copy on the
    /// partition's newest lineage, which a restart cannot hide, or the refusal recorded at this
    /// copy's last landing or inventory. Only the newest lineage counts, so a remnant below a
    /// serving generation does not hold a repair.
    ///
    /// Lead ruling R5 (design section 16 G4): a staged copy of its parent's whole state (base =
    /// the parent's head) is what an adoption's flatten at the depth ceiling leaves when it
    /// crashes, and the next inventory resumes it, so it reports `Adoptable` and the owner's
    /// repair re-plans. Decision: L is not known here, so this does not run the adoption proofs;
    /// if they then fail, that inventory's `TailHeld` names the real state, and until the next
    /// landing replaces it this status says `Adoptable` again. That is a bounded re-plan loop,
    /// slowed by the repair's back-off, accepted over a hold that nothing would ever end. A
    /// barrier landing's flatten that crashed has the same shape and reports `Adoptable` too;
    /// storage cannot tell the two apart. A staged copy below the parent's head (a release
    /// set-aside, or a landing's copy of a longer parent) stays `Unchecked`.
    fn tail_refused_of(&self, partition: PartitionId) -> Option<TailRefused> {
        if let Some(newest) = self.engine.newest_generation(partition) {
            if let Some((parent, base)) = self.engine.staging(partition, newest) {
                let head = Seq(self.engine.buffered_applied(partition, parent).0);
                let adoption = if base == head {
                    TailAdoption::Adoptable
                } else {
                    TailAdoption::Unchecked
                };
                return Some(TailRefused {
                    generation: newest,
                    head,
                    base,
                    reason: "interrupted_copy",
                    adoption,
                });
            }
        }
        self.tail_refused.get(&partition).copied()
    }

    /// #177 (option B, the lead's ruling): what a copy with no receiver and no adoption, such
    /// as one restarted while its owner is dead, holds of `partition`: the newest lineage its
    /// store keeps that is neither staged (a copy in progress, whose keys are partial) nor
    /// sealed (a newer lineage took over from it), with that lineage's applied and durable
    /// marks as the store holds them, so it never says more than the store has. No owner
    /// epoch: the store keeps none. `None` when the store keeps no such lineage.
    ///
    /// The planner counts it ([`crate::planner`]'s `choose_target`) only at the generation
    /// `partitions/` names, so a copy restored one generation behind is never promoted.
    fn restored_holding(&self, partition: PartitionId) -> Option<Holding> {
        let generation = self
            .engine
            .generations(partition)
            .into_iter()
            .rev()
            .filter(|generation| generation.0 != 0)
            .find(|generation| {
                self.engine.staging(partition, *generation).is_none()
                    && self.engine.sealed_by(partition, *generation).is_none()
            })?;
        Some(Holding {
            generation,
            owner_epoch: None,
            applied: self.engine.buffered_applied(partition, generation).0,
            durable: self.engine.durable(partition, generation).0,
            restored: self.links.os_boot_of(self.node),
        })
    }

    /// #177: clear this node's possible-loss record for `partition` when it names
    /// `generation`. No record: `Ok`, nothing written. Another generation: `INVALID_ARGUMENT`,
    /// the record kept. The clear is one synced write; logged `failover_possible_loss_acked`.
    fn ack_possible_loss(
        &mut self,
        partition: PartitionId,
        generation: Generation,
    ) -> Result<String, ApiError> {
        let standing = self.engine.possible_loss(partition).map_err(|fault| {
            ApiError::host(&format!(
                "node {}: read the possible-loss record of partition {}: {fault:?}",
                self.node.0, partition.0
            ))
        })?;
        let Some(mark) = standing else {
            return Ok(format!(
                "ack-possible-loss: partition {} has no possible-loss record on node {}; nothing \
                 to clear",
                partition.0, self.node.0
            ));
        };
        if mark.generation != generation {
            tracing::warn!(
                target: FAILOVER_TARGET,
                node = self.node.0,
                partition = partition.0,
                asked = generation.0,
                generation = mark.generation.0,
                "failover_possible_loss_ack_refused"
            );
            return Err(ApiError::new(
                ErrorKind::InvalidArgument,
                format!(
                    "partition {}'s possible-loss record on node {} is for generation {}, not \
                     {}: nothing was cleared; check that generation, then ack it by its number",
                    partition.0, self.node.0, mark.generation.0, generation.0
                ),
            ));
        }
        self.engine
            .clear_possible_loss(partition)
            .map_err(|fault| {
                ApiError::host(&format!(
                    "node {}: clear the possible-loss record of partition {}: {fault:?}; whether \
                     it was cleared is unknown (a synced write that fails may still land at the \
                     next open): read node status, then ack again",
                    self.node.0, partition.0
                ))
            })?;
        tracing::info!(
            target: FAILOVER_TARGET,
            partition = partition.0,
            generation = generation.0,
            node = self.node.0,
            "failover_possible_loss_acked"
        );
        Ok(format!(
            "ack-possible-loss: partition {} generation {} cleared on node {}",
            partition.0, generation.0, self.node.0
        ))
    }

    /// #177: at each start of this node on its store, `failover_possible_loss` once more for
    /// every possible-loss record it holds, so a reader of a restarted process's log still
    /// sees one that stands.
    fn warn_possible_losses(&self) {
        for partition in (1..=self.partition_count).map(PartitionId) {
            if let Ok(Some(loss)) = self.read_possible_loss(partition) {
                tracing::warn!(
                    target: FAILOVER_TARGET,
                    partition = partition.0,
                    copy = loss.copy.0,
                    generation = loss.generation.0,
                    applied = loss.applied,
                    reason = loss.reason.as_str(),
                    "failover_possible_loss"
                );
            }
        }
    }

    /// #177 (PR #238 review): the possible-loss record this node's store holds for
    /// `partition`, or the read's failure as text. Never "no record" for a read that failed.
    fn read_possible_loss(&self, partition: PartitionId) -> Result<Option<PossibleLoss>, String> {
        self.engine
            .possible_loss(partition)
            .map(|mark| {
                mark.map(|mark| PossibleLoss {
                    copy: self.node,
                    generation: mark.generation,
                    applied: mark.applied,
                    reason: PossibleLossReason::from_cause(mark.cause),
                })
            })
            .map_err(|fault| {
                tracing::error!(
                    node = self.node.0,
                    partition = partition.0,
                    ?fault,
                    "possible_loss_unreadable"
                );
                format!(
                    "node {}: read the possible-loss record of partition {}: {fault:?}",
                    self.node.0, partition.0
                )
            })
    }

    fn status(&self, partition: PartitionId) -> NodeStatus {
        let (possible_loss, possible_loss_error) = match self.read_possible_loss(partition) {
            Ok(mark) => (mark, None),
            Err(error) => (None, Some(error)),
        };
        let adopted = self.adopted(partition);
        let now = self.clock.now();
        // Admitting takes both halves: L1 admitting and A1 admitting. L1 alone said
        // `admits=true` on a fenced owner whose puts answered `LEASE_EXPIRED` (M9 S2b, e). A1's
        // half is its own verdict on the adopted lineage, not "holds a grant": a held grant
        // still denies past its horizon before the fence, on a revoked epoch, or before it
        // serves the partition (review F-001).
        let lineage = Lineage {
            partition,
            generation: adopted.generation,
            owner_epoch: adopted.owner_epoch,
        };
        let granted = self.authority.may_admit_at(lineage, now, &self.budgets) == Verdict::Admit;
        let authority = match &self.authority.view().state {
            AuthorityState::Unheld { .. } => "unheld".to_owned(),
            AuthorityState::Held(held) => format!("held(grant {})", held.identity().grant.0),
            AuthorityState::Fenced { reason, .. } => format!("fenced({reason:?})"),
        };
        let receiver = self.replication.receiver(self.node, partition);
        let role = if self.replication.primary(self.node, partition).is_some() {
            "primary"
        } else if receiver.is_some() {
            "secondary"
        } else {
            "none"
        };
        let holds = match receiver.filter(|_| role == "secondary") {
            Some(receiver) => {
                let lineage = receiver.lineage();
                Some(Holding {
                    generation: lineage.generation,
                    owner_epoch: Some(lineage.owner_epoch),
                    applied: receiver.buffered_applied_seq().0,
                    durable: receiver.durable_seq().0,
                    restored: None,
                })
            }
            None if adopted.generation.0 == 0 && receiver.is_none() => {
                self.restored_holding(partition)
            }
            None => (adopted.generation.0 != 0).then(|| Holding {
                generation: adopted.generation,
                owner_epoch: Some(adopted.owner_epoch),
                applied: self
                    .engine
                    .buffered_applied(partition, adopted.generation)
                    .0,
                durable: self.engine.durable(partition, adopted.generation).0,
                restored: None,
            }),
        };
        let l1 = self.l1.get(&partition).map(|l1| &l1.protection);
        NodeStatus {
            node: self.node,
            boot: self.boot,
            fault: self.fault.as_ref().map(|fault| fault.detail.clone()),
            holds,
            authority,
            fence: fence_of(self.authority.state()),
            fence_polling: self.authority.self_replace_polling(),
            replace_stopped: self.authority.self_replace_stopped(),
            recovery: self
                .recoveries
                .get(&partition)
                .map(|f1| format!("{:?}", f1.phase())),
            recovered: self
                .landed
                .iter()
                .filter(|(p, _)| *p == partition)
                .map(|(_, g)| *g)
                .max(),
            role,
            protection: l1
                .and_then(Protection::mode)
                .map(|mode| mode_name(mode).to_owned()),
            // A faulted node answers every call with its fault, so it admits nothing (S1-8).
            admits: l1.and_then(|l1| l1.admission_state(now)).map(|state| {
                state.allow
                    && granted
                    && self.fault.is_none()
                    && self.unactivated(partition).is_none()
            }),
            published: self
                .publication
                .kernel(self.node, partition)
                .map(|kernel| (kernel.published().generation, kernel.published().seq)),
            in_flight: match self
                .transaction
                .kernel(self.node, partition)
                .and_then(TxnKernel::inflight)
            {
                Some(Inflight::Dispatched { admitted, .. }) => Some(admitted.req.identity.request),
                _ => None,
            },
            waits_on: match self
                .transaction
                .kernel(self.node, partition)
                .map(TxnKernel::mode)
            {
                Some(QueueMode::Frozen {
                    cause: FreezeCause::AuthorityLost(_) | FreezeCause::UnresolvedTransaction,
                    unresolved,
                }) => *unresolved,
                _ => None,
            },
            stalled: self
                .stalled
                .get(&partition)
                .map(|(line, mode)| format!("{line} {}", self.stall_effect(partition, mode))),
            tail_refused: self.tail_refused_of(partition),
            possible_loss,
            possible_loss_error,
            needs_operator: self.needs_operator(partition),
            members_revision: self
                .links
                .net()
                .map(|net| net.members_revision())
                .filter(|revision| *revision > 0),
            reload_pending: None,
            lengths: Some(IndexLengths {
                dedup: self
                    .transaction
                    .kernel(self.node, partition)
                    .map_or(0, |kernel| kernel.dedup().len()),
                status: self
                    .publication
                    .kernel(self.node, partition)
                    .map_or(0, |kernel| kernel.status_len()),
                ladder: match self.replication.primary(self.node, partition) {
                    Some(primary) => primary.tracker().history().len(),
                    None => receiver.map_or(0, |receiver| receiver.history().len()),
                },
                published_at: self.published_at.get(&partition).map_or(0, VecDeque::len),
                dedup_cap: self
                    .transaction
                    .kernel(self.node, partition)
                    .map_or(0, |kernel| kernel.limits().dedup_cap),
                history_floor: self.newest_held(partition).map_or(0, |generation| {
                    self.engine.floor_seq(partition, generation).0
                }),
                history_bytes: self.newest_held(partition).map_or(0, |generation| {
                    let floor = self.engine.floor_seq(partition, generation);
                    self.engine.history_bytes(partition, generation, floor)
                }),
                inventory_rungs: self
                    .inventory_ladders
                    .get(&partition)
                    .map_or(0, |ladder| ladder.rungs.len()),
                block_cache_bytes: match self.engine.block_cache() {
                    Ok((_, usage)) => Some(usage),
                    Err(error) => {
                        tracing::warn!(node = self.node.0, error, "block_cache_unread");
                        None
                    }
                },
            }),
            pinned: self
                .committed
                .get(&partition)
                .map_or_else(Vec::new, |result| {
                    result.committed.pinned_config.members.clone()
                }),
            config_version: self
                .committed
                .get(&partition)
                .map(|result| result.committed.pinned_config.config_version),
            qualifying_copy: l1
                .filter(|l1| l1.mode().is_some())
                .map(Protection::qualifies_now_at_head),
            clock_bound_lost: self.clock.guard().is_some_and(ClockGuard::lost),
            committed_without: match self.without.get(&partition) {
                Some((generation, instance, note)) if *generation == adopted.generation => {
                    NoteState::Known {
                        generation: *generation,
                        instance: *instance,
                        note: note.clone(),
                    }
                }
                _ => NoteState::Unknown,
            },
        }
    }
}

/// L1 for `(ctx.partition)`, with H1's cadence (the sim's `ProtectionTable::step`).
fn step_l1(
    table: &mut BTreeMap<PartitionId, HostedL1>,
    ctx: &StepCtx<'_>,
    event: &Event,
) -> Result<Vec<Effect>, RdbError> {
    let mut hosted = table.remove(&ctx.partition).unwrap_or_default();
    // A-R297: every qualification edge L1 sees, so a pause with no `warn` before it can be
    // traced to its input (a `Lost` edge pauses at once).
    if let EventKind::Kernel(KernelEvent::QualificationChanged(edge)) = &event.kind {
        tracing::debug!(
            node = ctx.node.0,
            partition = ctx.partition.0,
            direction = ?edge.direction,
            seq = edge.at_seq.0,
            copies = ?edge.qualified_copies.iter().map(|copy| copy.0).collect::<Vec<_>>(),
            cause = ?edge.cause,
            "l1_qualification_edge"
        );
    }
    let before = hosted.protection.mode();
    let answer = hosted.protection.step(ctx, event);
    if hosted.protection == Protection::default() {
        return answer;
    }
    let after = hosted.protection.mode();
    if before != after {
        tracing::info!(
            node = ctx.node.0,
            partition = ctx.partition.0,
            from = before.map_or("inert", mode_name),
            to = after.map_or("inert", mode_name),
            input = %event_name(&event.kind),
            "protection_mode"
        );
    }
    if after.is_none() {
        hosted.next_eval = None;
    } else if answer.is_ok() && is_progress(&event.kind) {
        hosted.next_eval = Some(ctx.now);
    } else if hosted.next_eval.is_none() {
        hosted.next_eval = Some(ctx.now.plus_millis(HEALTH_EVAL_PERIOD_MILLIS));
    }
    table.insert(ctx.partition, hosted);
    answer
}

const fn is_progress(kind: &EventKind) -> bool {
    matches!(kind, EventKind::Kernel(input) if !matches!(input, KernelEvent::Recovered(_)))
}

/// A1's fences in one step, read once per step (#84 review), not once per view. A1 publishes a
/// fence's views in the fence's own step, and no other view of a partition the fence covers
/// there (`Authority::fence`), so a view of a partition these cover is the fence's. The same
/// step can publish a view of a partition no fence in it covers (`Authority::install_partitions`
/// fencing one partition and publishing another's); [`Self::covers`] leaves that view unfenced.
#[derive(Debug, Default)]
struct StepFences {
    /// The step holds a node fence: every partition's, wherever A1 sited it.
    node: bool,
    /// The partitions a partition-scoped fence in the step names.
    partitions: Vec<PartitionId>,
}

impl StepFences {
    fn of(step: &[Effect]) -> Self {
        let mut fences = Self::default();
        for effect in step.iter().filter(|e| e.from == ModuleName::Authority) {
            if let EffectKind::Kernel(KernelEffect::Authority(AuthorityEffect::Fence {
                scope,
                ..
            })) = &effect.kind
            {
                match scope {
                    FenceScope::Node => fences.node = true,
                    FenceScope::Partition(partition) => fences.partitions.push(*partition),
                }
            }
        }
        fences
    }

    /// Whether the step fenced `partition`: a node fence, or one scoped to it.
    fn covers(&self, partition: PartitionId) -> bool {
        self.node || self.partitions.contains(&partition)
    }
}

/// [`NodeStatus::fence`] for `state`: the reason only while `Fenced`. Not
/// [`AuthorityState::fence_reason`], which also answers `last_fence` while `Unheld`, as during a
/// self-replace's re-acquisition (walk 8d).
const fn fence_of(state: &AuthorityState) -> Option<DenyReason> {
    match state {
        AuthorityState::Fenced { reason, .. } => Some(*reason),
        AuthorityState::Unheld { .. } | AuthorityState::Held(_) => None,
    }
}

const fn mode_name(mode: Mode) -> &'static str {
    match mode {
        Mode::Healthy => "healthy",
        Mode::Warn => "warn",
        Mode::Paused => "paused",
        Mode::Reprotecting { .. } => "reprotecting",
    }
}

/// A barrier's generation-changed answer. Unlike a write's it proves nothing about the record
/// (`no_mutation: false`), and the caller's next step waits for the recovery (design 5.6).
fn barrier_generation_changed(expected: Generation, current: Generation) -> ApiError {
    let mut error = ApiError::from_kernel(&RdbError::GenerationChanged { expected, current });
    error.retry = rdb_core::RetryRule::RetryAfterRecovery;
    error.no_mutation = false;
    error
}

fn holder_of(members: &[rdb_core::contracts::membership::Member], copy: CopyId) -> Option<NodeId> {
    members
        .iter()
        .find(|member| member.copy == copy)
        .map(|member| member.node)
}

/// The regular secondaries among `members`: the copies outside a `ReadOnly` commit's barrier
/// that M3's repair re-plans. A shadow is never one: L1 never counts it, and
/// [`Host::shadow_duty`] promotes it.
/// M11: the copy id a move pins node `node` under, as `admin::members` numbers nodes 1 to 3:
/// node n holds copy n - 1. `None` for node 0 or past `u8`.
fn move_copy_id(node: NodeId) -> Option<CopyId> {
    node.0
        .checked_sub(1)
        .and_then(|copy| u8::try_from(copy).ok())
        .map(CopyId)
}

/// `members` as `node role` words, for a refusal.
fn member_list(members: &[Member]) -> String {
    members
        .iter()
        .map(|member| format!("{} {:?}", member.node.0, member.role))
        .collect::<Vec<_>>()
        .join(", ")
}

fn regular_secondaries(members: &[Member]) -> Vec<NodeId> {
    members
        .iter()
        .filter(|member| member.role == ReplicaRole::RegularSecondary)
        .map(|member| member.node)
        .collect()
}

/// A-R383 as critic-bb rules it (A-R426 M8): whether F1's pinned rebuild of generation `pinned`
/// holds a `ReadOnly` commit's repair back. Not pinned: never. Pinned with no stall F1 reported
/// for that generation (`latest`, the copies its latest `RebuildStalled` step named): always,
/// the rebuild may still finish. Pinned and stalled: while a node in `answered` holds one of
/// the stalled copies, since an answering copy can still prove the point. A stalled copy that
/// does not answer (dead, half-open) holds nothing: at cutoff 0 the pin is set on every commit,
/// so it would otherwise keep the partition `ReadOnly` for good. The caller leaves out of
/// `answered` a copy that cannot prove it either: one whose tail is adoptable (#105) or above the
/// pinned cutoff (#106).
fn rebuild_holds_repair(
    pinned: Option<Generation>,
    latest: Option<&(Generation, BTreeSet<CopyId>)>,
    answered: &[NodeId],
    members: &[Member],
) -> bool {
    let Some(generation) = pinned else {
        return false;
    };
    let Some((_, stalled)) = latest.filter(|(at, _)| *at == generation) else {
        return true;
    };
    answered.iter().any(|node| {
        members
            .iter()
            .any(|member| member.node == *node && stalled.contains(&member.copy))
    })
}

/// Whether a rebuild check that found F1 unpinned stays quiet. K1 ruling, condition 6: a
/// rebuild that never pinned while L1 admits writes is not a stall anyone waits on. A
/// `ReadOnly` commit takes no write whatever L1 says, so it is never quiet (A-R319, W5's probe:
/// a read-only promote whose L1 had resumed was silent).
fn rebuild_quiet(mode: &PartitionMode, admits: Option<bool>) -> bool {
    *mode != PartitionMode::ReadOnly && admits == Some(true)
}

/// Why a watched rebuild is not pinned: the stall line's tail after `phase=`. F1 still
/// `Committed` set up no rebuild at all: a `ReadOnly` commit whose second copy was not a source
/// (D8, A-R337 item 3). "Never pinned" would send a reader looking for a rebuild that never
/// existed, and no catch-up was ever needed, so `host_catch_up` is left out (critic-d8r A4).
fn unpinned_cause(phase: Option<&RecoveryPhase>) -> &'static str {
    match phase {
        Some(RecoveryPhase::Committed) => ": F1 set up no rebuild",
        _ => " host_catch_up=unsupported: F1 never pinned its rebuild",
    }
}

/// Whether a plan run by `owner` may leave `holder` out of `members`, with how many copies it
/// would keep. Never the owner's own copy, and never fewer than two copies: spec §8.3 has no
/// one-copy fallback (M10 S2 part (b), A-R290).
fn drop_target(
    members: &[Member],
    holder: Option<NodeId>,
    owner: NodeId,
) -> (Result<NodeId, &'static str>, usize) {
    let kept = members
        .iter()
        .filter(|member| member.role != ReplicaRole::Shadow && Some(member.node) != holder)
        .count();
    let target = match holder.filter(|node| members.iter().any(|member| member.node == *node)) {
        None => Err("the copy is not in the pinned configuration"),
        Some(node) if node == owner => Err("the copy is this node's own"),
        Some(_) if kept < 2 => Err("a plan keeps at least two copies"),
        Some(node) => Ok(node),
    };
    (target, kept)
}

/// The member of `members` (the commit's) that F1's block on `replan` names, which
/// [`Host::rejoin_blocked`] leaves out (ruling A-R316). `None` for a plan that already leaves
/// one out: it is retried as it is, since leaving out another from the commit's members would
/// put the first one back.
fn block_leaves_out(reason: &BlockReason, replan: Replan, members: &[Member]) -> Option<NodeId> {
    if replan.drop.is_some() {
        return None;
    }
    let rejoiner = replan.rejoiner.and_then(|rejoiner| {
        members
            .iter()
            .find(|member| member.node == rejoiner)
            .map(|member| member.copy)
    });
    named_by_block(reason, rejoiner).and_then(|copy| holder_of(members, copy))
}

/// The copy F1's block names: the rejoiner's copy when the barrier misses it, else the one
/// copy the barrier misses. `None` for a barrier missing several copies, none of them the
/// rejoiner's, and for every other reason (`CasContention`, `OvertakenByPeer`,
/// `ControlUnknown`, ...): those name no copy, so the plan is retried with the same members.
fn named_by_block(reason: &BlockReason, rejoiner: Option<CopyId>) -> Option<CopyId> {
    let BlockReason::BarrierIncomplete { missing } = reason else {
        return None;
    };
    match rejoiner.filter(|copy| missing.contains(copy)) {
        Some(copy) => Some(copy),
        None if missing.len() == 1 => Some(missing[0]),
        None => None,
    }
}

/// Whether `node` holds a copy the committed barrier names (the sim's `in_barrier`).
fn in_barrier(result: &RecoveryResult, node: NodeId) -> bool {
    result
        .committed
        .pinned_config
        .members
        .iter()
        .find(|member| member.node == node)
        .is_some_and(|member| result.barrier.required().contains(&member.copy))
}

fn unsupported(node: NodeId, kind: &str) -> Fault {
    tracing::error!(node = node.0, kind, "host_unsupported");
    format!("host_unsupported: {kind}").into()
}

/// #87: the feed refusal of a copy that holds no current copy of `partition`: left out of the
/// generation `partitions/{p}` names, or never a member. `UNAVAILABLE`, as ADR-rdb-0020 names a
/// copy that cannot serve, with rule `Definitive`: this copy answers the same until it is a
/// member again, so the caller switches source ([`FEED_OTHER_COPY_STEP`]) rather than retrying.
fn feed_no_copy(node: NodeId, partition: PartitionId, why: &str) -> ApiError {
    tracing::info!(
        node = node.0,
        partition = partition.0,
        why,
        "feed_no_current_copy"
    );
    let mut error = ApiError::new(
        ErrorKind::Unavailable,
        format!(
            "node {} holds no current copy of partition {}: {why}; next: {FEED_OTHER_COPY_STEP}",
            node.0, partition.0
        ),
    );
    error.retry = rdb_core::RetryRule::Definitive;
    error.no_mutation = true;
    error
}

/// #87 review r1: stored damage a feed read met, as the node's fault: `CORRUPT_HISTORY`. A feed
/// call answered with it hears [`Fault::feed_error`], which adds the feed's step
/// ([`FEED_HISTORY_STEP`]); a put or a get hears [`Fault::error`] without it (review r2), and
/// with the owner-fault step (review r4). `detail` names the offending sequence positions,
/// never a digest: it becomes [`NodeStatus::fault`], which any authenticated app may read until
/// #154 (#170 review r6/r7).
fn feed_damage(detail: String) -> Fault {
    Fault {
        damage: Some(ErrorKind::CorruptHistory),
        detail,
    }
}

/// #87 review r1: a storage fault a feed read met. `Corrupt` is stored damage
/// ([`feed_damage`]); any other is a generic host fault, as before.
fn feed_storage_fault(what: String, fault: StorageFault) -> Fault {
    if fault == StorageFault::Corrupt {
        feed_damage(format!("{what}: {fault:?}"))
    } else {
        Fault::from(format!("{what}: {fault:?}"))
    }
}

/// Tell a call's waiter, now, that the node faults on `fault`, as `set_fault` tells every
/// pending call; dropped unanswered, the waiter would read it as a timeout (F-001). Returns
/// `fault`, for the node. `owner_views` is revoked first, as `set_fault` does, so a waiter that
/// reads the fault and then asks `still_owner` reads false (#84 review).
fn fail_waiter(owner_views: &OwnerViews, reply: &Sender<Answer>, fault: impl Into<Fault>) -> Fault {
    owner_views.revoke();
    let fault = fault.into();
    let _ = reply.send(Answer::Error {
        error: fault.error(),
        request: None,
    });
    fault
}

/// A value compile's refusal for the object at `root`, as the caller's error (§5.4 for documents,
/// S0's subset).
fn compile_error(root: &RootKey, error: &ValueError) -> ApiError {
    match error {
        // M9 S6: a clear of an object that reads back cleanly.
        ValueError::Apply(ApplyError::NotDamaged | ApplyError::OnlyChunks) => {
            ApiError::new(ErrorKind::ConditionFailed, error.to_string())
        }
        // M9 S6 (ADR-rdb-0012 §12): a newer build's record is valid, not damage, for every read,
        // write and clear. Ahead of `CORRUPT_BLOB`, which also matches a chunk that does not open.
        ValueError::Corrupt(corrupt) if corrupt.is_newer_build() => ApiError::new(
            ErrorKind::IncompatibleVersion,
            format!("written by a newer build: {corrupt}; open the folder with the newer build"),
        ),
        ValueError::Apply(
            ApplyError::VersionConflict { .. }
            | ApplyError::ObjectAbsent
            | ApplyError::ElementAbsent
            | ApplyError::ElementExists,
        ) => ApiError::new(ErrorKind::ConditionFailed, error.to_string()),
        // S4b (A-R114 Q2): other bytes under a stored chunk's upload and index.
        ValueError::Apply(ApplyError::ChunkConflict { .. }) => {
            ApiError::new(ErrorKind::UploadChunkConflict, error.to_string())
        }
        ValueError::Apply(_) => ApiError::new(ErrorKind::InvalidArgument, error.to_string()),
        // These four only: a blob root that is not a v1 manifest, or a chunk that does not
        // open, is not stored, or is not the one the manifest names. A blob root whose envelope
        // does not open is `Corrupt::Envelope`, so CORRUPT_HISTORY, as for any object.
        ValueError::Corrupt(
            Corrupt::Manifest(_)
            | Corrupt::Chunk { .. }
            | Corrupt::ChunkMismatch { .. }
            | Corrupt::ChunkMissing { .. },
        ) => ApiError::new(ErrorKind::CorruptBlob, error.to_string()),
        // The caller's own object and element key, never a log's (#59, A-R230).
        ValueError::Corrupt(corrupt) => match rdb_value::keys::parse(root.as_bytes()) {
            Ok(parsed) => crate::db::error::corrupt_history(&parsed.object_id, corrupt),
            Err(_) => crate::db::error::corrupt_history(root.as_bytes(), corrupt),
        },
    }
}

/// C-2 (M9 S6): a clear answers "nothing to clear", "not damaged" or "only chunks" only when the
/// view it read is published: its position at or below P1's published position, in the view's
/// generation. Above it, a write is applied and not yet published, so what the clear read may
/// still be lost: that is `UNKNOWN_OUTCOME`, nothing sent. For "nothing to clear" that write may
/// be an earlier clear, the one to ask about; the object may never have been written at all. For
/// "not damaged" it may be a repair (review R-2). `claim` names the answer, `then` what to do.
fn view_published(
    view: &RocksSnapshot,
    published: Option<(Generation, Seq)>,
    claim: &str,
    then: &str,
) -> Result<(), ApiError> {
    match published {
        Some((generation, seq)) if generation == view.generation() && view.at() <= seq => Ok(()),
        _ => {
            let through = match published {
                Some((generation, seq)) if generation == view.generation() => {
                    format!("published only through seq {}", seq.0)
                }
                Some((generation, seq)) => format!(
                    "published through seq {} of generation {}, not generation {}",
                    seq.0,
                    generation.0,
                    view.generation().0
                ),
                None => "nothing published yet".to_owned(),
            };
            Err(ApiError::new(
                ErrorKind::UnknownOutcome,
                format!("{claim} at seq {}, {through}; {then}", view.at().0),
            ))
        }
    }
}

/// D9: the `key_hex` a damage line names the object by: its id's, or the whole root key's
/// when the root does not parse, with the parse fault, which names no bytes. The hex is
/// `config_core::key_hex` (ADR-0013: lowercase, at most the first 32 bytes, never the text).
fn object_key_hex(root: &RootKey) -> (String, Option<String>) {
    match rdb_value::keys::parse(root.as_bytes()) {
        Ok(parsed) => (config_core::key_hex(&parsed.object_id), None),
        Err(fault) => (
            config_core::key_hex(root.as_bytes()),
            Some(fault.to_string()),
        ),
    }
}

/// D9b: the code a damage line names stored damage by, never its `Display`, which for a map
/// entry quotes the app's key (`Corrupt::Entry`). Exhaustive on purpose: a new variant is a
/// compile error here, not a line that quietly falls back to the text.
fn damage_code(corrupt: &Corrupt) -> &'static str {
    match corrupt {
        // The element's own fault; its key never reaches a log (#59, A-R230).
        Corrupt::Element { error, .. } => damage_code(error),
        Corrupt::Envelope(_) => "envelope",
        Corrupt::Codec(_) => "codec",
        Corrupt::VersionWithoutValue => "version_without_value",
        Corrupt::Key(_) => "key",
        Corrupt::Root(_) => "root",
        Corrupt::ListRoot(_) => "list_root",
        Corrupt::UnknownKeyProfile(_) => "unknown_key_profile",
        Corrupt::UnknownSub(_) => "unknown_sub",
        Corrupt::Entry { .. } => "entry",
        Corrupt::EntryNotDocument { .. } => "entry_not_document",
        Corrupt::ItemNotDocument { .. } => "item_not_document",
        Corrupt::ListRecordAtRoot { .. } => "list_record_at_root",
        Corrupt::SetMemberHasValue { .. } => "set_member_has_value",
        Corrupt::ElementNewerThanRoot { .. } => "element_newer_than_root",
        Corrupt::OrphanElement => "orphan_element",
        Corrupt::CountMismatch { .. } => "count_mismatch",
        Corrupt::Manifest(_) => "manifest",
        Corrupt::Chunk { .. } => "chunk",
        Corrupt::ChunkMissing { .. } => "chunk_missing",
        Corrupt::Block { .. } => "block",
        Corrupt::ItemMissing { .. } => "item_missing",
        Corrupt::ChunkMismatch { .. } => "chunk_mismatch",
    }
}

/// One warn line per clear batch compiled (M9 S6): what it deletes and the damage that proved
/// it. `root` is `deleted` in the batch that empties the object, `guarded` while it is kept,
/// and `absent` when there is none. No record bytes are logged.
fn log_clear(node: NodeId, identity: RequestIdentity, root: &RootKey, cleared: &Cleared) {
    let compiled = &cleared.compiled;
    let root_word = if compiled
        .mutations
        .iter()
        .any(|m| matches!(m, Mutation::Delete { key, .. } if key.as_ref() == root.as_bytes()))
    {
        "deleted"
    } else if compiled
        .conditions
        .iter()
        .any(|c| matches!(c, Condition::Absent { key } if key.as_ref() == root.as_bytes()))
    {
        "absent"
    } else {
        "guarded"
    };
    let (key_hex, root_unparsed) = object_key_hex(root);
    tracing::warn!(
        node = node.0,
        client = identity.client.0,
        request = identity.request.0,
        key_hex = %key_hex,
        root_unparsed = root_unparsed.as_deref(),
        deletes = compiled.mutations.len(),
        faulting = cleared.faulting,
        root = root_word,
        damage = damage_code(&cleared.damage),
        "clear_compiled"
    );
}

/// C-3: a publish whose blob is already at the root answers unchanged only when that root is
/// published: its version at or below P1's published position, in the step view's generation.
/// Above it, the root was applied and not yet published, so it may still be lost: that is
/// `UNKNOWN_OUTCOME`, nothing sent, and the publish that wrote it is the one to ask about.
fn already_published(
    view: &RocksSnapshot,
    root: &RootKey,
    published: Option<(Generation, Seq)>,
) -> Result<(), ApiError> {
    let version = view.version(Namespace::User, root.as_bytes());
    match (version, published) {
        (Some(version), Some((generation, seq)))
            if generation == view.generation() && version <= seq.0 =>
        {
            Ok(())
        }
        _ => {
            let at = version.map_or_else(|| "-".to_owned(), |v| v.to_string());
            let through = match published {
                Some((generation, seq)) if generation == view.generation() => {
                    format!("published only through seq {}", seq.0)
                }
                Some((generation, seq)) => format!(
                    "published through seq {} of generation {}, not generation {}",
                    seq.0,
                    generation.0,
                    view.generation().0
                ),
                None => "nothing published yet".to_owned(),
            };
            Err(ApiError::new(
                ErrorKind::UnknownOutcome,
                format!(
                    "the blob is at version {at}, {through}; ask the status of the publish that \
                     wrote it"
                ),
            ))
        }
    }
}

/// Where `Look::Items` starts: `at` itself, or for `-k` the list's count in `view` less k. Below 0
/// is the caller's `INVALID_ARGUMENT`; the outer error is reading the list root.
fn items_start(
    view: &RocksSnapshot,
    root: &RootKey,
    at: i64,
) -> Result<Result<Start, ApiError>, ValueError> {
    if let Ok(position) = u64::try_from(at) {
        return Ok(Ok(Start::Position(position)));
    }
    let count = rdb_value::list::list(view, root)?
        .ok_or(ApplyError::ObjectAbsent)?
        .count;
    Ok(resolve_position(at, count)
        .map(Start::Position)
        .ok_or_else(|| {
            ApiError::invalid(format!("position {at} is not inside the list of {count}"))
        }))
}

/// Compile `edits` against the list at `root` in `view`. Each position is resolved against the
/// list's count in the same view, carried through the edits (A-R116). A create starts at 0 and
/// makes an ordinary list with the default block size. The guard is checked first: when a
/// position, or reading the count, is refused, the edits are compiled empty, so a stale or
/// missing list answers `CONDITION_FAILED` whatever its positions say.
fn list_compile(
    view: &RocksSnapshot,
    root: &RootKey,
    expected: Expected,
    edits: &[ListEdit],
) -> Result<Compiled, ApiError> {
    let compile = |ops: &[ListOp]| {
        match expected {
            Expected::Absent => {
                rdb_value::list::create_list(view, root, false, DEFAULT_BLOCK_MAX, ops)
            }
            Expected::Version(_) => {
                rdb_value::list::compile_list(view, root, expected, DEFAULT_BLOCK_MAX, ops)
            }
        }
        .map(|compiled| compiled.compiled().clone())
        .map_err(|e| compile_error(root, &e))
    };
    let count = match expected {
        Expected::Absent => Ok(0),
        // No root: the compile below refuses it (`ObjectAbsent`); 0 resolves nothing wrongly,
        // because that refusal comes first.
        Expected::Version(_) => rdb_value::list::list(view, root)
            .map(|found| found.map_or(0, |list| list.count))
            .map_err(|e| compile_error(root, &e)),
    };
    match count.and_then(|count| resolve_edits(edits, count)) {
        Ok(ops) => compile(&ops),
        Err(refused) => {
            compile(&[])?;
            Err(refused)
        }
    }
}

/// `edits` as `ListOp`s against a list of `count` items: `-k` is `count - k`, and the count
/// moves as the edits do (push and insert +1, remove -1). A position outside the list as the
/// earlier edits left it is `INVALID_ARGUMENT`, named by its edit and as it was written.
fn resolve_edits(edits: &[ListEdit], mut count: u64) -> Result<Vec<ListOp>, ApiError> {
    let mut ops = Vec::with_capacity(edits.len());
    for (index, edit) in edits.iter().enumerate() {
        // An insert may name the end; every other position names an item.
        let at = |at: i64, end_ok: bool| {
            let len = count + u64::from(end_ok);
            resolve_position(at, count)
                .filter(|position| *position < len)
                .ok_or_else(|| {
                    ApiError::invalid(format!(
                        "edit {index}: position {at} is not inside the list of {count}"
                    ))
                })
        };
        ops.push(match edit {
            ListEdit::Push(value) => {
                count += 1;
                ListOp::Push(value.clone())
            }
            ListEdit::Insert {
                at: position,
                value,
            } => {
                let at = at(*position, true)?;
                count += 1;
                ListOp::Insert {
                    at,
                    value: value.clone(),
                }
            }
            ListEdit::Remove { at: position } => {
                let at = at(*position, false)?;
                count -= 1;
                ListOp::Remove { at }
            }
            ListEdit::Replace {
                at: position,
                value,
            } => ListOp::Replace {
                at: at(*position, false)?,
                value: value.clone(),
            },
            ListEdit::Move { from, to } => ListOp::Move {
                from: at(*from, false)?,
                to: at(*to, false)?,
            },
        });
    }
    Ok(ops)
}

/// `at` against a list of `count` items: itself when not negative, `count - k` for `-k`, and
/// `None` below 0.
fn resolve_position(at: i64, count: u64) -> Option<u64> {
    if at < 0 {
        count.checked_sub(at.unsigned_abs())
    } else {
        u64::try_from(at).ok()
    }
}

/// What a node reads for a routed `FenceProven` before F1 sees it (A-R446).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FenceFacts {
    /// `partitions/1` as read.
    pub record: PartitionRecord,
    /// The owner boot its root names.
    pub owner_boot: BootId,
    /// Its `mod_revision`.
    pub mod_revision: Revision,
    /// `grants/{record.owner}`, read after it; `None` when absent.
    pub grant: Option<GrantRecord>,
    /// The bytes at `operations/{tag + proof.control_revision}`, read last: the plan the
    /// promote that fenced at that revision stored (A-R447); `None` when absent.
    pub plan: Option<Bytes>,
}

/// A-R446 (review of PR #63, option (b)): whether a routed `FenceProven` is true of the control
/// records this node read for it. `Err` names the first check that failed, and why. F1 checks
/// only the proof's lineage and its floor, and the commit CAS compares only
/// `control_revision`, so without this a node would commit over a live grant on a proof an app
/// made up.
///
/// Why check-then-CAS is sound (ruling A-R446a): no node admits while `partitions/1` is
/// `Fencing` and its owner's grant is frozen with `prior_grant_id` and that grant's expiry is
/// proven past. Only the record's owner can admit (`partition::classify`). It admits on its
/// grant alone, whatever the lifecycle (`Authority::may_admit_at`), so `Fencing` by itself is not
/// enough: checks 2, 5 and 6 are one unit. A frozen grant does not thaw: `grant::self_replace`
/// answers `Never` on `frozen`, and `grant::clear_verdict` refuses a frozen record (guard 1). It
/// can be deleted after this check, though (#172): the failover planner's clear deletes the
/// frozen grant of a gone boot whose partitions all read `Serving`, and a promote's `Fencing`
/// can land after that read, so the node's new boot may heal the partition after this node
/// bound the proof. The grant's absence does not keep one owner then; the partition compare
/// does. The heal's commit and this node's F1 commit are both CASes on `partitions/{p}` at
/// `control_revision`, and only one applies. When the heal's loses, the owner's recovery
/// blocks; when this node's loses, its promote ends `Superseded` naming the owner. The one
/// refusal that can be wrong is this node's clock view lagging the promoter's; the host then
/// reads and checks once more ([`fence_recheck_millis`]).
///
/// 0. the proof is for the partition it was routed to (critic-63 A1: F1 is given it there);
/// 1. `partitions/1` is the proof's partition, at `control_revision`;
/// 2. it is `Fencing`;
/// 3. its generation and owner epoch are the proof's prior ones;
/// 4. its root's owner boot is the proof's prior boot;
/// 5. `grants/{owner}` is present, frozen, and the proof's prior grant;
/// 6. the revocation is `ExpiryProven` (a routed `DurableDrain` is refused: only local paths
///    send one), and this node's own clock view proves that grant's expiry past;
/// 7. last (A-R447, issue #70), the promote that fenced at `control_revision` stored its plan
///    at `operations/` (`plan_absent`), and it reads as one exactly (`plan_unreadable`).
///
/// `Ok` is that stored plan: the only plan the host gives F1 with a routed fence. A routed
/// `Plan` is never pushed, so an app with only the link cert cannot choose the members, roles
/// or boots a promote commits. This is about a promote only: a copy move or a rebuild does
/// change the members, sent by an admin app over its link alone (A-R479). The record is
/// created once and never rewritten, and the commit CAS at `control_revision` pins the key it
/// was read at.
pub(crate) fn bind_routed_fence(
    routed: PartitionId,
    proof: &FencingProof,
    facts: Result<FenceFacts, String>,
    now: Tick,
    budgets: &Budgets,
) -> Result<(RecoveryPlan, Option<PossibleLossReason>), (&'static str, String)> {
    if routed != proof.partition {
        return Err((
            "partition",
            format!(
                "routed to partition {}, the proof is for partition {}",
                routed.0, proof.partition.0
            ),
        ));
    }
    let facts = facts.map_err(|error| ("control_read_failed", error))?;
    let record = &facts.record;
    if record.partition != proof.partition || facts.mod_revision != proof.control_revision {
        return Err((
            "revision",
            format!(
                "partitions/{} is at revision {}, the proof is for partitions/{} at {}",
                record.partition.0,
                facts.mod_revision.0,
                proof.partition.0,
                proof.control_revision.0
            ),
        ));
    }
    if record.lifecycle != PartitionLifecycle::Fencing {
        return Err(("not_fencing", format!("lifecycle {:?}", record.lifecycle)));
    }
    if (record.generation, record.owner_epoch) != (proof.prior_generation, proof.prior_owner_epoch)
    {
        return Err((
            "lineage",
            format!(
                "record at generation {} epoch {}, proof at {} epoch {}",
                record.generation.0,
                record.owner_epoch.0,
                proof.prior_generation.0,
                proof.prior_owner_epoch.0
            ),
        ));
    }
    if facts.owner_boot != proof.prior_boot_id {
        return Err((
            "owner_boot",
            format!(
                "record names boot {}, proof boot {}",
                facts.owner_boot.0, proof.prior_boot_id.0
            ),
        ));
    }
    let grant = match facts.grant {
        Some(grant) if grant.frozen && grant.grant == proof.prior_grant_id => grant,
        Some(grant) => {
            return Err((
                "grant",
                format!(
                    "grants/{} holds grant {} frozen={}, proof grant {}",
                    record.owner.0, grant.grant.0, grant.frozen, proof.prior_grant_id.0
                ),
            ))
        }
        None => return Err(("grant", format!("grants/{} is absent", record.owner.0))),
    };
    if !matches!(proof.revocation, Revocation::ExpiryProven { .. }) {
        return Err(("revocation", format!("{:?}", proof.revocation)));
    }
    let mut view = ClockView::new();
    view.accept(HostClock::control_time(now, budgets));
    if expiry_proven(&view, grant.expiry_utc_ms, now, budgets).is_none() {
        return Err((
            "expiry_not_proven",
            format!(
                "grants/{} expires at {}, now {}",
                record.owner.0, grant.expiry_utc_ms, now.0
            ),
        ));
    }
    let Some(stored) = facts.plan else {
        return Err((
            "plan_absent",
            format!(
                "no plan stored for the promote that fenced at revision {}",
                proof.control_revision.0
            ),
        ));
    };
    crate::admin::decode_promote_plan_with(&stored).map_err(|error| ("plan_unreadable", error))
}

/// A-R446b (critic-63 M2): how long to wait before reading and checking a routed fence once
/// more, when [`bind_routed_fence`] refused it only because this node's clock does not yet prove
/// `expiry_utc_ms` past. Two clocks each within ε of the authority can differ by 2ε, so a node
/// short by at most 2ε waits until its own clock would prove it: `Some(ms)`. Short by more, the
/// fence is early on any clock in bound: `None`, refused for good. ε and δ are the ones
/// [`bind_routed_fence`] uses: `HostClock::control_time`'s fresh sample, error
/// `clock_error_millis`, plus `dispatch_margin_millis`.
pub(crate) fn fence_recheck_millis(
    expiry_utc_ms: i64,
    now: Tick,
    budgets: &Budgets,
) -> Option<u64> {
    let epsilon = i64::try_from(budgets.clock_error_millis).ok()?;
    let delta = i64::try_from(budgets.dispatch_margin_millis).ok()?;
    let now = i64::try_from(now.0).ok()?;
    // `expiry_proven` holds once now > expiry + ε + δ.
    let short = expiry_utc_ms
        .saturating_add(epsilon)
        .saturating_add(delta)
        .saturating_add(1)
        .saturating_sub(now);
    (short > 0 && short <= epsilon.saturating_mul(2)).then_some(short.unsigned_abs())
}

fn millis(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX)
}

/// A letter's kind, for [`Host::slow_step`]: never its contents.
const fn msg_name(msg: &Msg) -> &'static str {
    match msg {
        Msg::Control { .. } => "control",
        Msg::Fault { .. } => "fault",
        Msg::Activated { .. } => "activated",
        Msg::OwnerLearned { .. } => "owner_learned",
        Msg::FeedRead { .. } => "feed_read",
        Msg::FenceBound { .. } => "fence_bound",
        Msg::ReplanNote { .. } => "replan_note",
        Msg::HealLeftOut { .. } => "heal_left_out",
        Msg::Inject { .. } => "inject",
        Msg::Frame { .. } => "frame",
        Msg::PeerAsk { .. } => "peer_ask",
        Msg::CatchUp { .. } => "catch_up",
        Msg::Restore { .. } => "restore",
        Msg::Routed { .. } => "routed",
        Msg::DurableProved { .. } => "durable_proved",
        Msg::SnapshotOffer(_) => "snapshot_offer",
        Msg::SnapshotPull(_) => "snapshot_pull",
        Msg::SnapshotChunk(_) => "snapshot_chunk",
        Msg::SnapshotOfferRefused(_) => "snapshot_offer_refused",
        Msg::Answered { .. } => "answered",
        Msg::Landed { .. } => "landed",
        Msg::Client(_) => "client",
        Msg::FencedClient(..) => "fenced_client",
        Msg::Inspect { .. } | Msg::InspectPeer { .. } => "inspect",
        Msg::BootReplan { .. } => "boot_replan",
        Msg::PossibleLossOf { .. } => "possible_loss_of",
        Msg::PeerBooted { .. } => "peer_booted",
        #[cfg(debug_assertions)]
        Msg::Damage { .. } => "damage",
        #[cfg(debug_assertions)]
        Msg::DropHistory { .. } => "drop_history",
        #[cfg(debug_assertions)]
        Msg::Fork { .. } => "fork",
        #[cfg(debug_assertions)]
        Msg::TrimHistory { .. } => "trim_history",
        Msg::Rebuild { .. } => "rebuild",
        Msg::Synced(_) => "synced",
        #[cfg(test)]
        Msg::Stall(_) => "stall",
        Msg::Subscribe(_) => "subscribe",
        Msg::Stop => "stop",
    }
}

/// Milliseconds from `at` to `horizon`: positive while it is ahead, 0 at the last tick a view
/// still admits, negative past it.
fn margin_ms(horizon: Tick, at: Tick) -> i64 {
    let ahead = i128::from(horizon.0) - i128::from(at.0);
    i64::try_from(ahead).unwrap_or(if ahead < 0 { i64::MIN } else { i64::MAX })
}

/// What `look` sees of the object at `root` in `view`, the view P1 just answered from (or, for
/// `get --previous`, the kept view P1 handed out). A refusal of the read itself, such as
/// another kind's look (`KindMismatch`), is the caller's error. The outer error faults the
/// node: the view cannot back the answer P1 gave.
fn object_answer(
    node: NodeId,
    view: &RocksSnapshot,
    root: &RootKey,
    look: &Look,
    outcome: ReadServiceOutcome,
) -> Result<Answer, Fault> {
    let answer = object_answer_unchecked(node, view, root, look, outcome);
    view_whole(view, "read")?;
    answer
}

/// A view read that met a storage fault answered `None` or a short page, which is never an
/// answer (A-R164): checked after every read through a view and before anything the read
/// produced is sent. A fault fails the node through its `Err` path; what the read produced is
/// dropped, and every waiter is answered with the error. A `Corrupt` read is stored damage,
/// `CORRUPT_HISTORY` (A-R178): storage names no blob, so never `CORRUPT_BLOB`.
fn view_whole(view: &RocksSnapshot, what: &str) -> Result<(), Fault> {
    view.fault().map_or(Ok(()), |fault| {
        Err(Fault {
            damage: (fault == StorageFault::Corrupt).then_some(ErrorKind::CorruptHistory),
            detail: format!(
                "{what}: storage read fault {fault:?} in the view of generation {} at seq {}",
                view.generation().0,
                view.at().0
            ),
        })
    })
}

fn object_answer_unchecked(
    node: NodeId,
    view: &RocksSnapshot,
    root: &RootKey,
    look: &Look,
    outcome: ReadServiceOutcome,
) -> Result<Answer, Fault> {
    let (generation, at) = (view.generation(), view.at());
    // A range read's upload, from the manifest it opened, for a damaged chunk's log (A-R132).
    let mut upload = None;
    let seen = match look {
        Look::Doc => rdb_value::read(view, root).map(|found| found.map_or(Seen::Absent, Seen::Doc)),
        Look::Members { after, limit } => {
            rdb_value::collection::members(view, root, after.as_ref(), *limit).map(Seen::Members)
        }
        Look::Items { at: from, limit } => match items_start(view, root, *from) {
            Ok(Ok(start)) => rdb_value::list::items(view, root, start, *limit).map(Seen::Items),
            Ok(Err(refused)) => {
                return Ok(Answer::Error {
                    error: refused,
                    request: None,
                })
            }
            Err(error) => Err(error),
        },
        Look::ItemsAfter { token, limit } => {
            match rdb_value::list::items(view, root, Start::Token(*token), *limit) {
                // The list moved on since the token: restart the read (C-2). The kernel's kind
                // and retry rule, with the reason `rdb_value` gave.
                Err(ValueError::Apply(
                    reason @ (ApplyError::GenerationChanged { .. }
                    | ApplyError::VersionConflict { .. }),
                )) => {
                    let mut stale = ApiError::from_kernel(&RdbError::StaleContinuation);
                    stale.detail = reason.to_string();
                    return Ok(Answer::Error {
                        error: stale,
                        request: None,
                    });
                }
                read => read.map(Seen::Items),
            }
        }
        Look::List { .. }
        | Look::Versions { .. }
        | Look::Values { .. }
        | Look::VersionsOf { .. } => {
            return Err(Fault::from(
                "a list is answered from the read reply, never as one object".to_owned(),
            ))
        }
        Look::Range { offset, len } => rdb_value::blob::read_blob(view, root).and_then(|blob| {
            let blob = blob.ok_or(ApplyError::ObjectAbsent)?;
            upload = Some(blob.manifest.upload);
            rdb_value::blob::read_range(view, root, *offset, *len)
                .map(|bytes| Seen::Range { blob, bytes })
        }),
    };
    Ok(match seen {
        // P1 found a root record, so the view holds one: its absence here is not an answer (A-4).
        Err(ValueError::Apply(ApplyError::ObjectAbsent)) => {
            return Err(Fault::from(format!(
                "the read view holds no root record for an object P1 answered as present ({look:?})"
            )));
        }
        Ok(seen) => Answer::Read {
            outcome,
            seen,
            generation,
            at,
            recovery_mode: false,
        },
        Err(error) => {
            let chunk = upload.zip(damaged_chunk(&error));
            let damage = match &error {
                ValueError::Corrupt(corrupt) => Some(damage_code(corrupt)),
                ValueError::Apply(_) => None,
            };
            let error = compile_error(root, &error);
            log_stored_damage(node, root, &error, damage, chunk);
            Answer::Error {
                error,
                request: None,
            }
        }
    })
}

/// A [`Look::List`] or [`Look::Versions`] page from `view`: the objects of `root`'s group whose
/// id starts with `root`'s object id. Or the [`Look::VersionsOf`] objects of that group. Stored
/// damage the look notices refuses the page as
/// `CORRUPT_HISTORY` with one warn line; the outer error faults the node, as
/// [`object_answer`]'s does.
fn list_answer(
    node: NodeId,
    view: &RocksSnapshot,
    root: &RootKey,
    look: &Look,
    outcome: ReadServiceOutcome,
) -> Result<Answer, Fault> {
    let at = parse(root.as_bytes())
        .map_err(|error| Fault::from(format!("a list's own root key does not parse: {error}")))?;
    let (cursor, tenant, group, prefix) = (view.cursor(), at.tenant, at.affinity, &at.object_id);
    let listed = match look {
        Look::List {
            after,
            limit,
            rootless,
        } => {
            let after = after.as_deref();
            list_objects(&cursor, tenant, group, prefix, after, *limit, *rootless)
                .map(|(objects, full)| Seen::Objects { objects, full })
        }
        Look::Versions { after, limit } => {
            list_versions(&cursor, tenant, group, prefix, after.as_deref(), *limit)
                .map(|(objects, full)| Seen::Versions { objects, full })
        }
        Look::VersionsOf { ids } => {
            let version = |id: &Bytes| {
                let key = root_key(tenant, group, id);
                cursor.version(Namespace::User, key.as_bytes())
            };
            Ok(Seen::VersionsOf(ids.iter().map(version).collect()))
        }
        _ => return Err(Fault::from(format!("{look:?} is not a list"))),
    };
    view_whole(view, "list")?;
    Ok(match listed {
        Ok(seen) => Answer::Read {
            outcome,
            seen,
            generation: view.generation(),
            at: view.at(),
            recovery_mode: false,
        },
        Err(error) => Answer::Error {
            error: list_refused(Some(node), at.affinity, &error),
            request: None,
        },
    })
}

/// The refusal of a list that met stored damage, and its one warn line. `node`: whose thread
/// walked, when one did.
fn list_refused(node: Option<NodeId>, affinity: AffinityId, error: &ListError) -> ApiError {
    tracing::warn!(
        node = node.map(|node| node.0),
        affinity = affinity.0,
        detail = %error,
        "list_refused_stored_damage"
    );
    ApiError::new(ErrorKind::CorruptHistory, format!("list: {error}"))
}

/// The index of the chunk a blob refusal found damaged: one that does not open, is not the one
/// the manifest names, or is missing.
const fn damaged_chunk(error: &ValueError) -> Option<u32> {
    match error {
        ValueError::Corrupt(
            Corrupt::Chunk { index, .. }
            | Corrupt::ChunkMismatch { index }
            | Corrupt::ChunkMissing { index },
        ) => Some(*index),
        _ => None,
    }
}

/// Stored damage a compile or a read found, refused as `CORRUPT_BLOB` or `CORRUPT_HISTORY`: one
/// warn line naming the object and the kind (review F-005), since the caller's refusal reaches
/// no log of its own. `chunk` adds `upload` (hex) and `index` where the finder knew them: a
/// chunk that failed its check (A-R132). Damage to the manifest itself names no upload, so the
/// line leaves both out rather than guess one.
///
/// D9b: `damage` is [`damage_code`] where the finder held the `Corrupt` (a read), absent where
/// only the refusal reached it (a compile). The refusal's detail is never logged: it is the
/// error's text, and that can quote the app's key.
fn log_stored_damage(
    node: NodeId,
    root: &RootKey,
    error: &ApiError,
    damage: Option<&'static str>,
    chunk: Option<(Upload, u32)>,
) {
    if !matches!(
        error.kind,
        ErrorKind::CorruptBlob | ErrorKind::CorruptHistory
    ) {
        return;
    }
    let (key_hex, root_unparsed) = object_key_hex(root);
    let root_unparsed = root_unparsed.as_deref();
    match chunk {
        Some((upload, index)) => tracing::warn!(
            node = node.0,
            %key_hex,
            root_unparsed,
            kind = %error.name(),
            damage,
            upload = %format!("{:032x}", u128::from_be_bytes(upload)),
            index,
            "stored_damage"
        ),
        None => tracing::warn!(
            node = node.0,
            %key_hex,
            root_unparsed,
            kind = %error.name(),
            damage,
            "stored_damage"
        ),
    }
}

const fn client_name(event: &ClientEvent) -> &'static str {
    match event {
        ClientEvent::Submit(_) => "submit",
        ClientEvent::Read { .. } => "read",
        ClientEvent::Status { .. } => "status",
    }
}

const fn reply_name(reply: &ReplyEffect) -> &'static str {
    match reply {
        ReplyEffect::Transaction { .. } => "transaction",
        ReplyEffect::Status { .. } => "status",
        ReplyEffect::Failed { .. } => "failed",
        ReplyEffect::Read { .. } => "read",
    }
}

/// A short name for an event, for logs.
fn event_name(kind: &EventKind) -> String {
    match kind {
        EventKind::Client(client) => format!("client/{}", client_name(client)),
        EventKind::Node(_) => "node".into(),
        EventKind::Transport(TransportEvent::Delivered { .. }) => "transport/delivered".into(),
        EventKind::Transport(_) => "transport/other".into(),
        EventKind::Storage(storage) => format!("storage/{}", head(&format!("{storage:?}"))),
        EventKind::Control(control) => format!("control/{}", head(&format!("{control:?}"))),
        EventKind::Timer(fired) => format!("timer/{}", fired.id.0),
        EventKind::ExternalFenceVerified { .. } => "external_fence_verified".into(),
        EventKind::Kernel(kernel) => format!("kernel/{}", head(&format!("{kernel:?}"))),
    }
}

fn kernel_name(kernel: &KernelEffect) -> String {
    head(&format!("{kernel:?}")).to_owned()
}

/// The leading identifier of a `Debug` rendering.
fn head(debug: &str) -> &str {
    let end = debug
        .find(|c: char| !(c.is_alphanumeric() || c == '_'))
        .unwrap_or(debug.len());
    &debug[..end]
}

pub(crate) mod refusals;

#[cfg(test)]
mod barrier_tests;
#[cfg(test)]
mod catchup_tests;
#[cfg(test)]
mod drop_tests;
#[cfg(test)]
mod feed_tests;
#[cfg(test)]
mod note_tests;
#[cfg(test)]
mod ownership_tests;
#[cfg(test)]
mod retention_tests;
#[cfg(test)]
mod seal_tests;
#[cfg(test)]
mod sync_tests;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod trio;
