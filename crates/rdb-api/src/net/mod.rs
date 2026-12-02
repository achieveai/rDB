//! Links between rDB processes (M10 S2, arch-s2 "Network (W4)").
//!
//! A [`Net`] is the remote backend of a process's [`Links`]: a message for a node this process
//! does not run goes here, is turned into a [`wire::WireMsg`] and sent on that node's link. A
//! link is one tonic bidirectional stream per pair of processes, under mutual TLS from
//! `config-grpc`. Between nodes the higher id dials the lower; an app dials every node and is
//! never dialled.
//!
//! # Handshake
//!
//! The dialler sends [`wire::Hello`]: its [`PROTOCOL_VERSION`], the label it claims and its
//! boot. The listener refuses, naming both sides, a version other than its own, and a claimed
//! label other than the one its certificate's URI SAN names: the label comes from the
//! certificate, never from the claim (S4 F1). A dialler pins the node it dials by its DNS
//! name, so TLS itself proves it reached that node. A link that comes up reports the peer's
//! boot ([`Net::boot_of`], `net_peer_booted`).
//!
//! Every message after it is held to that label too: an app may send only client calls,
//! `Inspect` and a promote's two recovery events (`Plan`, `FenceProven`), and a node may not
//! name another node as a message's sender. Anything else is dropped before a node sees it,
//! logged `net_msg_sender_refused{peer, msg, to, reason}` (review-s2 F-008).
//!
//! A copy move or a rebuild changes who holds a copy: the owner completes the re-plan with its
//! own store credentials, so the app's certificate is the whole authority for it. Only an app
//! on [`NetConfig::admin_apps`] may send one (ruling A-R479); any other app's is answered
//! `INVALID_ARGUMENT` before a node sees it, and changes nothing.
//!
//! Not checked (A-R415, advisory): a node's `Routed` event whose body names another copy, and
//! a frame's `boot` against its link's. Only that node's own certificate can send either, and a
//! member lying about itself is outside the fault model.
//!
//! # Replies
//!
//! A client call's `Sender` stays with the caller. Its connection mints a correlation, the
//! call travels with it, and the answer comes back on the same connection as
//! [`wire::Frame::Reply`]. A link that goes down drops every `Sender` waiting on it, so a
//! caller sees its channel close, as it would if a node thread in its own process stopped.
//!
//! # Clock probes (#80 S2c)
//!
//! Every link's reader sends a [`wire::Frame::ClockProbe`] on link-up and each
//! [`PROBE_PERIOD`] after, and answers its peer's. A node peer's round feeds this process's
//! [`crate::clock::ClockGuard`]; an app link is probed only for liveness. Echoes are the
//! application keepalive: a link that answers none for [`PROBE_SILENCE`] is closed. No TCP or
//! HTTP/2 keepalive runs beside it, so two timers cannot disagree about one link.
//!
//! # Faults
//!
//! [`faults::Faults`], read from a file, apply after TLS: a hold delays every frame on a
//! link, both ways, except the clock probes and their echoes, which bypass it: a hold is a
//! slow data path, so it never trips either end's silence timer (losing what it held) and
//! never costs a node its clock bound; a dropped request or reply is lost. Every client call a node receives is
//! logged `net_client_request{n, client, request}`.

pub mod certs;
pub mod faults;
pub mod wire;

#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::time::{Duration, Instant};

use rdb_core::contracts::ids::{BootId, NodeId, PartitionId};
use rdb_core::contracts::time::Tick;
use rdb_core::contracts::transport::LinkFault;
use tokio::sync::mpsc::{unbounded_channel, UnboundedSender};
use tokio_stream::wrappers::UnboundedReceiverStream;
use tokio_stream::StreamExt;
use tonic::{Request, Response, Status, Streaming};
use tracing::Instrument;

use crate::clock::{ClockSample, HostClock};
use crate::db::ApiError;
use crate::host::{Answer, Client, Msg, NodeStatus};
use crate::transport::Links;

use self::faults::Faults;
use self::wire::{Frame, Hello, Inbound, Label, Outbound, WireAnswer, WireMsg, WireReply};

/// The wire version this build speaks. A peer that speaks another is refused at the
/// handshake, naming both. `3` came with M10 S2 (41cc012) and no released build speaks it, so
/// `WireNodeStatus::pinned` (review-s2 F-004, A-R412) was added under `3`, not `4`.
/// `4` came with M11: `WireCall::Move` and `WireAnswer::Moved` (ruling A-R449), so a build
/// speaking `3` is refused at the handshake rather than failing to decode a move.
/// `WireCall::Rebuild` and `WireAnswer::Rebuilt` (M11 T12 over processes) were added under `4`
/// too: no released build speaks it. So was `RecoveryPlan::must_hold` (PR #74, A-R477), which a
/// routed `Plan` carries: a build speaking `3` is refused before it could misread one.
/// `5` came with issue #79: `WireCall::Get` names the `group` it reads.
/// `6` came with #80: `Frame::ClockProbe`, `Frame::ClockEcho`,
/// `WireNodeStatus::{qualifying_copy, clock_bound_lost, committed_without}`, and
/// `RecoveryPlan::prior`, which a routed `Plan` carries. Those were written as a `4` on a branch
/// that never met `5`, and no build speaking that `4` was released.
///
/// `7` came with #90: `WireCall::WaitDurable`, `WireAnswer::Durable`,
/// `WirePeerAsk::DurableThrough`, `WireMsg::DurableProved` and the `DurabilityUnconfirmed` error
/// kind. The rule from here on: a merge that changes a type in [`wire`] moves this to the next
/// free number at that merge, and any build handed to a customer counts as released. No branch
/// reserves a number. The same number with different types passes the handshake, and a frame
/// that does not decode ends the connection.
///
/// `8` came with #79 S4d: `WireNodeStatus::tail_refused`.
///
/// `9` came with issue #105: `WirePeerAsk::Inventory::last_writable` and `release_through`,
/// `SurvivorInventory::holds_last_writable`, `RecoveryEvent::TailHeld`, `RecoveryResult::ledger`,
/// `RecoveryPlan::release`, `WireCall::ForgetTail`, `WireAnswer::TailForgotten` and (unit 2)
/// `WireTailRefused::adoption` (one of `adoptable`, `not_ready`, `refused`, `unchecked`) with
/// `WireTailRefused::adoption_reason`, and `WireSeed::cutoff`, the selected cutoff and its digest that
/// a routed `CatchUp` or `Restore` seed carries (unit 2, architect section 15.3). It ships with
/// `partitions/{p}` layout 6, which an older build cannot read, so the upgrade stops and restarts
/// the whole cluster.
///
/// Issue #107 (Rev 5 m5), a rule with no frame of its own: an owner's live re-add
/// (`Host::live_readd_duty`) re-adds a copy at the boot it still runs. Every peer speaking 9 has
/// check A in `Host::land_link` (a refused landing in a commit that takes writes drops the live
/// receiver), but check A alone is not enough: a `ReadOnly` return also needs the copy's check B
/// (`from_has_no_floor`) and its refusal mark (`AppendReceiver::refuse_landing`), which some
/// builds at 9 lack (main at 1eb3fe0 has neither), and the handshake cannot tell them apart.
/// ADR-rdb-0009 section 7 sets the prerequisites. `10` settles that (below). Any change that
/// weakens check A takes a bump.
///
/// `10` came with issue #107 slice 2b: `WireMsg::Landed::owner_live_readd`, the committing
/// owner's `Timeouts::live_readd`, by which a refused copy marks its receiver. Every build at 10
/// has check A, check B and the refusal mark, so a peer that could lack them speaks 9 and is
/// refused at the handshake. That includes an app process with no copy (`--nodes`): an app at
/// 9 is refused by nodes at 10. Upgrade: stop every node and every app process that links to
/// them, upgrade them all, start the nodes, then the apps.
///
/// `10` also carries issue #87's change feed, in the same bump: `WireCall::Changes`,
/// `WireAnswer::Changes` and `WireFeedPage` with its `WireFeedBody`, `WireFeedRecord`,
/// `WireFeedWrite` and `WireFeedCursor`. A page names its records' format
/// ([`wire::FEED_RECORD_FORMAT`], `1`: physical writes), so a later record shape is refused
/// `INCOMPATIBLE_VERSION` by name rather than misread. Only a node or an admin app may call it
/// until tenants are bound to certificates (#151; [`sender_refused`]).
///
/// `11` came with issue #61 (PR-A, design rev 5 M2): `WirePeerAsk::Probe`, F1's digest probe of
/// a copy that another node holds, answered by `Host::probe` in the plan anchor's generation. A
/// build before it has no such ask and faults on F1's `ProbeDigestAt`, so a mixed cluster is
/// refused at the handshake. The snapshot transfer frames of the same PR ride this bump
/// (`WireMsg::SnapshotOffer`, `SnapshotOfferRefused`, `SnapshotPull` and `SnapshotChunk`, each
/// offer and refusal naming its transfer), and so do (A8b) `WireNodeStatus::needs_operator`,
/// `WireMsg::SnapshotOfferRefused`'s `tail_held` reason with its `through`, and the adoption
/// state `trimmed` (`WireTailRefused::adoption`, reasons `tail_below_floor` and
/// `base_below_floor`). A build before 11 never reads `trimmed`: the handshake refuses it first,
/// peer and app alike. Upgrade as for 10: every node and app process together.
///
/// `12` came with #147 and #148, which change three types and one: `WireChange::Delete`,
/// `WireLook::List` and `WireSeen::Objects` (the ordinary delete and the object list, each added
/// last so earlier variants keep their numbers), and the `TooLarge` error kind, which
/// `WireApiError::kind` carries. Only the `Db` raises `TooLarge`, before it sends, so no node
/// answers it today; the type changed all the same. The number is main's version + 1, set by the
/// commit that merged main in before the gate (ADR-rdb-0009 section 7). The upgrade is the same
/// as for `10`: every node and every linked app process together.
///
/// `13` came with #244 (#80 S4) (membership and refill): `WireNodeStatus::members_revision`, the
/// `nodes/` revision a node's membership watcher last applied, and `WireCall::Refill`. Each is
/// added after main's fields and variants, so theirs keep their positions. A frame is
/// positional postcard, so a build at 12 cannot read a status from 13; the handshake refuses
/// the pair instead. `remove_node` relies on that: a member counts as current only once a
/// status from it has arrived since its boot, which a build without layout 3 cannot send. The
/// number is main's 12 + 1, set by the commit that merged main in. The upgrade is the same as
/// for `10`: every node and every linked app process together.
///
/// `14` came with #238 (#177): `WireCall::AckPossibleLoss` and `WireAnswer::PossibleLossAcked`
/// carry the ack. `WireNodeStatus` gains a `WirePossibleLoss` record and its read error, and
/// `WireHolding` gains `restored` and makes `owner_epoch` optional (`None`
/// for a holding reported from a restored store). The number is main's version + 1, set in its
/// own one-line commit after the pre-gate main merge, just before merging to main. The upgrade
/// is the same as for `10`.
pub const PROTOCOL_VERSION: u32 = 14;

/// The largest frame either side accepts. A catch-up frame carries whole records.
pub const MAX_FRAME: usize = 64 * 1024 * 1024;

/// How long a handshake may take before the link is dropped.
const HANDSHAKE: Duration = Duration::from_secs(5);

/// How often a link's reader probes the peer's clock (#80 S2c): also the link keepalive.
pub(crate) const PROBE_PERIOD: Duration = Duration::from_secs(1);

/// A link with no echo for this long is closed: the peer stopped answering without a FIN.
const PROBE_SILENCE: Duration = Duration::from_secs(5);

/// How long one dial may take to connect, TCP and TLS together. A listener that accepts and
/// never answers the TLS hello would otherwise hold the dial forever.
const CONNECT: Duration = Duration::from_secs(2);

/// Frames kept for a node whose link is not up yet, before the oldest is dropped.
const QUEUE_CAP: usize = 10_000;

/// The target of `net_client_request`, one debug line per client call (#158). Fault discovery
/// enables it and the startup probe diagnostics with `RUST_LOG=info,rdb_api::net::request=debug`
/// ([`faults`]).
pub const REQUEST_LOG_TARGET: &str = "rdb_api::net::request";

/// Startup inspection refusals are selectable on their own, or with other request diagnostics.
const STARTUP_PROBE_LOG_TARGET: &str = "rdb_api::net::request::startup";

/// Generated stubs for `proto/rdb_net.proto`.
#[allow(missing_docs, clippy::all, clippy::pedantic)]
pub mod pb {
    tonic::include_proto!("rdb.net.v1");
}

use pb::rdb_net_client::RdbNetClient;
use pb::rdb_net_server::{RdbNet, RdbNetServer};
use pb::Envelope;

/// What one process's links are.
#[derive(Debug, Clone)]
pub struct NetConfig {
    /// Who this process is. Its certificate must name the same label.
    pub label: Label,
    /// This process's boot, sent in the handshake. An app sends `BootId(0)`.
    pub boot: BootId,
    /// This process's TLS material.
    pub tls: config_grpc::MtlsConfig,
    /// Every node this process may send to.
    pub peers: BTreeSet<NodeId>,
    /// The nodes this process dials, by `host:port`. The others dial it.
    pub dial: BTreeMap<NodeId, String>,
    /// The version sent in the handshake: [`PROTOCOL_VERSION`] unless a walk overrides it
    /// (`rdb_node --protocol-version N`).
    pub protocol_version: u32,
    /// The faults this process applies.
    pub faults: Arc<Faults>,
    /// The apps whose certificate may send a copy move or a rebuild (`ClientCall::Move`,
    /// `ClientCall::Rebuild`) to a node of this process (ruling A-R479). Required: there is no
    /// default. Empty means no app may: a move or rebuild from an app is then refused before a
    /// node sees it. `rdb_node --admin-apps` sets it, and unset is empty too (ruling A-R480);
    /// `lr` passes `admin`, the app `lr` and `rdb_dev` run as. A production node lists its
    /// operator apps. An app's process receives no calls, so its own list is unused.
    pub admin_apps: BTreeSet<String>,
}

impl NetConfig {
    /// The dial set for node `me` of a three-node run: the lower ids, by `addrs`.
    #[must_use]
    pub fn dial_lower(me: NodeId, addrs: &BTreeMap<NodeId, String>) -> BTreeMap<NodeId, String> {
        addrs
            .iter()
            .filter(|(node, _)| node.0 < me.0)
            .map(|(node, addr)| (*node, addr.clone()))
            .collect()
    }
}

/// How a node's link stands, for an operator.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LinkState {
    /// Up, with the peer's boot.
    Up(BootId),
    /// Not up yet; the last dial error, if any.
    Waiting(Option<String>),
    /// The peer refused the handshake, or this side refused the peer's, and why.
    Refused(String),
}

/// A proxied call's waiter.
enum Waiter {
    Answer(mpsc::Sender<Answer>),
    Status(mpsc::Sender<NodeStatus>, Option<mpsc::Sender<BootId>>),
}

struct StartupProbe {
    to: NodeId,
    partition: PartitionId,
    correlation: u64,
    deadline: Instant,
}

enum StartupProbeRefusal {
    Unlogged,
    Expired,
    LinkClosed,
    HeldMuted,
}

/// Normal frames stay in order until release. A startup inspection also expires.
enum HeldFrame {
    Ordinary(Frame, Option<BootId>),
    Inspect(StartupProbe),
}

/// One live connection.
struct Conn {
    id: u64,
    peer: Label,
    /// The outbound stream; `None` once [`close`] ended it, so the peer sees the link end and
    /// dials again (A-R320).
    tx: Mutex<Option<UnboundedSender<Envelope>>>,
    pending: Mutex<BTreeMap<u64, Waiter>>,
    next: AtomicU64,
    /// Frames a hold keeps back, oldest first.
    held: Mutex<VecDeque<HeldFrame>>,
    faults: Arc<Faults>,
    /// Run once between the two halves of [`close`], so a row can place a call in between.
    #[cfg(test)]
    between_close_halves: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    /// The last probe id sent, and the last echoed.
    probe_sent: AtomicU64,
    probe_echoed: AtomicU64,
    /// When the link last proved alive: an echo, or link-up.
    answered_at: Mutex<Instant>,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Nonblocking access for the deadline-bound startup probe.
fn try_lock<T>(mutex: &Mutex<T>) -> Option<MutexGuard<'_, T>> {
    match mutex.try_lock() {
        Ok(guard) => Some(guard),
        Err(std::sync::TryLockError::Poisoned(error)) => Some(error.into_inner()),
        Err(std::sync::TryLockError::WouldBlock) => None,
    }
}

impl Conn {
    fn out(&self, frame: Frame) {
        self.out_with_receipt(frame, None);
    }

    /// Queue unencoded frames in order. Keep any boot receipt with its status reply.
    fn out_with_receipt(&self, frame: Frame, receipt: Option<BootId>) {
        let mut held = lock(&self.held);
        if !held.is_empty() || self.faults.holds(&self.peer) {
            held.push_back(HeldFrame::Ordinary(frame, receipt));
            return;
        }
        self.write(&frame, receipt);
    }

    fn write(&self, frame: &Frame, receipt: Option<BootId>) {
        if self.faults.muted() {
            return;
        }
        let mut message = envelope(frame);
        message.confirmed_peer_boot = receipt.map(|boot| boot.0);
        let sent = lock(&self.tx)
            .as_ref()
            .is_some_and(|tx| tx.send(message).is_ok());
        if !sent {
            tracing::debug!(peer = %self.peer, conn = self.id, "net_write_after_close");
        }
    }

    /// A startup probe can retry a busy link. Never block behind a backlog or its release.
    fn try_inspect(&self, probe: StartupProbe) -> Result<(), StartupProbeRefusal> {
        let mut held = try_lock(&self.held).ok_or(StartupProbeRefusal::Unlogged)?;
        let (hold, mute) = self
            .faults
            .try_send_state(&self.peer)
            .ok_or(StartupProbeRefusal::Unlogged)?;
        if mute {
            return Err(StartupProbeRefusal::Unlogged);
        }
        let tx = try_lock(&self.tx).ok_or(StartupProbeRefusal::Unlogged)?;
        let Some(tx) = tx.as_ref().filter(|tx| !tx.is_closed()) else {
            return Err(StartupProbeRefusal::LinkClosed);
        };
        if hold || !held.is_empty() {
            if Instant::now() >= probe.deadline {
                return Err(StartupProbeRefusal::Unlogged);
            }
            held.push_back(HeldFrame::Inspect(probe));
            return Ok(());
        }
        self.send_inspect(Some(tx), &probe)
    }

    fn send_inspect(
        &self,
        tx: Option<&UnboundedSender<Envelope>>,
        probe: &StartupProbe,
    ) -> Result<(), StartupProbeRefusal> {
        let tx = tx.ok_or(StartupProbeRefusal::LinkClosed)?;
        let request = envelope(&Frame::Msg(WireMsg::Inspect {
            to: probe.to,
            partition: probe.partition,
            reply: probe.correlation,
        }));
        if Instant::now() >= probe.deadline {
            return Err(StartupProbeRefusal::Expired);
        }
        tx.send(request)
            .map_err(|_| StartupProbeRefusal::LinkClosed)
    }

    fn log_probe_refusal(&self, correlation: u64, reason: StartupProbeRefusal) {
        let message = match reason {
            StartupProbeRefusal::Unlogged => return,
            StartupProbeRefusal::Expired => "net_startup_probe_expired",
            StartupProbeRefusal::LinkClosed => "net_startup_probe_link_closed",
            StartupProbeRefusal::HeldMuted => "net_held_startup_probe_muted",
        };
        tracing::debug!(target: STARTUP_PROBE_LOG_TARGET, peer = %self.peer, conn = self.id, correlation, "{message}");
    }

    fn release(&self) {
        let mut held = lock(&self.held);
        if held.is_empty() || self.faults.holds(&self.peer) {
            return;
        }
        let released = held.len();
        let mut unsent = Vec::new();
        while let Some(entry) = held.pop_front() {
            match entry {
                HeldFrame::Ordinary(frame, receipt) => self.write(&frame, receipt),
                HeldFrame::Inspect(probe) => {
                    let sent = if self.faults.muted() {
                        Err(StartupProbeRefusal::HeldMuted)
                    } else {
                        self.send_inspect(lock(&self.tx).as_ref(), &probe)
                    };
                    if let Err(reason) = sent {
                        unsent.push((probe.correlation, reason));
                    }
                }
            }
        }
        drop(held);
        if !unsent.is_empty() {
            let mut pending = lock(&self.pending);
            for (correlation, _) in &unsent {
                pending.remove(correlation);
            }
        }
        for (correlation, reason) in unsent {
            self.log_probe_refusal(correlation, reason);
        }
        tracing::info!(peer = %self.peer, released, "net_hold_released_out");
    }

    fn inspect(&self, to: NodeId, partition: PartitionId, reply: mpsc::Sender<NodeStatus>) {
        let correlation = self.correlation();
        lock(&self.pending).insert(correlation, Waiter::Status(reply, None));
        self.out(Frame::Msg(WireMsg::Inspect {
            to,
            partition,
            reply: correlation,
        }));
    }

    fn correlation(&self) -> u64 {
        self.next.fetch_add(1, Ordering::Relaxed) + 1
    }
}

/// A node's route: its live connection, or what waits for one.
struct Route {
    conn: Option<Arc<Conn>>,
    queue: VecDeque<Frame>,
    boot: Option<BootId>,
    refused: Option<String>,
    last_error: Option<String>,
}

struct Shared {
    label: Label,
    admin_apps: BTreeSet<String>,
    boot: BootId,
    protocol_version: u32,
    faults: Arc<Faults>,
    links: Weak<Links>,
    /// This process's clock, the one its [`Links`] owns.
    clock: HostClock,
    routes: Mutex<BTreeMap<NodeId, Route>>,
    /// The live members (#80 S4, B-2): the nodes whose links this process takes. The boot peer
    /// list and this node at start; [`Net::set_members`] from the `nodes/` records after. A
    /// node's handshake from any other id is refused (`refusal`).
    members: Mutex<BTreeSet<NodeId>>,
    /// The `nodes/` revision [`Net::set_members`] last applied; 0 before any.
    members_revision: AtomicU64,
    conns: Mutex<BTreeMap<u64, Arc<Conn>>>,
    next_conn: AtomicU64,
    rt: tokio::runtime::Handle,
    /// The span `Net::start` ran in. Every task the links spawn runs in it, so a line logged on
    /// a link lands where the process (or a row) logs its own.
    span: tracing::Span,
    #[allow(clippy::type_complexity)]
    on_boot: Mutex<Option<Box<dyn Fn(NodeId, BootId) + Send + Sync>>>,
    /// The inbound link tasks [`Service::link`] spawns, which are not [`Net`]'s own `tasks`.
    /// `None` once [`Net::shutdown`] ran: a link accepted after that is aborted at once.
    link_tasks: Mutex<Option<Vec<tokio::task::AbortHandle>>>,
    /// Set by [`Net::shutdown`]: the listener's serve loop stops, and every connection it
    /// accepted is shut down with it (`serve_with_incoming_shutdown`). A link registering at
    /// the same time reads it too ([`stopped`]): under the conns lock before it records its
    /// connection, and under the routes lock before it publishes its route (PR #171 review).
    stop: tokio::sync::watch::Sender<bool>,
    /// Run once by [`register`] between recording a connection and publishing its route: a row
    /// holds a registration there while it runs [`Net::shutdown`].
    #[cfg(test)]
    between_conn_and_route: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

/// Whether [`Net::shutdown`] has run.
fn stopped(shared: &Shared) -> bool {
    *shared.stop.borrow()
}

/// The remote backend of one process's [`Links`].
pub struct Net {
    shared: Arc<Shared>,
    tasks: Mutex<Vec<tokio::task::JoinHandle<()>>>,
    addr: Option<std::net::SocketAddr>,
}

impl std::fmt::Debug for Net {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Net")
            .field("label", &self.shared.label)
            .field("addr", &self.addr)
            .finish_non_exhaustive()
    }
}

impl Net {
    /// Start this process's links: serve on `listener` (a node; `None` for an app), dial the
    /// nodes `config.dial` names, and attach to `links`, so a message for a node `links` does
    /// not hold goes out here. Call inside a tokio runtime.
    ///
    /// # Errors
    ///
    /// The listener's address could not be read.
    pub fn start(
        config: NetConfig,
        links: &Arc<Links>,
        listener: Option<tokio::net::TcpListener>,
    ) -> Result<Arc<Self>, String> {
        let shared = Arc::new(Shared {
            label: config.label.clone(),
            admin_apps: config.admin_apps.clone(),
            boot: config.boot,
            protocol_version: config.protocol_version,
            faults: Arc::clone(&config.faults),
            links: Arc::downgrade(links),
            clock: links.clock(),
            routes: Mutex::new(
                config
                    .peers
                    .iter()
                    .map(|node| {
                        (
                            *node,
                            Route {
                                conn: None,
                                queue: VecDeque::new(),
                                boot: None,
                                refused: None,
                                last_error: None,
                            },
                        )
                    })
                    .collect(),
            ),
            members: Mutex::new(boot_members(&config.label, &config.peers)),
            members_revision: AtomicU64::new(0),
            conns: Mutex::new(BTreeMap::new()),
            next_conn: AtomicU64::new(0),
            rt: tokio::runtime::Handle::current(),
            span: tracing::Span::current(),
            on_boot: Mutex::new(None),
            link_tasks: Mutex::new(Some(Vec::new())),
            stop: tokio::sync::watch::channel(false).0,
            #[cfg(test)]
            between_conn_and_route: Mutex::new(None),
        });
        // Only a process with peers has a bound to prove: an app with none, or a node alone,
        // stays "no `Net` attached", always established, as before this guard.
        if !config.peers.is_empty() {
            let k = config.peers.len() + usize::from(matches!(config.label, Label::Node(_)));
            if let Some(guard) = links.clock().guard() {
                guard.set_members(&lock(&shared.members));
                guard.attach(k);
            }
        }
        let mut tasks = Vec::new();
        let mut addr = None;
        if let Some(listener) = listener {
            addr = Some(
                listener
                    .local_addr()
                    .map_err(|error| format!("listener address: {error}"))?,
            );
            let service = RdbNetServer::new(Service {
                shared: Arc::clone(&shared),
            })
            .max_decoding_message_size(MAX_FRAME)
            .max_encoding_message_size(MAX_FRAME);
            let tls = config.tls.server_tls_config();
            let incoming = accepted_streams(listener);
            let label = config.label.clone();
            let mut stop = shared.stop.subscribe();
            tasks.push(tokio::spawn(
                async move {
                    let served = tonic::transport::Server::builder()
                        .tls_config(tls)
                        .map(|mut builder| builder.add_service(service));
                    // The shutdown variant, not `serve_with_incoming`: only it gives each
                    // accepted connection a watch on the stop signal. tonic spawns every
                    // connection as its own task, so without one an aborted serve leaves them
                    // all serving. With one, a stop or this task's abort (which drops the
                    // signal's sender) shuts each connection down (tonic 0.12 `serve_connection`).
                    let stopped = async move {
                        let _ = stop.wait_for(|stopped| *stopped).await;
                    };
                    let result = match served {
                        Ok(router) => router.serve_with_incoming_shutdown(incoming, stopped).await,
                        Err(error) => Err(error),
                    };
                    if let Err(error) = result {
                        tracing::error!(%label, %error, "net_serve_failed");
                    }
                }
                .instrument(shared.span.clone()),
            ));
            tracing::info!(label = %config.label, addr = ?addr, "net_listening");
        }
        for (node, address) in &config.dial {
            tasks.push(tokio::spawn(
                dial(
                    Arc::clone(&shared),
                    *node,
                    address.clone(),
                    config.tls.clone(),
                )
                .instrument(shared.span.clone()),
            ));
        }
        {
            let shared = Arc::clone(&shared);
            let span = shared.span.clone();
            tasks.push(tokio::spawn(
                async move {
                    loop {
                        tokio::time::sleep(faults::POLL).await;
                        let conns: Vec<Arc<Conn>> = lock(&shared.conns).values().cloned().collect();
                        for conn in conns {
                            conn.release();
                        }
                    }
                }
                .instrument(span),
            ));
        }
        let net = Arc::new(Self {
            shared,
            tasks: Mutex::new(tasks),
            addr,
        });
        links.attach(Arc::clone(&net));
        Ok(net)
    }

    /// The address this process serves on, for a node.
    #[must_use]
    pub const fn addr(&self) -> Option<std::net::SocketAddr> {
        self.addr
    }

    /// Admit the live members the `nodes/` records name at `revision` (#80 S4, B-2): a node in
    /// `live` gets a route, so its handshake is welcomed and installed, and the clock guard
    /// counts its verdicts and takes K as the live members plus any id still linked (ruling
    /// R8-7). A node outside `live` is refused at the handshake from now on, and is retired
    /// here: its route goes, so it is dialled no more, its open links are closed, the clock
    /// guard drops its verdict, and K shrinks to the members left (a layout 3 record,
    /// `remove_node`). This node is always a member of its own set. Logged `net_members_set`
    /// when the set changes.
    pub fn set_members(&self, live: &BTreeSet<NodeId>, revision: u64) {
        let shared = &self.shared;
        let own = match &shared.label {
            Label::Node(own) => Some(*own),
            Label::App(_) => None,
        };
        let members: BTreeSet<NodeId> = live.iter().copied().chain(own).collect();
        // #80 S4 (B-2): the members are set before any link is closed, so a retired node's
        // dial back is refused by `refusal` and the dial loop here stops dialling it.
        let changed = {
            let mut held = lock(&shared.members);
            let changed = *held != members;
            held.clone_from(&members);
            changed
        };
        let (added, retired, linked) = {
            let mut routes = lock(&shared.routes);
            let mut added = Vec::new();
            let retired: Vec<u32> = routes
                .keys()
                .filter(|node| !members.contains(node))
                .map(|node| node.0)
                .collect();
            routes.retain(|node, _| members.contains(node));
            for node in members.iter().filter(|node| Some(**node) != own) {
                if !routes.contains_key(node) {
                    routes.insert(
                        *node,
                        Route {
                            conn: None,
                            queue: VecDeque::new(),
                            boot: None,
                            refused: None,
                            last_error: None,
                        },
                    );
                    added.push(node.0);
                }
            }
            let linked: BTreeSet<NodeId> = routes
                .iter()
                .filter(|(_, route)| route.conn.is_some())
                .map(|(node, _)| *node)
                .collect();
            (added, retired, linked)
        };
        // Never under the routes lock: `close` takes it.
        let stale: Vec<Arc<Conn>> = lock(&shared.conns)
            .values()
            .filter(|conn| matches!(conn.peer, Label::Node(node) if !members.contains(&node)))
            .cloned()
            .collect();
        for conn in &stale {
            close(
                shared,
                conn,
                "not a live member: its nodes/ record is removed",
            );
        }
        shared.members_revision.store(revision, Ordering::Relaxed);
        let k = members.union(&linked).count();
        if let Some(guard) = shared.clock.guard() {
            guard.set_members(&members);
            if k > 1 {
                guard.attach(k);
            }
        }
        if changed || !added.is_empty() || !retired.is_empty() {
            let live: Vec<u32> = members.iter().map(|node| node.0).collect();
            tracing::info!(
                revision, live = ?live, added = ?added, retired = ?retired, closed = stale.len(),
                k, "net_members_set"
            );
        }
    }

    /// The nodes this process holds an open link to, whatever its routes say: the
    /// connections themselves, for rows (#80 S4).
    #[cfg(test)]
    pub(crate) fn linked_peers(&self) -> BTreeSet<NodeId> {
        lock(&self.shared.conns)
            .values()
            .filter_map(|conn| match &conn.peer {
                Label::Node(node) => Some(*node),
                Label::App(_) => None,
            })
            .collect()
    }

    /// The live members this process takes links from ([`Self::set_members`]).
    #[must_use]
    pub fn members(&self) -> BTreeSet<NodeId> {
        lock(&self.shared.members).clone()
    }

    /// The `nodes/` revision [`Self::set_members`] last applied; 0 before any (#80 S4).
    #[must_use]
    pub fn members_revision(&self) -> u64 {
        self.shared.members_revision.load(Ordering::Relaxed)
    }

    /// Call `observer(node, boot)` whenever a node's link comes up at a boot not seen before
    /// on it. The owner's host uses it to heal a restarted peer (arch-s2, W5).
    pub fn on_peer_booted(&self, observer: impl Fn(NodeId, BootId) + Send + Sync + 'static) {
        *lock(&self.shared.on_boot) = Some(Box::new(observer));
    }

    /// The boot node `node` reported at its last handshake with this process.
    #[must_use]
    pub fn boot_of(&self, node: NodeId) -> Option<BootId> {
        lock(&self.shared.routes)
            .get(&node)
            .and_then(|route| route.boot)
    }

    /// The id of the connection `node`'s link is up on, or `None` with none up. Each
    /// connection gets a new id, so a reconnect at the same boot answers another one.
    #[must_use]
    pub fn connection(&self, node: NodeId) -> Option<u64> {
        lock(&self.shared.routes)
            .get(&node)
            .and_then(|route| route.conn.as_ref().map(|conn| conn.id))
    }

    pub(crate) fn is_node_boot(&self, node: NodeId, boot: BootId) -> bool {
        self.shared.label == Label::Node(node) && self.shared.boot == boot
    }

    /// The boot of a declared member on this exact, currently active data-node connection.
    pub(crate) fn live_peer_boot(&self, node: NodeId, connection: u64) -> Option<BootId> {
        let members = lock(&self.shared.members);
        if !members.contains(&node) {
            return None;
        }
        let routes = lock(&self.shared.routes);
        let route = routes.get(&node)?;
        (route.conn.as_ref()?.id == connection)
            .then_some(route.boot)
            .flatten()
    }

    /// A status response and its boot receipt come from the same authenticated link and call.
    /// An older peer can answer the status request but cannot supply the receipt.
    pub(crate) fn confirmed_startup_status(
        &self,
        owner: NodeId,
        partition: PartitionId,
        deadline: Instant,
    ) -> Option<NodeStatus> {
        if Instant::now() >= deadline {
            return None;
        }
        let (reply, status) = mpsc::channel();
        let (confirmed, boot) = mpsc::channel();
        {
            let routes = try_lock(&self.shared.routes)?;
            let conn = Arc::clone(routes.get(&owner)?.conn.as_ref()?);
            // close() must acquire pending after removing this route. Hold pending before
            // releasing routes so close cannot drain the waiters and then miss this one.
            let mut pending = try_lock(&conn.pending)?;
            drop(routes);
            let correlation = conn.correlation();
            if let Err(reason) = conn.try_inspect(StartupProbe {
                to: owner,
                partition,
                correlation,
                deadline,
            }) {
                drop(pending);
                conn.log_probe_refusal(correlation, reason);
                return None;
            }
            #[cfg(test)]
            conn.faults
                .bind_startup_observer(conn.id, correlation, deadline);
            pending.insert(correlation, Waiter::Status(reply, Some(confirmed)));
        }
        let remaining = deadline.checked_duration_since(Instant::now())?;
        #[cfg(test)]
        tests::before_startup_receive();
        let status = status.recv_timeout(remaining).ok()?;
        (Instant::now() < deadline && boot.try_recv().ok()? == self.shared.boot).then_some(status)
    }

    /// How each node's link stands.
    #[must_use]
    pub fn states(&self) -> BTreeMap<NodeId, LinkState> {
        lock(&self.shared.routes)
            .iter()
            .map(|(node, route)| {
                let state = match (&route.conn, &route.refused) {
                    (Some(_), _) => {
                        LinkState::Up(route.boot.expect("a link that is up has a boot"))
                    }
                    (None, Some(reason)) => LinkState::Refused(reason.clone()),
                    (None, None) => LinkState::Waiting(route.last_error.clone()),
                };
                (*node, state)
            })
            .collect()
    }

    /// Whether `node` answered a clock probe on its live link within `within` (#81 C1, ruling
    /// C-2). Echoes come from the peer's net tasks, not its host thread, so a peer whose host is
    /// stuck on a slow sync still answers; a stopped or frozen process does not. False with no
    /// link up, a link that has echoed no probe yet, or a node that is no peer of this process.
    #[must_use]
    pub fn heard_within(&self, node: NodeId, within: Duration) -> bool {
        lock(&self.shared.routes)
            .get(&node)
            .and_then(|route| route.conn.as_ref())
            .is_some_and(|conn| {
                conn.probe_echoed.load(Ordering::Relaxed) > 0
                    && lock(&conn.answered_at).elapsed() < within
            })
    }

    /// Wait until every node in `nodes` has its link up, or `within` passes, or one of them
    /// refuses: a refusal does not heal by waiting.
    ///
    /// # Errors
    ///
    /// One line per node not up, saying why: refused (naming both sides), or the last dial
    /// error.
    pub async fn wait_up(&self, nodes: &[NodeId], within: Duration) -> Result<(), String> {
        let deadline = tokio::time::Instant::now() + within;
        loop {
            let states = self.states();
            let down: Vec<String> = nodes
                .iter()
                .filter_map(|node| match states.get(node) {
                    Some(LinkState::Up(_)) => None,
                    Some(LinkState::Refused(reason)) => {
                        Some(format!("node {}: refused: {reason}", node.0))
                    }
                    Some(LinkState::Waiting(Some(error))) => {
                        Some(format!("node {}: not reachable: {error}", node.0))
                    }
                    Some(LinkState::Waiting(None)) => {
                        Some(format!("node {}: not reachable yet", node.0))
                    }
                    None => Some(format!("node {}: not a peer of this process", node.0)),
                })
                .collect();
            if down.is_empty() {
                return Ok(());
            }
            let refused = nodes
                .iter()
                .any(|node| matches!(states.get(node), Some(LinkState::Refused(_))));
            if refused || tokio::time::Instant::now() >= deadline {
                return Err(down.join("; "));
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Send `msg` to remote node `to`.
    ///
    /// A peer message for a node whose link is not up waits for it ([`QUEUE_CAP`] frames,
    /// then the oldest is dropped, logged). A client call or an `Inspect` does not wait: with
    /// no link up it is `Unreachable`, and its `Sender` is dropped.
    ///
    /// # Errors
    ///
    /// [`LinkFault::Unreachable`] for a node that is not a peer, a local-only message, or a
    /// call with no link up.
    pub fn send(&self, to: NodeId, msg: Msg) -> Result<(), LinkFault> {
        let outbound = match wire::outbound(to, msg).map_err(|refused| *refused) {
            Ok(outbound) => outbound,
            Err((error @ wire::WireError::LocalOnly(_), _)) => {
                tracing::error!(to = to.0, %error, "net_send_refused");
                return Err(LinkFault::Unreachable);
            }
            Err((error, Msg::Client(Client { reply, .. }))) => {
                // The caller gets the reason, as an in-process compile would refuse it.
                let _ = reply.send(Answer::Error {
                    error: ApiError::invalid(error.to_string()),
                    request: None,
                });
                return Ok(());
            }
            Err((error, _)) => {
                tracing::error!(to = to.0, %error, "net_send_refused");
                return Err(LinkFault::Unreachable);
            }
        };
        let mut routes = lock(&self.shared.routes);
        let Some(route) = routes.get_mut(&to) else {
            tracing::warn!(to = to.0, "net_send_not_a_peer");
            return Err(LinkFault::Unreachable);
        };
        match outbound {
            Outbound::Plain(wire) => {
                let frame = Frame::Msg(wire);
                match &route.conn {
                    Some(conn) => conn.out(frame),
                    None => {
                        route.queue.push_back(frame);
                        if route.queue.len() > QUEUE_CAP {
                            route.queue.pop_front();
                            tracing::warn!(to = to.0, cap = QUEUE_CAP, "net_queue_dropped_oldest");
                        }
                    }
                }
                Ok(())
            }
            Outbound::Client {
                to,
                partition,
                call,
                reply,
            } => {
                let Some(conn) = &route.conn else {
                    tracing::info!(to = to.0, call = call.name(), "net_call_unreachable");
                    return Err(LinkFault::Unreachable);
                };
                let correlation = conn.correlation();
                lock(&conn.pending).insert(correlation, Waiter::Answer(reply));
                conn.out(Frame::Msg(WireMsg::Client {
                    to,
                    partition,
                    call,
                    reply: correlation,
                }));
                Ok(())
            }
            Outbound::Inspect {
                to,
                partition,
                reply,
            } => {
                let Some(conn) = &route.conn else {
                    return Err(LinkFault::Unreachable);
                };
                conn.inspect(to, partition, reply);
                Ok(())
            }
        }
    }

    /// An abort handle of each of this `Net`'s own tasks (serve, dials, release loop), so a row
    /// can see each one end after [`Net::shutdown`]. Empty once `shutdown` has drained them.
    #[cfg(test)]
    fn own_tasks(&self) -> Vec<tokio::task::AbortHandle> {
        lock(&self.tasks)
            .iter()
            .map(tokio::task::JoinHandle::abort_handle)
            .collect()
    }

    /// Send an already-encoded client call, as [`Net::send`] does after `outbound`. Rows use it
    /// to send a call the far side cannot decode, which `outbound` never produces.
    #[cfg(test)]
    fn send_wire_call(
        &self,
        to: NodeId,
        partition: rdb_core::contracts::ids::PartitionId,
        call: wire::WireCall,
        reply: mpsc::Sender<Answer>,
    ) {
        let routes = lock(&self.shared.routes);
        let conn = routes[&to].conn.as_ref().expect("link up");
        let correlation = conn.correlation();
        lock(&conn.pending).insert(correlation, Waiter::Answer(reply));
        conn.out(Frame::Msg(WireMsg::Client {
            to,
            partition,
            call,
            reply: correlation,
        }));
    }

    /// Wait on a status from `from`, then handle `status` as its reply, as the read loop does.
    /// Rows use it to land a status reply that does not decode, which the far side never sends.
    /// Returns what the read loop would act on (`Err`: it closes the link with that reason) and
    /// the caller's channel.
    #[cfg(test)]
    fn status_reply_from(
        &self,
        from: NodeId,
        status: wire::WireNodeStatus,
    ) -> (Result<(), String>, mpsc::Receiver<NodeStatus>) {
        let conn = Arc::clone(
            lock(&self.shared.routes)[&from]
                .conn
                .as_ref()
                .expect("link up"),
        );
        let (tx, rx) = mpsc::channel();
        let correlation = conn.correlation();
        lock(&conn.pending).insert(correlation, Waiter::Status(tx, None));
        let handled = handle(
            &self.shared,
            &conn,
            Frame::Reply {
                correlation,
                reply: WireReply::Status(Box::new(status)),
            },
            None,
            None,
        );
        (handled, rx)
    }
}

#[cfg(test)]
impl Net {
    /// A `Net` for node `node` at `boot`, with a route to each of `peers` and no sockets or
    /// tasks. A row brings a link up with [`Self::link_up_unsocketed`], as a handshake would, so
    /// a host reaches a peer it does not run over a link the row controls.
    pub(crate) fn unsocketed(
        node: NodeId,
        boot: BootId,
        peers: &[NodeId],
        rt: tokio::runtime::Handle,
    ) -> Arc<Self> {
        let route = || Route {
            conn: None,
            queue: VecDeque::new(),
            boot: None,
            refused: None,
            last_error: None,
        };
        let shared = Arc::new(Shared {
            label: Label::Node(node),
            admin_apps: BTreeSet::new(),
            boot,
            protocol_version: PROTOCOL_VERSION,
            faults: Faults::new(),
            links: std::sync::Weak::new(),
            clock: HostClock::start(),
            routes: Mutex::new(peers.iter().map(|peer| (*peer, route())).collect()),
            members: Mutex::new(boot_members(
                &Label::Node(node),
                &peers.iter().copied().collect(),
            )),
            members_revision: AtomicU64::new(0),
            conns: Mutex::new(BTreeMap::new()),
            next_conn: AtomicU64::new(0),
            rt,
            span: tracing::Span::current(),
            on_boot: Mutex::new(None),
            link_tasks: Mutex::new(Some(Vec::new())),
            stop: tokio::sync::watch::channel(false).0,
            #[cfg(test)]
            between_conn_and_route: Mutex::new(None),
        });
        Arc::new(Self {
            shared,
            tasks: Mutex::new(Vec::new()),
            addr: None,
        })
    }

    /// Bring a new link to `node` up at `boot` through [`register`], as a handshake does,
    /// replacing (and closing) any live one. Returns its id (0 when refused after a shutdown)
    /// and the frames it sends.
    pub(crate) fn link_up_unsocketed(
        &self,
        node: NodeId,
        boot: BootId,
    ) -> (u64, tokio::sync::mpsc::UnboundedReceiver<Envelope>) {
        let (tx, out) = unbounded_channel();
        let conn = register(&self.shared, node, tx, boot);
        (conn.map_or(0, |conn| conn.id), out)
    }

    /// Run `hook` once, inside the next registration, after its connection is recorded and
    /// before its route is published.
    pub(crate) fn hold_next_registration(&self, hook: impl FnOnce() + Send + 'static) {
        *lock(&self.shared.between_conn_and_route) = Some(Box::new(hook));
    }

    /// How many connections this process holds.
    pub(crate) fn conn_count(&self) -> usize {
        lock(&self.shared.conns).len()
    }
}

impl Net {
    /// Take this process's links down for good: stop serving, stop dialling, end every link
    /// (dialled or accepted), and refuse any link accepted later. Peers see each link end and
    /// find nothing listening when they redial, so they stop hearing this process and drop
    /// their route to it. Idempotent; [`Drop`] calls it.
    ///
    /// Without it, an embedder that drops its `Db` but keeps this `Net` (or a `Links` that
    /// holds it) still answers peers' probes at the old boot, and a restart on the same
    /// address is never met as a new boot (#81).
    pub fn shutdown(&self) {
        let Some(links) = lock(&self.shared.link_tasks).take() else {
            return;
        };
        self.shared.stop.send_replace(true);
        for task in lock(&self.tasks).drain(..) {
            task.abort();
        }
        for task in links {
            task.abort();
        }
        let conns: Vec<Arc<Conn>> = lock(&self.shared.conns).values().cloned().collect();
        let ended = conns.len();
        for conn in conns {
            close(&self.shared, &conn, "this process's links shut down");
        }
        tracing::info!(label = %self.shared.label, ended, "net_shutdown");
    }
}

impl Drop for Net {
    fn drop(&mut self) {
        self.shutdown();
    }
}

/// Bring `conn` up as node `node`'s route, at `boot`; send what waited for it. A known peer
/// back at another boot restarted: every node this process runs hears it as
/// [`Msg::PeerBooted`] (#42, ruling A-R251), so the record owner can re-plan around it.
///
/// `false` when [`Net::shutdown`] has run: read under the routes lock, so a shutdown either
/// finds this route published and frees it when it closes `conn`, or this finds it stopped.
/// The route is then left as it is and `conn` closed; the caller ends the link.
fn install(shared: &Arc<Shared>, node: NodeId, conn: &Arc<Conn>, boot: BootId) -> bool {
    let (new_boot, previous, replaced) = {
        let mut routes = lock(&shared.routes);
        if stopped(shared) {
            drop(routes);
            tracing::info!(
                node = node.0,
                conn = conn.id,
                "net_link_refused_after_shutdown"
            );
            close(shared, conn, "this process's links shut down");
            return false;
        }
        let Some(route) = routes.get_mut(&node) else {
            tracing::warn!(peer = %conn.peer, "net_link_from_unknown_node");
            return true;
        };
        let previous = route.boot.replace(boot);
        route.refused = None;
        route.last_error = None;
        let replaced = route.conn.replace(Arc::clone(conn));
        if let Some(old) = &replaced {
            tracing::info!(
                node = node.0,
                old = old.id,
                new = conn.id,
                "net_link_replaced"
            );
        }
        let queued = route.queue.len();
        while let Some(frame) = route.queue.pop_front() {
            conn.out(frame);
        }
        tracing::info!(
            node = node.0,
            conn = conn.id,
            boot = boot.0,
            queued,
            "net_link_up"
        );
        (previous != Some(boot), previous, replaced)
    };
    // Only once the routes lock is let go: `close` takes it, and a std mutex taken twice on one
    // thread never returns (A-R313: that runtime worker hung, and the runtime with it).
    if let Some(old) = replaced {
        close(shared, &old, "replaced by a newer link");
    }
    if new_boot {
        tracing::info!(node = node.0, boot = boot.0, "net_peer_booted");
        if let Some(old) = previous {
            rebooted(shared, node, old, boot);
        }
        if let Some(observer) = &*lock(&shared.on_boot) {
            observer(node, boot);
        }
    }
    true
}

/// A link to node `node` that said hello at `boot`: record its connection ([`new_conn`]), then
/// publish it as the route ([`install`]). `None` when [`Net::shutdown`] ran first or in
/// between: nothing is left recorded or routed, and dropping `tx` ends the stream.
fn register(
    shared: &Arc<Shared>,
    node: NodeId,
    tx: UnboundedSender<Envelope>,
    boot: BootId,
) -> Option<Arc<Conn>> {
    let conn = new_conn(shared, Label::Node(node), tx)?;
    #[cfg(test)]
    {
        let hook = lock(&shared.between_conn_and_route).take();
        if let Some(hook) = hook {
            hook();
        }
    }
    install(shared, node, &conn, boot).then_some(conn)
}

/// Peer `node`, last seen at `old`, is back at `boot`: post [`Msg::PeerBooted`] to each node
/// this process runs. Logged `peer_rebooted{node, old, boot, told}`, `told` naming the nodes
/// posted to; one whose thread has stopped logs `peer_rebooted_unposted`.
fn rebooted(shared: &Shared, node: NodeId, old: BootId, boot: BootId) {
    let Some(links) = shared.links.upgrade() else {
        return;
    };
    let own = match &shared.label {
        Label::Node(own) => Some(*own),
        Label::App(_) => None,
    };
    let candidates: BTreeSet<NodeId> = lock(&shared.routes)
        .keys()
        .copied()
        .chain(own)
        .filter(|local| *local != node)
        .collect();
    let mut told = Vec::new();
    for local in candidates.into_iter().filter(|local| links.knows(*local)) {
        match links.post_local(local, Msg::PeerBooted { node, boot }) {
            Ok(()) => told.push(local.0),
            Err(fault) => tracing::warn!(
                node = node.0,
                to = local.0,
                ?fault,
                "peer_rebooted_unposted"
            ),
        }
    }
    tracing::info!(
        node = node.0,
        old = old.0,
        boot = boot.0,
        told = ?told,
        "peer_rebooted"
    );
}

/// Take `conn` down: forget it, drop every waiter on it, and free its route.
fn close(shared: &Shared, conn: &Arc<Conn>, reason: &str) {
    if lock(&shared.conns).remove(&conn.id).is_none() {
        return;
    }
    // The route goes first. `Net::send` adds a waiter only under the routes lock and only to the
    // link its route names, so after this nothing can join `pending`: a call either got in
    // before, and the take below lets it go, or finds no link and is refused at once. Taken the
    // other way round, a call in between waited on a dead link for its whole timeout.
    if let Label::Node(node) = &conn.peer {
        // Only free a route that still points here; a replaced link's route is already the
        // new one. Never called holding the routes lock: `install` closes after letting it go.
        if let Some(route) = lock(&shared.routes).get_mut(node) {
            if route.conn.as_ref().is_some_and(|c| c.id == conn.id) {
                route.conn = None;
            }
        }
    }
    #[cfg(test)]
    if let Some(between) = lock(&conn.between_close_halves).take() {
        between();
    }
    let dropped = std::mem::take(&mut *lock(&conn.pending)).len();
    // End the stream too, not only this side's record of it: a replaced link the peer still
    // holds up is one it never dials again, and this side keeps no route to it (A-R320).
    lock(&conn.tx).take();
    tracing::info!(peer = %conn.peer, conn = conn.id, dropped, reason, "net_link_down");
}

/// The sockets a node's listener accepts, each with Nagle off. tonic's own `tcp_nodelay` does
/// not reach `serve_with_incoming`, which takes the sockets as given.
fn accepted_streams(
    listener: tokio::net::TcpListener,
) -> impl tokio_stream::Stream<Item = std::io::Result<tokio::net::TcpStream>> {
    tokio_stream::wrappers::TcpListenerStream::new(listener).map(|accepted| {
        if let Ok(stream) = &accepted {
            config_grpc::server::set_accepted_nodelay("rdb-net", stream);
        }
        accepted
    })
}

/// Record a new connection to `peer`. `None` once [`Net::shutdown`] has run, read under the
/// conns lock: a shutdown either finds the connection recorded and closes it, or this finds it
/// stopped and records nothing (`tx` is dropped, which ends the stream).
fn new_conn(shared: &Shared, peer: Label, tx: UnboundedSender<Envelope>) -> Option<Arc<Conn>> {
    let mut conns = lock(&shared.conns);
    if stopped(shared) {
        tracing::info!(%peer, "net_link_refused_after_shutdown");
        return None;
    }
    let conn = Arc::new(Conn {
        id: shared.next_conn.fetch_add(1, Ordering::Relaxed) + 1,
        peer,
        tx: Mutex::new(Some(tx)),
        pending: Mutex::new(BTreeMap::new()),
        next: AtomicU64::new(0),
        held: Mutex::new(VecDeque::new()),
        faults: Arc::clone(&shared.faults),
        #[cfg(test)]
        between_close_halves: Mutex::new(None),
        probe_sent: AtomicU64::new(0),
        probe_echoed: AtomicU64::new(0),
        answered_at: Mutex::new(Instant::now()),
    });
    conns.insert(conn.id, Arc::clone(&conn));
    Some(conn)
}

/// Arm the test hold only for the live request that the caller asked to observe.
#[cfg(test)]
fn startup_hold_observer(
    shared: &Shared,
    conn: &Conn,
    frame: &Frame,
    receipt: Option<BootId>,
) -> Option<mpsc::Sender<()>> {
    let Frame::Reply {
        correlation,
        reply: WireReply::Status(_),
    } = frame
    else {
        return None;
    };
    if receipt != Some(shared.boot)
        || !matches!(
            lock(&conn.pending).get(correlation),
            Some(Waiter::Status(_, Some(_)))
        )
    {
        return None;
    }
    conn.faults
        .hold_incoming_startup_receipt(conn.id, *correlation)
}

/// Read `inbound` until it ends, handling each frame in order. A hold keeps frames back here
/// too, so a held link is held both ways.
async fn read(shared: Arc<Shared>, conn: Arc<Conn>, mut inbound: Streaming<Envelope>) -> String {
    let mut held = VecDeque::new();
    let mut tick = tokio::time::interval(faults::POLL);
    let mut probe = tokio::time::interval(PROBE_PERIOD);
    probe.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            next = inbound.next() => {
                let (frame, receipt) = match next {
                    None => return "the peer closed the link".to_owned(),
                    Some(Err(status)) => return format!("link error: {status}"),
                    Some(Ok(envelope)) => match wire::decode(&envelope.body) {
                        Ok(frame) => (frame, envelope.confirmed_peer_boot.map(BootId)),
                        Err(error) => return error.to_string(),
                    },
                };
                let peer_inspection = (matches!(conn.peer, Label::Node(_))
                    && matches!(frame, Frame::Msg(WireMsg::Inspect { .. })))
                    .then(Instant::now);
                // Mute: a stopped process reads nothing, the clock exchange included.
                if shared.faults.muted() {
                    continue;
                }
                #[cfg(test)]
                let observer = startup_hold_observer(&shared, &conn, &frame, receipt);
                if !held.is_empty() || shared.faults.holds(&conn.peer) {
                    // A hold keeps data back, never the clock exchange: the peer's silence
                    // timer knows nothing of this side's hold, so a probe held past
                    // `PROBE_SILENCE` would close the link and lose every frame waiting here
                    // (PR #103 review). Probes and echoes travel outside the hold both ways, so
                    // a round is never widened by it and its echo is a true clock sample.
                    match frame {
                        frame @ (Frame::ClockProbe { .. } | Frame::ClockEcho { .. }) => {
                            if let Err(reason) = handle(&shared, &conn, frame, None, None) {
                                return reason;
                            }
                        }
                        frame => {
                            held.push_back((frame, peer_inspection, receipt));
                            #[cfg(test)]
                            if let Some(observer) = observer { let _ = observer.send(()); }
                        }
                    }
                    continue;
                }
                if let Err(reason) = handle(&shared, &conn, frame, peer_inspection, receipt) {
                    return reason;
                }
            }
            // A held link still probes and still counts silence: probes and echoes bypass the
            // hold (above and `echo`), so a held peer answers and only a silent one trips this.
            _ = probe.tick() => {
                let silent = lock(&conn.answered_at).elapsed();
                if silent >= PROBE_SILENCE {
                    return format!("no clock echo for {silent:?}");
                }
                let id = conn.probe_sent.fetch_add(1, Ordering::Relaxed) + 1;
                // Written straight to the stream, never behind a hold: see `echo`.
                conn.write(&Frame::ClockProbe { id, sent: shared.clock.now() }, None);
                if let Some(guard) = shared.clock.guard() {
                    guard.refresh();
                }
            }
            _ = tick.tick() => {
                if held.is_empty() || shared.faults.holds(&conn.peer) {
                    continue;
                }
                let released = held.len();
                while let Some((frame, peer_inspection, receipt)) = held.pop_front() {
                    if let Err(reason) = handle(&shared, &conn, frame, peer_inspection, receipt) {
                        return reason;
                    }
                }
                tracing::info!(peer = %conn.peer, released, "net_hold_released_in");
            }
        }
    }
}

/// Answer the peer's clock probe `id`. Written straight to the stream, never queued behind a
/// hold or held data: the echo is the peer's liveness, and a queued one would also widen the
/// peer's round.
fn echo(shared: &Shared, conn: &Conn, id: u64, sent: Tick) {
    conn.write(
        &Frame::ClockEcho {
            id,
            sent,
            at: shared.clock.now(),
        },
        None,
    );
}

/// Take the echo of probe `id` as liveness, if it answers a probe this side sent and has not
/// seen answered: an echo of a future id or a duplicate is no round, and refreshes nothing.
fn echoed(conn: &Conn, id: u64) -> bool {
    if id > conn.probe_sent.load(Ordering::Relaxed)
        || id <= conn.probe_echoed.fetch_max(id, Ordering::Relaxed)
    {
        tracing::debug!(peer = %conn.peer, id, "net_clock_echo_unmatched");
        return false;
    }
    *lock(&conn.answered_at) = Instant::now();
    true
}

/// Handle one received frame. An error ends the link.
fn handle(
    shared: &Arc<Shared>,
    conn: &Arc<Conn>,
    frame: Frame,
    peer_inspection: Option<Instant>,
    confirmed_peer_boot: Option<BootId>,
) -> Result<(), String> {
    match frame {
        Frame::Msg(msg) => {
            receive(shared, conn, msg, peer_inspection);
            Ok(())
        }
        Frame::Reply { correlation, reply } => {
            let Some(waiter) = lock(&conn.pending).remove(&correlation) else {
                tracing::warn!(peer = %conn.peer, correlation, "net_reply_unclaimed");
                return Ok(());
            };
            match (waiter, reply) {
                (Waiter::Answer(tx), WireReply::Answer(answer)) => {
                    let _ = tx.send(answer.land());
                }
                (Waiter::Status(tx, confirmed), WireReply::Status(status)) => {
                    match NodeStatus::try_from(*status) {
                        Ok(status) => {
                            if let (Some(sender), Some(boot)) = (confirmed, confirmed_peer_boot) {
                                let _ = sender.send(boot);
                            }
                            let _ = tx.send(status);
                        }
                        // The waiter is dropped, so the caller's channel closes now; the link
                        // closes with the reason, so the next look fails fast and says why
                        // instead of logging this again for every poll (review-s2 F-015).
                        Err(error) => {
                            tracing::error!(peer = %conn.peer, %error, "net_status_undecodable");
                            return Err(format!("a status reply did not decode: {error}"));
                        }
                    }
                }
                // The node dropped the waiter unanswered: dropping ours closes the caller's
                // channel, as in one process.
                (_, WireReply::Dropped) => {}
                (_, other) => {
                    return Err(format!(
                        "reply {correlation} does not match its call: {other:?}"
                    ))
                }
            }
            Ok(())
        }
        Frame::ClockProbe { id, sent } => {
            echo(shared, conn, id, sent);
            Ok(())
        }
        Frame::ClockEcho { id, sent, at } => {
            if echoed(conn, id) {
                if let (Label::Node(peer), Some(guard)) = (&conn.peer, shared.clock.guard()) {
                    let received = shared.clock.now();
                    guard.observe(*peer, ClockSample { sent, at, received });
                }
            }
            Ok(())
        }
        Frame::Hello(_) | Frame::Welcome(_) | Frame::Refused { .. } => {
            Err("a handshake frame after the handshake".to_owned())
        }
    }
}

/// The app `lr` and `rdb_dev` run as, and `lr` passes to `rdb_node --admin-apps` (A-R480).
const DEFAULT_LR_ADMIN: &str = "admin";

/// Why a message may not come from `peer`, the label its connection's certificate names
/// (review-s2 F-008). The handshake proves who is at the other end; this holds every message
/// to it:
/// - an app holds no copy, so it sends client calls, `Inspect`, and a promote's `Plan` and
///   `FenceProven` (`Routed`, A-R415 C-3); any other kind from an app is refused;
/// - a copy move or a rebuild changes who holds a copy: the owner completes it with its own
///   store credentials, so only an app on `admin_apps` may send one (ruling A-R479). The
///   reason is the whole refusal, which [`receive`] answers the call with;
/// - a delete or a list (#147) names ids the node does not yet hold to the certificate's app,
///   so only an admin app or a node may send one; [`unscoped_verb`] names them. #154 replaces
///   this refusal with that node-side scope check (PR #178 review r4 T29, T30);
/// - a change feed call (`Changes`) names a tenant no certificate binds yet (#151), so only an
///   app on `admin_apps` may send one (owner ruling 2026-11-20, fail closed);
/// - a node may name no other node as a frame's `from`, an ask's or catch-up's `asker`, or a
///   landed result's `emitter`.
fn sender_refused(peer: &Label, msg: &WireMsg, admin_apps: &BTreeSet<String>) -> Option<String> {
    let claimed = match (peer, msg) {
        (Label::App(app), WireMsg::Client { call, to, .. })
            if !admin_apps.contains(app) && unscoped_verb(call).is_some() =>
        {
            let (verb, done) = unscoped_verb(call)?;
            return Some(format!(
                "app {app} is not an admin app on node {}: a {verb} over a link is refused for \
                 a non-admin app until the node checks the certificate's app against the ids it \
                 names (#154); add {app} to the node's admin apps (`rdb_node --admin-apps`, \
                 `NetConfig::admin_apps`) or make the call in process through a `ScopedDb`; \
                 {done}",
                to.0
            ));
        }
        (
            Label::App(app),
            WireMsg::Client {
                call:
                    call @ (wire::WireCall::Move { .. }
                    | wire::WireCall::Rebuild { .. }
                    | wire::WireCall::Refill { .. }
                    | wire::WireCall::ForgetTail { .. }
                    | wire::WireCall::AckPossibleLoss { .. }),
                to,
                ..
            },
        ) if !admin_apps.contains(app) => {
            let (verb, step) = match call {
                wire::WireCall::Move { .. } => ("move", crate::db::error::MOVE_STEP),
                wire::WireCall::Refill { .. } => ("refill", crate::db::error::REFILL_STEP),
                wire::WireCall::ForgetTail { .. } => {
                    ("forget-tail", crate::db::error::FORGET_TAIL_STEP)
                }
                wire::WireCall::AckPossibleLoss { .. } => (
                    "ack-possible-loss",
                    crate::db::error::ACK_POSSIBLE_LOSS_STEP,
                ),
                _ => ("rebuild", crate::db::error::REBUILD_STEP),
            };
            // App `admin` refused here is on a node whose list leaves it out: telling it to
            // run as `admin` would be false (critic-479 A6).
            let instead = if app == DEFAULT_LR_ADMIN {
                String::new()
            } else {
                format!(" or run the {verb} as an admin app (`lr` runs it as `admin`)")
            };
            return Some(format!(
                "app {app} is not an admin app on node {}: only an admin app may move, refill or \
                 rebuild a copy, forget a tail or ack a possible loss, and the node's operator \
                 names them; add {app} \
                 to the node's admin apps (`rdb_node --admin-apps`, \
                 `NetConfig::admin_apps`){instead}; {step}",
                to.0
            ));
        }
        // #170 review (owner ruling 2026-11-20, fail closed): a feed call names its tenant but
        // no certificate binds an app to one yet (#151), so only an app on `admin_apps`, whom
        // the operator trusts with every tenant, may read the feed. Nodes are trusted (below).
        (
            Label::App(app),
            WireMsg::Client {
                call: wire::WireCall::Changes { .. },
                to,
                ..
            },
        ) if !admin_apps.contains(app) => {
            return Some(format!(
                "app {app} may not read the change feed on node {}: the change feed needs the \
                 admin certificate until tenants are bound to certificates (#151); add {app} to \
                 the node's admin apps (`rdb_node --admin-apps`, `NetConfig::admin_apps`) only if \
                 it may read every tenant",
                to.0
            ));
        }
        (
            Label::App(_),
            WireMsg::Client { .. }
            | WireMsg::Inspect { .. }
            | WireMsg::Routed {
                kind:
                    rdb_core::contracts::event::KernelEvent::Recovery(
                        rdb_core::contracts::recovery::RecoveryEvent::Plan(_)
                        | rdb_core::contracts::recovery::RecoveryEvent::FenceProven(_),
                    ),
                ..
            },
        ) => return None,
        (Label::App(_), _) => return Some(format!("an app may not send {}", msg.name())),
        (Label::Node(_), WireMsg::Frame { from, .. }) => from.node,
        (Label::Node(_), WireMsg::PeerAsk { asker, .. } | WireMsg::CatchUp { asker, .. }) => *asker,
        (Label::Node(_), WireMsg::Landed { emitter, .. }) => *emitter,
        // Issue #61: each snapshot message names its sender, so it is held to the certificate
        // like a frame. The host's checks then read an authenticated node: the offer's primary,
        // a page's source, and a pull's or a refusal's planned receiver.
        (Label::Node(_), WireMsg::SnapshotOffer { offer, .. }) => offer.from,
        (Label::Node(_), WireMsg::SnapshotChunk { chunk, .. }) => chunk.from,
        (Label::Node(_), WireMsg::SnapshotPull { pull, .. }) => pull.node,
        (Label::Node(_), WireMsg::SnapshotOfferRefused { refused, .. }) => refused.node,
        (Label::Node(_), _) => return None,
    };
    match peer {
        Label::Node(node) if *node != claimed => Some(format!(
            "{} names node {} as its sender",
            msg.name(),
            claimed.0
        )),
        _ => None,
    }
}

/// The verb of a client call that names ids under any app's scope, which [`sender_refused`]
/// takes from an admin app or a node only until #154, and what a refusal of it did: a delete
/// ([`wire::WireChange::Delete`], alone or in a transaction) or a list ([`wire::WireLook::List`]).
fn unscoped_verb(call: &wire::WireCall) -> Option<(&'static str, &'static str)> {
    let deletes = |change: &wire::WireChange| matches!(change, wire::WireChange::Delete);
    match call {
        wire::WireCall::Put { change, .. } if deletes(change) => {
            Some(("delete", "nothing was deleted"))
        }
        wire::WireCall::Compile { puts, .. } if puts.iter().any(|put| deletes(&put.change)) => {
            Some(("delete", "nothing was deleted"))
        }
        wire::WireCall::Get {
            look: wire::WireLook::List { .. },
            ..
        } => Some(("list", "nothing was listed")),
        _ => None,
    }
}

/// Deliver a received message to the local node it names.
fn receive(shared: &Arc<Shared>, conn: &Arc<Conn>, msg: WireMsg, peer_inspection: Option<Instant>) {
    if let Some(reason) = sender_refused(&conn.peer, &msg, &shared.admin_apps) {
        tracing::warn!(peer = %conn.peer, msg = msg.name(), to = msg.to().0, %reason,
            "net_msg_sender_refused");
        // A refused call is answered, never left to time out: it changed nothing (A-R479).
        if let WireMsg::Client { reply, .. } = &msg {
            conn.out(Frame::Reply {
                correlation: *reply,
                reply: WireReply::Answer(WireAnswer::carry(&Answer::Error {
                    error: ApiError::invalid(reason),
                    request: None,
                })),
            });
        }
        return;
    }
    let client = match &msg {
        WireMsg::Client { call, .. } => {
            let n = shared.faults.next_client_request();
            let identity = call.identity();
            // One per client call, so debug (#158). Fault discovery enables this line and
            // startup probe refusals with `RUST_LOG=info,rdb_api::net::request=debug`.
            tracing::debug!(
                target: REQUEST_LOG_TARGET,
                n,
                client = identity.map(|identity| identity.client.0),
                request = identity.map(|identity| identity.request.0),
                call = call.name(),
                from = %conn.peer,
                to = msg.to().0,
                "net_client_request"
            );
            if shared.faults.drops_request(n) {
                tracing::info!(n, "net_fault_drop_request");
                return;
            }
            Some(n)
        }
        _ => None,
    };
    let name = msg.name();
    let to = msg.to();
    let asked = match &msg {
        WireMsg::Client { reply, .. } => Some((*reply, true)),
        WireMsg::Inspect { reply, .. } => Some((*reply, false)),
        _ => None,
    };
    let inbound = match wire::inbound(msg) {
        Ok(inbound) => inbound,
        Err(error) => {
            tracing::error!(peer = %conn.peer, msg = name, %error, "net_msg_undecodable");
            // A caller waits on its correlation: answer it, so a decode failure is a named
            // error now, not a timeout that says to wait (review-s2 F-015). A status has no
            // error to carry; its waiter is dropped, which closes the caller's channel at once.
            if let Some((correlation, client)) = asked {
                let reply = if client {
                    WireReply::Answer(WireAnswer::carry(&Answer::Error {
                        error: undecodable_call(to, &error.to_string()),
                        request: None,
                    }))
                } else {
                    WireReply::Dropped
                };
                conn.out(Frame::Reply { correlation, reply });
            }
            return;
        }
    };
    let Some(links) = shared.links.upgrade() else {
        return;
    };
    match inbound {
        Inbound::Plain(to, msg) => {
            if let Err(fault) = links.post_local(to, msg) {
                tracing::warn!(to = to.0, msg = name, ?fault, "net_deliver_unreachable");
            }
        }
        Inbound::Client {
            to,
            partition,
            call,
            reply,
        } => {
            let (tx, rx) = mpsc::channel();
            let posted = links.post_local(
                to,
                Msg::Client(Client {
                    partition,
                    call,
                    reply: tx,
                }),
            );
            if posted.is_err() {
                let error = ApiError::owner_fault(&format!(
                    "node {} is not served by {}",
                    to.0, shared.label
                ));
                conn.out(Frame::Reply {
                    correlation: reply,
                    reply: WireReply::Answer(WireAnswer::carry(&Answer::Error {
                        error,
                        request: None,
                    })),
                });
                return;
            }
            let conn = Arc::clone(conn);
            let faults = Arc::clone(&shared.faults);
            let n = client.expect("a client message was counted");
            let span = shared.span.clone();
            shared.rt.spawn_blocking(move || {
                let _entered = span.enter();
                let reply_frame = match rx.recv() {
                    Ok(answer) => {
                        if faults.drops_reply(n) {
                            tracing::info!(n, "net_fault_drop_reply");
                            return;
                        }
                        WireReply::Answer(WireAnswer::carry(&answer))
                    }
                    Err(_) => WireReply::Dropped,
                };
                conn.out(Frame::Reply {
                    correlation: reply,
                    reply: reply_frame,
                });
            });
        }
        Inbound::Inspect {
            to,
            partition,
            reply,
        } => {
            let (tx, rx) = mpsc::channel();
            let (confirmation_tx, confirmation_rx) = mpsc::channel();
            let inspection = match (&conn.peer, peer_inspection) {
                (Label::Node(peer), Some(received)) => Msg::InspectPeer {
                    partition,
                    peer: *peer,
                    connection: conn.id,
                    received,
                    confirmed: confirmation_tx,
                    reply: tx,
                },
                _ => Msg::Inspect {
                    partition,
                    reply: tx,
                },
            };
            if links.post_local(to, inspection).is_err() {
                conn.out(Frame::Reply {
                    correlation: reply,
                    reply: WireReply::Dropped,
                });
                return;
            }
            let conn = Arc::clone(conn);
            let span = shared.span.clone();
            shared.rt.spawn_blocking(move || {
                let _entered = span.enter();
                let reply_frame = match rx.recv() {
                    Ok(status) => WireReply::Status(Box::new(wire::WireNodeStatus::from(&status))),
                    Err(_) => WireReply::Dropped,
                };
                let frame = Frame::Reply {
                    correlation: reply,
                    reply: reply_frame,
                };
                let receipt = confirmation_rx.try_recv().ok();
                #[cfg(test)]
                let receipt = conn.faults.apply_startup_receipt_override(receipt);
                conn.out_with_receipt(frame, receipt);
            });
        }
    }
    let _ = to;
}

/// The answer to a client call `to`'s process could not decode (review-s2 F-015). It never
/// reached the node, so nothing ran; the same bytes fail the same way, so a retry will not help.
fn undecodable_call(to: NodeId, error: &str) -> ApiError {
    ApiError {
        kind: rdb_core::contracts::errors::ErrorKind::Unavailable,
        retry: rdb_core::contracts::errors::RetryRule::NotWired,
        no_mutation: true,
        detail: format!(
            "node {}'s process could not decode the call ({error}); it was not run, and sending \
             it again will not help: check both sides run the same build",
            to.0
        ),
        retry_after: None,
        too_large: None,
        fenced_status_id: None,
        owner_fault: false,
    }
}

/// Wait until this process's own node can take messages: registered in its [`Links`], which
/// `Db::open` does once the copy is open. A node process starts its links first, so without
/// this a peer handshakes with it, sends, and the message is dropped `Unreachable` (found
/// walking `lr up`: the owner's recovery ask was lost and it healed `DegradedRf2`). No wait
/// for an app.
async fn serving(shared: &Shared) {
    let Label::Node(me) = shared.label else {
        return;
    };
    let mut logged = false;
    loop {
        match shared.links.upgrade() {
            Some(links) if links.knows(me) => return,
            Some(_) => {}
            None => return,
        }
        if !logged {
            tracing::info!(node = me.0, "net_waiting_for_local_node");
            logged = true;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

fn own_hello(shared: &Shared) -> Hello {
    Hello {
        protocol_version: shared.protocol_version,
        label: shared.label.clone(),
        boot: shared.boot,
    }
}

fn envelope(frame: &Frame) -> Envelope {
    Envelope {
        body: wire::encode(frame).into(),
        confirmed_peer_boot: None,
    }
}

/// Dial node `node` at `address` for as long as this process runs, bringing the link up
/// again after each loss.
async fn dial(shared: Arc<Shared>, node: NodeId, address: String, tls: config_grpc::MtlsConfig) {
    let peer = Label::Node(node);
    let mut backoff = Duration::from_millis(100);
    let mut reported: Option<String> = None;
    loop {
        serving(&shared).await;
        // #80 S4: a retired node is not dialled; it would be refused at its first frame anyway.
        if !lock(&shared.members).contains(&node) {
            tokio::time::sleep(Duration::from_secs(1)).await;
            continue;
        }
        unmuted(&shared, node).await;
        let reason = match dial_once(&shared, node, &address, &tls).await {
            Ok(reason) => {
                backoff = Duration::from_millis(100);
                reason
            }
            Err(reason) => reason,
        };
        {
            let mut routes = lock(&shared.routes);
            if let Some(route) = routes.get_mut(&node) {
                if route.refused.is_none() {
                    route.last_error = Some(reason.clone());
                }
            }
        }
        if reported.as_ref() != Some(&reason) {
            tracing::info!(%peer, %address, %reason, "net_dial_failed");
            reported = Some(reason);
        }
        tokio::time::sleep(backoff).await;
        backoff = (backoff * 2).min(Duration::from_secs(1));
    }
}

/// Wait while this node is muted: a stopped process dials nobody, so its links stay down for
/// as long as the fault lasts (#107 slice 2b manual walk).
async fn unmuted(shared: &Shared, node: NodeId) {
    if !shared.faults.muted() {
        return;
    }
    tracing::info!(peer = node.0, "net_dial_muted");
    while shared.faults.muted() {
        tokio::time::sleep(faults::POLL).await;
    }
}

/// One dial: connect, handshake, then read until the link ends. `Ok` with why it ended once it
/// was up; `Err` with why it never came up.
async fn dial_once(
    shared: &Arc<Shared>,
    node: NodeId,
    address: &str,
    tls: &config_grpc::MtlsConfig,
) -> Result<String, String> {
    /// How long the probe on the failure path waits for a plain TCP connect.
    const PROBE: Duration = Duration::from_secs(5);
    /// The OS refused the connect: nothing listens at the address now.
    fn connection_refused(error: &(dyn std::error::Error + 'static)) -> bool {
        let mut source = Some(error);
        while let Some(cause) = source {
            if cause
                .downcast_ref::<std::io::Error>()
                .is_some_and(|io| io.kind() == std::io::ErrorKind::ConnectionRefused)
            {
                return true;
            }
            source = cause.source();
        }
        false
    }
    // Fault `refuse-links`: no dial, so no `Hello` names this node's boot to the peer.
    if shared.faults.refuses_links() {
        return Err("fault refuse-links: this node dials no link".to_owned());
    }
    let endpoint = tonic::transport::Endpoint::from_shared(format!("https://{address}"))
        .map_err(|error| format!("bad address {address}: {error}"))?
        .tls_config(tls.client_tls_config_for(&certs::node_domain(node)))
        .map_err(|error| format!("tls config: {error}"))?
        .connect_timeout(CONNECT)
        .tcp_nodelay(true);
    let failed = match tokio::time::timeout(CONNECT, endpoint.connect()).await {
        Ok(Ok(channel)) => Ok(channel),
        Ok(Err(error)) if tls_refused(&error) => {
            let reason = format!(
                "TLS handshake with {address} failed: {}; is {address} node-{} of this run, \
                 with certificates from the same CA?",
                error_chain(&error),
                node.0
            );
            tracing::warn!(peer = node.0, %reason, "net_handshake_refused");
            refuse(shared, node, &reason);
            return Err(format!("refused: {reason}"));
        }
        Ok(Err(error)) if connection_refused(&error) => Err(None),
        Ok(Err(error)) => Err(Some(error_chain(&error))),
        Err(_) => Err(Some(String::new())),
    };
    let channel = match failed {
        Ok(channel) => channel,
        Err(said) => {
            // Windows answers a closed loopback port only after ~2-3 s of SYN retries, past
            // `CONNECT`, so a timeout alone cannot tell a closed port from a silent listener.
            // A plain TCP connect, on this failure path only, says which (tester-s2 F1b/F1c).
            let probe = match said {
                None => Err(std::io::ErrorKind::ConnectionRefused.into()),
                Some(_) => {
                    match tokio::time::timeout(PROBE, tokio::net::TcpStream::connect(address)).await
                    {
                        Ok(probe) => probe.map(drop),
                        Err(_) => Err(std::io::ErrorKind::TimedOut.into()),
                    }
                }
            };
            let said = said.unwrap_or_default();
            return Err(match probe {
                Err(error) if error.kind() == std::io::ErrorKind::ConnectionRefused => {
                    // A closed port is redialled until the caller's wait ends (A-R273: an app
                    // started beside a cluster still coming up keeps waiting), so each refusal
                    // is logged.
                    tracing::debug!(peer = node.0, %address, "net_dial_connection_refused");
                    format!(
                        "nothing is listening at {address} (connection refused); is node-{} of \
                         this run running there?",
                        node.0
                    )
                }
                // The dial repeats until the caller stops waiting, so the text names no one
                // wait: "in 2s" read as the whole wait (tester-s2, F1b).
                Ok(()) if said.is_empty() => format!(
                    "no TLS answer from {address}: it accepts a connection but never answers the \
                     TLS hello, dial after dial; is {address} node-{} of this run?",
                    node.0
                ),
                Ok(()) => format!(
                    "connect to {address} failed: {said}; is {address} node-{} of this run?",
                    node.0
                ),
                Err(error) => format!(
                    "no answer from {address}: {error}; is node-{} of this run running there?",
                    node.0
                ),
            });
        }
    };
    let mut client = RdbNetClient::new(channel)
        .max_decoding_message_size(MAX_FRAME)
        .max_encoding_message_size(MAX_FRAME);
    let (tx, rx) = unbounded_channel();
    tx.send(envelope(&Frame::Hello(own_hello(shared))))
        .map_err(|_| "the outbound stream closed".to_owned())?;
    let mut inbound = client
        .link(Request::new(UnboundedReceiverStream::new(rx)))
        .await
        .map_err(|status| format!("link: {}", status.message()))?
        .into_inner();
    let first = tokio::time::timeout(HANDSHAKE, inbound.next())
        .await
        .map_err(|_| format!("no handshake answer in {HANDSHAKE:?}"))?;
    let frame = match first {
        Some(Ok(envelope)) => wire::decode(&envelope.body).map_err(|error| error.to_string())?,
        Some(Err(status)) => return Err(format!("handshake: {}", status.message())),
        None => return Err("the peer closed the link during the handshake".to_owned()),
    };
    let welcome = match frame {
        Frame::Welcome(welcome) => welcome,
        Frame::Refused { reason } => {
            tracing::warn!(peer = node.0, %reason, "net_handshake_refused");
            refuse(shared, node, &reason);
            return Err(format!("refused: {reason}"));
        }
        other => return Err(format!("handshake answered with {other:?}")),
    };
    if welcome.protocol_version != shared.protocol_version {
        let reason = format!(
            "node-{} speaks protocol_version {}, {} speaks {}",
            node.0, welcome.protocol_version, shared.label, shared.protocol_version
        );
        tracing::warn!(peer = node.0, %reason, "net_handshake_refused");
        refuse(shared, node, &reason);
        return Err(reason);
    }
    if welcome.label != Label::Node(node) {
        return Err(format!(
            "dialled node-{} and was answered by {}",
            node.0, welcome.label
        ));
    }
    let conn = register(shared, node, tx, welcome.boot)
        .ok_or_else(|| "this process's links shut down".to_owned())?;
    let reason = read(Arc::clone(shared), Arc::clone(&conn), inbound).await;
    close(shared, &conn, &reason);
    Ok(reason)
}

/// Whether a failed connect was a TLS failure: a certificate one side rejects, or an address
/// that does not speak TLS. rustls reports both as `io::ErrorKind::InvalidData`; nobody
/// listening is `ConnectionRefused` and a slow peer `TimedOut`, which waiting can heal. A TLS
/// failure is a refusal: the dial goes on, and a link that later comes up clears it.
fn tls_refused(error: &(dyn std::error::Error + 'static)) -> bool {
    let mut source = Some(error);
    while let Some(cause) = source {
        if cause
            .downcast_ref::<std::io::Error>()
            .is_some_and(|io| io.kind() == std::io::ErrorKind::InvalidData)
        {
            return true;
        }
        source = cause.source();
    }
    false
}

fn refuse(shared: &Shared, node: NodeId, reason: &str) {
    if let Some(route) = lock(&shared.routes).get_mut(&node) {
        route.refused = Some(reason.to_owned());
    }
}

/// `error` and its causes, joined by `: `. A cause whose text the line already ends with is
/// left out: rustls' and hyper's wrappers print their cause inside their own text, so the chain
/// read `X: X` and `tcp connect error: tcp connect error` (tester-s2 paper cut, W7).
fn error_chain(error: &dyn std::error::Error) -> String {
    let mut text = error.to_string();
    let mut source = error.source();
    while let Some(cause) = source {
        let said = cause.to_string();
        if !text.ends_with(&said) {
            text.push_str(": ");
            text.push_str(&said);
        }
        source = cause.source();
    }
    text
}

/// The listener side.
struct Service {
    shared: Arc<Shared>,
}

/// The stream a listener answers with.
type Outgoing =
    std::pin::Pin<Box<dyn tokio_stream::Stream<Item = Result<Envelope, Status>> + Send>>;

#[tonic::async_trait]
impl RdbNet for Service {
    type LinkStream = Outgoing;

    async fn link(
        &self,
        request: Request<Streaming<Envelope>>,
    ) -> Result<Response<Self::LinkStream>, Status> {
        let certs = request
            .peer_certs()
            .ok_or_else(|| Status::unauthenticated("no client certificate"))?;
        let leaf = certs
            .first()
            .ok_or_else(|| Status::unauthenticated("no client certificate"))?;
        let label = certs::label_from_der(leaf.as_ref()).ok_or_else(|| {
            Status::unauthenticated("the client certificate names no single rdb label")
        })?;
        let mut inbound = request.into_inner();
        let (tx, rx) = unbounded_channel::<Envelope>();
        let shared = Arc::clone(&self.shared);
        let span = shared.span.clone();
        let task = tokio::spawn(async move {
            let first = tokio::time::timeout(HANDSHAKE, inbound.next()).await;
            let hello = match first {
                Ok(Some(Ok(envelope))) => match wire::decode(&envelope.body) {
                    Ok(Frame::Hello(hello)) => hello,
                    Ok(other) => {
                        tracing::warn!(peer = %label, frame = ?other, "net_handshake_bad_first_frame");
                        return;
                    }
                    Err(error) => {
                        tracing::warn!(peer = %label, %error, "net_handshake_undecodable");
                        return;
                    }
                },
                _ => {
                    tracing::warn!(peer = %label, "net_handshake_missing");
                    return;
                }
            };
            // Fault `refuse-links`: no `Welcome`; the stream ends and the dial fails.
            if shared.faults.refuses_links() {
                tracing::info!(peer = %label, "net_handshake_refused_by_fault");
                return;
            }
            // Mute: a stopped process answers no handshake, so the dialler's link stays down.
            if shared.faults.muted() {
                // Debug: the dialler retries about once a second for as long as the mute lasts.
                tracing::debug!(peer = %label, "net_handshake_muted");
                return;
            }
            if let Some(reason) = refusal(&shared, &label, &hello) {
                tracing::warn!(peer = %label, %reason, "net_handshake_refused");
                let _ = tx.send(envelope(&Frame::Refused { reason }));
                return;
            }
            serving(&shared).await;
            let _ = tx.send(envelope(&Frame::Welcome(own_hello(&shared))));
            let conn = if let Label::Node(node) = &label {
                register(&shared, *node, tx, hello.boot)
            } else {
                let conn = new_conn(&shared, label.clone(), tx);
                if let Some(conn) = &conn {
                    tracing::info!(peer = %label, conn = conn.id, "net_app_link_up");
                }
                conn
            };
            // Refused: this process's links shut down while the link registered.
            let Some(conn) = conn else { return };
            let reason = read(Arc::clone(&shared), Arc::clone(&conn), inbound).await;
            close(&shared, &conn, &reason);
        }
        .instrument(span));
        // Tracked, so `Net::shutdown` ends it; past a shutdown it ends now.
        match &mut *lock(&self.shared.link_tasks) {
            Some(tasks) => {
                tasks.retain(|task| !task.is_finished());
                tasks.push(task.abort_handle());
            }
            None => task.abort(),
        }
        let outgoing = UnboundedReceiverStream::new(rx).map(Ok::<_, Status>);
        Ok(Response::new(Box::pin(outgoing)))
    }
}

/// Why a listener refuses `hello` from a peer whose certificate names `label`, or `None`.
fn refusal(shared: &Shared, label: &Label, hello: &Hello) -> Option<String> {
    if hello.protocol_version != shared.protocol_version {
        return Some(format!(
            "{label} speaks protocol_version {}, {} speaks {}",
            hello.protocol_version, shared.label, shared.protocol_version
        ));
    }
    if hello.label != *label {
        return Some(format!(
            "claimed to be {} but its certificate names {label}",
            hello.label
        ));
    }
    if let Label::Node(node) = label {
        if !lock(&shared.members).contains(node) {
            return Some(format!(
                "{label} is not a live member of {}'s database: node {} has no nodes/ record \
                 this node has applied yet; it is dialled again",
                shared.label, node.0
            ));
        }
    }
    None
}

/// A process's members at start: its boot peers, and itself for a node.
fn boot_members(label: &Label, peers: &BTreeSet<NodeId>) -> BTreeSet<NodeId> {
    let own = match label {
        Label::Node(own) => Some(*own),
        Label::App(_) => None,
    };
    peers.iter().copied().chain(own).collect()
}
