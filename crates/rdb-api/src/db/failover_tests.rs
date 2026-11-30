//! #81 C1: the planner over real links. Each row runs three node "processes" in this test
//! process, as `clock_guard_tests` does: a `Db`, a `Net` and a `Links` each, real TLS links,
//! one shared control store that each process reaches through its own [`CutStore`].
//!
//! A process is stopped, as `kill -STOP` stops one, with the fault file's `mute` and
//! `cut-control` together: its links read nothing and write nothing, probes included, and its
//! grant stops renewing. A stop is a pause, as `resume` shows. An exit is `Net::shutdown` (or
//! dropping the last `Arc<Net>`): it ends every link, accepted ones too, and stops listening
//! (`own81_net_shutdown_leaves_no_link_answering`); [`Rig::restart`] uses it.

use super::reopen_tests::{config, fast, open_app, runtime};
use super::*;
use crate::net::faults::{CutStore, Faults};
use crate::net::{certs, wire::Label, Net, NetConfig, PROTOCOL_VERSION};
use crate::planner::Failover;
use crate::test_store::{ClockOnPut, CutCalls, HoldAt, PrefixCut, PutHold};
use rdb_core::authority::partition::PartitionLifecycle;
use rdb_core::contracts::ids::ReplicaRole;

/// One node process.
struct Proc {
    db: Db,
    net: Arc<Net>,
    faults: Arc<Faults>,
    boot: BootId,
}

struct Rig {
    rt: tokio::runtime::Runtime,
    store: Arc<dyn ConfigStore>,
    _dirs: Vec<Box<dyn std::any::Any>>,
    cert_dir: std::path::PathBuf,
    /// The database folder every process opens (`nodes/{n}` each), for [`Rig::restart`].
    dir: std::path::PathBuf,
    addrs: BTreeMap<NodeId, String>,
    procs: Vec<Proc>,
    partitions: u32,
    /// The cut of each node [`opened_cut`] cut: its own `grants/{node}` writes, installed
    /// before that node opened.
    grant_cuts: BTreeMap<NodeId, Arc<PrefixCut>>,
}

impl Drop for Rig {
    fn drop(&mut self) {
        for proc in &mut self.procs {
            proc.db.shutdown();
        }
    }
}

const APP: &str = "own81-app";

/// A grant short enough for a row to wait out.
fn budgets() -> Budgets {
    Budgets {
        grant_millis: 3_000,
        ..fast()
    }
}

/// `n` of the rig's grant lifetimes ([`budgets`]), the unit a row's deadline is counted in:
/// README's "No fixed sleeps" asks for a multiple of the configured timeout, not a literal.
/// [`until`] and [`logged_at_least_within`] stretch it by `RETCD_TEST_DEADLINE_SCALE`.
fn lifetimes(n: u32) -> Duration {
    Duration::from_millis(budgets().grant_millis) * n
}

/// The planner the rows run: polls often, so the measured time is the rule's, not the poll's.
fn failover() -> Failover {
    Failover {
        poll: Duration::from_millis(200),
        ..Failover::default()
    }
}

/// A database of `partitions` partitions, formed by one all-nodes open, written once, closed.
fn formed(rt: &tokio::runtime::Runtime, dir: &Path, store: &Arc<dyn ConfigStore>, partitions: u32) {
    formed_seeded(rt, dir, store, partitions, &|_| {});
}

/// [`formed`], running `seed` on the forming open once it is ready, before it closes.
fn formed_seeded(
    rt: &tokio::runtime::Runtime,
    dir: &Path,
    store: &Arc<dyn ConfigStore>,
    partitions: u32,
    seed: &dyn Fn(&Db),
) {
    let mut db = rt
        .block_on(Db::open_with(
            DbConfig {
                partitions: Some(partitions),
                ..config(dir)
            },
            Arc::clone(store),
            rt.handle().clone(),
            fast(),
        ))
        .expect("the forming open");
    db.wait_ready(crate::host::test_patience(Duration::from_secs(30)))
        .expect("the forming open is ready");
    seed(&db);
    db.shutdown();
}

/// Three node processes over a database of `partitions`, each running `failover`.
fn rig(partitions: u32, failover: Option<Failover>) -> Rig {
    rig_with(partitions, [failover; 3])
}

/// [`rig`], with node `n`'s process running `failovers[n - 1]`.
fn rig_with(partitions: u32, failovers: [Option<Failover>; 3]) -> Rig {
    let rig = opened(partitions, failovers);
    rig.wait_ready();
    rig.wait_for_owner_grants();
    rig
}

/// A populated, closed store starts on three real peer links. The former owner's startup
/// reads its old pins, then a promotion commits while that startup is still waiting for the
/// reply to its own expired-grant deletion. Its supervisor can reopen the same store as a
/// follower exactly once. No running primary is cut or killed by this test.
#[config_log::retcd_test]
fn startup_owner_handoff_rejoins_the_same_store_as_a_regular_follower() {
    let (key, value) = (b"startup-owner-handoff", b"same durable value");
    let mut former_store = None;
    let mut rig = opened_parts(
        1,
        [None; 3],
        &|db| {
            let group = group_of(db, 1);
            let put = db.put_in(group, key, value, None).expect("seed write");
            db.wait_durable(group, (put.generation, put.seq), lifetimes(2))
                .expect("the seed is durable on all three original copies");
        },
        &mut |node, store| {
            if node != NodeId(1) {
                return store;
            }
            let gate = crate::test_store::CallGate::new(store);
            gate.arm_delete_reply(&ControlKey::Grant(node).encode());
            former_store = Some(Arc::clone(&gate));
            gate
        },
    );
    let gate = former_store.expect("the former owner's startup is gated");
    let release = crate::test_store::ReleaseOnUnwind::default();
    release.watch(&gate);
    until(
        "the former owner read its old pins and cleared the old grant",
        lifetimes(5),
        || gate.parked() == 1,
    );
    let former_boot = rig.procs[0].boot;
    let promoted = rig.procs[2]
        .db
        .promote_partition(PARTITION, NodeId(3), Some(NodeId(1)))
        .expect("the new owner commits its two-copy placement");
    assert_eq!(rig.owner(1), NodeId(3));
    assert_eq!(rig.members(1).len(), 2);
    gate.release();
    until(
        "fresh authority permits the former owner's startup reopen",
        lifetimes(5),
        || rig.procs[0].db.startup_rejoin_wanted(),
    );
    // The owner still reports the same valid two-copy placement on every retry.
    // Only the receipt attached to its reply changes. Before and after these refusals
    // the same failed startup must pass the public gate with the real receipt.
    for receipt in [None, Some(BootId(former_boot.0 + 1))] {
        let replaced = rig.procs[2].faults.with_startup_receipt(receipt, || {
            assert!(
                !rig.procs[0].db.startup_rejoin_wanted(),
                "receipt {receipt:?} allowed a reopen"
            );
        });
        assert!(replaced > 0, "the owner sent an otherwise valid reply");
    }
    // Let one matching reply enter the excluded node's inbound hold queue. Release it
    // before the startup deadline. Every retry would also be held, but only the first
    // reply is released, so losing its boot receipt on release cannot pass this check.
    let receiver_faults = Arc::clone(&rig.procs[0].faults);
    let (queued, held) = std::sync::mpsc::channel();
    receiver_faults.watch_held_startup_receipts(Some(queued));
    let (done, released) = std::sync::mpsc::channel();
    let patience = crate::host::test_patience(Duration::from_secs(5));
    let release_faults = Arc::clone(&receiver_faults);
    std::thread::spawn(move || {
        let observed = held.recv_timeout(patience).is_ok();
        release_faults.apply("");
        let _ = done.send(observed);
    });
    let reopen = rig.procs[0].db.startup_rejoin_wanted();
    receiver_faults.watch_held_startup_receipts(None);
    receiver_faults.apply("");
    assert!(
        released
            .recv_timeout(patience)
            .expect("inbound hold watcher"),
        "no eligible reply reached the inbound hold queue"
    );
    assert!(
        reopen,
        "the released matching receipt must authorize the startup reopen"
    );
    assert!(rig.procs[0].db.ownership(PARTITION).is_none());
    assert_eq!(
        rig.procs[0].db.restart_wanted(),
        None,
        "default supervisor does not opt in"
    );
    rig.restart_unready(0, None);
    let follower_boot = rig.procs[0].boot;
    assert!(follower_boot > former_boot);
    assert_eq!(rig.procs[0].db.heal_state(), HealState::NotNeeded);
    assert_eq!(rig.procs[0].db.restart_wanted(), None);
    let (app, _net, _links) = rig.app(&ALL_NODES);
    until(
        "the new owner readmits the returned boot as regular",
        lifetimes(8),
        || {
            let record = rig.record(1);
            if record.owner != NodeId(3) || record.generation <= promoted.generation {
                return false;
            }
            app.fresh_looks(&ALL_NODES, Duration::from_millis(100))
                .get(&NodeId(3))
                .and_then(|result| result.as_ref().ok())
                .is_some_and(|owner| {
                    owner.admits == Some(true)
                        && owner
                            .pinned
                            .iter()
                            .filter(|m| m.role.may_qualify_ack())
                            .count()
                            == 3
                        && owner.pinned.iter().any(|member| {
                            member.node == NodeId(1)
                                && member.boot == follower_boot
                                && member.role == ReplicaRole::RegularSecondary
                        })
                })
        },
    );
    let group = group_of(&app, 1);
    let read = app
        .get_in(group, key)
        .expect("read the seed through the new owner");
    assert_eq!(
        read.value.as_ref().map(|(_, bytes)| bytes.as_ref()),
        Some(&value[..])
    );
    let marker = app
        .put_in(group, b"readmitted", b"marker", None)
        .expect("write a fresh position");
    app.wait_durable(group, (marker.generation, marker.seq), lifetimes(2))
        .expect("the new position is durable on all three regular members");
    until(
        "three direct live peers report the new generation's durable point",
        lifetimes(3),
        || {
            let fresh = app.fresh_looks(&ALL_NODES, Duration::from_millis(100));
            fresh.len() == 3
                && fresh.into_iter().all(|(node, status)| {
                    status.is_ok_and(|status| {
                        status.node == node
                            && status.holds.is_some_and(|holding| {
                                holding.generation == marker.generation
                                    && !holding.is_restored()
                                    && holding.durable >= marker.seq.0
                            })
                    })
                })
        },
    );
}

/// [`rig_with`] up to every process open, before any is ready: no node has recovered its
/// partitions, so `grants/{node}` still holds the forming open's record, at that open's boot.
fn opened(partitions: u32, failovers: [Option<Failover>; 3]) -> Rig {
    opened_cut(partitions, failovers, None)
}

/// [`opened`], with `cut`'s own `grants/{cut}` writes cut ([`PrefixCut`]) from before it
/// opens, so the node can take no grant of its own at its boot, however long the rest of the
/// setup takes, until the row lifts it; every other call passes, so it opens (PR #119 review).
/// Ordinary callers pass `None` and start without faults.
fn opened_cut(partitions: u32, failovers: [Option<Failover>; 3], cut: Option<NodeId>) -> Rig {
    opened_timed(partitions, failovers, cut, Timeouts::default())
}

/// [`opened_cut`], with every process opened with `timeouts`.
fn opened_timed(
    partitions: u32,
    failovers: [Option<Failover>; 3],
    cut: Option<NodeId>,
    timeouts: Timeouts,
) -> Rig {
    let mut grant_cuts = BTreeMap::new();
    let store: Arc<dyn ConfigStore> = Arc::new(config_testkit::MemStore::new());
    let mut rig = opened_on(
        store,
        partitions,
        failovers,
        &|_| {},
        timeouts,
        &mut |node, control| {
            if cut != Some(node) {
                return control;
            }
            let grant_cut =
                PrefixCut::new(control, &ControlKey::Grant(node).encode(), CutCalls::Writes);
            grant_cuts.insert(node, Arc::clone(&grant_cut));
            grant_cut
        },
    );
    rig.grant_cuts = grant_cuts;
    rig
}

/// [`opened`], formed by [`formed_seeded`] with `seed`, and with each node's control store
/// passed through `wrap` before its process opens (#172: a row's gate on one node's calls).
fn opened_parts(
    partitions: u32,
    failovers: [Option<Failover>; 3],
    seed: &dyn Fn(&Db),
    wrap: &mut dyn FnMut(NodeId, Arc<dyn ConfigStore>) -> Arc<dyn ConfigStore>,
) -> Rig {
    let store: Arc<dyn ConfigStore> = Arc::new(config_testkit::MemStore::new());
    opened_on(
        store,
        partitions,
        failovers,
        seed,
        Timeouts::default(),
        wrap,
    )
}

/// [`opened_parts`] over `store`, which every process and restart reaches (#172: a row that
/// keeps every version of a key).
fn opened_on(
    store: Arc<dyn ConfigStore>,
    partitions: u32,
    failovers: [Option<Failover>; 3],
    seed: &dyn Fn(&Db),
    timeouts: Timeouts,
    wrap: &mut dyn FnMut(NodeId, Arc<dyn ConfigStore>) -> Arc<dyn ConfigStore>,
) -> Rig {
    let rt = runtime();
    let dir = config_testkit::fs::temp_dir();
    let cert_dir = config_testkit::fs::temp_dir();
    let labels: Vec<Label> = ALL_NODES
        .iter()
        .map(|node| Label::Node(*node))
        .chain([Label::App(APP.to_owned())])
        .collect();
    certs::generate(cert_dir.path(), &labels).expect("certs");
    formed_seeded(&rt, dir.path(), &store, partitions, seed);
    let listeners: Vec<tokio::net::TcpListener> = ALL_NODES
        .iter()
        .map(|_| rt.block_on(config_testkit::ports::ephemeral_listener()).0)
        .collect();
    let addrs: BTreeMap<NodeId, String> = ALL_NODES
        .iter()
        .zip(&listeners)
        .map(|(node, listener)| (*node, listener.local_addr().expect("bound").to_string()))
        .collect();
    let procs = {
        let _entered = rt.enter();
        ALL_NODES
            .iter()
            .zip(listeners)
            .zip(failovers)
            .map(|((node, listener), failover)| {
                let node = *node;
                start_proc(
                    &rt,
                    dir.path(),
                    cert_dir.path(),
                    &addrs,
                    &store,
                    node,
                    listener,
                    failover,
                    timeouts,
                    |control| wrap(node, control),
                )
            })
            .collect()
    };
    let rig = Rig {
        rt,
        store,
        cert_dir: cert_dir.path().to_path_buf(),
        dir: dir.path().to_path_buf(),
        _dirs: vec![Box::new(dir), Box::new(cert_dir)],
        addrs,
        procs,
        partitions,
        grant_cuts: BTreeMap::new(),
    };
    rig
}

/// Start node `node`'s process on `listener`, at the next boot of `dir`: its `Net` and its
/// `Db`, the `Db` reaching `store` through a [`CutStore`] on the process's own faults, and
/// `wrap` around that (a row's extra cut).
#[allow(clippy::too_many_arguments)]
fn start_proc(
    rt: &tokio::runtime::Runtime,
    dir: &std::path::Path,
    cert_dir: &std::path::Path,
    addrs: &BTreeMap<NodeId, String>,
    store: &Arc<dyn ConfigStore>,
    node: NodeId,
    listener: tokio::net::TcpListener,
    failover: Option<Failover>,
    timeouts: Timeouts,
    wrap: impl FnOnce(Arc<dyn ConfigStore>) -> Arc<dyn ConfigStore>,
) -> Proc {
    let _entered = rt.enter();
    let boot = next_boot(dir).expect("a boot");
    let label = Label::Node(node);
    let links = Links::new();
    let faults = Faults::new();
    let net = Net::start(
        NetConfig {
            tls: certs::load(cert_dir, &label).expect("node certs"),
            label,
            boot,
            peers: ALL_NODES.iter().copied().filter(|n| *n != node).collect(),
            dial: NetConfig::dial_lower(node, addrs),
            protocol_version: PROTOCOL_VERSION,
            admin_apps: BTreeSet::new(),
            faults: Arc::clone(&faults),
        },
        &links,
        Some(listener),
    )
    .expect("the node's net starts");
    let control = wrap(CutStore::new(Arc::clone(store), Arc::clone(&faults)));
    let db = rt
        .block_on(Db::open_with(
            DbConfig {
                local: vec![node],
                links: Some(links),
                boot: Some(boot),
                failover,
                timeouts,
                ..config(dir)
            },
            control,
            rt.handle().clone(),
            budgets(),
        ))
        .unwrap_or_else(|e| panic!("node {}'s process opens: {e}", node.0));
    Proc {
        db,
        net,
        faults,
        boot,
    }
}

impl Rig {
    /// Stop process `i` for good, as a crash and a supervisor's start would, and start node
    /// `i + 1` again on its folder and address at a new boot, running `failover`.
    fn restart(&mut self, i: usize, failover: Option<Failover>) {
        self.restart_unready(i, failover);
        self.procs[i]
            .db
            .wait_ready(crate::host::test_patience(Duration::from_secs(30)))
            .expect("the restarted process is ready");
    }

    /// [`Self::restart`], not waiting for the new process to be ready: its heal may fail.
    fn restart_unready(&mut self, i: usize, failover: Option<Failover>) {
        self.restart_wrapped(i, failover, |control| control);
    }

    /// [`Self::restart_unready`], the new process's control store passed through `wrap` (#172:
    /// a gate on the restarted node's calls).
    fn restart_wrapped(
        &mut self,
        i: usize,
        failover: Option<Failover>,
        wrap: impl FnOnce(Arc<dyn ConfigStore>) -> Arc<dyn ConfigStore>,
    ) {
        let node = ALL_NODES[i];
        // `Db::shutdown` leaves the links up; `Net::shutdown` ends them, as the process's exit
        // would, so the peers meet the new boot when it dials or is dialled.
        self.procs[i].db.shutdown();
        self.procs[i].net.shutdown();
        drop(self.procs.remove(i));
        let listener = self.rt.block_on(async {
            let deadline = Instant::now() + crate::host::test_patience(Duration::from_secs(5));
            loop {
                match tokio::net::TcpListener::bind(&self.addrs[&node]).await {
                    Ok(listener) => break listener,
                    Err(e) if Instant::now() < deadline => {
                        tracing::debug!(error = %e, "own81_restart_bind_retry");
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                    Err(e) => panic!("node {}'s address again: {e}", node.0),
                }
            }
        });
        let proc = start_proc(
            &self.rt,
            &self.dir,
            &self.cert_dir,
            &self.addrs,
            &self.store,
            node,
            listener,
            failover,
            Timeouts::default(),
            wrap,
        );
        self.procs.insert(i, proc);
    }

    /// The members `partitions/{partition}` pins.
    fn members(&self, partition: u32) -> Vec<rdb_core::authority::partition::RecordMember> {
        let key = ControlKey::Partition(PartitionId(partition)).encode();
        self.rt
            .block_on(self.store.get(config_core::GetRequest {
                key: Bytes::from(key),
            }))
            .expect("the store answers")
            .record
            .and_then(|found| {
                rdb_core::authority::partition::RecordMember::decode_all(&found.value)
            })
            .unwrap_or_default()
    }
}

impl Rig {
    fn wait_ready(&self) {
        for proc in &self.procs {
            proc.db
                .wait_ready(crate::host::test_patience(Duration::from_secs(30)))
                .expect("every process is ready");
        }
    }

    /// `wait_ready` can answer before an owner has taken its grant: `grants/{node}` still holds
    /// the forming open's record, at that open's boot, until the node's recovery replaces it.
    /// Wait until each process that owns a partition holds a grant at its own boot. A node
    /// that owns none takes no grant.
    fn wait_for_owner_grants(&self) {
        until(
            "every owner holds a grant at its own boot",
            Duration::from_secs(30),
            || {
                let grants = self.grants();
                self.procs.iter().zip(ALL_NODES).all(|(proc, node)| {
                    self.owned_by(node).is_empty()
                        || grants
                            .get(&node)
                            .is_some_and(|grant| grant.boot == proc.boot && !grant.frozen)
                })
            },
        );
    }

    /// Stop process `i` as `kill -STOP` would, from outside: links silent, grant not renewed.
    fn stop(&self, i: usize) {
        self.procs[i].faults.apply("mute\ncut-control\n");
    }

    /// `kill -CONT`.
    fn resume(&self, i: usize) {
        self.procs[i].faults.apply("");
    }

    /// Let `node` write its own grant again ([`opened_cut`]).
    fn lift_grant_cut(&self, node: NodeId) {
        self.grant_cuts[&node].lift();
    }

    /// `planner/grant`, read from the store. Rows wait on the store, never by polling the log:
    /// each `logged` call flushes the test log and reads it whole, and polling it every 20 ms
    /// starved the nodes until their grants ran out.
    fn planner_grant(&self) -> Option<rdb_core::authority::grant::GrantRecord> {
        self.rt
            .block_on(self.store.get(config_core::GetRequest {
                key: Bytes::from(ControlKey::PlannerGrant.encode()),
            }))
            .expect("the store answers")
            .record
            .map(|found| {
                rdb_core::authority::grant::GrantRecord::decode(&found.value).expect("a grant")
            })
    }

    fn grants(&self) -> BTreeMap<NodeId, rdb_core::authority::grant::GrantRecord> {
        self.rt
            .block_on(self.store.list(config_core::ListRequest {
                prefix: Bytes::from_static(ControlPrefix::Grants.encode().as_bytes()),
                max_items: 0,
                max_bytes: 0,
            }))
            .expect("the store answers")
            .records
            .iter()
            .map(|found| {
                let grant =
                    rdb_core::authority::grant::GrantRecord::decode(&found.value).expect("a grant");
                (grant.node, grant)
            })
            .collect()
    }

    fn owner(&self, partition: u32) -> NodeId {
        self.record(partition).owner
    }

    fn record(&self, partition: u32) -> PartitionRecord {
        self.rt
            .block_on(admin::read_partition(&*self.store, PartitionId(partition)))
            .unwrap_or_else(|e| panic!("partitions/{partition}: {e}"))
            .0
    }

    fn owned_by(&self, node: NodeId) -> Vec<u32> {
        (1..=self.partitions)
            .filter(|p| self.owner(*p) == node)
            .collect()
    }

    /// An app-only `Db` linked to `peers`.
    fn app(&self, peers: &[NodeId]) -> (Db, Arc<Net>, Arc<Links>) {
        let _entered = self.rt.enter();
        let label = Label::App(APP.to_owned());
        let links = Links::new();
        let net = Net::start(
            NetConfig {
                tls: certs::load(&self.cert_dir, &label).expect("app certs"),
                label,
                boot: BootId(0),
                peers: peers.iter().copied().collect(),
                dial: peers
                    .iter()
                    .map(|node| (*node, self.addrs[node].clone()))
                    .collect(),
                protocol_version: PROTOCOL_VERSION,
                admin_apps: BTreeSet::new(),
                faults: Faults::new(),
            },
            &links,
            None,
        )
        .expect("the app's net starts");
        self.rt
            .block_on(net.wait_up(peers, crate::host::test_patience(Duration::from_secs(30))))
            .expect("the app reaches its peers");
        let db = open_app(&self.rt, &self.store, &links, ClientId(2));
        (db, net, links)
    }
}

/// An affinity group that maps to `partition` in a `Db` of that many partitions.
fn group_of(db: &Db, partition: u32) -> AffinityId {
    (1..1_000_000)
        .map(AffinityId)
        .find(|group| db.partition_for(*group) == PartitionId(partition))
        .expect("some group maps to every partition")
}

/// Put in `group` until one lands, or panic with the last refusal.
fn put_lands(db: &Db, group: AffinityId, within: Duration) -> PutOk {
    let deadline = Instant::now() + crate::host::test_patience(within);
    loop {
        match db.put_in(group, b"after", b"1", None) {
            Ok(put) => return put,
            Err(refused) => assert!(
                Instant::now() < deadline,
                "no put landed within {within:?}: {refused:?}"
            ),
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// Wait on a condition a live system will reach: no fixed sleep decides the result.
pub(super) fn until(what: &str, within: Duration, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + crate::host::test_patience(within);
    while !done() {
        assert!(Instant::now() < deadline, "not within {within:?}: {what}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// `logged`, waited on until it holds `n` lines. Polls every 250 ms: each read flushes the log
/// and reads it whole, and polling faster starves the nodes.
fn logged_at_least(method: &str, message: &str, n: usize) -> Vec<serde_json::Value> {
    logged_at_least_within(method, message, n, Duration::from_secs(10))
}

fn logged_at_least_within(
    method: &str,
    message: &str,
    n: usize,
    within: Duration,
) -> Vec<serde_json::Value> {
    let deadline = Instant::now() + crate::host::test_patience(within);
    loop {
        let lines = logged(method, message);
        if lines.len() >= n || Instant::now() >= deadline {
            return lines;
        }
        std::thread::sleep(Duration::from_millis(250));
    }
}

fn logged(method: &str, message: &str) -> Vec<serde_json::Value> {
    config_testkit::logs::lines_for_current_test(module_path!(), method)
        .into_iter()
        .filter(|line| line["@m"] == message)
        .collect()
}

/// The promotes the planner committed, each logged once: `planner_promoted` when its grant
/// was still held as the promote returned, `planner_promote_observed` when it lapsed during
/// the promote. Under load the grant can lapse mid-promote, so a row that counts commits
/// counts both (PR #171 review: `own81_sweep_restarts_after_freeze` logged the observed line
/// once at load 31, and failed asserting the held one).
fn promotes(method: &str) -> Vec<serde_json::Value> {
    config_testkit::logs::lines_for_current_test(module_path!(), method)
        .into_iter()
        .filter(|line| line["@m"] == "planner_promoted" || line["@m"] == "planner_promote_observed")
        .collect()
}

/// [`promotes`], polled until it holds at least `n` lines or 10 s (scaled) pass.
fn promotes_at_least(method: &str, n: usize) -> Vec<serde_json::Value> {
    let deadline = Instant::now() + crate::host::test_patience(Duration::from_secs(10));
    loop {
        let lines = promotes(method);
        if lines.len() >= n || Instant::now() >= deadline {
            return lines;
        }
        std::thread::sleep(Duration::from_millis(250));
    }
}

/// B1's allowance for one wave of promotes (`max_concurrent` at once): two looks, the
/// `Fencing` write, the target's landing and the `Serving` commit, stretched by
/// `RETCD_TEST_DEADLINE_SCALE` as a wait. Measured on this rig: see [`b1_bound`].
const T_PROMOTE: Duration = Duration::from_secs(2);

/// B1's stated upper bound on the time from a stop to the last of `moving` partitions moved,
/// under the rig's [`budgets`] and `failover`:
/// `max(G + eps + delta, silent_after) + 2 * poll + look_within + T_promote * ceil(moving / max_concurrent)`.
/// The stopped owner's grant and the planner grant (when the stopped node held it) both run out
/// by `G + eps + delta` after the stop, since both were renewed before it; the judge also wants
/// `silent_after` of link silence. One poll for a running planner to take `planner/grant`, one
/// for its next sweep; the sweep's look at the dead owner waits `look_within`, the read
/// timeout; then the promotes run `max_concurrent` at a time.
fn b1_bound(moving: usize, failover: &Failover) -> Duration {
    let b = budgets();
    let expired =
        Duration::from_millis(b.grant_millis + b.clock_error_millis + b.dispatch_margin_millis)
            .max(failover.silent_after);
    let waves = u32::try_from(moving.div_ceil(failover.max_concurrent)).expect("few waves");
    let look_within = Timeouts::default().read;
    expired + failover.poll * 2 + look_within + crate::host::test_patience(T_PROMOTE) * waves
}

/// V7 and B1: stop node 1's process for longer than G. Every partition it owned moves to a
/// node that runs, within [`b1_bound`], nothing else moves, and a put lands on each moved
/// partition through an app linked to the two that run. Prints and logs the time from the stop
/// to the last move.
fn stopped_owner_every_partition_moves(method: &str, partitions: u32) {
    let rig = rig(partitions, Some(failover()));
    let dead = NodeId(1);
    let moving = rig.owned_by(dead);
    assert!(!moving.is_empty(), "node 1 owns some partition");
    let staying: Vec<(u32, NodeId)> = (1..=partitions)
        .filter(|p| !moving.contains(p))
        .map(|p| (p, rig.owner(p)))
        .collect();
    until("a planner holds its grant", Duration::from_secs(20), || {
        rig.planner_grant().is_some()
    });

    // A cold start raises no alert (lead ruling 2), and the rig has waited for every owner's
    // own grant, so this is 0 in a passing run. Counted anyway so that only alerts after the
    // stop count against the running nodes.
    let setup_alerts = logged(method, "planner_owner_alive_not_serving").len();
    let bound = b1_bound(moving.len(), &failover());
    let stopped = Instant::now();
    rig.stop(0);
    // The wait outlasts the bound, so a slow move fails on the bound, with its time.
    until(
        "every partition of node 1 moves",
        Duration::from_secs(60).max(bound),
        || moving.iter().all(|p| rig.owner(*p) != dead),
    );
    let took = stopped.elapsed();
    println!(
        "own81_b1 partitions={partitions} moved={} time_to_new_primary_ms={} bound_ms={}",
        moving.len(),
        took.as_millis(),
        bound.as_millis()
    );
    let floor =
        budgets().grant_millis + budgets().clock_error_millis + budgets().dispatch_margin_millis;
    assert!(
        took >= Duration::from_millis(floor),
        "moved {took:?} after the stop, before the grant could have run out ({floor} ms)"
    );
    assert!(
        took <= bound,
        "{} partitions moved {took:?} after the stop, past B1's bound {bound:?}",
        moving.len()
    );

    for p in &moving {
        let record = rig.record(*p);
        assert!(
            matches!(record.owner, NodeId(2 | 3)),
            "partition {p} moved to a running node: {record:?}"
        );
    }
    for (p, owner) in &staying {
        assert_eq!(rig.owner(*p), *owner, "partition {p} did not move");
    }
    let silent = logged(method, "planner_node_silent");
    assert!(
        silent
            .iter()
            .any(|line| line["node"] == 1 && line["reason"] == "silent_and_expired"),
        "{silent:?}"
    );
    // Nodes 2 and 3 kept renewing: no planner ever saw their grants run out.
    let alerts = logged(method, "planner_owner_alive_not_serving");
    assert_eq!(
        alerts.len(),
        setup_alerts,
        "the running nodes stayed healthy: {alerts:?}"
    );
    // The record moves at the commit; the promote's line ([`promotes`]) follows when it returns.
    let promoted = promotes_at_least(method, moving.len());
    let mut moved: Vec<u64> = promoted
        .iter()
        .filter_map(|line| line["partition"].as_u64())
        .collect();
    moved.sort_unstable();
    moved.dedup();
    assert_eq!(
        moved,
        moving.iter().map(|p| u64::from(*p)).collect::<Vec<_>>(),
        "one promote line per moved partition: {promoted:?}"
    );
    let (app, _net, _links) = rig.app(&[NodeId(2), NodeId(3)]);
    for p in &moving {
        put_lands(&app, group_of(&app, *p), Duration::from_secs(30));
    }
    tracing::info!(
        partitions,
        moved = moving.len(),
        took_ms = took.as_millis(),
        bound_ms = bound.as_millis(),
        "own81_b1_time_to_new_primary"
    );
}

/// V7 and B1 at a small count: 6 partitions, node 1 owns 2. Integration (~10 s): waits out a
/// 3 s grant, its margins, a look and the promotes, then asserts B1's bound ([`b1_bound`]).
/// Cut: `judge` answers `Alive` for an expired grant; nothing moves, red at the first wait.
#[config_log::retcd_test]
fn own81_v7_b1_a_stopped_owner_has_every_partition_moved() {
    const METHOD: &str = "own81_v7_b1_a_stopped_owner_has_every_partition_moved";
    stopped_owner_every_partition_moves(METHOD, 6);
}

/// B1 at 512 partitions (acceptance: "within a stated bound"), node 1 owns about a third. The
/// same helper and bound as the 6-partition row; the measured time is printed and logged
/// (`own81_b1_time_to_new_primary`). Run alone, by hand, on a quiet host:
/// `cargo test -p rdb-api --lib -- --ignored --nocapture own81_b1_512`.
#[config_log::retcd_test]
#[ignore = "perf: 512 partitions, run alone by hand"]
fn own81_b1_512_partitions_a_stopped_owner_has_every_partition_moved() {
    const METHOD: &str = "own81_b1_512_partitions_a_stopped_owner_has_every_partition_moved";
    stopped_owner_every_partition_moves(METHOD, 512);
}

/// S1 and C4: after the failover, node 1's process resumes. A put sent to it answers
/// `NOT_PRIMARY` with `no_mutation`, and the app's retry lands on the new owner. Node 1's grant
/// is frozen, so it never replaces it and admits nothing.
/// Integration (~12 s): one failover, then the resumed node's refusal.
/// No C1 cut: the refusal is the existing owner check and frozen-grant fence. This row pins
/// that a planner's promote leaves the returning owner refusing, as an operator's does.
#[config_log::retcd_test]
fn own81_s1_c4_the_old_primary_returns_answering_not_primary() {
    let rig = rig(1, Some(failover()));
    until("a planner holds its grant", Duration::from_secs(20), || {
        rig.planner_grant().is_some()
    });
    rig.stop(0);
    until("partition 1 moves", Duration::from_secs(60), || {
        rig.owner(1) != NodeId(1)
    });
    let new_owner = rig.owner(1);
    rig.resume(0);

    let (app, _net, _links) = rig.app(&ALL_NODES);
    // Until node 1 has read rEtcd again it answers LEASE_EXPIRED (design C, S1); both answers
    // carry `no_mutation`, and every one is checked.
    let deadline = Instant::now() + crate::host::test_patience(Duration::from_secs(30));
    let refused = loop {
        app.route.owners[0].store(1, Ordering::Relaxed);
        let refused = app
            .put(b"s1", b"old", None)
            .expect_err("node 1 is no longer the owner");
        assert!(refused.error.no_mutation, "{refused}");
        if refused.error.kind != ErrorKind::LeaseExpired {
            break refused;
        }
        assert!(Instant::now() < deadline, "still LEASE_EXPIRED: {refused}");
        std::thread::sleep(Duration::from_millis(100));
    };
    assert_eq!(
        (
            refused.error.kind,
            refused.error.retry,
            refused.error.no_mutation
        ),
        (ErrorKind::NotPrimary, RetryRule::RefreshRoute, true),
        "{refused}"
    );
    // The retry lands on the new owner. How few refusals the route takes to get there is
    // S4's, not this row's: refreshes are rate-limited, and the loop above forced it back.
    let deadline = Instant::now() + crate::host::test_patience(Duration::from_secs(10));
    while let Err(refused) = app.put(b"s1", b"new", None) {
        assert!(refused.error.no_mutation, "{refused}");
        assert!(Instant::now() < deadline, "no retry landed: {refused}");
        std::thread::sleep(Duration::from_millis(100));
    }
    assert_eq!(app.route.owner(), new_owner);

    let (.., grant) = rig.grants().remove_entry(&NodeId(1)).expect("grants/1");
    assert!(grant.frozen, "the promote froze node 1's grant: {grant:?}");
    let status = rig.procs[0]
        .db
        .node_status()
        .pop()
        .expect("node 1's status");
    assert_ne!(status.admits, Some(true), "{status:?}");
}

/// PR #119 review (blocker on 34c712e): after one failover, a second failure is not failed over
/// while the old owner is still out. Node 1 stops and partition 1 moves to node 2 or 3; the
/// promote drops node 1, so the record pins only those two. Node 1 stays stopped, and then the
/// new owner stops too. The one running node is the only answering copy besides the dead owner,
/// so the planner refuses (`lone_survivor`) and writes nothing: no second decision, no second
/// promote, the generation and owner as the first failover left them, and the new owner's
/// grant not frozen.
/// Integration (~17 s): two grant lapses, one failover.
/// Cut: `choose_target` needs one candidate, not two; the running node decides to promote
/// itself, so no `planner_no_eligible_copy` is said, red. Observed under that cut: the promote
/// then failed before its `Fencing` write, because the new owner's expiry was not proven past
/// on a clock with no peer left to bound it, so the generation did not move either. That is a
/// second, timing-dependent guard; this row pins the first.
#[config_log::retcd_test]
fn own81_a_second_failure_before_the_old_owner_restarts_is_not_failed_over() {
    const METHOD: &str = "own81_a_second_failure_before_the_old_owner_restarts_is_not_failed_over";
    let rig = rig(1, Some(failover()));
    until("a planner holds its grant", lifetimes(7), || {
        rig.planner_grant().is_some()
    });
    rig.stop(0);
    until("partition 1 moves and serves", lifetimes(20), || {
        let record = rig.record(1);
        record.owner != NodeId(1) && record.lifecycle == PartitionLifecycle::Serving
    });
    let first = rig.record(1);
    let new_owner = first.owner;
    assert!(matches!(new_owner, NodeId(2 | 3)), "{first:?}");
    let promoted = promotes_at_least(METHOD, 1);
    assert_eq!(promoted.len(), 1, "the first failover: {promoted:?}");
    // A node that owned nothing held no grant: the failover is complete once the new owner
    // holds one at its own boot.
    rig.wait_for_owner_grants();

    // Only refusals after the second stop count: one said during the first failover would
    // otherwise satisfy the wait before the second failure is judged at all (PR #119 review).
    let baseline = logged(METHOD, "planner_no_eligible_copy").len();
    // The old owner has not restarted: node 1 is still stopped.
    rig.stop(new_owner.0 as usize - 1);
    let refused = logged_at_least_within(
        METHOD,
        "planner_no_eligible_copy",
        baseline + 1,
        lifetimes(20),
    );
    let refused = &refused[baseline..];
    assert_eq!(
        refused.len(),
        1,
        "logged once after the second stop: {refused:?}"
    );
    assert_eq!(
        (&refused[0]["partition"], &refused[0]["reason"]),
        (&serde_json::json!(1), &serde_json::json!("lone_survivor")),
        "{refused:?}"
    );
    let after = rig.record(1);
    assert_eq!(
        (after.owner, after.generation, after.lifecycle),
        (new_owner, first.generation, PartitionLifecycle::Serving),
        "no second promotion and no generation advance: {first:?} -> {after:?}"
    );
    assert_eq!(after, first, "partitions/1 as the first failover left it");
    assert!(
        !rig.grants()[&new_owner].frozen,
        "nothing froze the new owner's grant"
    );
    let second: Vec<_> = logged(METHOD, "planner_promote_decision")
        .into_iter()
        .filter(|line| line["dead"] == new_owner.0)
        .collect();
    assert!(
        second.is_empty(),
        "no decision against the new owner: {second:?}"
    );
    let promoted = promotes(METHOD);
    assert_eq!(promoted.len(), 1, "no second promote: {promoted:?}");
}

/// V3 over real links: nodes 1 and 3 both stop, so partition 1 has one answering copy besides
/// its dead owner (customer answer 1). Nothing is written to `partitions/1`, and the planner
/// says why once. Integration (~10 s): waits out the grant and both looks.
/// Cut: `choose_target` needs one candidate; partition 1 moves to node 2, red.
#[config_log::retcd_test]
fn own81_v3_a_lone_survivor_is_not_promoted() {
    const METHOD: &str = "own81_v3_a_lone_survivor_is_not_promoted";
    let rig = rig(1, Some(failover()));
    let before = rig.record(1);
    rig.stop(0);
    rig.stop(2);
    let refused = logged_at_least_within(
        METHOD,
        "planner_no_eligible_copy",
        1,
        Duration::from_secs(30),
    );
    assert_eq!(refused.len(), 1, "logged once: {refused:?}");
    assert_eq!(refused[0]["partition"], 1, "{refused:?}");
    assert_eq!(refused[0]["reason"], "lone_survivor", "{refused:?}");
    assert_eq!(rig.record(1), before, "partitions/1 unchanged");
    assert!(!rig.grants()[&NodeId(1)].frozen, "nothing froze grants/1");
    assert!(logged(METHOD, "planner_promote_decision").is_empty());
}

/// #177's scenario on this rig's three node processes. Shape: partition 1 has owner node 1 and
/// copies 2 and 3, as partitions 2, 7 and 12 had owner 2 and copies 3 and 4 in the issue's
/// five-node run; nodes past a partition's three members take no part in its promote, so three
/// processes are the issue's case. The control store is the rig's shared in-memory store, not
/// a quorum the stopped processes hold, so the planner on node 3 keeps running throughout.
///
/// 1. Nodes 1 and 2 stop. The planner refuses partition 1 as `lone_survivor`: it ran, and only
///    node 3 answers (the issue's step 1).
/// 2. Node 2 restarts on its own folder. Its pinned primary is dead, so nothing rejoins it,
///    and its status reports the lineage its store restored (`owner_epoch` none). That status
///    is pinned by `i177_a_restored_copy_reports_its_newest_whole_lineage_never_a_staged_one`;
///    here the promote replaces it within the restart's own wait for ready.
/// 3. The planner counts it: partition 1 is promoted off node 1 and a put lands.
///
/// Integration (~15 s): a grant lapse, a refusal, a restart and a promote.
/// Cut: `Host::status` reports `holds: None` for a restored copy (the pre-#177 status); the
/// partition stays `lone_survivor` and never moves, so the restarted process is never ready
/// (`TimedOut`, owner node 1 `unreachable`), red.
#[config_log::retcd_test]
fn i177_a_copy_restarted_while_its_owner_is_dead_counts_toward_a_promote() {
    const METHOD: &str = "i177_a_copy_restarted_while_its_owner_is_dead_counts_toward_a_promote";
    let (rig, _before, _after) = restarted_copy_promoted(METHOD, |_| {});
    let (app, _net, _links) = rig.app(&[NodeId(2), NodeId(3)]);
    put_lands(&app, group_of(&app, 1), lifetimes(10));
}

/// [`i177_a_copy_restarted_while_its_owner_is_dead_counts_toward_a_promote`]'s steps 1 to 3:
/// nodes 1 and 2 stop, the planner refuses `lone_survivor`, `os_boot` is given node 2's copy
/// folder, node 2 restarts, and the planner promotes partition 1 off node 1. Returns the rig
/// and `partitions/1` before and after.
fn restarted_copy_promoted(
    method: &str,
    os_boot: impl FnOnce(&Path),
) -> (Rig, PartitionRecord, PartitionRecord) {
    let mut rig = rig(1, Some(failover()));
    assert_eq!(rig.owner(1), NodeId(1));
    until("a planner holds its grant", lifetimes(7), || {
        rig.planner_grant().is_some()
    });
    let before = rig.record(1);
    rig.stop(0);
    rig.stop(1);
    let refused = logged_at_least_within(method, "planner_no_eligible_copy", 1, lifetimes(20));
    assert!(
        refused
            .iter()
            .any(|line| line["partition"] == 1 && line["reason"] == "lone_survivor"),
        "the planner ran and refused partition 1 before the restart: {refused:?}"
    );
    assert_eq!(
        rig.record(1),
        before,
        "nothing moved while only node 3 answers"
    );

    let decided = logged(method, "planner_promote_decision").len();
    os_boot(&rig.dir.join("nodes").join("2"));
    rig.restart(1, Some(failover()));

    until(
        "partition 1 moves off node 1 and serves",
        lifetimes(20),
        || {
            let record = rig.record(1);
            record.owner != NodeId(1) && record.lifecycle == PartitionLifecycle::Serving
        },
    );
    let after = rig.record(1);
    assert!(matches!(after.owner, NodeId(2 | 3)), "{after:?}");
    assert!(
        after.generation > before.generation,
        "{before:?} -> {after:?}"
    );
    let decisions = logged(method, "planner_promote_decision");
    assert!(
        decisions[decided..].iter().any(|line| line["dead"] == 1),
        "the promote was decided after the restart: {decisions:?}"
    );
    (rig, before, after)
}

/// The possible-loss record the new owner of partition 1 reports, read from its own process.
fn owner_possible_loss(rig: &Rig, owner: NodeId) -> Option<crate::host::PossibleLoss> {
    rig.procs[owner.0 as usize - 1]
        .db
        .node_status()
        .into_iter()
        .find(|status| status.node == owner)
        .unwrap_or_else(|| panic!("node {} answers its own status look", owner.0))
        .possible_loss
}

/// #177 on the issue's scenario, node 2's host rebooted: its copy restored from a store whose
/// recorded OS boot (`boot-a`) is not the host's now (`boot-b`). The planner's promote logs
/// WARN `failover_possible_loss` once, naming the copy it promoted, the generation and
/// `os_boot_changed`, and the new owner's `NodeStatus::possible_loss` holds the record. Which
/// copy wins is the planner's: with node 3 promoted this is "B promoted, A restored on a
/// changed boot"; the planner unit row
/// `i177_a_restored_member_on_a_changed_boot_marks_the_promote_whichever_copy_wins` holds the
/// other outcomes. Writes go on.
/// Cuts: the planner's `possible_loss` answers `None`, no WARN and no record, red;
/// `Host::restored_holding` reports `restored: None`, the same, red.
/// Integration (~15 s), as the scenario row.
#[config_log::retcd_test]
fn i177_a_promote_past_a_copy_restored_on_a_changed_boot_warns_and_records_a_possible_loss() {
    const METHOD: &str =
        "i177_a_promote_past_a_copy_restored_on_a_changed_boot_warns_and_records_a_possible_loss";
    let (rig, _before, after) = restarted_copy_promoted(METHOD, |copy| {
        crate::os_boot::record(copy, "boot-a").expect("node 2's recorded boot");
        crate::os_boot::inject(copy, Ok("boot-b"));
    });
    let warned = logged(METHOD, "failover_possible_loss");
    assert_eq!(
        warned.len(),
        1,
        "once, when the promote is chosen: {warned:?}"
    );
    assert_eq!(warned[0]["@l"], "Warning", "{warned:?}");
    assert_eq!(
        (
            &warned[0]["partition"],
            &warned[0]["copy"],
            &warned[0]["generation"],
            &warned[0]["reason"]
        ),
        (
            &serde_json::json!(1),
            &serde_json::json!(after.owner.0),
            &serde_json::json!(after.generation.0),
            &serde_json::json!("os_boot_changed")
        ),
        "{warned:?}"
    );
    let loss = owner_possible_loss(&rig, after.owner).expect("the new owner holds the record");
    assert_eq!(
        (loss.copy, loss.generation, loss.reason),
        (
            after.owner,
            after.generation,
            crate::host::PossibleLossReason::OsBootChanged
        ),
        "{loss:?}"
    );
    let (app, _net, _links) = rig.app(&[NodeId(2), NodeId(3)]);
    put_lands(&app, group_of(&app, 1), lifetimes(10));
}

/// #177, the control: the same scenario with node 2's host on the boot its copy recorded
/// (`boot-a` both times). The promote is the same; no WARN `failover_possible_loss` and no
/// record. Cut: `PossibleLossReason::from_os_boot` maps `Same` to `OsBootUnknown`, a WARN and a
/// record, red.
/// Integration (~15 s), as the scenario row.
#[config_log::retcd_test]
fn i177_a_promote_past_a_copy_restored_on_the_same_boot_records_no_possible_loss() {
    const METHOD: &str =
        "i177_a_promote_past_a_copy_restored_on_the_same_boot_records_no_possible_loss";
    let (rig, _before, after) = restarted_copy_promoted(METHOD, |copy| {
        crate::os_boot::record(copy, "boot-a").expect("node 2's recorded boot");
        crate::os_boot::inject(copy, Ok("boot-a"));
    });
    assert!(
        logged(METHOD, "failover_possible_loss").is_empty(),
        "{:?}",
        logged(METHOD, "failover_possible_loss")
    );
    assert_eq!(owner_possible_loss(&rig, after.owner), None);
}

/// V4 and V6 share one shape: node 1's process still answers on its links, so it is never
/// failed over (customer answers 2 and 3). With `alert`, its grant runs out and the planner
/// raises `planner_owner_alive_not_serving` naming node 1 (`heard_on_link`). Either way, two
/// grant periods later nothing has been written: no decision, no freeze, `partitions/1`
/// unchanged.
///
/// Only nodes 2 and 3 run a planner: a planner does not judge its own node while its grant
/// stands, so with node 1 holding the planner grant these rows would pass with nothing judged.
fn alive_owner_is_not_failed_over(method: &str, alert: bool, harm: impl FnOnce(&Rig)) {
    let rig = rig_with(1, [None, Some(failover()), Some(failover())]);
    let before = rig.record(1);
    let setup = logged(method, "planner_owner_alive_not_serving").len();
    harm(&rig);
    if alert {
        let alerts = logged_at_least_within(
            method,
            "planner_owner_alive_not_serving",
            setup + 1,
            Duration::from_secs(30),
        );
        assert!(
            alerts[setup..]
                .iter()
                .any(|line| line["node"] == 1 && line["evidence"] == "heard_on_link"),
            "{alerts:?}"
        );
    }
    // An absence is asserted, so nothing can be polled for: wait two grant lifetimes, the
    // configured timing, and look once.
    std::thread::sleep(lifetimes(2));
    assert_eq!(rig.record(1), before, "partitions/1 unchanged");
    assert!(!rig.grants()[&NodeId(1)].frozen, "nothing froze grants/1");
    assert!(logged(method, "planner_promote_decision").is_empty());
    assert!(logged(method, "planner_node_silent").is_empty());
}

/// V4: node 1 is cut from rEtcd (`cut-control`) and nothing else. Its grant runs out; its links
/// still answer. Integration (~13 s): waits out the grant, then two more.
/// Cut: skip `heard_within` in `judge`; the alert names `answered_look`, so the
/// `heard_on_link` evidence assertion goes red; no partition moves.
#[config_log::retcd_test]
fn own81_v4_an_owner_cut_from_retcd_but_answering_is_not_failed_over() {
    alive_owner_is_not_failed_over(
        "own81_v4_an_owner_cut_from_retcd_but_answering_is_not_failed_over",
        true,
        |rig| rig.procs[0].faults.apply("cut-control\n"),
    );
}

/// Fault node 1's host (`Msg::Fault`, as a failed control effect or a stuck WAL sync does) and
/// wait until it answers looks with the fault. Its net tasks still answer.
fn fault_node_1(rig: &Rig, kind: &'static str) {
    let db = &rig.procs[0].db;
    let boot = db.boot_of(NodeId(1)).expect("this process runs node 1");
    db.send_to(
        NodeId(1),
        Msg::Fault {
            boot,
            kind,
            detail: "injected".to_owned(),
        },
    )
    .expect("node 1 takes the fault");
    until("node 1 faults", Duration::from_secs(10), || {
        rig.procs[0]
            .db
            .node_status()
            .pop()
            .is_some_and(|status| status.fault.is_some())
    });
}

/// V5, as narrowed by the owner's answer to Q13 on #81 (issue #122 half B): node 1 owns
/// several of 6 partitions and its host faults, so A1 renews no more while its links still
/// answer. A host fault lasts the boot, so the planner fails every partition of node 1 over
/// with no operator: `planner_node_silent` with reason `owner_faulted`, no
/// `planner_owner_alive_not_serving`, a put lands on each moved partition through the two that
/// run, and node 1 publishes nothing after the fault and answers a write sent to it straight
/// with its fault. Only nodes 2 and 3 run a planner, as in `alive_owner_is_not_failed_over`.
/// Integration (~10 s): waits out a 3 s grant, its margins, the looks and the promotes.
/// Cuts: `judge` ignores a look's fault (the old rule): node 1 is heard, alerted and never
/// moved, red at the first wait. `judge` reads every answered look as faulted: the moves still
/// happen, but V4 (`answered` owner cut from rEtcd) goes red.
#[config_log::retcd_test]
fn own81_v5_i122_b_a_faulted_owner_has_every_partition_failed_over() {
    const METHOD: &str = "own81_v5_i122_b_a_faulted_owner_has_every_partition_failed_over";
    let rig = rig_with(6, [None, Some(failover()), Some(failover())]);
    let faulted = NodeId(1);
    let moving = rig.owned_by(faulted);
    assert!(
        moving.len() >= 2,
        "node 1 owns above one partition: {moving:?}"
    );
    let staying: Vec<(u32, NodeId)> = (1..=6)
        .filter(|p| !moving.contains(p))
        .map(|p| (p, rig.owner(p)))
        .collect();
    until("a planner holds its grant", Duration::from_secs(20), || {
        rig.planner_grant().is_some()
    });
    let setup_alerts = logged(METHOD, "planner_owner_alive_not_serving").len();

    let at_fault = Instant::now();
    fault_node_1(&rig, "i122_b");
    let published_at_fault: Vec<_> = moving
        .iter()
        .map(|p| {
            rig.procs[0]
                .db
                .look_in(PartitionId(*p), faulted)
                .expect("node 1 answers a look")
                .published
        })
        .collect();
    until(
        "every partition of node 1 moves",
        Duration::from_secs(60),
        || moving.iter().all(|p| rig.owner(*p) != faulted),
    );
    let took = at_fault.elapsed();

    for p in &moving {
        assert!(
            matches!(rig.record(*p).owner, NodeId(2 | 3)),
            "partition {p} moved to a running node"
        );
    }
    for (p, owner) in &staying {
        assert_eq!(rig.owner(*p), *owner, "partition {p} did not move");
    }
    assert!(rig.grants()[&faulted].frozen, "the promotes froze grants/1");
    let silent = logged(METHOD, "planner_node_silent");
    assert!(
        silent
            .iter()
            .any(|line| line["node"] == 1 && line["reason"] == "owner_faulted"),
        "{silent:?}"
    );
    let alerts = logged(METHOD, "planner_owner_alive_not_serving");
    assert_eq!(
        alerts.len(),
        setup_alerts,
        "a faulted owner is moved, not alerted: {alerts:?}"
    );

    let (app, _net, _links) = rig.app(&[NodeId(2), NodeId(3)]);
    for p in &moving {
        put_lands(&app, group_of(&app, *p), Duration::from_secs(30));
    }

    // Node 1 took no write after the fault: nothing it owned published past where it stood, and
    // a put sent to it straight answers the fault.
    let node_1 = &rig.procs[0].db;
    let published_after: Vec<_> = moving
        .iter()
        .map(|p| {
            node_1
                .look_in(PartitionId(*p), faulted)
                .expect("node 1 answers a look")
                .published
        })
        .collect();
    assert_eq!(
        published_after, published_at_fault,
        "node 1 published nothing"
    );
    let partition = PartitionId(moving[0]);
    let answer = node_1
        .send_call(
            faulted,
            partition,
            super::partition_tests::compile(1221, group_of(&app, moving[0])),
        )
        .expect("node 1 runs")
        .recv_timeout(crate::host::test_patience(Duration::from_secs(10)))
        .expect("node 1 answers");
    let Answer::Error { error, .. } = &answer else {
        panic!("node 1 answers a put with its fault: {answer:?}");
    };
    assert!(error.detail.contains("i122_b: injected"), "{error:?}");
    tracing::info!(
        moved = moving.len(),
        took_ms = took.as_millis(),
        "i122_b_time_from_fault_to_new_primary"
    );
}

/// V6: node 1's host thread stalls for 2 x G (as a sync stuck on a slow disk holds it) while
/// its net tasks run. No promote, whether its grant runs out or not (the design's words), so
/// no alert is required. Integration (~10 s).
/// Cut: as V4, when the grant runs out; otherwise no planner change reddens it.
#[config_log::retcd_test]
fn own81_v6_a_stalled_host_thread_does_not_fail_over() {
    alive_owner_is_not_failed_over(
        "own81_v6_a_stalled_host_thread_does_not_fail_over",
        false,
        |rig| {
            let (release, stall) = std::sync::mpsc::channel::<()>();
            rig.procs[0]
                .db
                .send_to(NodeId(1), Msg::Stall(stall))
                .expect("a stall");
            // Released on a timer, after the row's checks and however they end: a stalled
            // host never shuts down, so the rig's drop would wait on it for good.
            let held = Duration::from_millis(2 * budgets().grant_millis + 1_000);
            std::thread::spawn(move || {
                std::thread::sleep(held);
                let _ = release.send(());
            });
        },
    );
}

/// V8 (ruling C-1): 12 partitions, node 1 owns 4. Node 1 stops, one of its partitions is
/// promoted by hand, which freezes its grant, and node 1 resumes and answers again. Only then
/// does a planner start: it finds node 1 heard on the link but frozen, and still moves the
/// other 3. Node 1 admits nothing.
/// A resume inside one sweep cannot show this: a sweep judges each owner once and then fences
/// all of its partitions, so the frozen grant is read only by a later sweep. This row puts the
/// planner on that later sweep.
/// Integration (~15 s): waits out the grant, a hand promote, then a failover.
/// Cut: skip the frozen-grant test in `judge`; node 1 is heard, the planner raises
/// `planner_owner_alive_not_serving`, and the 3 stay on node 1, red.
#[config_log::retcd_test]
fn own81_v8_an_owner_resumed_after_one_fence_still_has_its_other_partitions_moved() {
    const METHOD: &str =
        "own81_v8_an_owner_resumed_after_one_fence_still_has_its_other_partitions_moved";
    let mut rig = rig(12, None);
    let moving = rig.owned_by(NodeId(1));
    assert_eq!(moving.len(), 4, "{moving:?}");
    rig.stop(0);
    let promoted = rig.procs[1]
        .db
        .promote_partition(PartitionId(moving[0]), NodeId(2), None)
        .unwrap_or_else(|error| panic!("node 1 is stopped: {error}"));
    assert_eq!(promoted.owner, NodeId(2), "{promoted:?}");
    assert!(
        rig.grants()[&NodeId(1)].frozen,
        "the promote froze grants/1"
    );
    rig.resume(0);
    // Long enough for node 1's echoes to be heard again, so the planner's link test says
    // "alive" and only the frozen grant can send it on.
    std::thread::sleep(Duration::from_millis(
        2 * failover().silent_after.as_millis() as u64 + 500,
    ));
    let rest = &moving[1..];
    assert!(rest.iter().all(|p| rig.owner(*p) == NodeId(1)), "{rest:?}");

    rig.procs[1].db.start_planner(Failover {
        max_concurrent: 2,
        ..failover()
    });
    until(
        "node 1's other partitions move",
        Duration::from_secs(60),
        || rest.iter().all(|p| rig.owner(*p) != NodeId(1)),
    );
    let silent = logged_at_least(METHOD, "planner_node_silent", 1);
    assert_eq!(silent[0]["node"], 1, "{silent:?}");
    assert_eq!(silent[0]["reason"], "grant_frozen", "{silent:?}");
    assert!(logged(METHOD, "planner_owner_alive_not_serving").is_empty());
    let status = rig.procs[0].db.node_status();
    assert!(
        status.iter().all(|status| status.admits != Some(true)),
        "{status:?}"
    );
}

/// V8 on the frozen node's own planner (PR #119 review, `frozen_self_v8`): as V8, but the planner
/// that starts runs on node 1, the frozen owner itself, and so holds `planner/grant`. A planner
/// skips its own node only while that node's grant is not frozen, so its other 3 partitions
/// still move, to the two healthy peers.
/// Integration (~15 s): waits out the grant, a hand promote, then a failover.
/// Cut: skip the planner's own node whatever its grant (`if owner == self.node`); the 3 stay on
/// node 1, red at the wait.
#[config_log::retcd_test]
fn own81_frozen_self_v8_a_frozen_planner_moves_its_own_remaining_partitions() {
    const METHOD: &str = "own81_frozen_self_v8_a_frozen_planner_moves_its_own_remaining_partitions";
    let mut rig = rig(12, None);
    let moving = rig.owned_by(NodeId(1));
    assert_eq!(moving.len(), 4, "{moving:?}");
    rig.stop(0);
    let promoted = rig.procs[1]
        .db
        .promote_partition(PartitionId(moving[0]), NodeId(2), None)
        .unwrap_or_else(|error| panic!("node 1 is stopped: {error}"));
    assert_eq!(promoted.owner, NodeId(2), "{promoted:?}");
    assert!(
        rig.grants()[&NodeId(1)].frozen,
        "the promote froze grants/1"
    );
    rig.resume(0);
    let rest = &moving[1..];
    assert!(rest.iter().all(|p| rig.owner(*p) == NodeId(1)), "{rest:?}");

    rig.procs[0].db.start_planner(Failover {
        max_concurrent: 2,
        ..failover()
    });
    until(
        "node 1's planner holds planner/grant",
        Duration::from_secs(30),
        || {
            rig.planner_grant()
                .is_some_and(|grant| grant.node == NodeId(1) && !grant.frozen)
        },
    );
    until(
        "node 1's other partitions move",
        Duration::from_secs(60),
        || rest.iter().all(|p| rig.owner(*p) != NodeId(1)),
    );
    for p in rest {
        assert!(
            matches!(rig.owner(*p), NodeId(2 | 3)),
            "partition {p} moved to a healthy peer"
        );
    }
    assert_eq!(
        rig.planner_grant().map(|grant| grant.node),
        Some(NodeId(1)),
        "the frozen node's planner did the moves"
    );
    let silent = logged_at_least(METHOD, "planner_node_silent", 1);
    assert_eq!(silent[0]["node"], 1, "{silent:?}");
    assert_eq!(silent[0]["reason"], "grant_frozen", "{silent:?}");
    assert!(rig.grants()[&NodeId(1)].frozen, "grants/1 stays frozen");
}

/// D1, then V9. With `failover: None` nothing promotes: node 1 stops, and after 3 x G nothing
/// has changed and no planner ran. Then a planner starts on node 2, which never heard node 1
/// at its start, and every partition node 1 owned moves.
/// Integration (~16 s): 9 s of D1 waiting, then a failover.
/// Cut (D1): start the planner when `failover` is `None`; partition 1 moves inside the 3 x G.
#[config_log::retcd_test]
fn own81_d1_v9_off_by_default_then_a_planner_started_after_the_owner_died_fails_it_over() {
    const METHOD: &str =
        "own81_d1_v9_off_by_default_then_a_planner_started_after_the_owner_died_fails_it_over";
    let mut rig = rig(6, None);
    let moving = rig.owned_by(NodeId(1));
    let before: Vec<PartitionRecord> = (1..=6).map(|p| rig.record(p)).collect();
    rig.stop(0);
    std::thread::sleep(lifetimes(3));
    let after: Vec<PartitionRecord> = (1..=6).map(|p| rig.record(p)).collect();
    assert_eq!(after, before, "D1: no record changed");
    assert_eq!(rig.planner_grant(), None, "D1: no planner ran");
    assert!(logged(METHOD, "planner_started").is_empty());

    rig.procs[1].db.start_planner(failover());
    until(
        "V9: every partition of node 1 moves",
        Duration::from_secs(60),
        || moving.iter().all(|p| rig.owner(*p) != NodeId(1)),
    );
}

/// R3 over real links: two planners that both believe they hold the grant sweep at once
/// after node 1 stops. Each partition commits once and the generation rises by one. One
/// sweep's promote lands. The other either reports it lost the race, or, when both promotes
/// dropped the same node, answers Ok for that same commit (A-R448 case 3: "both answer Ok,
/// each with the commit's generation and revision"). So the row counts the distinct
/// generations of the Ok answers, not Ok answers (seen once under load in a full `--lib` run:
/// two Ok answers, both at generation 3 and revision 51). Not the revision too: for one commit
/// `control_revision` can be a later write at the same generation, so two answers to one
/// commit may differ there. A second commit raises the generation again, so the distinct
/// generations, the record's generation and the +1 below each catch it.
/// Three guards stand between two sweeps and a second commit: the promote's `Fencing` CAS, F1's
/// commit CAS on `partitions/` at the fence revision, and the node's lineage, which refuses a
/// plan for a lineage it has moved past.
/// Integration (~10 s): waits out the grant, then two sweeps.
/// Cuts (PR #171 round 2): the `Fencing` CAS made unconditional: 3 of 3 green, one commit both
/// sweeps answered Ok for. That CAS and F1's commit CAS both made unconditional: 6 of 9 red, every
/// one at the record-equals-answers check (the late `Fencing` write put the record back to
/// generation 2 while the answers named 3). So that check catches a double write. No cut short
/// of the lineage refusal made a second commit. This row pins that the planner adds no second
/// write around them.
#[config_log::retcd_test]
fn own81_r3_two_planners_sweeping_at_once_commit_each_partition_once() {
    let rig = rig(3, None);
    let before = rig.record(1);
    let planners: Vec<crate::planner::Planner> = rig.procs[1..]
        .iter()
        .map(|proc| {
            proc.db
                .planner(failover())
                .expect("a node process's planner")
        })
        .collect();
    rig.stop(0);
    let deadline = Instant::now() + crate::host::test_patience(Duration::from_secs(60));
    let answers = loop {
        let (mut ma, mut mb) = (
            crate::planner::Memory::default(),
            crate::planner::Memory::default(),
        );
        ma.believe_held(&planners[0]);
        mb.believe_held(&planners[1]);
        let (a, b) = rig.rt.block_on(async {
            tokio::join!(planners[0].sweep(&mut ma), planners[1].sweep(&mut mb))
        });
        if !a.is_empty() || !b.is_empty() {
            break [a, b];
        }
        assert!(Instant::now() < deadline, "no sweep acted");
        std::thread::sleep(Duration::from_millis(200));
    };
    let commits: std::collections::BTreeSet<_> = answers
        .iter()
        .flatten()
        .filter(|(partition, _)| *partition == PartitionId(1))
        .filter_map(|(_, answer)| answer.as_ref().ok())
        .map(|promoted| promoted.generation)
        .collect();
    assert_eq!(commits.len(), 1, "one commit: {answers:?}");
    let after = rig.record(1);
    let generation = commits.first().copied().expect("one commit");
    assert_eq!(
        after.generation, generation,
        "the Ok answers name the commit: {after:?}"
    );
    assert_ne!(after.owner, NodeId(1), "{after:?}");
    assert_eq!(
        after.generation.0,
        before.generation.0 + 1,
        "one new generation: {before:?} -> {after:?}"
    );
}

/// Lead ruling 2 on PR #119: a cold start raises no `planner_owner_alive_not_serving`. A node
/// opens with no grant of its own: `grants/{node}` still holds the record of the boot before,
/// until the node's recovery replaces it, and that record runs out first. An owner whose only
/// grant is a past boot's is not an owner that stopped serving.
///
/// The row holds node 2 in that state on purpose: its own grant writes are cut ([`opened_cut`])
/// from before it opens, so its recovery cannot replace the old record, while its links still
/// answer. Left to the start's own timing the state lasts from none to a few hundred ms, and
/// the row saw it or not by chance (lead's gate at dc2b1b4). The setup is then delayed by one
/// grant lifetime before the first check, and the state still holds (PR #119 review: a cut
/// applied after the opens let node 2's first grant land first). Then node 2 is let go and
/// takes its grant, and still no alert. Only nodes 1 and 3 run a planner, so the one holding the
/// planner grant can judge node 2; the wait for `planner_owner_no_grant_yet` naming node 2 fails
/// the row if nothing did.
/// Integration (~18 s): the old grant runs out, the delay, a few sweeps, the owners' grants.
/// Cut: drop the "no grant of its own" check in `sweep`; node 2's old record runs out while it
/// answers, the alert is said for it, red. Or judge "of its own" by the record's presence, not
/// its boot (as before this row): the same, red.
#[config_log::retcd_test]
fn own81_cold_start_raises_no_alert_before_an_owners_first_grant() {
    const METHOD: &str = "own81_cold_start_raises_no_alert_before_an_owners_first_grant";
    // No planner on node 2: a planner does not judge its own node while its grant stands,
    // so with node 2 holding the planner grant nothing would judge it and the wait below
    // would time out (PR #119 round 6).
    let rig = opened_cut(
        3,
        [Some(failover()), None, Some(failover())],
        Some(NodeId(2)),
    );
    // Inside the grace: the row asserts no alert, and past the grace one is due.
    std::thread::sleep(lifetimes(1));
    let node2_boot = rig.procs[1].boot;
    assert_eq!(rig.owned_by(NodeId(2)), vec![2], "node 2 owns partition 2");
    assert!(
        rig.grants()
            .get(&NodeId(2))
            .is_none_or(|grant| grant.boot != node2_boot),
        "node 2 took its grant before it was cut: the row did not set up its state"
    );

    let deadline = Instant::now() + crate::host::test_patience(Duration::from_secs(30));
    let held = loop {
        let lines: Vec<_> = logged(METHOD, "planner_owner_no_grant_yet")
            .into_iter()
            .filter(|line| line["node"] == 2)
            .collect();
        if !lines.is_empty() || !logged(METHOD, "planner_owner_alive_not_serving").is_empty() {
            break lines;
        }
        assert!(Instant::now() < deadline, "no planner judged node 2");
        std::thread::sleep(Duration::from_millis(250));
    };
    std::thread::sleep(5 * failover().poll);
    assert_eq!(
        logged(METHOD, "planner_owner_alive_not_serving"),
        Vec::<serde_json::Value>::new(),
        "while node 2 had no grant of its own"
    );
    assert_eq!(
        held.len(),
        1,
        "node 2 heard with no grant of its own, said once: {held:?}"
    );
    assert!(
        rig.grants()
            .get(&NodeId(2))
            .is_none_or(|grant| grant.boot != node2_boot),
        "node 2 stayed without a grant of its own while cut"
    );

    rig.lift_grant_cut(NodeId(2));
    rig.wait_ready();
    rig.wait_for_owner_grants();
    std::thread::sleep(5 * failover().poll);
    assert_eq!(
        logged(METHOD, "planner_owner_alive_not_serving"),
        Vec::<serde_json::Value>::new(),
        "after node 2 took its grant"
    );
}

/// Lead ruling on PR #119 item 9: an owner heard on its links that has had its chance to take a
/// grant and has none of its own is the Q2 case. Node 2's own grant writes are cut from before
/// it opens, as in the cold-start row, and stay cut. The setup is delayed past the ~6.3 s a
/// start takes to its own grant before the first check (PR #119 review), and node 2 still has
/// none. Past [`crate::planner::no_grant_grace`] the planner raises
/// `planner_owner_alive_not_serving` for node 2 once (`no_grant_of_own`), and moves nothing.
/// Integration (~20 s): the old record runs out, then the grace, 9 s at the rig's 3 s grants.
/// The grace follows the grant, and a shorter grant in this rig would also shorten every
/// host's lease and renewals, which the other rows here are tuned to.
/// Only nodes 1 and 3 run a planner, leaving the owner under test (node 2) without one,
/// just as [`alive_owner_is_not_failed_over`] leaves its owner (node 1) without one.
/// Otherwise node 2 can win the planner grant at start and, not judging itself while its
/// grant stands, raise no alert.
/// Cut: never escalate in `sweep` (the `waited < no_grant_grace` test always true); no alert
/// within 30 s, red.
#[config_log::retcd_test]
fn own81_an_owner_with_no_grant_of_its_own_past_the_grace_is_alerted_once_not_moved() {
    const METHOD: &str =
        "own81_an_owner_with_no_grant_of_its_own_past_the_grace_is_alerted_once_not_moved";
    // No planner on node 2: a planner does not judge its own node while its grant stands,
    // so with node 2 holding the planner grant no alert for it could come (seen once,
    // PR #119 round 6).
    let rig = opened_cut(
        3,
        [Some(failover()), None, Some(failover())],
        Some(NodeId(2)),
    );
    // Wait for the uncut owners to acquire their own grants; node 2's write cut was installed
    // before Db::open_with.
    until(
        "nodes 1 and 3 hold a grant at their own boots",
        Duration::from_secs(30),
        || {
            let grants = rig.grants();
            [0, 2].into_iter().all(|i| {
                grants
                    .get(&ALL_NODES[i])
                    .is_some_and(|grant| grant.boot == rig.procs[i].boot && !grant.frozen)
            })
        },
    );
    let node2_boot = rig.procs[1].boot;
    assert_eq!(rig.owned_by(NodeId(2)), vec![2], "node 2 owns partition 2");
    assert!(
        rig.grants()
            .get(&NodeId(2))
            .is_none_or(|grant| grant.boot != node2_boot),
        "node 2 took its grant before it was cut: the row did not set up its state"
    );
    let before = rig.record(2);

    let alerts = logged_at_least_within(
        METHOD,
        "planner_owner_alive_not_serving",
        1,
        Duration::from_secs(30),
    );
    assert_eq!(alerts.len(), 1, "{alerts:?}");
    let alert = &alerts[0];
    assert_eq!(alert["node"], 2, "{alert:?}");
    assert_eq!(alert["no_grant_of_own"], true, "{alert:?}");
    let grace = crate::planner::no_grant_grace(&budgets());
    assert!(
        // A `u128` field is logged as a string.
        alert["since_ms"]
            .as_str()
            .and_then(|ms| ms.parse::<u128>().ok())
            .is_some_and(|ms| ms >= grace.as_millis()),
        "said only past the grace of {grace:?}: {alert:?}"
    );
    let entered = logged(METHOD, "planner_owner_no_grant_yet");
    assert!(
        entered.iter().any(|line| line["node"] == 2),
        "the planner saw node 2 with no grant of its own first: {entered:?}"
    );

    std::thread::sleep(10 * failover().poll);
    let alerts = logged(METHOD, "planner_owner_alive_not_serving");
    assert_eq!(alerts.len(), 1, "said once, not every poll: {alerts:?}");
    assert_eq!(rig.record(2), before, "partitions/2 unchanged");
    // Scoped to node 2: a process that opens late under load is rightly judged silent until
    // it does (observed for node 3, refused `lone_survivor`), and that is not this row's case.
    let decided: Vec<_> = logged(METHOD, "planner_promote_decision")
        .into_iter()
        .filter(|line| line["partition"] == 2 || line["dead"] == 2)
        .collect();
    assert!(decided.is_empty(), "{decided:?}");
    let silent: Vec<_> = logged(METHOD, "planner_node_silent")
        .into_iter()
        .filter(|line| line["node"] == 2)
        .collect();
    assert!(silent.is_empty(), "{silent:?}");
}

/// Lead ruling 1 on PR #119: the planner on node 1 holds `planner/grant`; node 1's host
/// faults, and its process stays up, on its links and on its rEtcd. The planner gives the grant
/// up (`planner_grant_released_host_faulted`, once), node 2's planner takes it once it lapses,
/// and node 2 is the one that judges node 1. Node 1 answers its looks with the fault, so node 2
/// fails its partition over with no mute and no alert (#122 half B; before it, the Q2 alert).
/// Integration (~15 s): a grant lapse, then a failover.
/// Cut: skip the own-host check in `hold`; node 1 keeps renewing, nobody judges node 1 (a
/// planner does not judge its own node while its grant stands), and node 2 never holds the
/// grant, red.
#[config_log::retcd_test]
fn own81_a_planner_on_a_faulted_host_gives_up_its_grant_and_another_fails_over() {
    const METHOD: &str =
        "own81_a_planner_on_a_faulted_host_gives_up_its_grant_and_another_fails_over";
    let mut rig = rig_with(3, [Some(failover()), None, None]);
    assert_eq!(rig.owner(1), NodeId(1));
    until(
        "node 1's planner holds its grant",
        Duration::from_secs(20),
        || {
            rig.planner_grant()
                .is_some_and(|grant| grant.node == NodeId(1))
        },
    );
    rig.procs[1].db.start_planner(failover());

    let db = &rig.procs[0].db;
    let boot = db.boot_of(NodeId(1)).expect("this process runs node 1");
    db.send_to(
        NodeId(1),
        Msg::Fault {
            boot,
            kind: "own81_planner_fault",
            detail: "injected".to_owned(),
        },
    )
    .expect("node 1 takes the fault");
    until(
        "node 2's planner takes the grant",
        Duration::from_secs(30),
        || {
            rig.planner_grant()
                .is_some_and(|grant| grant.node == NodeId(2))
        },
    );
    // Node 1 still answers on its links, with its fault: moved with no mute (#122 half B).
    until("node 1's partition moves", Duration::from_secs(60), || {
        rig.owner(1) != NodeId(1)
    });
    let silent = logged_at_least(METHOD, "planner_node_silent", 1);
    assert_eq!(silent[0]["node"], 1, "{silent:?}");
    assert_eq!(silent[0]["reason"], "owner_faulted", "{silent:?}");
    let alerts = logged(METHOD, "planner_owner_alive_not_serving");
    assert!(
        alerts.is_empty(),
        "a faulted owner is moved, not alerted: {alerts:?}"
    );
    let released = logged(METHOD, "planner_grant_released_host_faulted");
    assert_eq!(released.len(), 1, "said once, not every poll: {released:?}");
    assert_eq!(released[0]["node"], 1, "{released:?}");
}

/// PR #119 review (`stopped_host_releases`): as the faulted-host row, but node 1's host thread
/// ends (`Msg::Stop`) while its process stays up, on its links and on its rEtcd. Its mailbox is
/// closed, so the planner gives the grant up (`planner_grant_released_host_stopped`, once), and
/// node 2's planner takes it once it lapses, before any mute. Node 1 is still heard, so it is
/// alerted and not moved. Then node 1 goes silent on its links and node 2 fails its partition
/// over.
/// Integration (~20 s): a grant lapse, the alert, then a failover.
/// Cut: treat a closed local mailbox as no answer in `hold`; node 1 keeps renewing and node 2
/// never holds the grant, red at the first wait.
#[config_log::retcd_test]
fn own81_stopped_host_releases_its_planner_grant_and_another_fails_over() {
    const METHOD: &str = "own81_stopped_host_releases_its_planner_grant_and_another_fails_over";
    let mut rig = rig_with(3, [Some(failover()), None, None]);
    assert_eq!(rig.owner(1), NodeId(1));
    until(
        "node 1's planner holds its grant",
        Duration::from_secs(20),
        || {
            rig.planner_grant()
                .is_some_and(|grant| grant.node == NodeId(1))
        },
    );
    rig.procs[1].db.start_planner(failover());

    rig.procs[0]
        .db
        .send_to(NodeId(1), Msg::Stop)
        .expect("node 1's host takes the stop");
    until(
        "node 2's planner takes the grant",
        Duration::from_secs(30),
        || {
            rig.planner_grant()
                .is_some_and(|grant| grant.node == NodeId(2))
        },
    );
    let released = logged(METHOD, "planner_grant_released_host_stopped");
    assert_eq!(released.len(), 1, "{released:?}");
    assert_eq!(released[0]["node"], 1, "{released:?}");
    let lost = logged(METHOD, "planner_grant_lost");
    assert!(
        lost.iter()
            .any(|line| line["node"] == 1 && line["reason"] == "host_stopped"),
        "{lost:?}"
    );
    let alert = logged_at_least(METHOD, "planner_owner_alive_not_serving", 1);
    assert_eq!(alert[0]["node"], 1, "{alert:?}");
    assert_eq!(
        rig.owner(1),
        NodeId(1),
        "an owner still heard keeps its partition"
    );

    rig.procs[0].faults.apply("mute\n");
    until("node 1's partition moves", Duration::from_secs(60), || {
        rig.owner(1) != NodeId(1)
    });
    // Node 1 is judged silent; under load another node can be judged silent first, for a
    // look that stalled (node 3 at load 31, PR #171 review), so the row looks for node 1's line
    // and not at the first one.
    let silent = logged(METHOD, "planner_node_silent");
    assert!(
        silent
            .iter()
            .any(|line| line["node"] == 1 && line["reason"] == "silent_and_expired"),
        "{silent:?}"
    );
    let released = logged(METHOD, "planner_grant_released_host_stopped");
    assert_eq!(released.len(), 1, "said once, not every poll: {released:?}");
}

/// `config` refused with [`OpenError::Config`] whose text starts with `starts`, by `check` and
/// by `open`, and no node created: `nodes/` does not exist after the open.
fn refused_before_creation(config: &DbConfig, starts: &str) {
    let refused = |what: &str, result: Result<(), OpenError>| match result {
        Err(OpenError::Config(text)) => assert!(
            text.starts_with(starts) && text.ends_with("; nothing was created"),
            "{what}: {text}"
        ),
        other => panic!("{what} of {:?}: {other:?}", config.failover),
    };
    refused("check", config.check());
    let rt = runtime();
    let store: Arc<dyn ConfigStore> = Arc::new(config_testkit::MemStore::new());
    let opened = rt.block_on(Db::open(config.clone(), store, rt.handle().clone()));
    refused("open", opened.map(|_db| ()));
    assert!(
        !config.dir.join("nodes").exists(),
        "a refused open created nodes/: {:?}",
        config.failover
    );
}

/// A node process's config for node 1, running `failover`.
fn node_with(dir: &Path, failover: Failover) -> DbConfig {
    DbConfig {
        local: vec![NodeId(1)],
        failover: Some(failover),
        ..config(dir)
    }
}

/// PR #119 review: a zero poll is refused before anything is created, by `check` and `open`:
/// it would remove the spacing between the planner's control-store reads and its grant
/// writes. A 1 ms poll is taken.
/// Cut: drop the poll test in `failover_refusal`; `check` answers `Ok`, red.
#[test]
fn own81_zero_poll_is_refused() {
    let dir = config_testkit::fs::temp_dir();
    let poll = |millis| {
        node_with(
            dir.path(),
            Failover {
                poll: Duration::from_millis(millis),
                ..Failover::default()
            },
        )
    };
    refused_before_creation(&poll(0), "failover poll must be above 0 ms");
    assert!(poll(1).check().is_ok(), "a 1 ms poll is taken");
}

/// PR #119 review: a zero silence window is refused before anything is created: every link
/// would read as silent. The default 2 s is taken.
/// Cut: drop the silence test in `failover_refusal`; `check` answers `Ok`, red.
#[test]
fn own81_zero_silence_is_refused() {
    let dir = config_testkit::fs::temp_dir();
    refused_before_creation(
        &node_with(
            dir.path(),
            Failover {
                silent_after: Duration::ZERO,
                ..Failover::default()
            },
        ),
        "failover silent_after 0 ms is under one clock-probe period (1000 ms)",
    );
    assert_eq!(Failover::default().silent_after, Duration::from_secs(2));
    assert!(
        node_with(dir.path(), Failover::default()).check().is_ok(),
        "the default 2 s silence is taken"
    );
}

/// PR #119 review: a silence window under one clock-probe period is refused: a healthy link
/// echoes once a period, so it could read as silent between echoes. One period is the least
/// taken. Boundary rows at 999 ms and 1,000 ms.
/// Cut: compare against zero instead of the probe period; 999 ms is taken, red.
#[test]
fn own81_subprobe_silence_is_refused() {
    let dir = config_testkit::fs::temp_dir();
    let silent = |millis| {
        node_with(
            dir.path(),
            Failover {
                silent_after: Duration::from_millis(millis),
                ..Failover::default()
            },
        )
    };
    assert_eq!(crate::net::PROBE_PERIOD, Duration::from_millis(1_000));
    refused_before_creation(
        &silent(999),
        "failover silent_after 999 ms is under one clock-probe period (1000 ms)",
    );
    assert!(silent(1_000).check().is_ok(), "one probe period is taken");
}

/// PR #119 review: each invalid failover config is refused with `Config` before any node is
/// created, by `check` and by `open`, one row each: no local node (an app open), two distinct
/// nodes, a duplicated node, and zero promotes at once. Controls: failover off with all three
/// nodes, and a valid single-node failover, are taken.
/// Cut: accept any `local` in `failover_refusal`; the first row's `check` answers `Ok`, red.
#[test]
fn own81_invalid_failover_is_refused_before_creation() {
    let dir = config_testkit::fs::temp_dir();
    let local = |nodes: &[u32]| DbConfig {
        local: nodes.iter().copied().map(NodeId).collect(),
        ..node_with(dir.path(), Failover::default())
    };
    let one_node = "failover runs only in a node process, one node in DbConfig::local";
    for (nodes, names) in [(&[][..], 0), (&[1, 2][..], 2), (&[1, 1][..], 2)] {
        refused_before_creation(
            &local(nodes),
            &format!("{one_node}, and this open names {names}"),
        );
    }
    refused_before_creation(
        &node_with(
            dir.path(),
            Failover {
                max_concurrent: 0,
                ..Failover::default()
            },
        ),
        "failover max_concurrent 0 must be at least 1",
    );
    assert!(config(dir.path()).check().is_ok(), "failover off is taken");
    assert!(
        local(&[1]).check().is_ok(),
        "one node with failover is taken"
    );
}

/// PR #119 review (`promote_failure_warns_once`): node 1 stops, and every promote of its
/// partition is refused, stably: the planner's `partitions/` writes are cut, so each `Fencing`
/// CAS fails. Each sweep still retries, but the decision and the failure are said once for the
/// window (later decisions at debug). Once the cut is lifted the next sweep promotes,
/// `planner_promoted` is said, and `planner_warn_recovered` names the 3 failures held back.
/// Integration (~15 s): waits out the grant, then four sweeps whose looks wait the read
/// timeout.
/// Cut: `Repeats::note` says every occurrence; four failures, red.
#[config_log::retcd_test]
fn own81_promote_failure_warns_once() {
    const METHOD: &str = "own81_promote_failure_warns_once";
    let rig = rig(3, None);
    let moving = rig.owned_by(NodeId(1));
    let p = *moving.first().expect("node 1 owns a partition");
    let planner = rig.procs[1]
        .db
        .planner(failover())
        .expect("a node process's planner");
    let cut = PrefixCut::new(
        Arc::clone(&planner.store),
        ControlPrefix::Partitions.encode(),
        CutCalls::Writes,
    );
    let planner = crate::planner::Planner {
        store: Arc::clone(&cut) as Arc<dyn ConfigStore>,
        ..planner
    };
    rig.stop(0);
    let mut memory = crate::planner::Memory::default();
    let mut failed = 0;
    until("four promotes are tried", lifetimes(20), || {
        memory.believe_held(&planner);
        let answers = rig.rt.block_on(planner.sweep(&mut memory));
        for (partition, answer) in &answers {
            assert_eq!(partition.0, p, "{answers:?}");
            assert!(answer.is_err(), "the Fencing write is cut: {answers:?}");
            failed += 1;
        }
        failed >= 4
    });
    let said = |message: &str| -> Vec<serde_json::Value> {
        logged(METHOD, message)
            .into_iter()
            .filter(|line| line["partition"] == p && line["@l"] != "Debug")
            .collect()
    };
    let failures = said("planner_promote_failed");
    assert_eq!(failures.len(), 1, "said once in the window: {failures:?}");
    assert_eq!(failures[0]["suppressed"], 0, "{failures:?}");
    let decisions = said("planner_promote_decision");
    assert_eq!(decisions.len(), 1, "the pair, once: {decisions:?}");

    cut.lift();
    memory.believe_held(&planner);
    let answers = rig.rt.block_on(planner.sweep(&mut memory));
    assert!(
        answers
            .iter()
            .any(|(partition, answer)| partition.0 == p && answer.is_ok()),
        "{answers:?}"
    );
    let promoted: Vec<_> = promotes(METHOD)
        .into_iter()
        .filter(|line| line["partition"] == p)
        .collect();
    assert_eq!(promoted.len(), 1, "{promoted:?}");
    let recovered: Vec<_> = logged(METHOD, "planner_warn_recovered")
        .into_iter()
        .filter(|line| line["warn"] == "planner_promote_failed")
        .collect();
    assert_eq!(recovered.len(), 1, "{recovered:?}");
    assert_eq!(recovered[0]["suppressed"], 3, "{recovered:?}");
    assert_ne!(rig.owner(p), NodeId(1));
}

/// `grants/{node}` and the revision it was written at.
fn grant_at(rig: &Rig, node: NodeId) -> Option<(rdb_core::authority::grant::GrantRecord, u64)> {
    rig.rt
        .block_on(rig.store.get(config_core::GetRequest {
            key: Bytes::from(ControlKey::Grant(node).encode()),
        }))
        .expect("the store answers")
        .record
        .map(|found| {
            (
                rdb_core::authority::grant::GrantRecord::decode(&found.value).expect("a grant"),
                found.mod_revision,
            )
        })
}

/// Sweep with `planner` until a sweep acts, and return what it did.
fn sweep_until_acted(
    rig: &Rig,
    planner: &crate::planner::Planner,
    memory: &mut crate::planner::Memory,
) -> Vec<(
    PartitionId,
    Result<crate::admin::Promoted, crate::admin::PromoteError>,
)> {
    let mut answers = Vec::new();
    until("a sweep acts", lifetimes(20), || {
        memory.believe_held(planner);
        answers = rig.rt.block_on(planner.sweep(memory));
        !answers.is_empty()
    });
    answers
}

/// The interrupted-sweep rows (PR #119 review): node 1 stops and node 2's planner fails its
/// partition over, but that planner is interrupted at its freeze of `grants/1`, `at` the
/// point the hold names: its sweep is dropped there, as a stopped process leaves it. The next
/// attempt fails too (its `partitions/` writes are cut). Then the planner restarts with a
/// fresh `Memory` and nothing cut.
///
/// Asserted: no attempt before the restart commits (generation unchanged, the record left
/// `Fencing`); the restarted planner moves the partition once (one commit, one new
/// generation, and a further sweep does nothing); `grants/1` is frozen from the first applied
/// freeze on and never rewritten; and node 1's old boot, resumed, reads that grant, stops
/// replacing it (`replace_stopped`), and cannot write.
fn interrupted_sweep(method: &str, at: HoldAt) {
    let rig = rig(1, None);
    let before = rig.record(1);
    assert_eq!(before.owner, NodeId(1), "{before:?}");
    let planner = || {
        rig.procs[1]
            .db
            .planner(failover())
            .expect("a node process's planner")
    };
    let base = planner();
    let hold = PutHold::new(
        Arc::clone(&base.store),
        &ControlKey::Grant(NodeId(1)).encode(),
        at,
    );
    let interrupted = crate::planner::Planner {
        store: Arc::clone(&hold) as Arc<dyn ConfigStore>,
        ..base
    };
    rig.stop(0);
    let mut memory = crate::planner::Memory::default();
    until(
        "a promote reaches the freeze",
        Duration::from_secs(60),
        || {
            memory.believe_held(&interrupted);
            rig.rt.block_on(async {
                tokio::select! {
                    answers = interrupted.sweep(&mut memory) => {
                        assert!(answers.is_empty(), "the freeze is held: {answers:?}");
                        false
                    }
                    () = hold.arrived.notified() => true,
                }
            })
        },
    );
    let fenced = rig.record(1);
    assert_eq!(
        (fenced.generation, fenced.owner, fenced.lifecycle),
        (before.generation, NodeId(1), PartitionLifecycle::Fencing),
        "interrupted at the freeze, after Fencing: {fenced:?}"
    );
    let frozen = grant_at(&rig, NodeId(1));
    match at {
        HoldAt::BeforeApply => assert!(
            frozen.is_some_and(|(grant, _)| !grant.frozen),
            "the freeze never applied: {frozen:?}"
        ),
        HoldAt::BeforeReply => assert!(
            frozen.is_some_and(|(grant, _)| grant.frozen),
            "the freeze applied: {frozen:?}"
        ),
        HoldAt::AppliedUnknown => unreachable!("this row parks the freeze"),
    }

    let cut = PrefixCut::new(
        Arc::clone(&planner().store),
        ControlPrefix::Partitions.encode(),
        CutCalls::Writes,
    );
    let failing = crate::planner::Planner {
        store: Arc::clone(&cut) as Arc<dyn ConfigStore>,
        ..planner()
    };
    let answers = sweep_until_acted(&rig, &failing, &mut memory);
    assert!(
        answers
            .iter()
            .all(|(partition, answer)| partition.0 == 1 && answer.is_err()),
        "the retry's Fencing write is cut: {answers:?}"
    );
    let retried = rig.record(1);
    assert_eq!(retried.generation, before.generation, "{retried:?}");
    if at == HoldAt::BeforeReply {
        assert_eq!(
            grant_at(&rig, NodeId(1)),
            frozen,
            "the frozen grant is not rewritten"
        );
    }

    let restarted = planner();
    let mut fresh = crate::planner::Memory::default();
    let answers = sweep_until_acted(&rig, &restarted, &mut fresh);
    let committed: Vec<_> = answers
        .iter()
        .filter(|(partition, answer)| partition.0 == 1 && answer.is_ok())
        .collect();
    assert_eq!(committed.len(), 1, "one commit: {answers:?}");
    let after = rig.record(1);
    assert_ne!(after.owner, NodeId(1), "{after:?}");
    assert_eq!(after.lifecycle, PartitionLifecycle::Serving, "{after:?}");
    assert_eq!(
        after.generation.0,
        before.generation.0 + 1,
        "one new generation: {before:?} -> {after:?}"
    );
    let promoted: Vec<_> = promotes(method)
        .into_iter()
        .filter(|line| line["partition"] == 1)
        .collect();
    assert_eq!(promoted.len(), 1, "{promoted:?}");
    fresh.believe_held(&restarted);
    let again = rig.rt.block_on(restarted.sweep(&mut fresh));
    assert!(again.is_empty(), "moved once: {again:?}");
    assert_eq!(rig.record(1).generation, after.generation);

    let last = grant_at(&rig, NodeId(1));
    assert!(last.is_some_and(|(grant, _)| grant.frozen), "{last:?}");
    if at == HoldAt::BeforeReply {
        assert_eq!(last, frozen, "the first freeze's record, never rewritten");
    }

    rig.resume(0);
    // Node 1 has read rEtcd again once its own status says it found its grant frozen and
    // stopped replacing it: only then is its grant's state its own answer, not a refusal it
    // gave before it read, such as an out-of-reach UNAVAILABLE (PR #119 review). The grant is
    // checked unchanged on every poll.
    until(
        "node 1 finds its grant frozen and stops replacing it",
        lifetimes(10),
        || {
            assert_eq!(
                grant_at(&rig, NodeId(1)),
                last,
                "grants/1 stays as the promote left it"
            );
            rig.procs[0]
                .db
                .node_status()
                .pop()
                .is_some_and(|status| status.replace_stopped)
        },
    );
    let (app, _net, _links) = rig.app(&ALL_NODES);
    app.route.owners[0].store(1, Ordering::Relaxed);
    let refused = app
        .put(b"interrupted", b"old", None)
        .expect_err("node 1's old boot cannot write");
    assert!(refused.error.no_mutation, "{refused}");
    assert_eq!(
        grant_at(&rig, NodeId(1)),
        last,
        "grants/1 stays as the promote left it"
    );
}

/// PR #119 review (`sweep_restarts_before_freeze`): the planner is interrupted at `Fencing`,
/// before its freeze of `grants/1` applies ([`interrupted_sweep`]).
/// Integration (~15 s): waits out the grant, then three sweeps whose looks wait the read
/// timeout.
/// Cut: `promote_looked` refuses a record a stopped run left `Fencing` (A-R447); the restarted
/// planner never moves the partition, red.
#[config_log::retcd_test]
fn own81_sweep_restarts_before_freeze() {
    interrupted_sweep("own81_sweep_restarts_before_freeze", HoldAt::BeforeApply);
}

/// PR #119 review (`sweep_restarts_after_freeze`): the planner is interrupted after its freeze
/// of `grants/1` applied and before the reply came back ([`interrupted_sweep`]). The retry and
/// the restart find the record frozen and keep it as it is.
/// Integration (~15 s), as the row above.
/// Cut: `freeze` rewrites a record it finds frozen; the frozen grant's revision moves, red.
#[config_log::retcd_test]
fn own81_sweep_restarts_after_freeze() {
    interrupted_sweep("own81_sweep_restarts_after_freeze", HoldAt::BeforeReply);
}

/// #107 across processes: three node processes, each with `Timeouts::live_readd` on. A copy's
/// process is stopped (mute and cut-control, as `kill -STOP`) past `unreachable_drop_after`,
/// so its owner drops it on the unreachable clock. Once it runs again (`kill -CONT`), the owner
/// re-adds it at the boot it still runs: a commit pins it regular at that same boot, three
/// regular copies, `Active`, and a write after that applies on it. No process restarted.
/// Cut: `live_readd_duty` returns at once, red (never re-added).
/// Integration (~20 s): the drop clock, the re-add's 5 s hold, the re-add and the promote.
#[config_log::retcd_test]
fn issue107_a_blipped_copy_process_rejoins_live_at_its_boot() {
    const METHOD: &str = "issue107_a_blipped_copy_process_rejoins_live_at_its_boot";
    let timeouts = Timeouts {
        live_readd: true,
        unreachable_drop_after: Duration::from_millis(
            crate::host::MIN_UNREACHABLE_DROP_AFTER_MILLIS,
        ),
        ..Timeouts::default()
    };
    let rig = opened_timed(1, [None, None, None], None, timeouts);
    rig.wait_ready();
    rig.wait_for_owner_grants();
    let owner = rig.owner(1);
    let copy = ALL_NODES
        .iter()
        .copied()
        .find(|node| *node != owner)
        .expect("another node");
    let at = |node: NodeId| usize::try_from(node.0 - 1).expect("a node index");
    let boot = rig.procs[at(copy)].boot;
    // The owner's pinned members: (node, role, boot).
    let pinned = || {
        rig.procs[at(owner)]
            .db
            .node_status_in(PartitionId(1))
            .expect("partition 1")
            .into_iter()
            .find(|status| status.node == owner)
            .map(|status| {
                status
                    .pinned
                    .iter()
                    .map(|member| (member.node, member.role, member.boot))
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default()
    };
    assert_eq!(pinned().len(), 3, "{:?}", pinned());

    rig.stop(at(copy));
    until(
        "the owner committed without the stopped copy",
        lifetimes(10),
        || {
            let members = pinned();
            members.len() == 2 && members.iter().all(|(node, _, _)| *node != copy)
        },
    );
    let dropped = logged(METHOD, "membership_drop_planned");
    assert_eq!(dropped.len(), 1, "{dropped:?}");
    assert_eq!(
        (
            dropped[0]["node"].as_u64(),
            dropped[0]["dropped"].as_u64(),
            dropped[0]["clock"].as_str()
        ),
        (
            Some(owner.0.into()),
            Some(copy.0.into()),
            Some("unreachable")
        ),
        "{dropped:?}"
    );

    rig.resume(at(copy));
    until(
        "the copy pinned regular again at its boot",
        lifetimes(10),
        || {
            let members = pinned();
            members.len() == 3
                && members
                    .iter()
                    .all(|(_, role, _)| *role != rdb_core::contracts::ids::ReplicaRole::Shadow)
                && members.iter().any(|(node, role, at_boot)| {
                    *node == copy
                        && *role == rdb_core::contracts::ids::ReplicaRole::RegularSecondary
                        && *at_boot == boot
                })
        },
    );
    let readded = logged(METHOD, "live_readd_planned");
    assert_eq!(readded.len(), 1, "{readded:?}");
    assert_eq!(
        (readded[0]["node"].as_u64(), readded[0]["readded"].as_u64()),
        (Some(owner.0.into()), Some(copy.0.into())),
        "{readded:?}"
    );
    let recovered = logged(METHOD, "recovered");
    let last = recovered
        .iter()
        .rfind(|line| line["node"] == owner.0)
        .expect("the owner logged its commits");
    assert_eq!(last["mode"], "Active", "{last}");

    let (app, _net, _links) = rig.app(&ALL_NODES);
    let put = put_lands(&app, group_of(&app, 1), lifetimes(3));
    until(
        "the write applied on the re-added copy",
        lifetimes(3),
        || {
            rig.procs[at(copy)]
                .db
                .node_status_in(PartitionId(1))
                .expect("partition 1")
                .into_iter()
                .find(|status| status.node == copy)
                .and_then(|status| status.holds)
                .is_some_and(|holds| {
                    holds.generation == put.generation && holds.applied >= put.seq.0
                })
        },
    );
    assert_eq!(
        rig.procs[at(copy)].boot,
        boot,
        "the copy's process was never replaced"
    );
}

/// #81 (lead, embedded restart): a process that ends its links goes silent to its peers. Node 1
/// ends them by `Net::shutdown`, with no mute or cut fault set; node 1 is the one that accepts
/// links (2 and 3 dial lower nodes), which a plain abort of `Net`'s own tasks left echoing
/// probes. Then node 2's process is dropped whole, with no shutdown call: the last `Arc<Net>`
/// goes, and `Drop` ends its links too. Each time, every peer drops its route and stops
/// hearing the node. Integration (~10 s).
/// Cut: `Net::shutdown` aborts only `Net`'s own tasks (no link tasks, no conns closed, plain
/// `serve_with_incoming`); red at "nodes 2 and 3 stop hearing node 1".
#[config_log::retcd_test]
fn own81_net_shutdown_leaves_no_link_answering() {
    let mut rig = rig(1, None);
    let hears = |rig: &Rig, i: usize, node: NodeId| {
        rig.procs[i].net.connection(node).is_some()
            && rig.procs[i].net.heard_within(node, Duration::from_secs(1))
    };
    until("every node hears every other", lifetimes(5), || {
        (0..3).all(|i| {
            ALL_NODES
                .iter()
                .filter(|n| **n != ALL_NODES[i])
                .all(|n| hears(&rig, i, *n))
        })
    });

    rig.procs[0].db.shutdown();
    rig.procs[0].net.shutdown();
    until("nodes 2 and 3 stop hearing node 1", lifetimes(3), || {
        (1..3).all(|i| rig.procs[i].net.connection(NodeId(1)).is_none())
            && (1..3).all(|i| {
                !rig.procs[i]
                    .net
                    .heard_within(NodeId(1), Duration::from_secs(1))
            })
    });

    let proc = rig.procs.remove(1);
    let net = Arc::downgrade(&proc.net);
    drop(proc);
    until("node 2's Net is gone", lifetimes(3), || {
        net.upgrade().is_none()
    });
    // `procs` is now nodes 1 and 3.
    until("node 3 stops hearing node 2", lifetimes(3), || {
        rig.procs[1].net.connection(NodeId(2)).is_none()
            && !rig.procs[1]
                .net
                .heard_within(NodeId(2), Duration::from_secs(1))
    });
}

/// #81 X2 (owner answer (a), 2026-11-19): a second failover after the first owner returns.
/// Node 1 stops and partition 1 moves to node 2 or 3, freezing `grants/1`. Node 1 restarts at a
/// new boot (`Rig::restart`), as its supervisor does on exit 75. The new owner re-adds it as a
/// regular copy, and the planner deletes the frozen `grants/1` of the gone boot
/// (`planner_frozen_grant_cleared`). Then the new owner stops, and partition 1 moves again with
/// no operator: two copies are eligible, node 1 among them, so no `lone_survivor` and no
/// `TargetFrozen`. A node 1 chosen holds a grant of its own new boot.
/// Integration (~40 s): two grant lapses, a restart and a re-add.
/// Cut: `sweep` skips the `clear_frozen` pass; `grants/1` stays frozen, red at "the frozen
/// grants/1 is cleared" (and, past that wait, the second failure ends `lone_survivor`).
#[config_log::retcd_test]
fn own81_x2_promoted_away_owner_returns_as_a_promotable_regular_copy() {
    const METHOD: &str = "own81_x2_promoted_away_owner_returns_as_a_promotable_regular_copy";
    let mut rig = rig(1, Some(failover()));
    until("a planner holds its grant", lifetimes(7), || {
        rig.planner_grant().is_some()
    });
    rig.stop(0);
    until("partition 1 moves and serves", lifetimes(20), || {
        let record = rig.record(1);
        record.owner != NodeId(1) && record.lifecycle == PartitionLifecycle::Serving
    });
    let first = rig.record(1);
    let new_owner = first.owner;
    assert!(
        rig.grants()[&NodeId(1)].frozen,
        "the promote froze grants/1"
    );
    let old_boot = rig.procs[0].boot;

    rig.restart(0, Some(failover()));
    let boot = rig.procs[0].boot;
    assert!(boot > old_boot, "a new boot: {old_boot:?} -> {boot:?}");
    until("node 1 is a regular copy again", lifetimes(20), || {
        rig.members(1).iter().any(|member| {
            member.node == NodeId(1)
                && member.role == rdb_core::contracts::ids::ReplicaRole::RegularSecondary
        })
    });
    until("the frozen grants/1 is cleared", lifetimes(10), || {
        rig.grants()
            .get(&NodeId(1))
            .is_none_or(|grant| !grant.frozen)
    });
    let cleared = logged_at_least(METHOD, "planner_frozen_grant_cleared", 1);
    assert!(
        cleared
            .iter()
            .any(|line| line["node"] == 1 && line["record_boot"] == old_boot.0),
        "{cleared:?}"
    );
    rig.wait_for_owner_grants();

    let refused_before = logged(METHOD, "planner_no_eligible_copy").len();
    let failed_before = logged(METHOD, "planner_promote_failed").len();
    rig.stop(new_owner.0 as usize - 1);
    until("partition 1 moves again and serves", lifetimes(20), || {
        let record = rig.record(1);
        record.owner != new_owner && record.lifecycle == PartitionLifecycle::Serving
    });
    let second = rig.record(1);
    assert!(
        second.generation > first.generation,
        "a second promotion: {first:?} -> {second:?}"
    );
    let refused = logged(METHOD, "planner_no_eligible_copy");
    assert_eq!(
        refused.len(),
        refused_before,
        "no lone_survivor after the return: {refused:?}"
    );
    let failed = logged(METHOD, "planner_promote_failed");
    assert!(
        failed[failed_before..]
            .iter()
            .all(|line| !line["error"].as_str().unwrap_or("").contains("frozen")),
        "no TargetFrozen: {failed:?}"
    );
    let decided: Vec<_> = logged(METHOD, "planner_promote_decision")
        .into_iter()
        .filter(|line| line["dead"] == new_owner.0)
        .collect();
    assert!(
        // `answering` is logged with `?`, as `[1, 3]`.
        decided
            .iter()
            .any(|line| line["answering"].as_str().is_some_and(|nodes| nodes
                .trim_matches(|c| c == '[' || c == ']')
                .split(", ")
                .any(|node| node == "1"))),
        "node 1 answered the look as a candidate: {decided:?}"
    );
    if second.owner == NodeId(1) {
        until("node 1 holds a grant of its new boot", lifetimes(5), || {
            rig.grants()
                .get(&NodeId(1))
                .is_some_and(|grant| grant.boot == boot && !grant.frozen)
        });
    }
    println!("own81_x2 first={first:?} second={second:?}");
}

/// An embedded client that had no reason to call the data plane still remembers
/// the original owner. After a restart and a second takeover, that original
/// node is reachable as a follower. An app-only open confirms the new owner
/// can read the durable value. A retry on the existing client must get it too.
#[config_log::retcd_test]
fn embedded_read_recovers_after_a_rejoin_and_second_takeover() {
    let mut rig = rig(1, Some(failover()));
    let first_owner = rig.owner(1);
    assert_eq!(first_owner, NodeId(1));
    rig.procs[0].db.shutdown();
    rig.procs[0].net.shutdown();
    until(
        "partition 1 has a second serving owner",
        lifetimes(20),
        || {
            let record = rig.record(1);
            record.owner != first_owner && record.lifecycle == PartitionLifecycle::Serving
        },
    );
    let second_owner = rig.owner(1);
    let second_index = (second_owner.0 - 1) as usize;

    rig.restart(0, Some(failover()));
    until("the returning node is regular again", lifetimes(20), || {
        let members = rig.members(1);
        members.len() == 3
            && members.iter().any(|member| {
                member.node == first_owner
                    && member.role == rdb_core::contracts::ids::ReplicaRole::RegularSecondary
            })
    });
    rig.wait_for_owner_grants();
    let (writer, writer_net, _links) = rig.app(&ALL_NODES);
    let group = group_of(&writer, 1);
    let written = put_lands(&writer, group, lifetimes(5));
    let through = (written.generation, written.seq);
    writer
        .wait_durable(group, through, lifetimes(5))
        .expect("all three copies confirm the write");
    writer_net.shutdown();
    drop(writer);

    rig.procs[second_index].db.shutdown();
    rig.procs[second_index].net.shutdown();
    until(
        "partition 1 serves on the third owner",
        lifetimes(20),
        || {
            let record = rig.record(1);
            record.owner != second_owner && record.lifecycle == PartitionLifecycle::Serving
        },
    );
    let third_owner = rig.owner(1);
    assert_ne!(
        third_owner, first_owner,
        "the tied survivor with the higher node ID wins"
    );
    let local = &rig.procs[(third_owner.0 - 1) as usize].db;
    until(
        "the third owner's local admission sees the new route",
        lifetimes(10),
        || {
            local.route(group).is_ok_and(|route| {
                route.owner == third_owner && local.still_owner(route.partition, route.token)
            })
        },
    );

    let (probe, _probe_net, _links) = rig.app(&[third_owner]);
    let expected = probe
        .get_in(group, b"after")
        .expect("a fresh client reads the third owner");
    assert_eq!(
        expected.value.as_ref().map(|(_, value)| value.as_ref()),
        Some(&b"1"[..])
    );
    let first_read = local.get_in(group, b"after");
    let actual = match first_read {
        Ok(found) => found,
        Err(refused) => {
            tracing::info!(
                code = ?refused.kind,
                dispatch_owner = ?local.owner_of(PARTITION),
                actual_owner = third_owner.0,
                "embedded_read_after_takeover_refused"
            );
            local.get_in(group, b"after").unwrap_or_else(|retry| {
                panic!("embedded retry failed: {retry}; first refusal was {refused}")
            })
        }
    };
    assert_eq!(actual, expected);
}

/// `G + eps + delta` on `budgets`, plus one: how far a held planner clock is moved past the
/// moment node 1 stopped for node 1's grant expiry to be proven on it, whenever its last renewal
/// was.
fn past_node_grant(budgets: &Budgets) -> u64 {
    budgets.grant_millis + budgets.clock_error_millis + budgets.dispatch_margin_millis + 1
}

/// The planner rows of node 2's process over `store`, on a capped `clock` (#81, the grant
/// re-check). No planner runs in `rig`, so this one alone writes `planner/grant`.
fn held_planner(
    rig: &Rig,
    store: Arc<dyn ConfigStore>,
    clock: crate::clock::HostClock,
) -> crate::planner::Planner {
    crate::planner::Planner {
        store,
        clock,
        ..rig.procs[1]
            .db
            .planner(failover())
            .expect("a node process's planner")
    }
}

/// #81, the planner grant re-check, case (a): the planner holds `planner/grant` on a held
/// clock, node 1 stops, and the grant runs out before the sweep reaches the promote. The
/// promote is skipped: no `Fencing` write (partition 1 keeps its owner, generation and
/// lifecycle), `planner_promote_skipped_grant_expired` said exactly once, and the grant lost.
/// Integration (~5 s): waits for node 1 to be judged silent.
/// Cut: no re-check before the promote in `fail_over`; the promote lands, red.
#[config_log::retcd_test]
fn own81_a_grant_that_ran_out_before_the_promote_sends_no_fence() {
    const METHOD: &str = "own81_a_grant_that_ran_out_before_the_promote_sends_no_fence";
    let rig = rig(1, None);
    let before = rig.record(1);
    assert_eq!(before.owner, NodeId(1), "{before:?}");
    let clock = crate::clock::HostClock::capped(1);
    let planner = held_planner(&rig, Arc::clone(&rig.store), clock);
    rig.stop(0);
    let hold = clock.hold();
    hold.advance(past_node_grant(&planner.budgets));
    let mut memory = crate::planner::Memory::default();
    assert!(
        rig.rt.block_on(planner.hold(&mut memory)),
        "the planner holds"
    );
    hold.advance(planner.budgets.grant_millis);
    until("a promote is reached", lifetimes(20), || {
        let answers = rig.rt.block_on(planner.sweep(&mut memory));
        assert!(answers.is_empty(), "nothing is promoted: {answers:?}");
        !logged(METHOD, "planner_promote_skipped_grant_expired").is_empty()
    });
    let skipped = logged(METHOD, "planner_promote_skipped_grant_expired");
    assert_eq!(skipped.len(), 1, "said once: {skipped:?}");
    assert_eq!(
        (&skipped[0]["partition"], &skipped[0]["dead"]),
        (&serde_json::json!(1), &serde_json::json!(1)),
        "{skipped:?}"
    );
    let after = rig.record(1);
    assert_eq!(
        (after.owner, after.generation, after.lifecycle),
        (before.owner, before.generation, before.lifecycle),
        "no Fencing write: {before:?} -> {after:?}"
    );
    let lost: Vec<_> = logged(METHOD, "planner_grant_lost")
        .into_iter()
        .filter(|line| line["reason"] == "expired")
        .collect();
    assert_eq!(lost.len(), 1, "{lost:?}");
    let promoted = promotes(METHOD);
    assert!(promoted.is_empty(), "{promoted:?}");
}

/// #81, the planner grant re-check, case (b): the planner holds `planner/grant` on a held
/// clock, node 1 stops, and the grant runs out during the promote: the clock moves past it as
/// the first `partitions/` write (the `Fencing` CAS) arrives. The promote still lands, and the
/// answer is unchanged (`Ok`), but it is logged `planner_promote_observed`, never
/// `planner_promoted`: the count of promotes made under a held grant stays honest.
/// Integration (~5 s): waits for node 1 to be judged silent.
/// Cut: no re-check after the promote answers; `planner_promoted` is said, red.
#[config_log::retcd_test]
fn own81_a_grant_that_runs_out_during_the_promote_is_logged_observed() {
    const METHOD: &str = "own81_a_grant_that_runs_out_during_the_promote_is_logged_observed";
    let rig = rig(1, None);
    let before = rig.record(1);
    let clock = crate::clock::HostClock::capped(1);
    let grant_millis = budgets().grant_millis;
    let store = ClockOnPut::new(
        Arc::clone(&rig.store),
        ControlPrefix::Partitions.encode(),
        clock.hold(),
        grant_millis,
    );
    let planner = held_planner(&rig, Arc::clone(&store) as Arc<dyn ConfigStore>, clock);
    assert_eq!(planner.budgets.grant_millis, grant_millis);
    rig.stop(0);
    store.hold.advance(past_node_grant(&planner.budgets));
    let mut memory = crate::planner::Memory::default();
    assert!(
        rig.rt.block_on(planner.hold(&mut memory)),
        "the planner holds"
    );
    let mut answers = Vec::new();
    until("a promote answers", lifetimes(20), || {
        answers = rig.rt.block_on(planner.sweep(&mut memory));
        !answers.is_empty()
    });
    assert!(
        answers
            .iter()
            .all(|(partition, answer)| partition.0 == 1 && answer.is_ok()),
        "the promote lands and its answer is kept: {answers:?}"
    );
    let after = rig.record(1);
    assert_ne!(after.owner, NodeId(1), "{after:?}");
    assert_eq!(after.generation.0, before.generation.0 + 1, "{after:?}");
    let observed = logged(METHOD, "planner_promote_observed");
    assert_eq!(observed.len(), 1, "{observed:?}");
    assert_eq!(observed[0]["partition"], 1, "{observed:?}");
    assert_eq!(logged(METHOD, "test_clock_moved_on_put").len(), 1);
    let promoted = logged(METHOD, "planner_promoted");
    assert!(promoted.is_empty(), "not counted as held: {promoted:?}");
}

/// PR #156 review, #127 through the planner `Db` spawns: node 1's process opens with a
/// planner over a control store whose `planner/grant` read panics. `Db::start_planner`'s task
/// logs exactly one `planner_panicked`, an error naming node 1 and the panic's message, and
/// the process still shuts down. `i127_a_planner_panic_is_logged` drives the wrapper alone, so
/// it stays green if `start_planner` spawns `run` again; this row does not.
/// Cut: `start_planner` spawns `planner.run()` instead of `run_logged()`; the panic ends the
/// task with no line, red.
/// Integration (~1 s).
#[config_log::retcd_test]
fn pr156_a_spawned_planner_logs_its_panic() {
    const METHOD: &str = "pr156_a_spawned_planner_logs_its_panic";
    const MESSAGE: &str = "pr156 planner grant read";
    let rt = runtime();
    let dir = config_testkit::fs::temp_dir();
    let store: Arc<dyn ConfigStore> = Arc::new(config_testkit::MemStore::new());
    formed(&rt, dir.path(), &store, 1);
    let panicking: Arc<dyn ConfigStore> =
        crate::test_store::PanicOnPlannerGrantRead::new(Arc::clone(&store), MESSAGE);
    let mut db = rt
        .block_on(Db::open_with(
            node_with(dir.path(), failover()),
            panicking,
            rt.handle().clone(),
            budgets(),
        ))
        .expect("node 1 opens");
    let lines = logged_at_least_within(METHOD, "planner_panicked", 1, lifetimes(3));
    db.shutdown();
    assert_eq!(lines.len(), 1, "{lines:?}");
    assert_eq!(lines[0]["@l"], "Error", "{lines:?}");
    assert_eq!(lines[0]["node"], 1, "{lines:?}");
    assert_eq!(lines[0]["panic"], MESSAGE, "{lines:?}");
    assert_eq!(
        logged(METHOD, "planner_panicked").len(),
        1,
        "the planner stopped at its panic"
    );
}

/// The forming open's seed for the #172 rows: fault node 2's host and promote the partition it
/// owns to node 1, dropping node 2, so that partition pins two copies, nodes 1 and 3. Node 2
/// then owns nothing, and its frozen grant of the forming boot is the planner's to clear (#81
/// X2) once node 2's process runs at a new boot. Node 2 is never restarted after that, so no
/// owner re-adds it (`readd_candidate` wants a boot newer than the one it recorded).
fn seed_two_copy_partition(db: &Db) {
    let p = (1..=db.partition_count())
        .find(|p| db.owner_of(PartitionId(*p)) == Some(NodeId(2)))
        .expect("node 2 owns a partition");
    let boot = db.boot_of(NodeId(2)).expect("this open runs node 2");
    db.send_to(
        NodeId(2),
        Msg::Fault {
            boot,
            kind: "i172_seed",
            detail: "injected".to_owned(),
        },
    )
    .expect("node 2 takes the fault");
    until("node 2 faults", Duration::from_secs(10), || {
        db.node_status()
            .iter()
            .any(|status| status.node == NodeId(2) && status.fault.is_some())
    });
    let promoted = db
        .promote_partition(PartitionId(p), NodeId(1), Some(NodeId(2)))
        .expect("the seed promote");
    tracing::info!(
        partition = p,
        generation = promoted.generation.0,
        "i172_seeded"
    );
}

/// #172 (option C): a node killed while one of its partitions cannot move takes it back when it
/// restarts, with no `admin promote`. Three partitions; the seed leaves node 1 owning `q` on
/// nodes 1, 2 and 3 and `p` on nodes 1 and 3 only ([`seed_two_copy_partition`]). Node 1 is
/// killed (`stop`): the planner promotes `q`, which freezes `grants/1` for all of node 1, and
/// refuses `p` as `lone_survivor` (one other copy answers), so `p` stays on node 1, `Serving`.
/// Node 1 restarts at a new boot with a planner configured. Its heal finds the frozen grant
/// and waits (`heal_grant_frozen_waiting`) instead of failing; the planner sees the new boot and
/// clears the freeze (`planner_frozen_grant_cleared`, guard 3 now passing a `Serving` owner);
/// the heal acquires and heals `p` with node 1 as owner at a new generation; a put lands in
/// `p`. No promote of `p` is ever made.
/// Integration (~18 s alone): two grant lapses, a restart.
/// Cuts, each run on 2026-11-21, seen red, reverted and checked byte-identical with `cmp`:
/// - guard 3 as #81 X2 had it (`.find(|partition| partition.owner == node)` in
///   `clear_frozen_verdict`): red in 33 s, "the restarted process is ready: Heal(Frozen { node:
///   1, step: \"the failover planner did not clear it in time; a takeover from node 1 is
///   unfinished and it still owns partition 2; ...\" })". The heal waited out its deadline.
/// - the heal not waiting (`if false && ctx.failover && moving.is_none()` in `clear_until`): red
///   in 21 s, "the restarted process is ready: Heal(Frozen { node: 1, step: \"a takeover from
///   node 1 is unfinished and it still owns partition 2; ...\" })", the at-once refusal.
#[config_log::retcd_test]
fn i172_a_killed_owner_restarted_takes_back_its_lone_partition() {
    const METHOD: &str = "i172_a_killed_owner_restarted_takes_back_its_lone_partition";
    let grant_cut = PrefixCut::new(
        Arc::new(config_testkit::MemStore::new()),
        &ControlKey::Grant(NodeId(1)).encode(),
        CutCalls::Writes,
    );
    grant_cut.lift();
    let mut rig = opened_on(
        grant_cut.clone(),
        3,
        [Some(failover()); 3],
        &seed_two_copy_partition,
        Timeouts::default(),
        &mut |_, control| control,
    );
    rig.wait_ready();
    rig.wait_for_owner_grants();
    let owned = rig.owned_by(NodeId(1));
    let (lone, movable): (Vec<u32>, Vec<u32>) = owned
        .iter()
        .partition(|p| rig.members(**p).iter().all(|m| m.node != NodeId(2)));
    let ([p], [q]) = (lone.as_slice(), movable.as_slice()) else {
        panic!("node 1 owns one two-copy and one three-copy partition: {lone:?} {movable:?}");
    };
    let (p, q) = (*p, *q);
    until(
        "node 2's frozen grant of the forming boot is cleared",
        lifetimes(10),
        || {
            rig.grants()
                .get(&NodeId(2))
                .is_none_or(|grant| !grant.frozen)
        },
    );
    until("a planner holds its grant", lifetimes(7), || {
        rig.planner_grant().is_some()
    });

    rig.stop(0);
    until("q moves and serves", lifetimes(20), || {
        let record = rig.record(q);
        record.owner != NodeId(1) && record.lifecycle == PartitionLifecycle::Serving
    });
    let refused = logged_at_least_within(METHOD, "planner_no_eligible_copy", 1, lifetimes(5));
    assert!(
        refused
            .iter()
            .any(|line| line["partition"] == p && line["reason"] == "lone_survivor"),
        "{refused:?}"
    );
    assert!(
        rig.grants()[&NodeId(1)].frozen,
        "q's promote froze grants/1"
    );
    let before = rig.record(p);
    assert_eq!(
        (before.owner, before.lifecycle),
        (NodeId(1), PartitionLifecycle::Serving),
        "{before:?}"
    );
    let old_boot = rig.procs[0].boot;

    // Keep the old grant frozen until the heal observes it. A fast planner can
    // otherwise clear it first and the healthy restart has no reason to wait.
    let previous_waits = logged(METHOD, "heal_grant_frozen_waiting").len();
    grant_cut.recut();
    rig.restart_unready(0, Some(failover()));
    let boot = rig.procs[0].boot;
    assert!(boot > old_boot, "a new boot: {old_boot:?} -> {boot:?}");
    let waiting = logged_at_least_within(
        METHOD,
        "heal_grant_frozen_waiting",
        previous_waits + 1,
        lifetimes(5),
    );
    assert!(
        waiting
            .iter()
            .any(|line| line["node"] == 1 && line["boot"] == boot.0),
        "{waiting:?}"
    );
    grant_cut.lift();
    rig.procs[0]
        .db
        .wait_ready(crate::host::test_patience(Duration::from_secs(30)))
        .expect("the restarted process is ready");
    until("node 1 holds a grant of its new boot", lifetimes(5), || {
        rig.grants()
            .get(&NodeId(1))
            .is_some_and(|grant| grant.boot == boot && !grant.frozen)
    });
    let after = rig.record(p);
    assert_eq!(
        (after.owner, after.lifecycle),
        (NodeId(1), PartitionLifecycle::Serving),
        "{after:?}"
    );
    assert!(
        after.generation > before.generation,
        "healed at a new generation: {before:?} -> {after:?}"
    );
    let cleared = logged(METHOD, "planner_frozen_grant_cleared");
    assert!(
        cleared
            .iter()
            .any(|line| line["node"] == 1 && line["record_boot"] == old_boot.0),
        "{cleared:?}"
    );
    let planned_p: Vec<_> = promotes(METHOD)
        .into_iter()
        .filter(|line| line["partition"] == p)
        .collect();
    assert!(
        planned_p.is_empty(),
        "no planner promote of p: {planned_p:?}"
    );
    // The seed's promote is the only hand promote of p.
    let by_hand: Vec<_> = logged(METHOD, "db_promoted")
        .into_iter()
        .filter(|line| line["partition"] == p)
        .collect();
    assert_eq!(
        by_hand.len(),
        1,
        "only the seed's promote of p: {by_hand:?}"
    );

    let (app, _net, _links) = rig.app(&[NodeId(1), NodeId(3)]);
    let put = put_lands(&app, group_of(&app, p), lifetimes(5));
    assert_eq!(put.partition, PartitionId(p), "{put:?}");
    println!("i172 p={p} q={q} before={before:?} after={after:?}");
}

/// The state the #172 race rows start from, built by [`race_setup`].
struct RaceSetup {
    rig: Rig,
    /// Node 3's control store, gated.
    gate3: Arc<crate::test_store::CallGate>,
    /// The store under `planner`, armed to park its delete of `grants/1`.
    clear_gate: Arc<crate::test_store::CallGate>,
    /// Node 2's planner over `clear_gate`, holding `planner/grant`.
    planner: crate::planner::Planner,
    memory: crate::planner::Memory,
    /// Node 1's other partition, still `Serving` and node 1's.
    p: u32,
    /// The boot `grants/1` was frozen at.
    old_boot: BootId,
    /// `partitions/p` before the race.
    before: PartitionRecord,
}

/// Six partitions over `store`, no running planner, node 3's control store behind a
/// [`CallGate`]. Node 1 owns `q` and `p`. Node 1 stops, `q` is promoted to node 2 by hand
/// (which freezes `grants/1`), and node 1 restarts at a new boot with no planner, so its heal
/// fails `Frozen` at once and it never acquires; nodes 2 and 3 then know the new boot. Node 2's
/// planner is built over a second gate on the rig's store, holds `planner/grant`, and its
/// delete of `grants/1` is armed to park.
fn race_setup(store: Arc<dyn ConfigStore>) -> RaceSetup {
    race_setup_over(store, 6)
}

/// [`race_setup`] over `partitions` partitions: with 9, node 1 still owns a third partition
/// beside `p` after `q`'s promote.
fn race_setup_over(store: Arc<dyn ConfigStore>, partitions: u32) -> RaceSetup {
    let mut gate3 = None;
    let mut rig = opened_on(
        store,
        partitions,
        [None; 3],
        &|_| {},
        Timeouts::default(),
        &mut |node, control| {
            if node != NodeId(3) {
                return control;
            }
            let gate = crate::test_store::CallGate::new(control);
            gate3 = Some(Arc::clone(&gate));
            gate
        },
    );
    let gate3 = gate3.expect("node 3's store is gated");
    rig.wait_ready();
    rig.wait_for_owner_grants();
    let moving = rig.owned_by(NodeId(1));
    assert!(moving.len() >= 2, "{moving:?}");
    let (q, p) = (moving[0], moving[1]);
    rig.stop(0);
    rig.procs[1]
        .db
        .promote_partition(PartitionId(q), NodeId(2), None)
        .unwrap_or_else(|error| panic!("node 1 is stopped: {error}"));
    assert!(
        rig.grants()[&NodeId(1)].frozen,
        "q's promote froze grants/1"
    );
    let old_boot = rig.procs[0].boot;

    rig.restart_unready(0, None);
    let boot = rig.procs[0].boot;
    let healed = rig.procs[0]
        .db
        .wait_ready(crate::host::test_patience(Duration::from_secs(30)));
    assert!(
        healed
            .as_ref()
            .is_err_and(|error| error.to_string().contains("frozen")),
        "with no planner the heal fails at once: {healed:?}"
    );
    until("nodes 2 and 3 know node 1's new boot", lifetimes(5), || {
        [1, 2]
            .iter()
            .all(|i| rig.procs[*i].db.links().boot_of(NodeId(1)) == Some(boot))
    });
    let before = rig.record(p);
    assert_eq!(
        (before.owner, before.lifecycle),
        (NodeId(1), PartitionLifecycle::Serving),
        "{before:?}"
    );

    let clear_gate = crate::test_store::CallGate::new(Arc::clone(&rig.store));
    let planner = crate::planner::Planner {
        store: Arc::clone(&clear_gate) as Arc<dyn ConfigStore>,
        ..rig.procs[1]
            .db
            .planner(failover())
            .expect("a node process's planner")
    };
    let mut memory = crate::planner::Memory::default();
    assert!(
        rig.rt.block_on(planner.hold(&mut memory)),
        "node 2's planner holds"
    );
    clear_gate.arm_delete(&ControlKey::Grant(NodeId(1)).encode());
    RaceSetup {
        rig,
        gate3,
        clear_gate,
        planner,
        memory,
        p,
        old_boot,
        before,
    }
}

/// #172 design section 3, the race: a promote of `p` writes `Fencing` between the planner's
/// clear reading `partitions/` and deleting the frozen `grants/1`, while node 1 has restarted at
/// a new boot. Six partitions, no running planner; node 1 owns `q` and `p`. Node 1 stops, `q` is
/// promoted by hand (which freezes `grants/1`), node 1 restarts at a new boot with no planner of
/// its own, so its heal fails `Frozen` at once and it never acquires. Node 2's planner, driven
/// by the row over a [`CallGate`], sweeps: its clear reads `grants/1` and `partitions/` (`p`
/// `Serving`, so guard 3 passes) and parks before its delete. Node 3 then promotes `p` to
/// itself; its `owner_dead` reads the frozen record and its `Fencing` CAS lands, and it parks
/// on that reply. The clear's delete then goes, at the unchanged revision, and lands; then the
/// promote goes on to its freeze.
///
/// Observed, from the code and pinned here: the freeze finds `grants/1` gone where
/// `owner_dead` judged a frozen record, so it refuses `OwnerAlive` ("it came back during the
/// promote"), and CASes `partitions/p` back from `Fencing` (`promote_fencing_undone`). Nothing
/// commits: `p` is node 1's at its old generation, `Serving`. The design's section 3 says this
/// interleaving creates the key frozen and completes as a normal takeover; that is the
/// single-partition path (`owner_must_be_dead` false). Above one partition, which is every
/// planner promote, it is refused instead. Either way no two owners hold one generation, and
/// that invariant is asserted for every outcome before the outcome itself is. Also seen in the
/// log: after its clear, the same sweep judges node 1 dead and tries `p` itself; node 1
/// answers the look and `planner_promote_failed` writes nothing.
/// Integration (~12 s alone): a grant lapse, a hand promote, a restart.
/// Cut, run on 2026-11-21, seen red, reverted and checked byte-identical with `cmp`: `freeze`
/// ignores `dead_at` for an absent record (`if false && dead_at.is_some_and(..)`, so it creates
/// the record frozen, as the design describes). The promote then completes: `Ok(Promoted {
/// owner: NodeId(3), generation: Generation(3), .. })`, the record at generation 3 owned by node
/// 3. The invariant held (node 1's heal had already failed, so it served nothing), and the pinned
/// `OwnerAlive` assertion went red with that `Ok(..)` as its message. So this cut proves the row
/// pins the `dead_at` check; it does not show that check is what keeps one owner here.
#[config_log::retcd_test]
fn i172_a_promote_fencing_between_the_clears_read_and_delete_makes_no_second_owner() {
    const METHOD: &str =
        "i172_a_promote_fencing_between_the_clears_read_and_delete_makes_no_second_owner";
    let RaceSetup {
        rig,
        gate3,
        clear_gate,
        planner,
        mut memory,
        p,
        old_boot,
        before,
    } = race_setup(Arc::new(config_testkit::MemStore::new()));
    // A scoped thread starts outside the test's span, so its lines would land in the run's
    // untagged file; each thread enters the test span so `logged` can read them.
    let span = tracing::Span::current();
    let (answer, fenced) = std::thread::scope(|scope| {
        let release = crate::test_store::ReleaseOnUnwind::default();
        release.watch(&gate3);
        release.watch(&clear_gate);
        let sweep = scope.spawn(|| {
            let _test = span.enter();
            rig.rt.block_on(planner.sweep(&mut memory))
        });
        until(
            "the clear has read and parks its delete",
            lifetimes(5),
            || clear_gate.parked() == 1,
        );
        gate3.arm_put_reply(&ControlKey::Partition(PartitionId(p)).encode());
        let promote = scope.spawn(|| {
            let _test = span.enter();
            rig.procs[2]
                .db
                .promote_partition(PartitionId(p), NodeId(3), Some(NodeId(1)))
        });
        until(
            "the promote's Fencing write lands and parks",
            lifetimes(5),
            || gate3.parked() == 1,
        );
        let fenced = rig.record(p);
        clear_gate.release();
        until("the clear deletes grants/1", lifetimes(5), || {
            !rig.grants().contains_key(&NodeId(1))
        });
        gate3.release();
        let answer = promote.join().expect("the promote thread");
        sweep.join().expect("the sweep thread");
        (answer, fenced)
    });
    assert_eq!(fenced.lifecycle, PartitionLifecycle::Fencing, "{fenced:?}");
    let cleared = logged(METHOD, "planner_frozen_grant_cleared");
    assert!(
        cleared
            .iter()
            .any(|line| line["node"] == 1 && line["record_boot"] == old_boot.0),
        "{cleared:?}"
    );
    let after = rig.record(p);
    println!("i172 race p={p} before={before:?} after={after:?} answer={answer:?}");
    // The invariant, whatever the outcome: one owner, and a new generation only with a new
    // owner who committed it.
    assert_eq!(after.lifecycle, PartitionLifecycle::Serving, "{after:?}");
    match &answer {
        Ok(promoted) => assert_eq!(
            (after.owner, after.generation.0, promoted.generation),
            (NodeId(3), before.generation.0 + 1, after.generation),
            "a normal takeover"
        ),
        Err(admin::PromoteError::Superseded { .. }) => {
            assert_eq!(after.owner, NodeId(1), "node 1 healed first: {after:?}")
        }
        Err(_) => assert_eq!(
            (after.owner, after.generation),
            (NodeId(1), before.generation),
            "nothing committed: {after:?}"
        ),
    }
    let owners: Vec<NodeId> = rig
        .procs
        .iter()
        .filter_map(|proc| proc.db.ownership(PartitionId(p)))
        .map(|ownership| ownership.node)
        .collect();
    assert!(owners.len() <= 1, "at most one owner of p: {owners:?}");
    // The outcome this interleaving has above one partition (see the doc).
    assert!(
        matches!(
            &answer,
            Err(admin::PromoteError::OwnerAlive { node: 1, evidence, .. })
                if evidence.contains("came back during the promote")
        ),
        "{answer:?}"
    );
    // `promote_fencing_undone` is logged on node 3's runtime worker, outside the test span, so
    // `logged` cannot see it; the record coming back unchanged is the undo, observed directly.
    assert_eq!(after, before, "the Fencing write was undone");
}

/// Every version of `partitions/{partition}` that `log` saw applied, in revision order.
fn partition_history(
    log: &crate::test_store::PutLog,
    partition: u32,
) -> Vec<(u64, PartitionRecord)> {
    let key = ControlKey::Partition(PartitionId(partition)).encode();
    let mut seen: Vec<(u64, PartitionRecord)> = log
        .applied()
        .into_iter()
        .filter(|(_, written, _)| written.as_slice() == key.as_bytes())
        .map(|(revision, _, value)| {
            let record = PartitionRecord::decode(&value)
                .unwrap_or_else(|| panic!("partitions/{partition} at {revision}"));
            (revision, record)
        })
        .collect();
    seen.sort_by_key(|(revision, _)| *revision);
    seen
}

/// The `mod_revision` of `grants/{node}`, or `None` when the key is absent.
fn grant_revision(rig: &Rig, node: NodeId) -> Option<u64> {
    rig.rt
        .block_on(rig.store.get(config_core::GetRequest {
            key: Bytes::from(ControlKey::Grant(node).encode()),
        }))
        .expect("the store answers")
        .record
        .map(|found| found.mod_revision)
}

/// #172, the order the design missed: a promote's freeze finds `grants/1` already frozen
/// (`promote_frozen_already`, no write), and only then does the planner's clear delete it, at
/// the revision it read, which is still the record's. Node 1 then restarts at a new boot, finds
/// the key absent, acquires create-only and heals `p` while the promote goes on.
///
/// Setup as the race row above: six partitions, no running planner, node 1 owns `q` and `p`;
/// node 1 stops, `q` is promoted by hand (freezing `grants/1`), node 1 restarts with no planner
/// and its heal fails `Frozen`. Then, in this order, each step held by a [`CallGate`]:
/// 1. node 2's planner sweeps; its clear reads `grants/1` and `partitions/` and parks its delete;
/// 2. node 3 promotes `p` to itself: `Fencing` lands, the freeze finds the record frozen and
///    writes nothing (`grants/1` keeps its revision), and the promote parks on the reply of its
///    plan's create under `operations/`, before it sends that plan to node 3's kernel;
/// 3. the clear's delete goes, at the unchanged revision, and lands;
/// 4. node 1 restarts again at a third boot; its heal finds `grants/1` absent, plans `p` against
///    the `Fencing` record that still names it, and commits;
/// 5. the promote goes on and sends its plan and proof to node 3.
///
/// Observed, and pinned here: node 1's heal commits `p` at the next generation, a CAS on
/// `partitions/p` at the `Fencing` revision that nothing contends. Node 3 then refuses the
/// promote's proof before any write (`routed_fence_refused`, reason `revision`: the record is no
/// longer at the revision the proof names), and the promote ends `Superseded` naming node 1. So
/// no compare-and-swap decides this order: the loser never reaches one. Asserted first, for any
/// outcome: no generation of `p` in the store's history ever names two owners; then which way
/// it settled; then that only the node the record names admits writes on `p`, and a put lands.
/// Integration (~11 s alone): a grant lapse, a hand promote, two restarts.
/// Cuts, each run on 2026-11-21, reverted and checked byte-identical with `cmp`:
/// - the revision test dropped from `bind_routed_fence` (`|| (false && facts.mod_revision !=
///   proof.control_revision)`): red, "node 3 refused the proof for the moved record:
///   [String(\"not_fencing\")]". The next test there refuses it instead; still one owner.
/// - every `partitions/` CAS in `control::cas` made unconditional (`expected_mod_revision:
///   None`): green. The loser never reaches a CAS in this order, so no CAS decides it.
#[config_log::retcd_test]
fn i172_a_freeze_before_the_clears_delete_lets_the_restarted_owner_heal_first() {
    const METHOD: &str =
        "i172_a_freeze_before_the_clears_delete_lets_the_restarted_owner_heal_first";
    let log = crate::test_store::PutLog::new(
        Arc::new(config_testkit::MemStore::new()),
        ControlPrefix::Partitions.encode(),
    );
    let RaceSetup {
        mut rig,
        gate3,
        clear_gate,
        planner,
        mut memory,
        p,
        old_boot,
        before,
    } = race_setup(Arc::clone(&log) as Arc<dyn ConfigStore>);
    let frozen_at = grant_revision(&rig, NodeId(1)).expect("grants/1 is there, frozen");
    // A scoped thread starts outside the test's span; each one enters it so `logged` reads it.
    // The threads borrow no part of `rig`, which this thread restarts node 1 through: the sweep
    // gets a runtime handle, and node 3's process is lent out of `rig.procs` until the end.
    let span = tracing::Span::current();
    let handle = rig.rt.handle().clone();
    let node3 = rig.procs.remove(2);
    let (answer, at_park) = std::thread::scope(|scope| {
        let release = crate::test_store::ReleaseOnUnwind::default();
        release.watch(&gate3);
        release.watch(&clear_gate);
        let sweep = scope.spawn(|| {
            let _test = span.enter();
            handle.block_on(planner.sweep(&mut memory))
        });
        until(
            "the clear has read and parks its delete",
            lifetimes(5),
            || clear_gate.parked() == 1,
        );
        gate3.arm_put_reply("operations/");
        let promote = scope.spawn(|| {
            let _test = span.enter();
            node3
                .db
                .promote_partition(PartitionId(p), NodeId(3), Some(NodeId(1)))
        });
        until(
            "the promote stores its plan and parks",
            lifetimes(5),
            || gate3.parked() == 1,
        );
        let at_park = (rig.record(p), grant_revision(&rig, NodeId(1)));
        clear_gate.release();
        until("the clear deletes grants/1", lifetimes(5), || {
            grant_revision(&rig, NodeId(1)).is_none()
        });
        sweep.join().expect("the sweep thread");
        rig.restart(0, None);
        gate3.release();
        (promote.join().expect("the promote thread"), at_park)
    });
    rig.procs.push(node3);
    // The freeze came first and wrote nothing: the clear's delete met the revision it read.
    assert_eq!(
        at_park.0.lifecycle,
        PartitionLifecycle::Fencing,
        "{at_park:?}"
    );
    assert_eq!(
        at_park.1,
        Some(frozen_at),
        "the freeze wrote nothing: {at_park:?}"
    );
    let cleared = logged(METHOD, "planner_frozen_grant_cleared");
    assert!(
        cleared
            .iter()
            .any(|line| line["node"] == 1 && line["record_boot"] == old_boot.0),
        "{cleared:?}"
    );

    let after = rig.record(p);
    let history = partition_history(&log, p);
    println!("i172 freeze-first p={p} before={before:?} after={after:?} answer={answer:?}");
    for (revision, record) in &history {
        println!("i172 freeze-first history {revision}: {record:?}");
    }
    // The invariant, whatever the outcome: one owner per generation of p.
    assert_one_owner_per_generation(&history);
    assert_eq!(after.lifecycle, PartitionLifecycle::Serving, "{after:?}");
    assert_eq!(after.generation.0, before.generation.0 + 1, "{after:?}");
    // Which way it settled. Forced here: the heal committed first, so F1 was superseded.
    assert!(
        matches!(
            &answer,
            Err(admin::PromoteError::Superseded { owner: Some(1), .. })
        ),
        "{answer:?}"
    );
    assert_eq!(after.owner, NodeId(1), "node 1's heal committed: {after:?}");
    let reasons: Vec<_> = logged(METHOD, "routed_fence_refused")
        .into_iter()
        .filter(|line| line["node"] == 3 && line["partition"] == p)
        .map(|line| line["reason"].clone())
        .collect();
    assert!(
        reasons.iter().any(|reason| reason == "revision"),
        "node 3 refused the proof for the moved record: {reasons:?}"
    );
    // Only the node the record names admits writes on p.
    assert_only_the_owner_admits(&rig, p, after.owner);
    let (app, _net, _links) = rig.app(&[NodeId(1), NodeId(3)]);
    let put = put_lands(&app, group_of(&app, p), lifetimes(5));
    assert_eq!(put.partition, PartitionId(p), "{put:?}");
}

/// #172, the liveness wrinkle: a heal planned against a `Fencing` record that its promote then
/// undoes. As the race row, the promote's `Fencing` lands and it parks, and the clear's delete
/// lands. Node 1 then restarts and plans its heal of `p` against the `Fencing` record; its
/// commit CAS is held. The promote goes on: its freeze finds `grants/1` gone, it refuses
/// `OwnerAlive` and CASes `partitions/p` back to `Serving`. Then node 1's held commit goes, at
/// the `Fencing` revision, which is no longer the record's.
///
/// Pinned here (PR #218 review, thread io1l): the store refuses that commit and node 1's kernel
/// blocks the recovery `CasContention`, as before; then, **in the same open**, the heal's
/// watch (`admin::heal_settling`) reads `partitions/` again, plans afresh against the `Serving`
/// record, and the fresh fence takes `p` to node 1 at the next generation
/// (`heal_replan_after_conflict`). `wait_ready` answers `Ok`, and a put lands. A competing
/// owner (`OvertakenByPeer`, or a re-read record naming another owner) and an unknown outcome
/// still stop the heal; this row reaches neither.
/// Integration (~17 s alone): a grant lapse, a hand promote, two restarts.
/// Cut, 2026-11-22, reverted and checked with `cmp`: `heal_settling` never plans again. Red,
/// "the heal planned p again in this open".
#[config_log::retcd_test]
fn i172_a_heal_planned_against_an_undone_fencing_plans_again_in_the_same_open() {
    const METHOD: &str =
        "i172_a_heal_planned_against_an_undone_fencing_plans_again_in_the_same_open";
    let log = crate::test_store::PutLog::new(
        Arc::new(config_testkit::MemStore::new()),
        ControlPrefix::Partitions.encode(),
    );
    let RaceSetup {
        mut rig,
        gate3,
        clear_gate,
        planner,
        mut memory,
        p,
        old_boot: _,
        before,
    } = race_setup(Arc::clone(&log) as Arc<dyn ConfigStore>);
    let key = ControlKey::Partition(PartitionId(p)).encode();
    let span = tracing::Span::current();
    let handle = rig.rt.handle().clone();
    let node3 = rig.procs.remove(2);
    let (answer, healed) = std::thread::scope(|scope| {
        let release = crate::test_store::ReleaseOnUnwind::default();
        release.watch(&gate3);
        release.watch(&clear_gate);
        let sweep = scope.spawn(|| {
            let _test = span.enter();
            handle.block_on(planner.sweep(&mut memory))
        });
        until(
            "the clear has read and parks its delete",
            lifetimes(5),
            || clear_gate.parked() == 1,
        );
        gate3.arm_put_reply(&key);
        let promote = scope.spawn(|| {
            let _test = span.enter();
            node3
                .db
                .promote_partition(PartitionId(p), NodeId(3), Some(NodeId(1)))
        });
        until(
            "the promote's Fencing write lands and parks",
            lifetimes(5),
            || gate3.parked() == 1,
        );
        clear_gate.release();
        until("the clear deletes grants/1", lifetimes(5), || {
            grant_revision(&rig, NodeId(1)).is_none()
        });
        sweep.join().expect("the sweep thread");
        let mut gate1 = None;
        rig.restart_wrapped(0, None, |control| {
            let gate = crate::test_store::CallGate::new(control);
            gate.arm_put(&key);
            gate1 = Some(Arc::clone(&gate));
            gate
        });
        let gate1 = gate1.expect("node 1's restarted store is gated");
        release.watch(&gate1);
        until(
            "node 1's heal commit parks at its CAS",
            lifetimes(5),
            || gate1.parked() == 1,
        );
        gate3.release();
        let answer = promote.join().expect("the promote thread");
        gate1.release();
        until("node 1's commit was answered", lifetimes(5), || {
            log.refused()
                .iter()
                .any(|(_, written, _)| written.as_slice() == key.as_bytes())
                || rig.record(p).generation > before.generation
        });
        let healed = rig.procs[0]
            .db
            .wait_ready(crate::host::test_patience(Duration::from_secs(30)));
        (answer, healed)
    });
    rig.procs.push(node3);
    let after = rig.record(p);
    let history = partition_history(&log, p);
    println!("i172 undone p={p} before={before:?} after={after:?} answer={answer:?}");
    println!("i172 undone healed={healed:?} refused={:?}", log.refused());
    for (revision, record) in &history {
        println!("i172 undone history {revision}: {record:?}");
    }
    let facts: Vec<_> = logged(METHOD, "recovery_fact")
        .into_iter()
        .filter(|line| line["node"] == 1 && line["partition"] == p)
        .map(|line| line["effect"].clone())
        .collect();
    assert_one_owner_per_generation(&history);
    assert!(
        matches!(
            &answer,
            Err(admin::PromoteError::OwnerAlive { node: 1, evidence, .. })
                if evidence.contains("came back during the promote")
        ),
        "{answer:?}"
    );
    assert!(
        log.refused()
            .iter()
            .any(|(_, written, value)| written.as_slice() == key.as_bytes()
                && PartitionRecord::decode(value).is_some_and(|record| record.owner == NodeId(1)
                    && record.generation.0 == before.generation.0 + 1)),
        "node 1's first commit of the next generation was refused"
    );
    assert!(
        facts
            .iter()
            .any(|effect| effect == "BlockPromotion { reason: CasContention }"),
        "{facts:?}"
    );
    let replans: Vec<_> = logged(METHOD, "heal_replan_after_conflict")
        .into_iter()
        .filter(|line| line["owner"] == 1)
        .collect();
    assert!(!replans.is_empty(), "the heal planned p again in this open");
    assert!(healed.is_ok(), "the same open became ready: {healed:?}");
    assert_eq!(
        (after.owner, after.generation.0, after.lifecycle),
        (
            NodeId(1),
            before.generation.0 + 1,
            PartitionLifecycle::Serving
        ),
        "{after:?}"
    );
    assert_only_the_owner_admits(&rig, p, NodeId(1));
    let (app, _net, _links) = rig.app(&[NodeId(1), NodeId(3)]);
    let put = put_lands(&app, group_of(&app, p), lifetimes(5));
    assert_eq!(put.partition, PartitionId(p), "{put:?}");
}

/// PR #218 review, round 2 (the two-partition blocker): the undone-`Fencing` row with a
/// sibling. Nine partitions, so node 1 owns `p` and a sibling `s` after `q`'s promote. Node 1's
/// heal plans both; `p`'s commit is held, `s` commits, and node 1's A1 acquires `grants/1` at
/// the new boot before `p`'s commit goes. The promote then undoes its `Fencing`, `p`'s commit
/// is refused (`CasContention`), and the heal's watch plans `p` again. That re-plan meets the
/// grant `s`'s recovery holds at this boot (`ClearVerdict::Current`), which is never cleared;
/// it reuses the first heal's evidence that the old boot's grant is gone instead.
/// Asserted first: one owner per generation; then `s` was admitting before `p`'s commit went,
/// `grants/1` still holds the same grant of the new boot (never cleared), node 1 owns `p` at
/// the next generation, the same open is ready, only node 1 admits on `p` and `s`, and a put
/// lands on `p`.
/// Integration (~20 s alone): a grant lapse, a hand promote, two restarts.
/// Cut, 2026-11-22, reverted and checked with `cmp`: the re-plan clears the grant again
/// (`heal_from` ignores `proved`). Red: the re-plan waits on the current grant until the
/// deadline, "the same open became ready: Err(Heal(Control(\"the re-plan of partition 4 had no
/// answer before the heal's deadline; ...\")))".
#[config_log::retcd_test]
fn i172_a_heal_replan_with_a_sibling_holding_the_grant_heals_in_the_same_open() {
    const METHOD: &str =
        "i172_a_heal_replan_with_a_sibling_holding_the_grant_heals_in_the_same_open";
    let log = crate::test_store::PutLog::new(
        Arc::new(config_testkit::MemStore::new()),
        ControlPrefix::Partitions.encode(),
    );
    let RaceSetup {
        mut rig,
        gate3,
        clear_gate,
        planner,
        mut memory,
        p,
        old_boot: _,
        before,
    } = race_setup_over(Arc::clone(&log) as Arc<dyn ConfigStore>, 9);
    let siblings: Vec<u32> = rig
        .owned_by(NodeId(1))
        .into_iter()
        .filter(|owned| *owned != p)
        .collect();
    let [s] = siblings[..] else {
        panic!("node 1 owns one partition beside p={p}: {siblings:?}");
    };
    let key = ControlKey::Partition(PartitionId(p)).encode();
    let span = tracing::Span::current();
    let handle = rig.rt.handle().clone();
    let node3 = rig.procs.remove(2);
    let (answer, healed, held) = std::thread::scope(|scope| {
        let release = crate::test_store::ReleaseOnUnwind::default();
        release.watch(&gate3);
        release.watch(&clear_gate);
        let sweep = scope.spawn(|| {
            let _test = span.enter();
            handle.block_on(planner.sweep(&mut memory))
        });
        until(
            "the clear has read and parks its delete",
            lifetimes(5),
            || clear_gate.parked() == 1,
        );
        gate3.arm_put_reply(&key);
        let promote = scope.spawn(|| {
            let _test = span.enter();
            node3
                .db
                .promote_partition(PartitionId(p), NodeId(3), Some(NodeId(1)))
        });
        until(
            "the promote's Fencing write lands and parks",
            lifetimes(5),
            || gate3.parked() == 1,
        );
        clear_gate.release();
        until("the clear deletes grants/1", lifetimes(5), || {
            grant_revision(&rig, NodeId(1)).is_none()
        });
        sweep.join().expect("the sweep thread");
        let mut gate1 = None;
        rig.restart_wrapped(0, None, |control| {
            let gate = crate::test_store::CallGate::new(control);
            gate.arm_put(&key);
            gate1 = Some(Arc::clone(&gate));
            gate
        });
        let gate1 = gate1.expect("node 1's restarted store is gated");
        release.watch(&gate1);
        let boot = rig.procs[0].boot;
        until(
            "node 1's heal commit of p parks at its CAS",
            lifetimes(5),
            || gate1.parked() == 1,
        );
        let status_s = || {
            rig.procs[0]
                .db
                .node_status_in(PartitionId(s))
                .ok()
                .and_then(|statuses| statuses.into_iter().find(|status| status.node == NodeId(1)))
        };
        until(
            "s admits and node 1 holds grants/1 at its new boot",
            lifetimes(5),
            || {
                rig.grants()
                    .get(&NodeId(1))
                    .is_some_and(|grant| grant.boot == boot)
                    && status_s().is_some_and(|status| status.admits == Some(true))
            },
        );
        let held = (
            rig.grants()
                .get(&NodeId(1))
                .map(|grant| (grant.grant, grant.boot)),
            status_s(),
        );
        gate3.release();
        let answer = promote.join().expect("the promote thread");
        gate1.release();
        let healed = rig.procs[0]
            .db
            .wait_ready(crate::host::test_patience(Duration::from_secs(30)));
        (answer, healed, held)
    });
    rig.procs.push(node3);
    let after = rig.record(p);
    let history = partition_history(&log, p);
    println!("i172 sibling p={p} s={s} before={before:?} after={after:?} answer={answer:?}");
    println!("i172 sibling healed={healed:?} held={held:?}");
    for (revision, record) in &history {
        println!("i172 sibling history {revision}: {record:?}");
    }
    assert_one_owner_per_generation(&history);
    assert_one_owner_per_generation(&partition_history(&log, s));
    let (grant_at, status_s) = held;
    assert!(
        status_s
            .as_ref()
            .is_some_and(|status| status.admits == Some(true)),
        "s admitted before p's commit went: {status_s:?}"
    );
    assert!(
        matches!(
            &answer,
            Err(admin::PromoteError::OwnerAlive { node: 1, .. })
        ),
        "{answer:?}"
    );
    let replans = logged(METHOD, "heal_replan_after_conflict")
        .into_iter()
        .filter(|line| line["owner"] == 1)
        .count();
    assert!(replans > 0, "the heal planned p again in this open");
    assert!(healed.is_ok(), "the same open became ready: {healed:?}");
    // Renewals move its revision; a clear and a fresh acquire would name another grant.
    assert_eq!(
        rig.grants()
            .get(&NodeId(1))
            .map(|grant| (grant.grant, grant.boot)),
        grant_at,
        "the re-plan left the grant s's recovery holds as it was"
    );
    assert_eq!(
        (after.owner, after.generation.0, after.lifecycle),
        (
            NodeId(1),
            before.generation.0 + 1,
            PartitionLifecycle::Serving
        ),
        "{after:?}"
    );
    assert_only_the_owner_admits(&rig, p, NodeId(1));
    assert_only_the_owner_admits(&rig, s, NodeId(1));
    let (app, _net, _links) = rig.app(&[NodeId(1), NodeId(3)]);
    let put = put_lands(&app, group_of(&app, p), lifetimes(5));
    assert_eq!(put.partition, PartitionId(p), "{put:?}");
}

/// PR #218 review (thread io1o): a heal already waiting on the frozen `grants/1` (failover on)
/// is not ended by a promote's racing `Fencing`. Node 1 restarts with a planner configured, so
/// its heal waits (`heal_grant_frozen_waiting`). Node 2's planner's clear reads and parks its
/// delete; node 3's promote of `p` writes `Fencing` and parks on that reply. The waiting heal
/// sees the `Fencing` (`heal_grant_frozen_fence_seen`) and keeps polling; the row checks it has
/// not failed before the delete is released. Then the delete lands, the heal reads the grant
/// absent and commits `p` at the `Fencing` revision, and the promote, released, loses.
/// Asserted first: one owner per generation; then node 1 owns `p` at the next generation, the
/// open is ready, only node 1 admits, and a put lands.
/// Integration (~20 s alone): a grant lapse, a hand promote, two restarts.
/// Cut, 2026-11-22, reverted and checked with `cmp`: a `Fencing` at any look ends the wait with
/// `Frozen`, as before. Red, "the heal did not end before the queued delete: Failed(Frozen {
/// node: 1, step: \"a takeover from node 1 is unfinished and it still owns partition 4; ...\" })".
#[config_log::retcd_test]
fn i172_a_waiting_heal_is_not_ended_by_a_racing_fencing() {
    const METHOD: &str = "i172_a_waiting_heal_is_not_ended_by_a_racing_fencing";
    let log = crate::test_store::PutLog::new(
        Arc::new(config_testkit::MemStore::new()),
        ControlPrefix::Partitions.encode(),
    );
    let RaceSetup {
        mut rig,
        gate3,
        clear_gate,
        planner,
        mut memory,
        p,
        old_boot: _,
        before,
    } = race_setup(Arc::clone(&log) as Arc<dyn ConfigStore>);
    let key = ControlKey::Partition(PartitionId(p)).encode();
    rig.restart_unready(0, Some(failover()));
    let boot = rig.procs[0].boot;
    until(
        "node 1's heal waits on the frozen grant",
        lifetimes(5),
        || !logged(METHOD, "heal_grant_frozen_waiting").is_empty(),
    );
    until(
        "nodes 2 and 3 know node 1's newest boot",
        lifetimes(5),
        || {
            [1, 2]
                .iter()
                .all(|i| rig.procs[*i].db.links().boot_of(NodeId(1)) == Some(boot))
        },
    );
    let span = tracing::Span::current();
    let handle = rig.rt.handle().clone();
    let answer = std::thread::scope(|scope| {
        let release = crate::test_store::ReleaseOnUnwind::default();
        release.watch(&gate3);
        release.watch(&clear_gate);
        let sweep = scope.spawn(|| {
            let _test = span.enter();
            handle.block_on(planner.sweep(&mut memory))
        });
        until(
            "the clear has read and parks its delete",
            lifetimes(5),
            || clear_gate.parked() == 1,
        );
        gate3.arm_put_reply(&key);
        let promote = scope.spawn(|| {
            let _test = span.enter();
            rig.procs[2]
                .db
                .promote_partition(PartitionId(p), NodeId(3), Some(NodeId(1)))
        });
        until(
            "the promote's Fencing write lands and parks",
            lifetimes(5),
            || gate3.parked() == 1,
        );
        until(
            "the waiting heal sees the Fencing, or ends",
            lifetimes(5),
            || {
                !logged(METHOD, "heal_grant_frozen_fence_seen").is_empty()
                    || matches!(
                        rig.procs[0].db.heal_state(),
                        crate::db::HealState::Failed(_)
                    )
            },
        );
        let heal = rig.procs[0].db.heal_state();
        assert!(
            !matches!(heal, crate::db::HealState::Failed(_)),
            "the heal did not end before the queued delete: {heal:?}"
        );
        clear_gate.release();
        sweep.join().expect("the sweep thread");
        until("node 1's heal commits p", lifetimes(5), || {
            rig.record(p).generation > before.generation
        });
        gate3.release();
        promote.join().expect("the promote thread")
    });
    let healed = rig.procs[0]
        .db
        .wait_ready(crate::host::test_patience(Duration::from_secs(30)));
    let after = rig.record(p);
    let history = partition_history(&log, p);
    println!("i172 waiting p={p} before={before:?} after={after:?} answer={answer:?}");
    for (revision, record) in &history {
        println!("i172 waiting history {revision}: {record:?}");
    }
    assert_one_owner_per_generation(&history);
    assert!(healed.is_ok(), "{healed:?}");
    assert!(answer.is_err(), "the promote lost: {answer:?}");
    assert_eq!(
        (after.owner, after.generation.0, after.lifecycle),
        (
            NodeId(1),
            before.generation.0 + 1,
            PartitionLifecycle::Serving
        ),
        "{after:?}"
    );
    assert_only_the_owner_admits(&rig, p, NodeId(1));
    let (app, _net, _links) = rig.app(&[NodeId(1), NodeId(3)]);
    let put = put_lands(&app, group_of(&app, p), lifetimes(5));
    assert_eq!(put.partition, PartitionId(p), "{put:?}");
}

/// PR #218 review, Q1 order (b): the promote's proof binds on node 3 **before** the clear's
/// delete, and the heal commits first, so the promote's own F1 commit write (its CAS on
/// `partitions/p` at the `Fencing` revision) is the one refused. Setup as the freeze-first rows:
/// the clear parks its delete; node 3's promote writes `Fencing`, finds `grants/1` frozen
/// (`promote_frozen_already`) and parks on its plan's create. Then every put of node 3 under
/// `partitions/p` is held (re-sends after a control call's deadline too), the promote goes on,
/// and node 3 binds the proof while `grants/1` is still there (`routed_fence_bound`); its F1
/// commit write parks. Then the delete lands, node 1 restarts, and its heal commits `p` at the
/// `Fencing` revision. Then node 3's held writes go.
/// Asserted first: one owner per generation. Then node 3's commit of the next generation was
/// refused by the store (`PutLog`), node 1 owns `p` there, the promote ends `Superseded`
/// naming node 1, only node 1 admits, and a put lands.
/// Integration (~20 s alone): a grant lapse, a hand promote, two restarts.
/// Cut, 2026-11-22, reverted and checked with `cmp`: every `partitions/` CAS in `control::cas`
/// made unconditional, so node 3's F1 commit applies over the heal's. Red, "generation 3 names
/// node 1 and, at revision 101, node 3".
#[config_log::retcd_test]
fn i172_a_promote_bound_before_the_delete_loses_its_commit_to_the_heal() {
    const METHOD: &str = "i172_a_promote_bound_before_the_delete_loses_its_commit_to_the_heal";
    let log = crate::test_store::PutLog::new(
        Arc::new(config_testkit::MemStore::new()),
        ControlPrefix::Partitions.encode(),
    );
    let RaceSetup {
        mut rig,
        gate3,
        clear_gate,
        planner,
        mut memory,
        p,
        old_boot: _,
        before,
    } = race_setup(Arc::clone(&log) as Arc<dyn ConfigStore>);
    let key = ControlKey::Partition(PartitionId(p)).encode();
    let span = tracing::Span::current();
    let handle = rig.rt.handle().clone();
    let node3 = rig.procs.remove(2);
    let answer = std::thread::scope(|scope| {
        let release = crate::test_store::ReleaseOnUnwind::default();
        release.watch(&gate3);
        release.watch(&clear_gate);
        let sweep = scope.spawn(|| {
            let _test = span.enter();
            handle.block_on(planner.sweep(&mut memory))
        });
        until(
            "the clear has read and parks its delete",
            lifetimes(5),
            || clear_gate.parked() == 1,
        );
        gate3.arm_put_reply("operations/");
        let promote = scope.spawn(|| {
            let _test = span.enter();
            node3
                .db
                .promote_partition(PartitionId(p), NodeId(3), Some(NodeId(1)))
        });
        until(
            "the promote stores its plan and parks",
            lifetimes(5),
            || gate3.parked() == 1,
        );
        gate3.arm_puts(&key);
        gate3.release();
        until(
            "node 3 binds the proof and its commit parks",
            lifetimes(5),
            || gate3.parked() >= 2,
        );
        let bound: Vec<_> = logged(METHOD, "routed_fence_bound")
            .into_iter()
            .filter(|line| line["node"] == 3 && line["partition"] == p)
            .collect();
        assert!(
            !bound.is_empty(),
            "node 3 bound the proof before the delete"
        );
        assert!(
            grant_revision(&rig, NodeId(1)).is_some(),
            "grants/1 was still there when node 3 bound"
        );
        clear_gate.release();
        until("the clear deletes grants/1", lifetimes(5), || {
            grant_revision(&rig, NodeId(1)).is_none()
        });
        sweep.join().expect("the sweep thread");
        rig.restart(0, None);
        gate3.disarm_puts();
        for _ in 1..gate3.parked() {
            gate3.release();
        }
        promote.join().expect("the promote thread")
    });
    rig.procs.push(node3);
    let node3_commit = |value: &Bytes| {
        PartitionRecord::decode(value).is_some_and(|record| {
            record.owner == NodeId(3) && record.generation.0 == before.generation.0 + 1
        })
    };
    until("node 3's held commit was answered", lifetimes(5), || {
        log.refused()
            .iter()
            .chain(log.applied().iter())
            .any(|(_, written, value)| written.as_slice() == key.as_bytes() && node3_commit(value))
    });
    let after = rig.record(p);
    let history = partition_history(&log, p);
    println!("i172 bound-first p={p} before={before:?} after={after:?} answer={answer:?}");
    for (revision, record) in &history {
        println!("i172 bound-first history {revision}: {record:?}");
    }
    assert_one_owner_per_generation(&history);
    assert!(
        log.refused()
            .iter()
            .any(|(_, written, value)| written.as_slice() == key.as_bytes()
                && PartitionRecord::decode(value).is_some_and(|record| record.owner == NodeId(3)
                    && record.generation.0 == before.generation.0 + 1)),
        "node 3's commit of the next generation was refused: {:?}",
        log.refused()
    );
    assert_eq!(
        (after.owner, after.generation.0, after.lifecycle),
        (
            NodeId(1),
            before.generation.0 + 1,
            PartitionLifecycle::Serving
        ),
        "{after:?}"
    );
    assert!(
        matches!(
            &answer,
            Err(admin::PromoteError::Superseded { owner: Some(1), .. })
        ),
        "{answer:?}"
    );
    assert_only_the_owner_admits(&rig, p, NodeId(1));
    let (app, _net, _links) = rig.app(&[NodeId(1), NodeId(3)]);
    let put = put_lands(&app, group_of(&app, p), lifetimes(5));
    assert_eq!(put.partition, PartitionId(p), "{put:?}");
}

/// No generation in `history` names two owners.
fn assert_one_owner_per_generation(history: &[(u64, PartitionRecord)]) {
    let mut owner_at: BTreeMap<u64, NodeId> = BTreeMap::new();
    for (revision, record) in history {
        let named = *owner_at.entry(record.generation.0).or_insert(record.owner);
        assert_eq!(
            named, record.owner,
            "generation {} names node {} and, at revision {revision}, node {}",
            record.generation.0, named.0, record.owner.0
        );
    }
}

/// No process but `owner`'s holds an ownership of `partition`, so none other admits a write.
fn assert_only_the_owner_admits(rig: &Rig, partition: u32, owner: NodeId) {
    for (proc, node) in rig.procs.iter().zip(ALL_NODES) {
        if let Some(ownership) = proc.db.ownership(PartitionId(partition)) {
            assert_eq!(
                (node, ownership.node),
                (owner, owner),
                "a process that is not partition {partition}'s owner admits writes on it"
            );
        }
    }
}

/// #172, the order the design missed, with the heal held: as the row above, the promote's
/// freeze finds `grants/1` frozen and writes nothing, and the clear's delete then lands. Here
/// node 1 restarts and plans its heal of `p` against the `Fencing` record, but its commit CAS
/// on `partitions/p` is held (a [`CallGate`] on node 1's restarted store) while the promote goes
/// on, so the promote's F1 has the first chance at `partitions/p`.
///
/// Observed, and pinned here: it never takes it. The promote sends its plan and proof to node 3,
/// and node 3 refuses to bind them (`routed_fence_refused`, reason `grant`: "grants/1 is
/// absent"): `bind_routed_fence` binds a proof only while the prior owner's grant is still the
/// frozen one the proof names. So once the clear has deleted it, no promote that froze before
/// the delete can commit, whichever side reaches `partitions/p` first. Node 1's held commit then
/// goes, at the `Fencing` revision, and applies; the promote reads node 1 at the next
/// generation and ends `Superseded`. Asserted first: no generation of `p` in the store's
/// history names two owners. Then which way it settled; then that only node 1 admits writes.
/// Integration (~13 s alone): a grant lapse, a hand promote, two restarts.
/// Cuts, each run on 2026-11-21, reverted and checked byte-identical with `cmp`:
/// - `bind_routed_fence` binds a proof with the grant absent (its `None` arm builds a frozen
///   record from the proof): red, "node 3 refused the proof for the missing grant: []". Node 3's
///   F1 then committed `p` to node 3 at generation 3; node 1's held commit of generation 3, at
///   the same `Fencing` revision, was refused by the store, and its kernel ended the recovery
///   `BlockPromotion { reason: OvertakenByPeer }`. The invariant held: past that check, the
///   `partitions/p` CAS is what keeps one owner.
/// - every `partitions/` CAS in `control::cas` made unconditional: green, because node 3 refuses
///   the proof before any write, so no CAS decides this order in this rig.
#[config_log::retcd_test]
fn i172_a_freeze_before_the_clears_delete_leaves_the_promote_no_fence_to_bind() {
    const METHOD: &str =
        "i172_a_freeze_before_the_clears_delete_leaves_the_promote_no_fence_to_bind";
    let log = crate::test_store::PutLog::new(
        Arc::new(config_testkit::MemStore::new()),
        ControlPrefix::Partitions.encode(),
    );
    let RaceSetup {
        mut rig,
        gate3,
        clear_gate,
        planner,
        mut memory,
        p,
        old_boot: _,
        before,
    } = race_setup(Arc::clone(&log) as Arc<dyn ConfigStore>);
    let frozen_at = grant_revision(&rig, NodeId(1)).expect("grants/1 is there, frozen");
    let key = ControlKey::Partition(PartitionId(p)).encode();
    let refused_by_3 = || {
        logged(METHOD, "routed_fence_refused")
            .into_iter()
            .filter(|line| line["node"] == 3 && line["partition"] == p)
            .collect::<Vec<_>>()
    };
    // As the row above: the threads borrow no part of `rig`.
    let span = tracing::Span::current();
    let handle = rig.rt.handle().clone();
    let node3 = rig.procs.remove(2);
    let (answer, at_park, healed) = std::thread::scope(|scope| {
        let release = crate::test_store::ReleaseOnUnwind::default();
        release.watch(&gate3);
        release.watch(&clear_gate);
        let sweep = scope.spawn(|| {
            let _test = span.enter();
            handle.block_on(planner.sweep(&mut memory))
        });
        until(
            "the clear has read and parks its delete",
            lifetimes(5),
            || clear_gate.parked() == 1,
        );
        gate3.arm_put_reply("operations/");
        let promote = scope.spawn(|| {
            let _test = span.enter();
            node3
                .db
                .promote_partition(PartitionId(p), NodeId(3), Some(NodeId(1)))
        });
        until(
            "the promote stores its plan and parks",
            lifetimes(5),
            || gate3.parked() == 1,
        );
        let at_park = (rig.record(p), grant_revision(&rig, NodeId(1)));
        clear_gate.release();
        until("the clear deletes grants/1", lifetimes(5), || {
            grant_revision(&rig, NodeId(1)).is_none()
        });
        sweep.join().expect("the sweep thread");
        let mut gate1 = None;
        rig.restart_wrapped(0, None, |control| {
            let gate = crate::test_store::CallGate::new(control);
            gate.arm_put(&key);
            gate1 = Some(Arc::clone(&gate));
            gate
        });
        let gate1 = gate1.expect("node 1's restarted store is gated");
        release.watch(&gate1);
        until(
            "node 1's heal commit parks at its CAS",
            lifetimes(5),
            || gate1.parked() == 1,
        );
        gate3.release();
        // Either node 3 refuses the proof, or its F1 moves the record; then node 1's CAS goes.
        until("node 3 settles the promote's proof", lifetimes(5), || {
            !refused_by_3().is_empty() || rig.record(p).lifecycle != PartitionLifecycle::Fencing
        });
        gate1.release();
        let answer = promote.join().expect("the promote thread");
        let healed = rig.procs[0]
            .db
            .wait_ready(crate::host::test_patience(Duration::from_secs(30)));
        (answer, at_park, healed)
    });
    rig.procs.push(node3);
    assert_eq!(
        at_park.0.lifecycle,
        PartitionLifecycle::Fencing,
        "{at_park:?}"
    );
    assert_eq!(
        at_park.1,
        Some(frozen_at),
        "the freeze wrote nothing: {at_park:?}"
    );

    let after = rig.record(p);
    let history = partition_history(&log, p);
    let refused: Vec<(u64, PartitionRecord)> = log
        .refused()
        .into_iter()
        .filter(|(_, written, _)| written.as_slice() == key.as_bytes())
        .map(|(expected, _, value)| {
            (
                expected,
                PartitionRecord::decode(&value).expect("a refused partitions/p decodes"),
            )
        })
        .collect();
    println!("i172 heal-held p={p} before={before:?} after={after:?} answer={answer:?}");
    println!("i172 heal-held healed={healed:?} refused={refused:?}");
    for (revision, record) in &history {
        println!("i172 heal-held history {revision}: {record:?}");
    }
    // The invariant, whatever the outcome: one owner per generation of p.
    assert_one_owner_per_generation(&history);
    assert_eq!(after.lifecycle, PartitionLifecycle::Serving, "{after:?}");
    assert_eq!(after.generation.0, before.generation.0 + 1, "{after:?}");
    // Which way it settled: node 3 never bound the proof, so node 1's held commit applied.
    let reasons: Vec<_> = refused_by_3()
        .iter()
        .map(|line| (line["reason"].clone(), line["detail"].clone()))
        .collect();
    assert!(
        reasons.iter().any(|(reason, detail)| reason == "grant"
            && detail
                .as_str()
                .is_some_and(|d| d.contains("grants/1 is absent"))),
        "node 3 refused the proof for the missing grant: {reasons:?}"
    );
    assert!(
        refused.is_empty(),
        "node 1's commit applied at once: {refused:?}"
    );
    assert!(
        matches!(
            &answer,
            Err(admin::PromoteError::Superseded { owner: Some(1), .. })
        ),
        "{answer:?}"
    );
    assert_eq!(after.owner, NodeId(1), "node 1's heal committed: {after:?}");
    assert!(healed.is_ok(), "{healed:?}");
    // Only the node the record names admits writes on p.
    assert_only_the_owner_admits(&rig, p, after.owner);
    let (app, _net, _links) = rig.app(&[NodeId(1), NodeId(3)]);
    let put = put_lands(&app, group_of(&app, p), lifetimes(5));
    assert_eq!(put.partition, PartitionId(p), "{put:?}");
}

/// Round 3 (thread 4654331880, lead ask): a record whose digest no longer matches faults its
/// owner. The stored and computed digests go to the owner's local `feed_record_digest_mismatch`
/// line only, never into the shared fault. Three node processes: the owner's process damages
/// the last byte of a landed put's `History` record and reads its own feed into it. Then an app
/// `Db` in another process reads the owner's status over the links (`WireMsg::Inspect`,
/// answered as `WireNodeStatus`). Its `fault` names the seq and holds neither digest.
/// Cut: the digests back in the mismatch's fault detail, red (the stored digest is in the
/// status the app read).
/// Integration (~5 s): three processes and one fault.
#[cfg(debug_assertions)]
#[config_log::retcd_test]
fn f87_3_a_digest_mismatch_fault_names_no_digest_over_the_links() {
    const METHOD: &str = "f87_3_a_digest_mismatch_fault_names_no_digest_over_the_links";
    let rig = rig(1, None);
    rig.wait_ready();
    rig.wait_for_owner_grants();
    let owner = rig.owner(1);
    let at = usize::try_from(owner.0 - 1).expect("a node index");
    let (app, _net, _links) = rig.app(&ALL_NODES);
    let put = put_lands(&app, group_of(&app, 1), lifetimes(3));
    let local = &rig.procs[at].db;
    local
        .damage_record_as(
            owner,
            put.generation,
            rdb_core::contracts::storage::Namespace::History,
            &put.seq.0.to_be_bytes(),
            rdb_storage::RecordDamage::LastByte,
        )
        .expect("damaged");
    let read = local
        .changes(PartitionId(1), FeedCursor::START, 10, Source::Owner)
        .expect_err("the damaged record faults the owner");
    assert_eq!(read.kind, ErrorKind::CorruptHistory, "{read:?}");

    let lines = logged_at_least_within(METHOD, "feed_record_digest_mismatch", 1, lifetimes(1));
    let digests: Vec<String> = ["stored", "computed"]
        .iter()
        .map(|field| {
            let digest = lines[0][field].as_str().expect("a digest");
            assert_eq!(digest.len(), 64, "{field}: {lines:?}");
            digest[..8].to_owned()
        })
        .collect();
    let mut fault = None;
    until("the app read the owner's fault", lifetimes(3), || {
        fault = app.inspect(owner).and_then(|status| status.fault);
        fault.is_some()
    });
    let fault = fault.expect("a fault");
    assert!(
        fault.contains(&format!(
            "the record at seq {} does not match its digest",
            put.seq.0
        )),
        "{fault}"
    );
    for digest in &digests {
        assert!(!fault.contains(digest.as_str()), "{digest} in {fault}");
    }
    assert!(!read.detail.contains(digests[0].as_str()), "{read:?}");
}
