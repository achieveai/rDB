//! Read independently reported replica positions for the single-partition pilot.

use std::collections::BTreeSet;
use std::time::Duration;

use bytes::Bytes;
use config_core::{ConfigStore, GetRequest, Record, TransportSecurity};
use rdb_api::admin;
use rdb_api::db::fresh_peer_looks;
use rdb_api::host::{Holding, NodeStatus};
use rdb_api::net::Net;
use rdb_core::authority::partition::{
    PartitionLifecycle, PartitionRecord, PartitionRoot, RecordMember,
};
use rdb_core::contracts::control::ControlKey;
use rdb_core::contracts::ids::{Generation, PartitionId, RangeId, ReplicaRole};
use rdb_core::contracts::membership::Member;
use rdb_core::partition_map::RoutesRoot;
use tokio::runtime::Runtime;

pub const USAGE: &str = "admin replica-status [--minimum <generation> <sequence>]";
const PARTITION: PartitionId = PartitionId(1);
const TIMEOUT: Duration = Duration::from_secs(2);
const REGULAR_COPIES: usize = 3;
pub type Minimum = (Generation, u64);

pub fn take_minimum(words: &[String]) -> Result<(Option<Minimum>, &[String]), String> {
    match words {
        [flag, generation, seq, flags @ ..] if flag == "--minimum" => generation
            .parse::<u64>()
            .ok()
            .filter(|generation| *generation != 0)
            .zip(seq.parse::<u64>().ok())
            .map(|(generation, seq)| (Some((Generation(generation), seq)), flags))
            .ok_or_else(|| USAGE.to_owned()),
        [flag, ..] if flag == "--minimum" => Err(USAGE.to_owned()),
        _ => Ok((None, words)),
    }
}

fn read(rt: &Runtime, store: &dyn ConfigStore, key: ControlKey) -> Result<Option<Record>, String> {
    let key = key.encode();
    rt.block_on(async {
        tokio::time::timeout(
            TIMEOUT,
            store.get(GetRequest {
                key: Bytes::from(key.clone()),
            }),
        )
        .await
    })
    .map_err(|_| format!("control read {key} did not answer within 2s"))?
    .map(|response| response.record)
    .map_err(|error| format!("control read {key}: {error}"))
}

pub fn check_control_policy(rt: &Runtime, store: &dyn ConfigStore) -> Result<(), String> {
    let security = store.capabilities().transport_security;
    if security != TransportSecurity::Insecure {
        return Ok(());
    }
    // Match Db::open_app for a declared deployment, even if the caller dials through tunnels.
    rt.block_on(async {
        tokio::time::timeout(TIMEOUT, async {
            if admin::read_formation(store)
                .await
                .map_err(|error| error.to_string())?
                .is_some()
            {
                let nodes = admin::read_nodes(store)
                    .await
                    .map_err(|error| error.to_string())?;
                if let Some(refusal) = admin::control_tls_refusal(
                    nodes.values().map(|node| (node.node, node.addr.as_str())),
                    security,
                ) {
                    return Err(refusal);
                }
            }
            Ok(())
        })
        .await
    })
    .map_err(|_| "control formation check did not answer within 2s".to_owned())?
}

pub fn observe(
    rt: &Runtime,
    net: &Net,
    store: &dyn ConfigStore,
    minimum: Option<Minimum>,
) -> Result<Vec<String>, String> {
    // The route count is fixed when the database forms. No routes/0 means one partition.
    if let Some(route) = read(rt, store, ControlKey::Route(RangeId(0)))? {
        let root = RoutesRoot::decode(&route.value).ok_or("unreadable control route root")?;
        if root.partition_count != 1 {
            return Err("requires a single-partition database".to_owned());
        }
    }
    let key = || ControlKey::Partition(PARTITION);
    let before = read(rt, store, key())?.ok_or("control placement is absent for partition 1")?;
    let record = PartitionRecord::decode(&before.value)
        .filter(|record| record.partition == PARTITION)
        .ok_or("unreadable control placement for partition 1")?;
    let owner_boot = PartitionRoot::decode(&before.value)
        .ok_or("control placement does not name an owner boot")?
        .owner_boot;
    if record.lifecycle != PartitionLifecycle::Serving {
        return Err(format!("partition 1 placement is {:?}", record.lifecycle));
    }
    if let Some((generation, _)) = minimum {
        if generation != record.generation {
            return Err(format!(
                "requested generation {} differs from current generation {}",
                generation.0, record.generation.0
            ));
        }
    }
    let mut slots = RecordMember::decode_all(&before.value)
        .ok_or("control placement does not name its members")?;
    slots.sort_unstable();
    if slots
        .iter()
        .map(|slot| slot.copy)
        .collect::<BTreeSet<_>>()
        .len()
        != slots.len()
        || slots
            .iter()
            .map(|slot| slot.node)
            .collect::<BTreeSet<_>>()
            .len()
            != slots.len()
        || slots
            .iter()
            .filter(|slot| slot.role == ReplicaRole::Primary)
            .count()
            != 1
        || !slots
            .iter()
            .any(|slot| slot.role == ReplicaRole::Primary && slot.node == record.owner)
    {
        return Err("control placement has an invalid member set".to_owned());
    }
    let regular: Vec<_> = slots
        .iter()
        .filter(|slot| slot.role.may_qualify_ack())
        .map(|slot| slot.node)
        .collect();
    let fresh = fresh_peer_looks(net, &regular, TIMEOUT);
    if read(rt, store, key())?.as_ref() != Some(&before) {
        return Err("control placement changed during inspection, try again".to_owned());
    }

    let owner = fresh[&record.owner]
        .as_ref()
        .map_err(|error| format!("owner node {}: {error}", record.owner.0))?;
    let mut owner_slots: Vec<_> = owner.pinned.iter().map(RecordMember::of).collect();
    owner_slots.sort_unstable();
    if owner.node != record.owner
        || owner.boot != owner_boot
        || owner.config_version != Some(record.config_version)
        || owner_slots != slots
    {
        return Err("owner reply does not match the control placement".to_owned());
    }

    let mut lines =
        vec![format!(
        "replica-status partition=1 generation={} owner={} epoch={} config={} control-revision={}",
        record.generation.0, record.owner.0, record.owner_epoch.0, record.config_version.0,
        before.mod_revision,
    )];
    let mut verified = true;
    for member in owner
        .pinned
        .iter()
        .filter(|member| member.role.may_qualify_ack())
    {
        let position = fresh[&member.node]
            .as_ref()
            .map_err(String::as_str)
            .and_then(|status| position(status, member, &record, &owner.pinned));
        let (role, holding) = match position {
            Ok(position) => position,
            Err(error) => {
                lines.push(format!(
                    "err admin replica-status: node {}: {error}",
                    member.node.0
                ));
                verified = false;
                continue;
            }
        };
        lines.push(format!(
            "replica node={} boot={} role={role} generation={} applied={} durable={}",
            member.node.0, member.boot.0, holding.generation.0, holding.applied, holding.durable,
        ));
        if let Some((_, seq)) = minimum {
            if holding.durable < seq {
                lines.push(format!(
                    "err admin replica-status: node {} durable {} is below minimum {seq}",
                    member.node.0, holding.durable,
                ));
                verified = false;
            }
        }
    }
    match minimum {
        Some(_) if regular.len() != REGULAR_COPIES => lines.push(format!(
            "err admin replica-status: need {REGULAR_COPIES} regular copies, placement has {}",
            regular.len(),
        )),
        Some((generation, seq)) if verified => lines.push(format!(
            "verified partition=1 generation={} minimum={seq} members={REGULAR_COPIES}",
            generation.0,
        )),
        None if verified => lines.push(format!("observed partition=1 members={}", regular.len())),
        _ => {}
    }
    Ok(lines)
}

fn position(
    status: &NodeStatus,
    member: &Member,
    record: &PartitionRecord,
    pinned: &[Member],
) -> Result<(&'static str, Holding), &'static str> {
    let (role, reported_role) = if member.role == ReplicaRole::Primary {
        ("primary", "primary")
    } else {
        ("regular-secondary", "secondary")
    };
    if status.node != member.node || status.boot != member.boot || status.role != reported_role {
        return Err("reply node, boot or role differs from the pinned member");
    }
    if status.config_version != Some(record.config_version) || status.pinned != pinned {
        return Err("reply configuration differs from the pinned placement");
    }
    if status.fault.is_some()
        || status.possible_loss.is_some()
        || status.possible_loss_error.is_some()
    {
        return Err("replica is faulted or its possible-loss status is unresolved");
    }
    if member.role == ReplicaRole::Primary && status.fence.is_some() {
        return Err("the primary is fenced");
    }
    let holding = status.holds.ok_or("replica holds no lineage")?;
    if holding.is_restored() || holding.generation != record.generation {
        return Err("replica has no live holding in the current generation");
    }
    Ok((role, holding))
}
