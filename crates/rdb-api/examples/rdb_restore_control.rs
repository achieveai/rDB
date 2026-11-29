//! Prepare fresh signed control stores for restoring a paired SBX data archive.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{BufReader, Read, Take};
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use clap::Parser;
use config_server::backup::{self, BackupError, BackupManifest, KeyFiles, RestoreRequest};
use config_server::manifest::VerifiedManifest;
use config_storage::snapshot::SnapshotReader;
use rdb_api::admin::{self, Declaration, Formation};
use rdb_core::authority::grant::GrantRecord;
use rdb_core::authority::node::NodeRecord;
use rdb_core::authority::partition::{
    PartitionLifecycle, PartitionRecord, PartitionRoot, RecordMember,
};
use rdb_core::contracts::control::{ControlKey, ControlPrefix};
use rdb_core::contracts::ids::{Generation, NodeId, PartitionId, ReplicaRole};
use rdb_core::contracts::membership::PartitionConfig;
use serde::Deserialize;
use sha2::{Digest, Sha256};

const MEMBERS: [NodeId; 3] = [NodeId(1), NodeId(2), NodeId(3)];
const PARTITION: PartitionId = PartitionId(1);
const MAX_ARCHIVE_BYTES: u64 = 256 * 1024 * 1024;
const MAX_LARGE_ARCHIVE_BYTES: u64 = 512 * 1024 * 1024;
const MAX_PAIR_BYTES: u64 = 16 * 1024;

#[derive(Parser)]
#[command(about = "Restore paired SBX settings into one fresh offline control voter")]
struct Args {
    #[arg(long)]
    from: PathBuf,
    #[arg(long)]
    name: Option<String>,
    #[arg(long)]
    data_dir: PathBuf,
    #[arg(long)]
    cluster_id: String,
    #[arg(long)]
    recovery_epoch: u32,
    #[arg(long)]
    node_id: u64,
    #[arg(long)]
    manifest: PathBuf,
    #[arg(long)]
    manifest_sig: Option<PathBuf>,
    #[arg(long)]
    manifest_key: Option<PathBuf>,
    #[arg(long)]
    trust_key: PathBuf,
    #[arg(long)]
    encryption_key: Option<PathBuf>,
    #[arg(long)]
    active_policy_version: Option<u64>,
    #[arg(long)]
    data_archive: PathBuf,
    /// Explicitly allow a paired data archive of up to 512 MiB.
    #[arg(long)]
    large_workspace_archive: bool,
    #[arg(long)]
    pair_manifest: PathBuf,
    /// SHA-256 of the pair manifest supplied by the trusted recovery operator.
    #[arg(long)]
    pair_sha256: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Pair {
    format: u8,
    control_cluster_id: String,
    control_recovery_epoch: u32,
    control_revision: u64,
    control_snapshot_sha256: String,
    control_voters: Vec<u64>,
    destination_control_cluster_id: String,
    destination_control_recovery_epoch: u32,
    destination_control_voters: Vec<u64>,
    data_archive_sha256: String,
    data_instance: String,
    data_partition: u32,
    data_generation: u64,
    data_durable_sequence: u64,
    data_members: Vec<u32>,
}

#[derive(Deserialize)]
struct ArchiveCut {
    format: u8,
    source_control_cluster_id: String,
    source_instance: String,
    source_tenant: u64,
    partition: u32,
    source_generation: u64,
    durable_sequence: u64,
    objects: Vec<serde::de::IgnoredAny>,
}

fn refused(detail: impl std::fmt::Display) -> BackupError {
    BackupError::refused("paired_restore_refused", detail)
}

fn require(test: bool, detail: &'static str) -> Result<(), BackupError> {
    if test {
        Ok(())
    } else {
        Err(refused(detail))
    }
}

fn bounded_file(path: &Path, limit: u64) -> Result<std::fs::File, BackupError> {
    let io_error = |error| refused(format_args!("{}: {error}", path.display()));
    let metadata = std::fs::metadata(path).map_err(io_error)?;
    require(
        metadata.is_file(),
        "paired restore inputs must be ordinary files",
    )?;
    let file = std::fs::File::open(path).map_err(io_error)?;
    let metadata = file.metadata().map_err(io_error)?;
    require(
        metadata.is_file(),
        "paired restore inputs must be ordinary files",
    )?;
    if metadata.len() > limit {
        return Err(refused(format_args!(
            "{} has {} bytes, above the {}-byte input limit",
            path.display(),
            metadata.len(),
            limit
        )));
    }
    Ok(file)
}

fn trusted_bytes(path: &Path, limit: u64, expected: &str) -> Result<Vec<u8>, BackupError> {
    let file = bounded_file(path, limit)?;
    let mut bytes = Vec::new();
    file.take(limit + 1)
        .read_to_end(&mut bytes)
        .map_err(|error| refused(format_args!("{}: {error}", path.display())))?;
    require(
        bytes.len() as u64 <= limit,
        "a paired restore input exceeds its size limit",
    )?;
    require(
        hex::encode(Sha256::digest(&bytes)) == expected,
        "a paired restore input does not match its trusted checksum",
    )?;
    Ok(bytes)
}

struct ArchiveReader {
    file: Take<std::fs::File>,
    hash: Sha256,
    bytes: u64,
}

impl Read for ArchiveReader {
    fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
        let n = self.file.read(buffer)?;
        self.hash.update(&buffer[..n]);
        self.bytes += n as u64;
        Ok(n)
    }
}

fn read_archive_cut(
    path: &Path,
    limit: u64,
    expected: &str,
) -> Result<(ArchiveCut, u64), BackupError> {
    let mut input = BufReader::new(ArchiveReader {
        file: bounded_file(path, limit)?.take(limit + 1),
        hash: Sha256::new(),
        bytes: 0,
    });
    // Count and hash the exact stream the parser saw. The ignored objects need no decoded
    // payload buffers here. The Gateway's independent checker validates their closure.
    let cut = serde_json::from_reader(&mut input);
    let input = input.into_inner();
    if input.bytes > limit {
        return Err(refused(format_args!(
            "{} exceeded the {limit}-byte archive limit while reading",
            path.display()
        )));
    }
    let cut = cut.map_err(refused)?;
    require(
        hex::encode(input.hash.finalize()) == expected,
        "the paired data archive does not match its trusted checksum",
    )?;
    Ok((cut, input.bytes))
}

impl Pair {
    fn load(args: &Args, archive_limit: u64) -> Result<(Self, u64), BackupError> {
        let pair_bytes = trusted_bytes(&args.pair_manifest, MAX_PAIR_BYTES, &args.pair_sha256)?;
        let pair: Self = serde_json::from_slice(&pair_bytes).map_err(refused)?;
        let (cut, archive_bytes) =
            read_archive_cut(&args.data_archive, archive_limit, &pair.data_archive_sha256)?;
        require(
            pair.format == 1
                && cut.format == 2
                && cut.source_tenant == 1
                && !cut.objects.is_empty()
                && pair.data_partition == PARTITION.0
                && pair.data_generation != 0
                && pair.data_durable_sequence != 0
                && pair
                    .data_members
                    .iter()
                    .copied()
                    .eq(MEMBERS.map(|member| member.0))
                && cut.source_control_cluster_id == pair.control_cluster_id
                && cut.source_instance == pair.data_instance
                && cut.partition == pair.data_partition
                && cut.source_generation == pair.data_generation
                && cut.durable_sequence == pair.data_durable_sequence,
            "the data archive does not match the paired single-partition source cut",
        )?;
        Ok((pair, archive_bytes))
    }

    fn preflight(
        &self,
        source: &BackupManifest,
        destination: &VerifiedManifest,
        snapshot: &[u8],
    ) -> Result<BTreeSet<Vec<u8>>, BackupError> {
        require(
            source.cluster_id == self.control_cluster_id
                && source.recovery_epoch == self.control_recovery_epoch
                && source.revision == self.control_revision
                && source.sha256 == self.control_snapshot_sha256,
            "the signed control backup is not the paired source",
        )?;
        require(
            destination.cluster_id.to_string() == self.destination_control_cluster_id
                && destination.recovery_epoch.0 == self.destination_control_recovery_epoch
                && self.destination_control_voters.len() == 3
                && destination
                    .voters
                    .iter()
                    .map(|voter| voter.0 .0)
                    .eq(self.destination_control_voters.iter().copied())
                && self
                    .destination_control_voters
                    .iter()
                    .all(|id| !self.control_voters.contains(id)),
            "the signed target is not the paired fresh three-voter control cluster",
        )?;
        let instance: [u8; 16] = hex::decode(&self.data_instance)
            .ok()
            .and_then(|bytes| bytes.try_into().ok())
            .filter(|id| *id != [0; 16] && hex::encode(id) == self.data_instance)
            .ok_or_else(|| refused("the paired data instance must be 32 lowercase hex digits"))?;
        let mut reader =
            SnapshotReader::from_reader(Path::new("verified control snapshot"), snapshot)
                .map_err(refused)?;
        let header = reader.header().clone();
        require(
            !self.control_voters.is_empty()
                && header
                    .membership
                    .voter_ids()
                    .eq(self.control_voters.iter().copied())
                && serde_json::to_value(&header.membership)
                    .is_ok_and(|members| members == source.membership),
            "the signed snapshot does not hold the expected source control voters",
        )?;
        let mut namespace = OldAuthority::default();
        while let Some(row) = reader.next_record().map_err(refused)? {
            if header.cfs[usize::from(row.cf)] == config_storage::CF_KV {
                namespace.check(row.key, &row.value, instance, self)?;
            }
        }
        namespace.finish()
    }
}

#[derive(Default)]
struct OldAuthority {
    omit: BTreeSet<Vec<u8>>,
    formation: bool,
    partition: bool,
    counter: bool,
    reservation: Option<admin::Reservation>,
    nodes: BTreeMap<NodeId, NodeRecord>,
}

impl OldAuthority {
    fn check(
        &mut self,
        key: Vec<u8>,
        value: &[u8],
        instance: [u8; 16],
        pair: &Pair,
    ) -> Result<(), BackupError> {
        const PREFIXES: [ControlPrefix; 7] = [
            ControlPrefix::Nodes,
            ControlPrefix::Grants,
            ControlPrefix::Partitions,
            ControlPrefix::Routes,
            ControlPrefix::Operations,
            ControlPrefix::ClusterSchema,
            ControlPrefix::PlannerGrant,
        ];
        if !PREFIXES.iter().any(|family| {
            let name = family.encode().as_bytes();
            if name.ends_with(b"/") {
                key.starts_with(name)
            } else {
                key == name
                    || key
                        .strip_prefix(name)
                        .is_some_and(|suffix| suffix.starts_with(b"/"))
            }
        }) && !key.starts_with(b"rdb/")
            && !key.starts_with(b"planner/")
        {
            return Ok(());
        }
        let text = std::str::from_utf8(&key)
            .map_err(|_| refused("reserved authority key is not UTF-8"))?;
        let invalid = || {
            refused(format_args!(
                "unrecognized or mismatched data authority record {text}"
            ))
        };
        let record: config_core::Record = postcard::from_bytes(value).map_err(|_| invalid())?;
        if record.key.as_ref() != key {
            return Err(invalid());
        }
        let body = record.value.as_ref();
        let typed = ControlKey::decode(text).ok().filter(|k| k.encode() == text);
        match typed {
            Some(ControlKey::Node(node)) if MEMBERS.contains(&node) => {
                let found = NodeRecord::decode(body)
                    .filter(|row| row.node == node)
                    .ok_or_else(invalid)?;
                self.nodes.insert(node, found);
            }
            Some(ControlKey::Grant(node)) if MEMBERS.contains(&node) => {
                GrantRecord::decode(body)
                    .filter(|grant| grant.node == node)
                    .ok_or_else(invalid)?;
            }
            Some(ControlKey::PlannerGrant) => {
                GrantRecord::decode(body)
                    .filter(|grant| MEMBERS.contains(&grant.node))
                    .ok_or_else(invalid)?;
            }
            Some(ControlKey::Partition(PARTITION)) => {
                check_partition(body, instance, pair).ok_or_else(invalid)?;
                self.partition = true;
            }
            Some(ControlKey::Operation(id)) if id == admin::FORMATION_OPERATION => {
                Formation::decode(body)
                    .filter(|row| {
                        row.nodes == MEMBERS
                            && row.partitions == PARTITION.0
                            && row.instance == instance
                    })
                    .ok_or_else(invalid)?;
                self.formation = true;
            }
            Some(ControlKey::Operation(id)) if id == admin::RESERVATION_OPERATION => {
                self.reservation = Some(
                    Declaration::decode_reservation(body)
                        .filter(|row| row.nodes == MEMBERS && row.partitions == PARTITION.0)
                        .ok_or_else(invalid)?,
                );
            }
            None if text == admin::instance_key(&instance) => {
                admin::decode_count(body)
                    .filter(|count| {
                        count.n > 0 && count.activated == Generation(pair.data_generation)
                    })
                    .ok_or_else(invalid)?;
                self.counter = true;
            }
            _ => return Err(invalid()),
        }
        require(
            self.omit.insert(key),
            "duplicate data authority key in snapshot",
        )
    }

    fn finish(self) -> Result<BTreeSet<Vec<u8>>, BackupError> {
        let nodes: Vec<_> = self.nodes.into_values().collect();
        require(
            self.formation
                && self.partition
                && self.counter
                && nodes.iter().map(|node| node.node).eq(MEMBERS)
                && admin::machine_clash(&nodes).is_none()
                && self.reservation.is_some_and(|reserved| {
                    reserved.records.is_none_or(|records| records == nodes)
                }),
            "the signed snapshot does not hold one complete dedicated three-member data authority",
        )?;
        Ok(self.omit)
    }
}

fn check_partition(body: &[u8], instance: [u8; 16], pair: &Pair) -> Option<()> {
    let record = PartitionRecord::decode(body)?;
    let root = PartitionRoot::decode(body)?;
    let pinned = RecordMember::decode_all(body)?;
    if record.partition != PARTITION
        || record.lifecycle != PartitionLifecycle::Serving
        || record.generation.0 != pair.data_generation
        || root.instance != instance
        || root.owner_boot.0 == 0
        || root.base_seq.0 > pair.data_durable_sequence
        || pinned.len() != MEMBERS.len()
        || !pinned
            .iter()
            .map(|row| row.node)
            .collect::<BTreeSet<_>>()
            .into_iter()
            .eq(MEMBERS)
        || !pinned
            .iter()
            .any(|row| row.role == ReplicaRole::Primary && row.node == record.owner)
        || !pinned.iter().all(|row| row.role.may_qualify_ack())
    {
        return None;
    }
    PartitionConfig::new(
        PARTITION,
        record.config_version,
        pinned
            .into_iter()
            .map(|row| row.at(root.owner_boot))
            .collect(),
    )
    .validate()
    .ok()
}

fn run(args: &Args) -> Result<(), BackupError> {
    require(
        std::fs::symlink_metadata(&args.data_dir)
            .is_err_and(|error| error.kind() == std::io::ErrorKind::NotFound),
        "a paired restore requires an absent destination directory",
    )?;
    let archive_limit = if args.large_workspace_archive {
        MAX_LARGE_ARCHIVE_BYTES
    } else {
        MAX_ARCHIVE_BYTES
    };
    let (pair, archive_bytes) = Pair::load(args, archive_limit)?;
    let request = RestoreRequest {
        from: &args.from,
        name: args.name.as_deref(),
        data_dir: &args.data_dir,
        cluster_id: &args.cluster_id,
        recovery_epoch: args.recovery_epoch,
        node_id: args.node_id,
        manifest: &args.manifest,
        manifest_sig: args.manifest_sig.as_deref(),
        manifest_key: args.manifest_key.as_deref(),
        active_policy_version: args.active_policy_version,
    };
    let keys = KeyFiles {
        signing_key: None,
        trust_key: Some(&args.trust_key),
        encryption_key: args.encryption_key.as_deref(),
    };
    let restored = backup::restore_projected(&request, &keys, |source, destination, bytes| {
        let omit = pair.preflight(source, destination, bytes)?;
        // Exclusively claim the requested directory after every pairing check. Two operators
        // cannot restore even an empty directory concurrently.
        std::fs::create_dir(&args.data_dir)
            .map_err(|error| refused(format_args!("{}: {error}", args.data_dir.display())))?;
        Ok(omit)
    })?;
    println!(
        "{}",
        serde_json::json!({
            "source_cluster_id": restored.source_cluster_id,
            "source_epoch": restored.source_epoch,
            "new_cluster_id": restored.new_cluster_id,
            "new_epoch": restored.new_epoch,
            "revision": restored.revision,
            "written": restored.written,
            "pair_sha256": args.pair_sha256,
            "data_archive_sha256": pair.data_archive_sha256,
            "data_archive_bytes": archive_bytes,
            "data_archive_limit_bytes": archive_limit,
            "source_data_instance": pair.data_instance,
            "source_data_partition": pair.data_partition,
            "source_data_generation": pair.data_generation,
            "source_data_durable_sequence": pair.data_durable_sequence,
            "policy_divergence": restored.policy_divergence.map(|policy| serde_json::json!({
                "manifest_version": policy.manifest_version,
                "active_version": policy.active_version,
            })),
        })
    );
    Ok(())
}

fn main() -> ExitCode {
    match run(&Args::parse()) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("rdb_restore_control: {}: {error}", error.reason());
            ExitCode::from(error.code())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn projection_refuses_unknown_authority_and_leaves_other_settings_alone() {
        let pair = Pair {
            format: 1,
            control_cluster_id: String::new(),
            control_recovery_epoch: 1,
            control_revision: 1,
            control_snapshot_sha256: String::new(),
            control_voters: vec![1, 2, 3],
            destination_control_cluster_id: String::new(),
            destination_control_recovery_epoch: 2,
            destination_control_voters: vec![4, 5, 6],
            data_archive_sha256: String::new(),
            data_instance: String::new(),
            data_partition: 1,
            data_generation: 4,
            data_durable_sequence: 12,
            data_members: vec![1, 2, 3],
        };
        let mut authority = OldAuthority::default();
        for raw in [
            b"rdb/new-authority/pointer".as_slice(),
            b"rdb/instances/07070707070707070707070707070707",
            b"nodes/04",
            b"partitions/2",
            b"planner/other",
            b"operations/42",
            b"cluster/schema/custom",
        ] {
            let record = config_core::Record {
                key: bytes::Bytes::copy_from_slice(raw),
                value: bytes::Bytes::from_static(b"opaque"),
                create_revision: 1,
                mod_revision: 1,
            };
            let value = postcard::to_stdvec(&record).expect("snapshot value");
            let error = authority
                .check(raw.to_vec(), &value, [6; 16], &pair)
                .expect_err("unknown authorities must never reach fresh control");
            assert_eq!(error.reason(), "paired_restore_refused");
        }
        for raw in [
            b"sbx/settings/app/sbx-live".as_slice(),
            b"cluster/schema-version",
            b"other/workflow",
            b"settings/\x00\xff",
        ] {
            authority
                .check(raw.to_vec(), b"setting bytes", [6; 16], &pair)
                .expect("unrelated setting must remain");
        }
        assert!(authority.omit.is_empty());
    }
}
