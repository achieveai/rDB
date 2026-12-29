# rDB architecture decision records

Decisions for the **data plane**: crates `rdb-*`, the partition database described in
`docs/rdb/design-specification.md`.

**This series is separate from rEtcd's.** rEtcd's ADRs live one directory up in `docs/ADRs/` and
govern the **control plane** (`config-*`). The two numbering schemes are independent and their
numbers are not comparable: ADR-rdb-0004 and ADR-0004 are unrelated documents.

In prose, an rDB decision is written **`ADR-rdb-NNNN`**. A bare `ADR-NNNN` always means rEtcd's.

The template and the process are rEtcd's, inherited unchanged from
[`../0000-adr-process.md`](../0000-adr-process.md): Status, Date, Context, Decision, Consequences,
Verification, References. Accepted ADRs are immutable in their Decision section; a change is a new
ADR that supersedes.

## Index

| ADR | Title | Status |
|---|---|---|
| [0000](0000-rdb-adr-series-and-naming.md) | The rDB ADR series, and what the two names mean | Proposed |
| [0001](0001-core-set-partition-database.md) | Core-set partition database | **Accepted** (architecture direction; implementation not authorized) |
| [0002](0002-rdb-crates-and-dependency-direction.md) | rDB crates and the direction dependencies may point | Proposed |
| [0003](0003-deterministic-simulation-kernel.md) | A deterministic simulation kernel, and the two vocabularies it speaks | Proposed |
| [0004](0004-transaction-contract.md) | Transaction contract — request, result, affinity, dedup and error categories | Proposed |
| [0005](0005-replication-envelope-and-watermarks.md) | Replication envelope, ancestry validation and the three watermarks | Proposed |
| [0006](0006-lag-protection.md) | Lag protection — unsafe age, admission pause and durable resume | Proposed |
| [0007](0007-fenced-grants-and-epochs.md) | Fenced grants and partition epochs | Proposed |
| [0008](0008-control-records-in-retcd.md) | Control records in rEtcd — key families, single-record CAS, staged activation, watch as invalidation | Proposed |
| [0009](0009-lineage-and-recovery.md) | Lineage roots, compatible-prefix selection and recovery modes | Proposed |
| [0010](0010-generation-inheritance.md) | Generation inheritance — a read falls through to older generations | **Accepted** |
| [0011](0011-rdb-value-pure-crate.md) | `rdb-value` is a pure crate of values and deltas, outside storage | **Accepted** |
| [0012](0012-document-encoding-cbor-profile.md) | Document encoding — the deterministic CBOR profile, the object envelope and path operations | **Accepted** |
| [0013](0013-object-keys-maps-and-sets.md) | Object keys and collections — the object-key layout, the element key profile, maps and sets | **Accepted** |
| [0014](0014-large-blobs-chunks-manifest-gc.md) | Large blobs — chunk records, the manifest, publish, digest verify and reachability GC | **Accepted** |
| [0016](0016-ordered-lists.md) | Ordered lists — blocks, change slots and folding | **Accepted** |
| [0019](0019-validation-gates-evidence-and-release-boundary.md) | Validation gates, evidence and the release boundary | Proposed |
| [0020](0020-change-feed-for-external-consumers.md) | A change feed for external apps — read every committed change, in order | **Accepted** (option A; slices 1-2 built, retention deferred; Decision superseded by 0029) |
| [0021](0021-check-b-floor-guard-on-landing-and-inventory.md) | Check B — a floor guard on landing and on the inventory link (extends 0010; decision 7 superseded by 0026) | **Accepted** |
| [0022](0022-formation-by-declaration.md) | Formation by declaration — each node forms its own partitions from its own folder (extends 0008) | Proposed |
| [0023](0023-node-records-ring-placement-one-node-per-machine.md) | Node records, ring placement, one node per machine (amends 0008 and 0022) | Proposed |
| [0024](0024-tls-to-the-control-store.md) | TLS to the control store — plaintext to rEtcd only when every node is on a loopback IP (extends 0023) | Proposed |
| [0025](0025-failover-when-one-host-is-lost.md) | Failover when one host is lost — the write-outage bound per class: crash writable within 15 s, hang about 17 s (extends 0007 and 0023) | Proposed |
| [0026](0026-check-b-at-adoption.md) | Check B at adoption (supersedes 0021 decision 7) | **Accepted** |
| [0027](0027-history-trim-floor-and-snapshot-rebuild.md) | History trim floor and snapshot rebuild — History kept from a per-lineage floor; a copy behind it is rebuilt from a state snapshot (extends 0010) | Proposed |
| [0028](0028-reopen-heal-on-a-majority-within-one-os-boot.md) | Reopen heal on a majority within one OS boot — only with `live_readd` on (extends 0009, amends 0022) | Proposed |
| [0029](0029-change-feed-as-built.md) | The change feed as built (supersedes 0020's Decision) | **Accepted** |
| [0030](0030-pushed-text-search.md) | Pushed-text search — the app stores text in rDB, a throwaway index beside it answers with ids | Proposed |

0015 is held for RocksDB Merge (spec §4.3.4), deferred: ADR-rdb-0011 and ADR-rdb-0012 name it, and M8
enables no Merge family. 0017 and 0018 are unallocated. The gap is deliberate: 0019 was numbered to sit with the validation
plan it implements, and the range between is reserved for the decisions the kernel teams have not
reached yet. 0025 is taken by ADRs on other branches in flight and 0026 is on main, so issue #61's ADR is
0027.

## Who owns what

| ADRs | Team |
|---|---|
| 0000, 0002, 0003 | foundation (the series, the crates, the kernel shape) |
| 0001 | the accepted architecture, decided by the user |
| 0004, 0007, 0008 | kernel-a (transaction, authority, control records) |
| 0005, 0006, 0009, 0021 | kernel-b (replication, lag protection, recovery) |
| 0019 | verification (gates, evidence, the release boundary) |
| 0027 | storage, t5 (history trim floor, snapshot rebuild); it amends kernel-b's 0005, 0009 and 0021 |

## Naming

- **rEtcd** — the control plane. Crates `config-*`. Cluster metadata, grants, routes, membership,
  the operation log. Raft-backed, linearizable, low write volume.
- **rDB** — the data plane. Crates `rdb-*`. Application transactions, partitions, replication,
  recovery. High write volume, not Raft.

The contraction used in early spike drafts is banned outright and appears nowhere. See
ADR-rdb-0000.
