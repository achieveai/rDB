//! Rows for the process links (M10 S2, W4).
//!
//! Wire rows are unit rows: a message goes through the same `outbound → encode → decode →
//! inbound` path a link takes, and must come out as it went in. Link rows start two [`Net`]s
//! in one process on loopback, under real mutual TLS, and are integration rows (~100 ms each:
//! a TLS handshake each way).

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path as FsPath;
use std::sync::mpsc::{self, Receiver};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use rdb_core::contracts::digest::Digest;
use rdb_core::contracts::ids::{
    BootId, ClientId, Generation, NodeId, PartitionId, RequestId, RequestIdentity, Seq, TenantId,
};
use rdb_core::contracts::membership::{CopyId, PartitionConfig};
use rdb_core::contracts::recovery::{CommittedRoot, DurableProof, RecoveryBarrier, RecoveryResult};
use rdb_value::blob::{Blob, Manifest};
use rdb_value::collection::{Collection, CollectionKind, ElemOp, Member, Members};
use rdb_value::delta::{Delta, Op};
use rdb_value::list::{Item, Items, List, Token};
use rdb_value::path::Path;
use rdb_value::value::{Int, Value};
use rdb_value::{Document, Expected};

use super::faults::Faults;
use super::wire::{self, Frame, Inbound, Label, Outbound, WireAnswer, WireMsg, WireReply};
use super::{certs, LinkState, Net, NetConfig, PROTOCOL_VERSION};
use crate::db::ApiError;
use crate::host::snapshot::{
    SnapshotChunk, SnapshotOffer, SnapshotOfferRefused, SnapshotPull, SnapshotRefusal,
};
use crate::host::{
    Answer, Change, Client, ClientCall, DormantSeed, Holding, ListEdit, Look, MoveAnswer, Msg,
    NodeStatus, PeerAsk, PutOp, Seen,
};
use crate::transport::Links;
use rdb_core::contracts::errors::{ErrorKind, RetryRule};
use rdb_core::contracts::storage::Namespace;

/// A value of `T` decoded from zeros: every integer 0, every list empty, every enum its first
/// variant. For contract types a link carries as they are (serde-derived in rdb-core), where
/// the row cares that the field arrives, not what is in it.
fn zero<T: serde::de::DeserializeOwned>() -> T {
    postcard::from_bytes(&[0u8; 4096])
        .unwrap_or_else(|e| panic!("{} from zeros: {e}", std::any::type_name::<T>()))
}

fn identity(client: u32, request: u64) -> RequestIdentity {
    RequestIdentity {
        client: ClientId(client),
        request: RequestId(request),
        ..zero()
    }
}

fn int(v: i128) -> Value {
    Value::Integer(Int::new(v).expect("an int"))
}

/// Which [`WireMsg`] kind a message is. No wildcard: a new kind fails to compile here until a
/// row covers it. The number is also the variant's postcard index, which [`across`] checks on
/// every message: a variant inserted above another shifts that one's index, so a new kind goes
/// last (PR #104 review; protocol 6's nine keep 0 to 8).
const fn kind(msg: &WireMsg) -> usize {
    match msg {
        WireMsg::Frame { .. } => 0,
        WireMsg::PeerAsk { .. } => 1,
        WireMsg::CatchUp { .. } => 2,
        WireMsg::Restore { .. } => 3,
        WireMsg::Routed { .. } => 4,
        WireMsg::Landed { .. } => 5,
        WireMsg::Client { .. } => 6,
        WireMsg::Inspect { .. } => 7,
        WireMsg::Answered { .. } => 8,
        WireMsg::DurableProved { .. } => 9,
        WireMsg::SnapshotOffer { .. } => 10,
        WireMsg::SnapshotPull { .. } => 11,
        WireMsg::SnapshotChunk { .. } => 12,
        WireMsg::SnapshotOfferRefused { .. } => 13,
    }
}
const KINDS: usize = 14;

/// `msg` as the far side of a link posts it, and the kind it travelled as.
fn across(to: NodeId, msg: Msg) -> (Inbound, usize) {
    let wire = match wire::outbound(to, msg).expect("a peer message") {
        Outbound::Plain(wire) => wire,
        Outbound::Client {
            to,
            partition,
            call,
            ..
        } => WireMsg::Client {
            to,
            partition,
            call,
            reply: 7,
        },
        Outbound::Inspect { to, partition, .. } => WireMsg::Inspect {
            to,
            partition,
            reply: 8,
        },
    };
    let index = postcard::to_stdvec(&wire).expect("encodes")[0];
    assert_eq!(
        usize::from(index),
        kind(&wire),
        "{} travels at another index",
        wire.name()
    );
    let bytes = wire::encode(&Frame::Msg(wire));
    let Frame::Msg(wire) = wire::decode(&bytes).expect("decodes") else {
        panic!("not a message frame");
    };
    let kind = kind(&wire);
    (wire::inbound(wire).expect("lands"), kind)
}

/// Issue #61 S2: one of each snapshot message, every field away from its default, the refusal
/// carrying `reason`.
fn snapshot_msgs(reason: SnapshotRefusal) -> Vec<Msg> {
    let lineage = rdb_core::contracts::authority::Lineage {
        partition: PartitionId(1),
        generation: Generation(4),
        owner_epoch: rdb_core::contracts::ids::OwnerEpoch(3),
    };
    let digest = Digest::of(rdb_core::contracts::digest::Domain::Record, &[b"barrier"]);
    let after = Some((Namespace::Dedup, Bytes::from_static(b"key-9")));
    vec![
        Msg::SnapshotOffer(Box::new(SnapshotOffer {
            lineage,
            config_version: rdb_core::contracts::ids::ConfigVersion(6),
            from: NodeId(1),
            boot: BootId(5),
            copy: CopyId(3),
            at: Seq(800),
            root: (Seq(120), digest),
            barrier: Bytes::from_static(b"barrier record"),
            transfer: 17,
        })),
        Msg::SnapshotPull(SnapshotPull {
            partition: PartitionId(1),
            generation: Generation(4),
            at: Seq(800),
            copy: CopyId(3),
            node: NodeId(3),
            after: after.clone(),
            prev: digest,
        }),
        Msg::SnapshotChunk(Box::new(SnapshotChunk {
            from: NodeId(1),
            partition: PartitionId(1),
            generation: Generation(4),
            at: Seq(800),
            copy: CopyId(3),
            after,
            entries: vec![
                (
                    Namespace::User,
                    Bytes::from_static(b"user-1"),
                    Bytes::from_static(b"value"),
                    17,
                    Generation(2),
                ),
                (
                    Namespace::Progress,
                    Bytes::from_static(b"p"),
                    Bytes::new(),
                    u64::MAX,
                    Generation(4),
                ),
            ],
            chain: digest,
            done: true,
        })),
        Msg::SnapshotOfferRefused(SnapshotOfferRefused {
            partition: PartitionId(1),
            generation: Generation(4),
            at: Seq(800),
            copy: CopyId(3),
            node: NodeId(3),
            reason,
            through: Some(Seq(812)),
            transfer: 17,
        }),
    ]
}

/// A valid partition 1 configuration: the two contract types that validate on decode
/// (`PartitionConfig`, `RecoveryBarrier`) cannot come from zeros.
fn config() -> PartitionConfig {
    PartitionConfig::new(PartitionId(1), zero(), crate::admin::members_at(BootId(5)))
}

/// A recovery result that decodes: a one-copy barrier at seq 0, the rest from zeros.
fn landed() -> RecoveryResult {
    let barrier = RecoveryBarrier::try_new(
        &[DurableProof {
            copy: CopyId(1),
            partition: PartitionId(1),
            seq: zero(),
            digest: zero(),
            boot: BootId(5),
        }],
        &BTreeSet::from([CopyId(1)]),
        zero(),
        zero(),
    )
    .expect("a one-copy barrier");
    RecoveryResult {
        fenced_prior: zero(),
        inventories: Vec::new(),
        selected: zero(),
        new_generation: Generation(9),
        mode: zero(),
        barrier,
        loss: zero(),
        committed: CommittedRoot {
            revision: zero(),
            pinned_config: config(),
            authority_view: zero(),
        },
        retained_status_map: zero(),
        ledger: rdb_core::contracts::recovery::TailLedger::unknown(),
    }
}

fn seed() -> Box<DormantSeed> {
    let mut seed: DormantSeed = DormantSeed {
        config: config(),
        lineage: zero(),
        revision: zero(),
        cutoff: (Seq(7), Digest::ROOT),
    };
    seed.lineage.partition = PartitionId(1);
    seed.revision.0 = 41;
    Box::new(seed)
}

/// #147: the new variants were appended, so every older variant keeps its postcard tag, and a
/// tag a build does not know is a decode error, not a panic. An older node never sees one: the
/// handshake refuses a peer whose `PROTOCOL_VERSION` differs. Cut: insert `Delete` before
/// `Clear`, and `Clear`'s tag moves.
#[test]
fn new_scope_variants_are_appended_and_an_unknown_tag_is_refused() {
    let tag = |bytes: Vec<u8>| bytes[0];
    let delete = postcard::to_stdvec(&wire::WireChange::Delete).expect("encodes");
    let clear = postcard::to_stdvec(&wire::WireChange::Clear).expect("encodes");
    let list = postcard::to_stdvec(&wire::WireLook::List {
        after: None,
        limit: 1,
        rootless: false,
    })
    .expect("encodes");
    let objects = postcard::to_stdvec(&wire::WireSeen::Objects {
        objects: Vec::new(),
        full: false,
    })
    .expect("encodes");
    assert_eq!(
        (
            tag(clear),
            tag(delete.clone()),
            tag(list.clone()),
            tag(objects.clone())
        ),
        (7, 8, 5, 5)
    );
    let mut change = delete;
    change[0] = 9;
    assert!(postcard::from_bytes::<wire::WireChange>(&change).is_err());
    let mut look = list;
    look[0] = 6;
    assert!(postcard::from_bytes::<wire::WireLook>(&look).is_err());
    let mut seen = objects;
    seen[0] = 6;
    assert!(postcard::from_bytes::<wire::WireSeen>(&seen).is_err());
    let frame = wire::decode(&[0xff, 0x01]).expect_err("no frame has tag 255");
    assert!(matches!(frame, wire::WireError::Decode(_)), "{frame}");
}

/// #134: a call the node could not decode is not an owner fault, so no takeover step: its
/// detail already says to check both sides run the same build, and its step is "retrying will
/// not help". It keeps that across the wire. Cut: build it with `ApiError::owner_fault`: red.
#[test]
fn an_undecodable_call_keeps_retrying_will_not_help() {
    let error = super::undecodable_call(NodeId(2), "unknown variant tag 9");
    let landed = crate::db::ApiError::from(wire::WireApiError::from(&error));
    for error in [&error, &landed] {
        assert!(!error.owner_fault, "{error}");
        assert_eq!(
            error.next_step(),
            Some("retrying will not help: keep this Db's log and report this message"),
            "{error}"
        );
    }
}

/// Every client call shape the API sends: each change, each look.
fn calls() -> Vec<ClientCall> {
    let upload = [5u8; 16];
    let changes = vec![
        Change::Doc(Delta(vec![
            Op::Replace(Value::Text("whole".to_owned())),
            Op::Set(Path::parse("/a/b").expect("path"), int(-3)),
            Op::Remove(Path::parse("/c").expect("path")),
            Op::Increment(
                Path::parse("/n").expect("path"),
                Int::new(i128::from(i64::MIN) - 1).expect("an int"),
            ),
        ])),
        Change::Map(vec![
            ElemOp::Put(Value::Text("k".to_owned()), Value::Bytes(vec![1, 2])),
            ElemOp::Remove(Value::Text("gone".to_owned())),
            ElemOp::NeedPresent(Value::Text("here".to_owned())),
        ]),
        Change::Set(vec![
            ElemOp::Add(int(9)),
            ElemOp::NeedAbsent(Value::Bool(true)),
        ]),
        Change::List(vec![
            ListEdit::Push(Value::Null),
            ListEdit::Insert {
                at: -1,
                value: int(4),
            },
            ListEdit::Remove { at: 2 },
            ListEdit::Replace {
                at: 0,
                value: Value::Array(vec![int(1), Value::Text("x".to_owned())]),
            },
            ListEdit::Move { from: 3, to: -2 },
        ]),
        Change::Chunk {
            upload,
            index: 3,
            bytes: Bytes::from_static(b"chunk"),
        },
        Change::Publish {
            upload,
            size: 10,
            chunk_size: 4,
            sha256: [7; 32],
        },
        Change::Gc { floor: 12 },
        Change::Clear,
        Change::Delete,
    ];
    let looks = vec![
        Look::Doc,
        Look::Members {
            after: Some(Value::Text("m".to_owned())),
            limit: 50,
        },
        Look::Members {
            after: None,
            limit: 1,
        },
        Look::Items { at: -5, limit: 3 },
        Look::ItemsAfter {
            token: Token {
                generation: zero(),
                version: 4,
                position: 9,
            },
            limit: 2,
        },
        Look::Range { offset: 8, len: 16 },
        Look::List {
            after: Some(Bytes::from_static(b"a\x00b")),
            limit: 1_000,
            rootless: true,
        },
        Look::List {
            after: None,
            limit: 1,
            rootless: false,
        },
    ];
    let mut calls: Vec<ClientCall> = changes
        .into_iter()
        .enumerate()
        .map(|(n, change)| ClientCall::Put {
            identity: identity(3, n as u64 + 1),
            object: Bytes::from_static(b"obj"),
            change,
            expect: [None, Some(Expected::Absent), Some(Expected::Version(6))][n % 3],
            remaining_millis: 900,
        })
        .collect();
    calls.extend(looks.into_iter().map(|look| ClientCall::Get {
        identity: identity(3, 20),
        group: rdb_core::contracts::ids::AffinityId(1),
        object: Bytes::from_static(b"obj"),
        look,
    }));
    calls.push(ClientCall::Compile {
        identity: identity(4, 30),
        puts: vec![PutOp {
            group: zero(),
            object: Bytes::from_static(b"a"),
            change: Change::Clear,
            expect: Some(Expected::Version(2)),
        }],
        remaining_millis: 1_000,
    });
    calls.push(ClientCall::Resend { request: zero() });
    calls.push(ClientCall::GetPrevious {
        identity: identity(4, 31),
        object: Bytes::from_static(b"b"),
    });
    calls.push(ClientCall::Status {
        identity: identity(4, 32),
        generation: Some(zero()),
    });
    calls.push(ClientCall::WaitDurable {
        generation: zero(),
        through: zero(),
        remaining_millis: 5_000,
    });
    calls.push(ClientCall::Rebuild {
        identity: identity(4, 33),
        node: NodeId(4),
    });
    calls.push(ClientCall::Move {
        identity: identity(4, 34),
        from: NodeId(3),
        to: NodeId(4),
    });
    // Issue #105: `admin forget-tail`, each flag carried.
    calls.push(ClientCall::ForgetTail {
        identity: identity(4, 35),
        release: rdb_core::contracts::recovery::TailRelease {
            through: Some(rdb_core::contracts::ids::Seq(9)),
            no_intact_copy: true,
        },
        give_up_live_copy: true,
    });
    // #177: `admin ack-possible-loss`, its generation carried.
    calls.push(ClientCall::AckPossibleLoss {
        identity: identity(4, 37),
        generation: Generation(6),
    });
    // Issue #87: a feed call, its cursor's three parts and its cap carried.
    calls.push(ClientCall::Changes {
        identity: identity(4, 36),
        from: feed_cursor(7),
        max: 12,
    });
    // #80 S4 (PR #244 review): `admin refill`, its identity and target carried.
    calls.push(ClientCall::Refill {
        identity: identity(4, 37),
        to: NodeId(5),
    });
    calls
}

/// A feed cursor with every part set: stamp 3, seq `seq`, a digest of `seq` bytes.
fn feed_cursor(seq: u64) -> crate::feed::FeedCursor {
    crate::feed::FeedCursor {
        generation: Generation(3),
        seq: Seq(seq),
        digest: Digest([seq as u8; 32]),
    }
}

/// Every [`crate::feed::FeedPage`] kind: records with a write and a delete in two groups, and
/// each answer that is not records.
fn feed_pages() -> Vec<crate::feed::FeedPage> {
    use crate::feed::{FeedPage, FeedRecord, FeedWrite};
    use rdb_core::contracts::ids::AffinityId;
    vec![
        FeedPage::Records {
            records: vec![
                FeedRecord {
                    at: feed_cursor(5),
                    request: identity(2, 9),
                    writes: vec![
                        FeedWrite {
                            group: AffinityId(1),
                            object: Bytes::from_static(b"a\0b"),
                            key: Bytes::from_static(b"key-a"),
                            value: Some(Bytes::from_static(b"sealed")),
                        },
                        FeedWrite {
                            group: AffinityId(4),
                            object: Bytes::from_static(b"c"),
                            key: Bytes::from_static(b"key-c"),
                            value: None,
                        },
                    ],
                },
                FeedRecord {
                    at: feed_cursor(6),
                    request: identity(2, 10),
                    writes: Vec::new(),
                },
            ],
            next: feed_cursor(8),
            more: true,
        },
        FeedPage::Records {
            records: Vec::new(),
            next: crate::feed::FeedCursor::START,
            more: false,
        },
        FeedPage::Behind { head: Seq(4) },
        FeedPage::Trimmed { floor: Seq(2) },
        FeedPage::Rewound { to: feed_cursor(3) },
    ]
}

/// Issue #87 slice 2: a feed page names its records' format, and a page of a format this build
/// does not read lands as `INCOMPATIBLE_VERSION` naming both formats, never as records read in
/// the wrong shape. Format 1 lands as the page it was.
/// Cut: `FeedPage::try_from` skips the format check, red (the page lands as records).
/// Unit (~1 ms): encode and decode only.
#[test]
fn f87_2_a_feed_page_of_another_record_format_is_refused_incompatible_version() {
    for page in feed_pages() {
        let WireAnswer::Changes(mut wired) = WireAnswer::carry(&Answer::Changes(page.clone()))
        else {
            panic!("a feed page is carried as a feed page");
        };
        assert_eq!(wired.format, wire::FEED_RECORD_FORMAT);
        assert_eq!(wired.format, 1, "format 1 is physical writes");
        let same = WireAnswer::Changes(wired.clone()).land();
        assert_eq!(format!("{same:?}"), format!("{:?}", Answer::Changes(page)));
        wired.format = 2;
        let bytes = wire::encode(&Frame::Reply {
            correlation: 1,
            reply: WireReply::Answer(WireAnswer::Changes(wired)),
        });
        let Ok(Frame::Reply {
            reply: WireReply::Answer(back),
            ..
        }) = wire::decode(&bytes)
        else {
            panic!("a format-2 page still decodes as a reply");
        };
        match back.land() {
            Answer::Error { error, request } => {
                assert_eq!(
                    error.kind,
                    rdb_core::contracts::errors::ErrorKind::IncompatibleVersion
                );
                assert!(error.to_string().contains("format 2"), "{error}");
                assert!(error.to_string().contains("format 1 only"), "{error}");
                assert_eq!(request, None);
            }
            other => panic!("a format-2 page landed as {other:?}"),
        }
    }
}

/// Every answer shape a node sends back: each `Seen`, and an error with a retry hint.
fn answers() -> Vec<Answer> {
    let seen = vec![
        Seen::Absent,
        Seen::Doc(Document {
            version: 3,
            value: Value::Text("v".to_owned()),
        }),
        Seen::Members(Members {
            collection: Collection {
                kind: CollectionKind::Map,
                version: 2,
                count: 1,
            },
            members: vec![Member {
                key: Value::Text("k".to_owned()),
                value: Some(int(1)),
                version: 2,
            }],
        }),
        Seen::Members(Members {
            collection: Collection {
                kind: CollectionKind::Set,
                version: 1,
                count: 1,
            },
            members: vec![Member {
                key: int(5),
                value: None,
                version: 1,
            }],
        }),
        Seen::Items(Items {
            list: List {
                version: 4,
                count: 2,
                bytes: 30,
                blocks: 1,
                records: true,
            },
            items: vec![Item {
                position: 1,
                id: u128::MAX,
                value: int(8),
                inline: false,
                version: 4,
            }],
            next: Some(Token {
                generation: zero(),
                version: 4,
                position: 2,
            }),
        }),
        Seen::Range {
            blob: Blob {
                version: 5,
                manifest: Manifest {
                    size: 10,
                    sha256: [1; 32],
                    upload: [2; 16],
                    chunk_size: 4,
                    chunk_sha256: vec![[3; 32], [4; 32]],
                },
            },
            bytes: Bytes::from_static(b"rang"),
        },
        // #147: every root kind, and a rootless id.
        Seen::Objects {
            objects: [
                rdb_value::envelope::Kind::Document,
                rdb_value::envelope::Kind::Map,
                rdb_value::envelope::Kind::Set,
                rdb_value::envelope::Kind::List,
                rdb_value::envelope::Kind::Blob,
            ]
            .into_iter()
            .enumerate()
            .map(|(n, kind)| rdb_value::keys::Listed {
                id: vec![n as u8, 0x00],
                root: Some((n as u64 + 1, kind)),
            })
            .chain([rdb_value::keys::Listed {
                id: b"orphan".to_vec(),
                root: None,
            }])
            .collect(),
            full: true,
        },
    ];
    let mut answers: Vec<Answer> = seen
        .into_iter()
        .map(|seen| Answer::Read {
            outcome: zero(),
            seen,
            generation: zero(),
            at: zero(),
            recovery_mode: true,
        })
        .collect();
    let mut error = ApiError::host("boom");
    error.retry_after = Some(Duration::from_millis(1_500));
    answers.extend([
        Answer::Txn {
            result: zero(),
            request: zero(),
        },
        Answer::Compiled(zero()),
        Answer::Unchanged,
        Answer::Status(zero()),
        Answer::Rebuilt("rebuild: node 4 is not pinned".to_owned()),
        Answer::TailForgotten("forget-tail: partition 1 re-plans from generation 4".to_owned()),
        Answer::PossibleLossAcked(
            "ack-possible-loss: partition 1 generation 6 cleared on node 2".to_owned(),
        ),
        Answer::Durable,
    ]);
    answers.extend(feed_pages().into_iter().map(Answer::Changes));
    answers.extend([
        Answer::Moved(MoveAnswer {
            done: true,
            line: "already moved: node 3 to node 4".to_owned(),
        }),
        Answer::Moved(MoveAnswer {
            done: false,
            line: "moving".to_owned(),
        }),
        Answer::Error {
            error,
            request: Some(zero()),
        },
    ]);
    answers
}

fn status() -> NodeStatus {
    NodeStatus {
        node: NodeId(2),
        boot: BootId(77),
        fault: Some("f".to_owned()),
        holds: Some(Holding {
            generation: zero(),
            owner_epoch: Some(zero()),
            applied: 5,
            durable: 4,
            restored: Some(crate::host::PossibleLossReason::OsBootUnknown),
        }),
        authority: "Serving".to_owned(),
        fence: None,
        fence_polling: true,
        replace_stopped: false,
        recovery: Some("Done".to_owned()),
        recovered: Some(zero()),
        role: "secondary",
        protection: None,
        admits: Some(true),
        published: Some((zero(), zero())),
        in_flight: Some(RequestId(3)),
        waits_on: None,
        stalled: Some("s".to_owned()),
        reload_pending: Some(2),
        lengths: None,
        pinned: vec![zero()],
        config_version: Some(zero()),
        qualifying_copy: Some(false),
        clock_bound_lost: true,
        committed_without: rdb_core::contracts::recovery::NoteState::Known {
            generation: Generation(4),
            instance: [9; 16],
            note: rdb_core::contracts::recovery::CommittedWithout {
                entries: vec![rdb_core::contracts::recovery::WithoutEntry {
                    generation: Generation(4),
                    cutoff: rdb_core::contracts::ids::Seq(3),
                    copies: vec![(CopyId(3), NodeId(3))],
                }],
                dropped_through: Generation(0),
            },
        },
        tail_refused: Some(crate::host::TailRefused {
            generation: Generation(9),
            head: rdb_core::contracts::ids::Seq(3),
            base: rdb_core::contracts::ids::Seq(2),
            reason: "held_past_base",
            adoption: crate::host::TailAdoption::NotReady("replay_not_ready"),
        }),
        possible_loss: Some(crate::host::PossibleLoss {
            copy: NodeId(2),
            generation: Generation(9),
            applied: 5,
            reason: crate::host::PossibleLossReason::OsBootChanged,
        }),
        needs_operator: Some(crate::host::snapshot::needs_forget_tail(
            PartitionId(1),
            CopyId(2),
            NodeId(3),
            rdb_core::contracts::ids::Seq(9),
        )),
        possible_loss_error: None,
        members_revision: Some(41),
    }
}

/// M10 S2 W4 wire row: every peer message kind, every client call and every answer cross the
/// wire unchanged, and a process-local message is refused by name. Unit.
#[test]
fn every_message_kind_crosses_the_wire_unchanged() {
    let to = NodeId(3);
    let mut covered = BTreeSet::new();
    let label = rdb_core::contracts::transport::PeerLabel {
        node: NodeId(1),
        boot: BootId(5),
        authenticated: true,
    };
    let mut frame: rdb_core::contracts::transport::Frame = zero();
    frame.protocol = 3;
    frame.body = Bytes::from_static(b"record");
    let plain = vec![
        Msg::Frame {
            partition: PartitionId(1),
            correlation: zero(),
            from: label,
            frame,
        },
        Msg::PeerAsk {
            asker: NodeId(1),
            partition: PartitionId(1),
            correlation: zero(),
            ask: PeerAsk::Inventory {
                copy: CopyId(2),
                anchor: zero(),
                last_writable: Some(Generation(4)),
                release_through: Some(rdb_core::contracts::ids::Seq(7)),
            },
        },
        Msg::PeerAsk {
            asker: NodeId(2),
            partition: PartitionId(1),
            correlation: zero(),
            ask: PeerAsk::Sync {
                copy: CopyId(3),
                cutoff: zero(),
                generation: zero(),
                post_commit: true,
            },
        },
        Msg::PeerAsk {
            asker: NodeId(2),
            partition: PartitionId(1),
            correlation: zero(),
            ask: PeerAsk::DurableThrough {
                copy: CopyId(3),
                through: zero(),
                generation: zero(),
                barrier: 7,
            },
        },
        // Issue #61 (PR-A's protocol bump): F1's digest probe.
        Msg::PeerAsk {
            asker: NodeId(3),
            partition: PartitionId(1),
            correlation: zero(),
            ask: PeerAsk::Probe {
                copy: CopyId(2),
                anchor: zero(),
                seq: rdb_core::contracts::ids::Seq(800),
            },
        },
        Msg::DurableProved {
            partition: PartitionId(1),
            barrier: 7,
            copy: CopyId(3),
            generation: zero(),
            through: zero(),
        },
        Msg::CatchUp {
            asker: NodeId(1),
            partition: PartitionId(1),
            correlation: zero(),
            from: CopyId(1),
            to: CopyId(2),
            through: zero(),
            credential: zero(),
            seed: seed(),
        },
        Msg::Restore {
            partition: PartitionId(1),
            seed: seed(),
        },
        Msg::Routed {
            partition: PartitionId(1),
            correlation: zero(),
            kind: zero(),
        },
        Msg::Answered {
            partition: PartitionId(1),
            correlation: zero(),
            asked: zero(),
            kind: zero(),
        },
        Msg::Landed {
            result: Box::new(landed()),
            partition: PartitionId(1),
            correlation: zero(),
            emitter: NodeId(2),
            not_before: zero(),
            owner_live_readd: true,
        },
    ];
    let plain = plain
        .into_iter()
        .chain(snapshot_msgs(SnapshotRefusal::TailHeld));
    for msg in plain {
        let before = format!("{msg:?}");
        match across(to, msg) {
            (Inbound::Plain(at, after), kind) => {
                assert_eq!(at, to);
                assert_eq!(format!("{after:?}"), before);
                covered.insert(kind);
            }
            (other, _) => panic!("{before} landed as {other:?}"),
        }
    }

    for call in calls() {
        let before = format!("{call:?}");
        let (reply, _rx) = mpsc::channel();
        let msg = Msg::Client(Client {
            partition: PartitionId(1),
            call,
            reply,
        });
        match across(to, msg) {
            (
                Inbound::Client {
                    to: at,
                    call,
                    reply,
                    ..
                },
                kind,
            ) => {
                assert_eq!((at, reply), (to, 7));
                assert_eq!(format!("{call:?}"), before);
                covered.insert(kind);
            }
            (other, _) => panic!("{before} landed as {other:?}"),
        }
    }

    let (reply, _rx) = mpsc::channel();
    match across(
        to,
        Msg::Inspect {
            partition: PartitionId(4),
            reply,
        },
    ) {
        (
            Inbound::Inspect {
                to: at,
                partition,
                reply,
            },
            kind,
        ) => {
            assert_eq!((at, partition, reply), (to, PartitionId(4), 8));
            covered.insert(kind);
        }
        (other, _) => panic!("inspect landed as {other:?}"),
    }
    assert_eq!(covered, (0..KINDS).collect(), "a message kind has no row");

    for answer in answers() {
        let before = format!("{answer:?}");
        let bytes = wire::encode(&Frame::Reply {
            correlation: 1,
            reply: WireReply::Answer(WireAnswer::carry(&answer)),
        });
        let Ok(Frame::Reply {
            reply: WireReply::Answer(back),
            ..
        }) = wire::decode(&bytes)
        else {
            panic!("{before}: not a reply");
        };
        assert_eq!(format!("{:?}", back.land()), before);
    }
    // Critic A1: M11's answers go last, so a pre-M11 answer keeps its encoded index (postcard
    // writes the variant index first).
    let index = |answer: &WireAnswer| postcard::to_stdvec(answer).expect("encodes")[0];
    assert_eq!(index(&WireAnswer::Unchanged), 3);
    let error = WireAnswer::carry(&Answer::Error {
        error: ApiError::host("x"),
        request: None,
    });
    assert_eq!(index(&error), 5);
    // Issue #87: the feed's call and answer went last, after #105's.
    let forgotten = WireAnswer::carry(&Answer::TailForgotten(String::new()));
    assert_eq!(index(&forgotten), 9);
    let page = WireAnswer::carry(&Answer::Changes(crate::feed::FeedPage::Behind {
        head: Seq(1),
    }));
    assert_eq!(index(&page), 10);
    // #177: the ack's call and answer went last, after #244's refill and the feed answer.
    let acked = WireAnswer::carry(&Answer::PossibleLossAcked(String::new()));
    assert_eq!(index(&acked), 11);
    let call = wire::WireCall::try_from(&ClientCall::Changes {
        identity: identity(1, 1),
        from: crate::feed::FeedCursor::START,
        max: 1,
    })
    .expect("a feed call crosses");
    let forget = wire::WireCall::ForgetTail {
        identity: identity(1, 2),
        through: None,
        no_intact_copy: false,
        give_up_live_copy: false,
    };
    let call_index = |call: &wire::WireCall| postcard::to_stdvec(call).expect("encodes")[0];
    assert_eq!(call_index(&forget), 9);
    assert_eq!(call_index(&call), 10);
    let ack = wire::WireCall::AckPossibleLoss {
        identity: identity(1, 3),
        generation: Generation(1),
    };
    assert_eq!(
        call_index(&wire::WireCall::Refill {
            identity: identity(1, 4),
            to: NodeId(2)
        }),
        11
    );
    assert_eq!(call_index(&ack), 12);

    let status = status();
    let bytes = wire::encode(&Frame::Reply {
        correlation: 2,
        reply: WireReply::Status(Box::new(wire::WireNodeStatus::from(&status))),
    });
    let Ok(Frame::Reply {
        reply: WireReply::Status(back),
        ..
    }) = wire::decode(&bytes)
    else {
        panic!("not a status reply");
    };
    let back = *back;
    let mut odd = back.clone();
    assert_eq!(
        format!("{:?}", NodeStatus::try_from(back).expect("lands")),
        format!("{status:?}")
    );
    odd.role = "leader".to_owned();
    assert!(
        NodeStatus::try_from(odd).is_err(),
        "an unknown role is refused"
    );

    for local in [
        Msg::Stop,
        Msg::Fault {
            boot: BootId(1),
            kind: "probe",
            detail: String::new(),
        },
    ] {
        let Err(refused) = wire::outbound(to, local) else {
            panic!("a local message went out");
        };
        let name = refused.0.to_string();
        assert!(
            name.contains("Stop") || name.contains("Fault"),
            "refused by name: {name}"
        );
    }
}

// ---- links ----------------------------------------------------------------------------------

/// One process in a link row: its links, its process links and its one node's mailbox.
struct Side {
    links: Arc<Links>,
    net: Arc<Net>,
    mail: Receiver<Msg>,
    /// The node's mailbox and boot, while a row holds its registration back.
    unregistered: Option<(NodeId, mpsc::Sender<Msg>, BootId)>,
    faults: Arc<Faults>,
}

impl Side {
    /// Register the node a row held back, as `Db::open` does once its copy is open.
    fn register(&mut self) {
        let (node, tx, boot) = self.unregistered.take().expect("held back");
        self.links.register(node, tx, boot);
    }
}

struct Spec<'a> {
    /// The node this side runs.
    node: u32,
    /// The label it claims; its node's unless a row lies.
    claim: Option<Label>,
    /// Where its certificate comes from.
    certs: &'a FsPath,
    /// Whose certificate it presents; its own unless a row lies.
    cert_of: Option<Label>,
    version: u32,
    dial: BTreeMap<NodeId, String>,
    peers: &'a [u32],
    /// Whether its node is registered before its links start.
    registered: bool,
    /// A fault file text its net applies before it starts.
    fault: &'static str,
}

impl<'a> Spec<'a> {
    fn node(node: u32, certs: &'a FsPath, peers: &'a [u32]) -> Self {
        Self {
            node,
            claim: None,
            certs,
            cert_of: None,
            version: PROTOCOL_VERSION,
            dial: BTreeMap::new(),
            peers,
            registered: true,
            fault: "",
        }
    }

    /// Start its net with fault file `text` already applied.
    fn faulted(mut self, text: &'static str) -> Self {
        self.fault = text;
        self
    }

    /// Start the links before the node is registered, as `rdb_node` does: its `Db` opens after.
    fn unregistered(mut self) -> Self {
        self.registered = false;
        self
    }

    fn dialling(mut self, node: u32, addr: std::net::SocketAddr) -> Self {
        self.dial.insert(NodeId(node), addr.to_string());
        self
    }
}

async fn side(spec: Spec<'_>, listen: bool) -> Side {
    let own = Label::Node(NodeId(spec.node));
    let label = spec.claim.unwrap_or_else(|| own.clone());
    let tls = certs::load(spec.certs, spec.cert_of.as_ref().unwrap_or(&own)).expect("certs");
    let links = Links::new();
    let (tx, mail) = mpsc::channel();
    let boot = BootId(u64::from(spec.node) * 11);
    let unregistered = if spec.registered {
        links.register(NodeId(spec.node), tx, boot);
        None
    } else {
        Some((NodeId(spec.node), tx, boot))
    };
    let listener = if listen {
        Some(config_testkit::ports::ephemeral_listener().await.0)
    } else {
        None
    };
    let faults = Faults::new();
    faults.apply(spec.fault);
    let net = Net::start(
        NetConfig {
            label,
            boot: BootId(u64::from(spec.node) * 11),
            tls,
            peers: spec.peers.iter().map(|n| NodeId(*n)).collect(),
            dial: spec.dial,
            protocol_version: spec.version,
            faults: Arc::clone(&faults),
            // As `lr` starts its nodes (A-R479, A-R480).
            admin_apps: admin_apps(),
        },
        &links,
        listener,
    )
    .expect("net starts");
    Side {
        links,
        net,
        mail,
        unregistered,
        faults,
    }
}

fn certs_for(dir: &FsPath, nodes: &[u32]) {
    let labels: Vec<Label> = nodes.iter().map(|n| Label::Node(NodeId(*n))).collect();
    certs::generate(dir, &labels).expect("certs generate");
}

/// A successful list and a reopened stream leave the warning suppressed. Receiving a
/// membership event starts a new run, so the next stream error warns again.
#[config_log::retcd_test(flavor = "current_thread")]
async fn members_watch_warns_once_per_run_of_stream_errors() {
    use crate::test_store::{Script, Scripted};
    use config_core::{ConfigError, MutationEvent, MutationEventKind, WatchItem};

    const METHOD: &str = "members_watch_warns_once_per_run_of_stream_errors";
    let dir = config_testkit::fs::temp_dir();
    certs_for(dir.path(), &[1]);
    let node = side(Spec::node(1, dir.path(), &[]), false).await;
    let failure = |message: &str| {
        Err(ConfigError::Unavailable {
            reason: message.to_owned(),
        })
    };
    let event = Ok(WatchItem::Event(MutationEvent {
        revision: 1,
        key: Bytes::from_static(b"nodes/2"),
        kind: MutationEventKind::Delete,
    }));
    let store = Arc::new(Scripted::new(Script {
        watch_items: [
            failure("first outage"),
            failure("first retry"),
            event,
            failure("second outage"),
            failure("second retry"),
        ]
        .into(),
        ..Script::default()
    }));
    tokio::time::pause();
    let mut watcher = std::pin::pin!(crate::admin::watch_members(
        store.clone(),
        node.net.clone(),
        BTreeSet::new(),
        Arc::default()
    ));
    for (lists, expected_warnings) in [(1, 1), (2, 1), (4, 2), (5, 2)] {
        assert!(futures::poll!(&mut watcher).is_pending());
        assert_eq!(
            store.list_arrivals().len(),
            lists,
            "each event or failure re-lists"
        );
        let warnings: Vec<_> = config_testkit::logs::lines_for_current_test(module_path!(), METHOD)
            .into_iter()
            .filter(|line| line["@m"] == "members_watch_failed")
            .collect();
        assert_eq!(warnings.len(), expected_warnings, "{warnings:?}");
        assert!(warnings[0]["error"]
            .as_str()
            .expect("error")
            .contains("first outage"));
        if expected_warnings == 2 {
            assert!(warnings[1]["error"]
                .as_str()
                .expect("error")
                .contains("second outage"));
        }
        tokio::time::advance(Duration::from_secs(1)).await;
    }
    node.net.shutdown();
}

const PATIENCE: Duration = Duration::from_secs(5);

/// The admin-app list `lr` passes to `rdb_node` (A-R479, A-R480).
fn admin_apps() -> BTreeSet<String> {
    BTreeSet::from(["admin".to_owned()])
}

/// Take the next message from `mail` on a blocking thread, so the runtime keeps serving the
/// link while a row waits.
async fn next(mail: Receiver<Msg>) -> (Msg, Receiver<Msg>) {
    tokio::task::spawn_blocking(move || {
        let msg = mail.recv_timeout(PATIENCE).expect("a message arrives");
        (msg, mail)
    })
    .await
    .expect("join")
}

/// M10 S2 W4 link row: node 2's process dials node 1's under mutual TLS. Each learns the
/// other's boot from the handshake. A peer message crosses both ways; a client call and an
/// `Inspect` are answered on the link that carried them; the node logs the call as
/// `net_client_request{n, client, request}`. Integration (~150 ms: real TLS on loopback).
#[config_log::retcd_test(flavor = "multi_thread", worker_threads = 2)]
async fn a_peer_message_crosses_processes_and_a_call_is_answered_on_its_link() {
    let dir = config_testkit::fs::temp_dir();
    certs_for(dir.path(), &[1, 2]);
    let one = side(Spec::node(1, dir.path(), &[2]), true).await;
    let addr = one.net.addr().expect("listening");
    let two = side(Spec::node(2, dir.path(), &[1]).dialling(1, addr), false).await;
    two.net
        .wait_up(&[NodeId(1)], PATIENCE)
        .await
        .expect("2 -> 1 up");
    one.net
        .wait_up(&[NodeId(2)], PATIENCE)
        .await
        .expect("1 sees 2");
    assert_eq!(one.links.boot_of(NodeId(2)), Some(BootId(22)));
    assert_eq!(two.links.boot_of(NodeId(1)), Some(BootId(11)));
    assert_eq!(
        one.links.boot_of(NodeId(1)),
        Some(BootId(11)),
        "a local node answers with the boot it registered (A-R232)"
    );
    assert_eq!(
        one.links.boot_of(NodeId(3)),
        None,
        "never registered, never linked"
    );

    let routed = |n: u32| Msg::Restore {
        partition: PartitionId(n),
        seed: seed(),
    };
    two.links
        .send(NodeId(2), NodeId(1), routed(1))
        .expect("sent");
    let (got, mail_one) = next(one.mail).await;
    assert_eq!(format!("{got:?}"), format!("{:?}", routed(1)), "2 -> 1");
    one.links
        .send(NodeId(1), NodeId(2), routed(2))
        .expect("sent back");
    let (got, _mail_two) = next(two.mail).await;
    assert_eq!(
        format!("{got:?}"),
        format!("{:?}", routed(2)),
        "1 -> 2 on the accepted link"
    );

    // Node 1 answers one client call and one Inspect, as its host would.
    let answered = Answer::Read {
        outcome: zero(),
        seen: Seen::Doc(Document {
            version: 1,
            value: Value::Text("hello".to_owned()),
        }),
        generation: zero(),
        at: zero(),
        recovery_mode: true,
    };
    let expected = format!("{answered:?}");
    let host = tokio::task::spawn_blocking(move || {
        for _ in 0..2 {
            match mail_one.recv_timeout(PATIENCE).expect("a call arrives") {
                Msg::Client(Client { call, reply, .. }) => {
                    assert!(matches!(call, ClientCall::Get { .. }), "{call:?}");
                    reply.send(answered.clone()).expect("caller waits");
                }
                Msg::InspectPeer { peer, reply, .. } => {
                    assert_eq!(peer, NodeId(2));
                    reply.send(status()).expect("caller waits");
                }
                other => panic!("unexpected {other:?}"),
            }
        }
    });
    let (reply, answer) = mpsc::channel();
    two.links
        .post(
            NodeId(1),
            Msg::Client(Client {
                partition: PartitionId(1),
                call: ClientCall::Get {
                    identity: identity(42, 7),
                    group: rdb_core::contracts::ids::AffinityId(1),
                    object: Bytes::from_static(b"k"),
                    look: Look::Doc,
                },
                reply,
            }),
        )
        .expect("posted");
    let (inspect, inspected) = mpsc::channel();
    two.links
        .post(
            NodeId(1),
            Msg::Inspect {
                partition: PartitionId(1),
                reply: inspect,
            },
        )
        .expect("posted");
    let (answer, inspected) = tokio::task::spawn_blocking(move || {
        (
            answer.recv_timeout(PATIENCE).expect("answered"),
            inspected.recv_timeout(PATIENCE).expect("inspected"),
        )
    })
    .await
    .expect("join");
    host.await.expect("host");
    assert_eq!(format!("{answer:?}"), expected);
    assert_eq!(format!("{inspected:?}"), format!("{:?}", status()));

    let lines = config_testkit::logs::lines_for_current_test(
        module_path!(),
        "a_peer_message_crosses_processes_and_a_call_is_answered_on_its_link",
    );
    let calls: Vec<_> = lines
        .iter()
        .filter(|line| {
            line["@m"]
                .as_str()
                .is_some_and(|m| m.contains("net_client_request"))
        })
        .map(|line| {
            (
                line["n"].clone(),
                line["client"].clone(),
                line["request"].clone(),
            )
        })
        .collect();
    assert_eq!(
        calls,
        [(
            serde_json::json!(1),
            serde_json::json!(42),
            serde_json::json!(7)
        )],
        "call 1 maps to (client 42, request 7)"
    );
}

/// M10 S2 review-s2 F-015 row: a client call node 1's process cannot decode (a value that is
/// not CBOR) is answered at once with a named error, never left to the caller's timeout. The
/// error says nothing ran and a resend will not help; node 1's node never sees the call.
/// Cut: no reply on a decode failure → the caller hears nothing within `PATIENCE`.
/// Integration (~150 ms).
#[config_log::retcd_test(flavor = "multi_thread", worker_threads = 2)]
async fn a_call_the_far_process_cannot_decode_is_answered_with_a_named_error() {
    let dir = config_testkit::fs::temp_dir();
    certs_for(dir.path(), &[1, 2]);
    let one = side(Spec::node(1, dir.path(), &[2]), true).await;
    let addr = one.net.addr().expect("listening");
    let two = side(Spec::node(2, dir.path(), &[1]).dialling(1, addr), false).await;
    two.net
        .wait_up(&[NodeId(1)], PATIENCE)
        .await
        .expect("2 -> 1 up");

    let (reply, answer) = mpsc::channel();
    two.net.send_wire_call(
        NodeId(1),
        PartitionId(1),
        wire::WireCall::Put {
            identity: identity(42, 9),
            object: Bytes::from_static(b"k"),
            change: wire::WireChange::Doc(vec![wire::WireOp::Replace(vec![0xff, 0xff])]),
            expect: None,
            remaining_millis: 1_000,
        },
        reply,
    );
    let started = std::time::Instant::now();
    let answer = tokio::task::spawn_blocking(move || answer.recv_timeout(PATIENCE))
        .await
        .expect("join")
        .expect("answered, not left to time out");
    let Answer::Error { error, request } = answer else {
        panic!("a named error: {answer:?}");
    };
    assert_eq!(
        (
            error.kind,
            error.retry,
            error.no_mutation,
            request.is_none()
        ),
        (ErrorKind::Unavailable, RetryRule::NotWired, true, true),
        "{error:?}"
    );
    assert!(
        error.detail.contains("node 1") && error.detail.contains("could not decode"),
        "{}",
        error.detail
    );
    assert!(started.elapsed() < PATIENCE, "{:?}", started.elapsed());
    assert!(
        one.mail.try_recv().is_err(),
        "node 1 never sees an undecodable call"
    );
}

/// M10 S2 review-s2 F-015 row, status half: a status reply that does not decode (a role this
/// build does not know) closes the link with the reason, so the next look fails fast and says
/// why instead of logging the same fault on every poll. The caller's channel closes at once.
/// Cut: log and go on (`handle` answers `Ok`, the link stays up). Integration (~150 ms).
#[config_log::retcd_test(flavor = "multi_thread", worker_threads = 2)]
async fn a_status_reply_that_does_not_decode_closes_the_link_with_the_reason() {
    let dir = config_testkit::fs::temp_dir();
    certs_for(dir.path(), &[1, 2]);
    let one = side(Spec::node(1, dir.path(), &[2]), true).await;
    let addr = one.net.addr().expect("listening");
    let two = side(Spec::node(2, dir.path(), &[1]).dialling(1, addr), false).await;
    two.net
        .wait_up(&[NodeId(1)], PATIENCE)
        .await
        .expect("2 -> 1 up");

    let mut bad = wire::WireNodeStatus::from(&status());
    bad.role = "no such role".to_owned();
    let (handled, caller) = two.net.status_reply_from(NodeId(1), bad);
    let reason = handled.expect_err("the read loop closes the link");
    assert!(
        reason.contains("a status reply did not decode") && reason.contains("no such role"),
        "{reason}"
    );
    assert!(
        matches!(caller.try_recv(), Err(mpsc::TryRecvError::Disconnected)),
        "the caller's channel is closed"
    );
}

/// A status reporting a tail in `adoption`, through the wire's bytes and back.
fn status_through_the_wire(
    adoption: crate::host::TailAdoption,
) -> Result<NodeStatus, wire::WireError> {
    let mut status = status();
    status.tail_refused = status
        .tail_refused
        .map(|tail| crate::host::TailRefused { adoption, ..tail });
    let bytes = wire::encode(&Frame::Reply {
        correlation: 2,
        reply: WireReply::Status(Box::new(wire::WireNodeStatus::from(&status))),
    });
    let Ok(Frame::Reply {
        reply: WireReply::Status(back),
        ..
    }) = wire::decode(&bytes)
    else {
        panic!("not a status reply");
    };
    NodeStatus::try_from(*back)
}

/// #177 (PR #238 review): a restored holding (`owner_epoch` `None`) crosses the wire
/// unchanged, with a reason or none, and is still restored on the far side; so does one with
/// an epoch, which is not. Cut: send a restored holding's epoch as `Some(0)`, red.
/// Unit.
#[test]
fn pr238_a_restored_holding_round_trips_with_no_owner_epoch() {
    for (owner_epoch, restored) in [
        (None, Some(crate::host::PossibleLossReason::OsBootChanged)),
        (None, None),
        (Some(rdb_core::contracts::ids::OwnerEpoch(3)), None),
    ] {
        let mut sent = status();
        sent.holds = sent.holds.map(|holds| Holding {
            owner_epoch,
            restored,
            ..holds
        });
        let bytes = wire::encode(&Frame::Reply {
            correlation: 2,
            reply: WireReply::Status(Box::new(wire::WireNodeStatus::from(&sent))),
        });
        let Ok(Frame::Reply {
            reply: WireReply::Status(back),
            ..
        }) = wire::decode(&bytes)
        else {
            panic!("not a status reply");
        };
        let back = NodeStatus::try_from(*back).expect("lands");
        assert_eq!(format!("{back:?}"), format!("{sent:?}"), "{owner_epoch:?}");
        let holds = back.holds.expect("a holding");
        assert_eq!(
            holds.is_restored(),
            owner_epoch.is_none(),
            "{owner_epoch:?}"
        );
    }
}

/// PR #110 review: a status naming a tail crosses the wire unchanged in each adoption state,
/// `Adoptable`, `NotReady`, `Refused`, `Unchecked`, and (issue #61, its protocol version) `Trimmed` with
/// each of its reasons. Unit.
/// Cut: `adoption_to_wire` sends `unchecked` for every state, red.
#[test]
fn pr110_a_tail_status_round_trips_in_every_adoption_state() {
    use crate::host::TailAdoption::{Adoptable, NotReady, Refused, Trimmed, Unchecked};
    for adoption in [
        Adoptable,
        NotReady("replay_not_ready"),
        Refused("base_digest_differs"),
        Unchecked,
        Trimmed("tail_below_floor"),
        Trimmed("base_below_floor"),
    ] {
        let back = status_through_the_wire(adoption).expect("lands");
        assert_eq!(
            back.tail_refused.map(|tail| tail.adoption),
            Some(adoption),
            "{adoption:?}"
        );
    }
}

/// A status whose tail says `state` and `reason` on the wire, refused on landing, with the
/// error naming both.
fn odd_adoption_is_refused(state: &str, reason: Option<&str>) {
    let mut odd = wire::WireNodeStatus::from(&status());
    let tail = odd.tail_refused.as_mut().expect("a tail");
    tail.adoption = state.to_owned();
    tail.adoption_reason = reason.map(str::to_owned);
    let error = NodeStatus::try_from(odd).expect_err("an odd state and reason pair");
    let wire::WireError::Value(text) = error else {
        panic!("not a value error: {error:?}");
    };
    assert_eq!(text, format!("adoption {state:?} with reason {reason:?}"));
}

/// PR #110 review, wire decoder: `not_ready` naming a failed proof is refused. Unit.
/// Cut: the state check after `known` removed, red.
#[test]
fn pr110_wire_refuses_not_ready_naming_a_failed_proof() {
    odd_adoption_is_refused("not_ready", Some("base_digest_differs"));
}

/// PR #110 review, wire decoder: `refused` naming a wait (`replay_not_ready`) is refused. Unit.
/// Cut: the state check after `known` removed, red.
#[test]
fn pr110_wire_refuses_refused_naming_a_wait() {
    odd_adoption_is_refused("refused", Some("replay_not_ready"));
}

/// PR #110 review, wire decoder: `adoptable` with a reason is refused. Unit.
#[test]
fn pr110_wire_refuses_adoptable_with_a_reason() {
    odd_adoption_is_refused("adoptable", Some("replay_not_ready"));
}

/// PR #110 review, wire decoder: `unchecked` with a reason is refused. Unit.
#[test]
fn pr110_wire_refuses_unchecked_with_a_reason() {
    odd_adoption_is_refused("unchecked", Some("base_digest_differs"));
}

/// Issue #61 (lead ruling R16), wire decoder: `refused` naming a trimmed history is refused,
/// and so is `trimmed` naming a failed proof or no reason. Unit.
/// Cut: the state check after `known` skips `Trimmed`, red.
#[test]
fn t61_wire_refuses_trimmed_on_the_wrong_state() {
    odd_adoption_is_refused("refused", Some("tail_below_floor"));
    odd_adoption_is_refused("trimmed", Some("base_digest_differs"));
    odd_adoption_is_refused("trimmed", None);
}

/// PR #110 review, wire decoder: `not_ready` with no reason is refused. Unit.
#[test]
fn pr110_wire_refuses_not_ready_without_a_reason() {
    odd_adoption_is_refused("not_ready", None);
}

/// PR #110 review, wire decoder: `refused` with no reason is refused. Unit.
#[test]
fn pr110_wire_refuses_refused_without_a_reason() {
    odd_adoption_is_refused("refused", None);
}

/// PR #110 review, wire decoder: an unknown state word is refused. Unit.
#[test]
fn pr110_wire_refuses_an_unknown_adoption_state() {
    odd_adoption_is_refused("maybe", None);
}

/// PR #110 review, wire decoder: a reason not in `ADOPTION_REFUSALS` is refused. Unit.
#[test]
fn pr110_wire_refuses_an_unknown_adoption_reason() {
    let mut odd = wire::WireNodeStatus::from(&status());
    let tail = odd.tail_refused.as_mut().expect("a tail");
    tail.adoption = "refused".to_owned();
    tail.adoption_reason = Some("no_such_reason".to_owned());
    let error = NodeStatus::try_from(odd).expect_err("an unknown reason");
    assert!(format!("{error:?}").contains("no_such_reason"), "{error:?}");
}

/// A frame for partition 1 that claims to come from `node`.
fn frame_from(node: u32) -> Msg {
    let mut frame: rdb_core::contracts::transport::Frame = zero();
    frame.protocol = 3;
    frame.body = Bytes::from_static(b"record");
    Msg::Frame {
        partition: PartitionId(1),
        correlation: zero(),
        from: rdb_core::contracts::transport::PeerLabel {
            node: NodeId(node),
            boot: BootId(u64::from(node) * 11),
            authenticated: true,
        },
        frame,
    }
}

/// An inventory ask for partition 1 that names `asker`.
fn ask_from(asker: u32) -> Msg {
    Msg::PeerAsk {
        asker: NodeId(asker),
        partition: PartitionId(1),
        correlation: zero(),
        ask: PeerAsk::Inventory {
            copy: CopyId(1),
            anchor: zero(),
            last_writable: None,
            release_through: None,
        },
    }
}

/// The `net_msg_sender_refused` lines of `test`, as (peer, msg).
fn sender_refusals(test: &str) -> Vec<(String, String)> {
    config_testkit::logs::lines_for_current_test(module_path!(), test)
        .iter()
        .filter(|line| line["@m"].as_str() == Some("net_msg_sender_refused"))
        .map(|line| {
            (
                line["peer"].as_str().unwrap_or_default().to_owned(),
                line["msg"].as_str().unwrap_or_default().to_owned(),
            )
        })
        .collect()
}

/// M10 S2 review-s2 F-008 row (a): node 2's process sends node 1 a frame and an ask that
/// name node 3 as their sender. Both are refused before node 1's node sees them, and logged
/// `net_msg_sender_refused`; the honest frame sent after them is the first thing node 1 gets.
/// Cut: no sender check in `receive` → node 1's first message is the forged frame.
/// Integration (~150 ms).
#[config_log::retcd_test(flavor = "multi_thread", worker_threads = 2)]
async fn a_message_naming_another_node_as_sender_is_refused() {
    let dir = config_testkit::fs::temp_dir();
    certs_for(dir.path(), &[1, 2]);
    let one = side(Spec::node(1, dir.path(), &[2]), true).await;
    let addr = one.net.addr().expect("listening");
    let two = side(Spec::node(2, dir.path(), &[1]).dialling(1, addr), false).await;
    two.net
        .wait_up(&[NodeId(1)], PATIENCE)
        .await
        .expect("2 -> 1 up");

    for forged in [frame_from(3), ask_from(3), frame_from(2)] {
        two.links.send(NodeId(2), NodeId(1), forged).expect("sent");
    }
    let (got, _mail) = next(one.mail).await;
    assert_eq!(
        format!("{got:?}"),
        format!("{:?}", frame_from(2)),
        "the forged frame and ask never reach node 1"
    );
    assert_eq!(
        sender_refusals("a_message_naming_another_node_as_sender_is_refused"),
        [
            ("node-2".to_owned(), "frame".to_owned()),
            ("node-2".to_owned(), "peer_ask".to_owned())
        ]
    );
}

/// M10 S2 review-s2 F-008 row (b): an app's process sends node 1 a peer frame and an ask.
/// Neither reaches node 1's node; the `Inspect` sent after them is the first thing it gets,
/// and both refusals are logged. Cut: no app allow-list → node 1's first message is the frame.
/// Integration (~150 ms).
#[config_log::retcd_test(flavor = "multi_thread", worker_threads = 2)]
async fn an_app_link_never_delivers_a_peer_message() {
    let dir = config_testkit::fs::temp_dir();
    let app = Label::App("pilot".to_owned());
    certs::generate(dir.path(), &[Label::Node(NodeId(1)), app.clone()]).expect("certs");
    let one = side(Spec::node(1, dir.path(), &[]), true).await;
    let addr = one.net.addr().expect("listening");
    let pilot = Spec {
        claim: Some(app.clone()),
        cert_of: Some(app),
        ..Spec::node(9, dir.path(), &[1]).dialling(1, addr)
    };
    let pilot = side(pilot, false).await;
    pilot
        .net
        .wait_up(&[NodeId(1)], PATIENCE)
        .await
        .expect("app -> 1 up");

    for peer in [frame_from(1), ask_from(1)] {
        pilot.links.send(NodeId(9), NodeId(1), peer).expect("sent");
    }
    let (inspect, _inspected) = mpsc::channel();
    pilot
        .links
        .post(
            NodeId(1),
            Msg::Inspect {
                partition: PartitionId(1),
                reply: inspect,
            },
        )
        .expect("posted");
    let (got, _mail) = next(one.mail).await;
    assert!(
        matches!(got, Msg::Inspect { .. }),
        "an app's peer messages never reach node 1: {got:?}"
    );
    assert_eq!(
        sender_refusals("an_app_link_never_delivers_a_peer_message"),
        [
            ("app-pilot".to_owned(), "frame".to_owned()),
            ("app-pilot".to_owned(), "peer_ask".to_owned())
        ]
    );
}

/// A-R479: app `app`'s process sends node 1 `call` (a Move or a Rebuild), then a `Status`, a
/// client call any app may send. Returns what node 1's node got first and the answer the app
/// got for `call`. Node 1 runs with the admin-app list {admin}, as `lr` starts its nodes.
async fn app_admin_call(app: &str, call: ClientCall) -> (Msg, Answer) {
    let dir = config_testkit::fs::temp_dir();
    let label = Label::App(app.to_owned());
    certs::generate(dir.path(), &[Label::Node(NodeId(1)), label.clone()]).expect("certs");
    let one = side(Spec::node(1, dir.path(), &[]), true).await;
    let addr = one.net.addr().expect("listening");
    let sender = Spec {
        claim: Some(label.clone()),
        cert_of: Some(label),
        ..Spec::node(9, dir.path(), &[1]).dialling(1, addr)
    };
    let sender = side(sender, false).await;
    sender
        .net
        .wait_up(&[NodeId(1)], PATIENCE)
        .await
        .expect("app -> 1 up");
    let (reply, answer) = mpsc::channel();
    sender
        .links
        .post(
            NodeId(1),
            Msg::Client(Client {
                partition: PartitionId(1),
                call,
                reply,
            }),
        )
        .expect("posted");
    let (status, _status_answer) = mpsc::channel();
    sender
        .links
        .post(
            NodeId(1),
            Msg::Client(Client {
                partition: PartitionId(1),
                call: ClientCall::Status {
                    identity: identity(9, 99),
                    generation: None,
                },
                reply: status,
            }),
        )
        .expect("posted");
    let (got, mail) = next(one.mail).await;
    // A call that reached node 1 is answered as its host would, so the app's wait ends.
    let answered = tokio::task::spawn_blocking(move || {
        if let Msg::Client(Client { reply, .. }) = &got {
            reply
                .send(Answer::Error {
                    error: ApiError::host("node 1's node took the call"),
                    request: None,
                })
                .expect("caller waits");
        }
        let answer = answer.recv_timeout(PATIENCE).expect("the app is answered");
        drop(mail);
        (got, answer)
    })
    .await
    .expect("join");
    drop(sender);
    answered
}

/// Each client call row `test`'s node 1 took a request number for, as `(n, call)`, from its
/// `net_client_request` lines.
fn client_requests(test: &str) -> Vec<(u64, String)> {
    config_testkit::logs::lines_for_current_test(module_path!(), test)
        .iter()
        .filter(|line| line["@m"].as_str() == Some("net_client_request"))
        .map(|line| {
            (
                line["n"].as_u64().expect("n"),
                line["call"].as_str().unwrap_or_default().to_owned(),
            )
        })
        .collect()
}

/// The refusal a non-admin app gets for `verb`: definitive, nothing done, and it says who
/// decides and what to do (A-R465). Revobot R3 4489400309: the gate runs before the request
/// number and its `net_client_request` event, so the refused call takes neither, and the
/// `Status` sent after it is node 1's request 1 and its only request event.
fn assert_not_admin(test: &str, got: &Msg, answer: &Answer, app: &str, verb: &str) {
    assert!(
        matches!(
            got,
            Msg::Client(Client {
                call: ClientCall::Status { .. },
                ..
            })
        ),
        "an app not on the admin list never reaches node 1's node with a {verb}: {got:?}"
    );
    assert_eq!(
        client_requests(test),
        [(1, "status".to_owned())],
        "a refused {verb} takes no request number and logs no request event"
    );
    let Answer::Error { error, request } = answer else {
        panic!("a refusal: {answer:?}");
    };
    assert_eq!(request, &None);
    assert_eq!(
        (error.kind, error.retry, error.no_mutation),
        (ErrorKind::InvalidArgument, RetryRule::Definitive, true),
        "{error}"
    );
    let text = error.explain();
    assert!(
        text.contains(&format!("app {app} is not an admin app"))
            && text.contains("--admin-apps")
            && text.contains("as an admin app"),
        "{text}"
    );
    assert!(text.contains("did nothing"), "{text}");
    // Hand walk (lr, app pilot): the text carried the source's indentation as runs of spaces.
    assert!(!text.contains("  "), "one space between words: {text:?}");
}

/// A-R479 (PR #74, Revobot R2 Q 4433944757): an app that is not on node 1's admin-app list
/// sends a copy move. It never reaches node 1's node, so nothing moves, and the app is
/// answered `INVALID_ARGUMENT`, no_mutation, naming the list and the admin app to use. Cut: no
/// admin arm in `sender_refused`, red: node 1's first message is the move.
/// Integration (~150 ms).
#[config_log::retcd_test(flavor = "multi_thread", worker_threads = 2)]
async fn pr74_r479_a_move_from_an_app_not_on_the_admin_list_is_refused_and_does_nothing() {
    let (got, answer) = app_admin_call(
        "pilot",
        ClientCall::Move {
            identity: identity(9, 1),
            from: NodeId(3),
            to: NodeId(4),
        },
    )
    .await;
    assert_not_admin(
        "pr74_r479_a_move_from_an_app_not_on_the_admin_list_is_refused_and_does_nothing",
        &got,
        &answer,
        "pilot",
        "move",
    );
}

/// A-R479: as the row above, for `admin rebuild`: a spare note is a membership change too.
/// Cut: as above, red.
/// Integration (~150 ms).
#[config_log::retcd_test(flavor = "multi_thread", worker_threads = 2)]
async fn pr74_r479_a_rebuild_from_an_app_not_on_the_admin_list_is_refused_and_does_nothing() {
    let (got, answer) = app_admin_call(
        "pilot",
        ClientCall::Rebuild {
            identity: identity(9, 1),
            node: NodeId(4),
        },
    )
    .await;
    assert_not_admin(
        "pr74_r479_a_rebuild_from_an_app_not_on_the_admin_list_is_refused_and_does_nothing",
        &got,
        &answer,
        "pilot",
        "rebuild",
    );
}

/// PR #178 review r4 T29, T30: the refusal a non-admin app gets for a delete or a list until
/// #154's node-side scope check: the call never reaches node 1's node, takes no request number,
/// is definitive `INVALID_ARGUMENT` with no_mutation, and says why and what to do instead. Then
/// the admin app sends `call` again and node 1's node gets it.
async fn assert_unscoped_refused(test: &str, call: ClientCall, verb: &str, done: &str) {
    let (got, answer) = app_admin_call("pilot", call.clone()).await;
    assert!(
        matches!(
            got,
            Msg::Client(Client {
                call: ClientCall::Status { .. },
                ..
            })
        ),
        "a non-admin app's {verb} never reaches node 1's node: {got:?}"
    );
    assert_eq!(
        client_requests(test),
        [(1, "status".to_owned())],
        "a refused {verb} takes no request number and logs no request event"
    );
    let Answer::Error { error, request } = answer else {
        panic!("a refusal: {answer:?}");
    };
    assert_eq!(request, None);
    assert_eq!(
        (error.kind, error.retry, error.no_mutation),
        (ErrorKind::InvalidArgument, RetryRule::Definitive, true),
        "{error}"
    );
    let text = error.explain();
    for part in [
        "app pilot is not an admin app on node 1",
        &format!("a {verb} over a link is refused for a non-admin app"),
        "(#154)",
        "--admin-apps",
        done,
    ] {
        assert!(text.contains(part), "{part:?} in {text}");
    }
    assert!(!text.contains("  "), "one space between words: {text:?}");
    let (got, _answer) = app_admin_call("admin", call.clone()).await;
    let Msg::Client(Client { call: reached, .. }) = got else {
        panic!("the admin app's {verb} reaches node 1's node: {got:?}");
    };
    assert_eq!(format!("{reached:?}"), format!("{call:?}"));
}

/// PR #178 review r4 T29: a delete, compiled as `Db` sends one, from an app not on node 1's
/// admin-app list is refused: nothing is deleted. The admin app's still reaches node 1's node.
/// Cut: drop the delete from `unscoped_verb`, red: node 1's first message is the compile.
/// Integration (~300 ms).
#[config_log::retcd_test(flavor = "multi_thread", worker_threads = 2)]
async fn r4_t29_a_delete_from_an_app_not_on_the_admin_list_is_refused_and_does_nothing() {
    let delete = ClientCall::Compile {
        identity: identity(9, 1),
        puts: vec![PutOp {
            group: crate::db::DEFAULT_GROUP,
            object: Bytes::from_static(b"doc"),
            change: Change::Delete,
            expect: None,
        }],
        remaining_millis: 1_000,
    };
    assert_unscoped_refused(
        "r4_t29_a_delete_from_an_app_not_on_the_admin_list_is_refused_and_does_nothing",
        delete,
        "delete",
        "nothing was deleted",
    )
    .await;
}

/// PR #178 review r5 B2: as the row above, for a put whose change is a delete, not a compile:
/// nothing is deleted. Cut: drop the put arm from `unscoped_verb`, red: node 1's first message
/// is the put. Integration (~300 ms).
#[config_log::retcd_test(flavor = "multi_thread", worker_threads = 2)]
async fn r5_b2_a_put_deleting_from_an_app_not_on_the_admin_list_is_refused_and_does_nothing() {
    let delete = ClientCall::Put {
        identity: identity(9, 1),
        object: Bytes::from_static(b"doc"),
        change: Change::Delete,
        expect: None,
        remaining_millis: 1_000,
    };
    assert_unscoped_refused(
        "r5_b2_a_put_deleting_from_an_app_not_on_the_admin_list_is_refused_and_does_nothing",
        delete,
        "delete",
        "nothing was deleted",
    )
    .await;
}

/// PR #178 review r4 T30: as the row above, for a list: nothing is listed.
/// Cut: drop the list from `unscoped_verb`, red: node 1's first message is the get.
/// Integration (~300 ms).
#[config_log::retcd_test(flavor = "multi_thread", worker_threads = 2)]
async fn r4_t30_a_list_from_an_app_not_on_the_admin_list_is_refused_and_lists_nothing() {
    let list = ClientCall::Get {
        identity: identity(9, 1),
        group: crate::db::DEFAULT_GROUP,
        object: Bytes::new(),
        look: Look::List {
            after: None,
            limit: 10,
            rootless: true,
        },
    };
    assert_unscoped_refused(
        "r4_t30_a_list_from_an_app_not_on_the_admin_list_is_refused_and_lists_nothing",
        list,
        "list",
        "nothing was listed",
    )
    .await;
}

/// #80 S4 (PR #244 review, net/mod.rs): as the move row, for `admin refill`: an app not on the
/// admin list is refused `INVALID_ARGUMENT`, no_mutation, and node 1's node never sees the call.
/// Cut: no `WireCall::Refill` arm in `sender_refused`, red: node 1's first message is the refill.
/// Integration (~150 ms).
#[config_log::retcd_test(flavor = "multi_thread", worker_threads = 2)]
async fn pr244_a_refill_from_an_app_not_on_the_admin_list_is_refused_and_does_nothing() {
    let (got, answer) = app_admin_call(
        "pilot",
        ClientCall::Refill {
            identity: identity(9, 1),
            to: NodeId(4),
        },
    )
    .await;
    assert_not_admin(
        "pr244_a_refill_from_an_app_not_on_the_admin_list_is_refused_and_does_nothing",
        &got,
        &answer,
        "pilot",
        "refill",
    );
}

/// #80 S4 (PR #244 review): the admin app's `admin refill` reaches node 1's node whole, and
/// takes request 1, the control for the row above. Integration (~150 ms).
#[config_log::retcd_test(flavor = "multi_thread", worker_threads = 2)]
async fn pr244_the_admin_app_reaches_the_owner_with_a_refill() {
    let call = ClientCall::Refill {
        identity: identity(9, 1),
        to: NodeId(4),
    };
    let (got, _answer) = app_admin_call("admin", call.clone()).await;
    let Msg::Client(Client { call: reached, .. }) = got else {
        panic!("the admin app's refill reaches node 1's node: {got:?}");
    };
    assert_eq!(format!("{reached:?}"), format!("{call:?}"));
    let taken = client_requests("pr244_the_admin_app_reaches_the_owner_with_a_refill");
    assert!(taken.contains(&(1, "refill".to_owned())), "{taken:?}");
}

/// #177: as the rows above, for `ack-possible-loss`: clearing the record is an operator's
/// act, so an app off the admin list is refused as a forget-tail is, and no record is
/// touched. Cut: drop `AckPossibleLoss` from `sender_refused`'s admin arm, red: node 1's first
/// message is the ack.
/// Integration (~150 ms).
#[config_log::retcd_test(flavor = "multi_thread", worker_threads = 2)]
async fn i177_an_ack_possible_loss_from_an_app_not_on_the_admin_list_is_refused() {
    let (got, answer) = app_admin_call(
        "pilot",
        ClientCall::AckPossibleLoss {
            identity: identity(9, 1),
            generation: Generation(4),
        },
    )
    .await;
    // `assert_not_admin`'s checks but its last: a refused ack says nothing was cleared, as a
    // refused forget-tail says nothing was given up, not that it did nothing.
    assert!(
        matches!(
            got,
            Msg::Client(Client {
                call: ClientCall::Status { .. },
                ..
            })
        ),
        "an app not on the admin list never reaches node 1's node with an ack: {got:?}"
    );
    assert_eq!(
        client_requests("i177_an_ack_possible_loss_from_an_app_not_on_the_admin_list_is_refused"),
        [(1, "status".to_owned())]
    );
    let Answer::Error { error, request } = &answer else {
        panic!("a refusal: {answer:?}");
    };
    assert_eq!(request, &None);
    assert_eq!(
        (error.kind, error.retry, error.no_mutation),
        (ErrorKind::InvalidArgument, RetryRule::Definitive, true),
        "{error}"
    );
    let text = error.explain();
    assert!(
        text.contains("app pilot is not an admin app")
            && text.contains("--admin-apps")
            && text.contains("ack a possible loss")
            && text.contains("nothing was cleared"),
        "{text}"
    );
    assert!(!text.contains("  "), "one space between words: {text:?}");
}

/// A-R479: the admin app (`admin`, as `lr` and `rdb_dev` run) still reaches node 1's node with
/// a move and a rebuild, so `lr move` and `lr rebuild` keep working. That the move then
/// completes is the multi-process rows' and the `lr move` hand check's (T12's row runs its
/// rebuild as `admin`). Integration (~300 ms).
#[config_log::retcd_test(flavor = "multi_thread", worker_threads = 2)]
async fn pr74_r479_the_admin_app_still_reaches_the_owner_with_a_move_and_a_rebuild() {
    for call in [
        ClientCall::Move {
            identity: identity(9, 1),
            from: NodeId(3),
            to: NodeId(4),
        },
        ClientCall::Rebuild {
            identity: identity(9, 2),
            node: NodeId(4),
        },
    ] {
        let (got, _answer) = app_admin_call("admin", call.clone()).await;
        let Msg::Client(Client { call: reached, .. }) = got else {
            panic!("the admin app's {call:?} reaches node 1's node: {got:?}");
        };
        assert_eq!(format!("{reached:?}"), format!("{call:?}"));
    }
    // The control for `assert_not_admin`'s count: a call that passes the gate takes request 1.
    let taken = client_requests(
        "pr74_r479_the_admin_app_still_reaches_the_owner_with_a_move_and_a_rebuild",
    );
    for call in ["move", "rebuild"] {
        assert!(taken.contains(&(1, call.to_owned())), "{taken:?}");
    }
}

/// M10 S2 review-s2 F-008 row: which kinds each label may send, checked on every kind. An app
/// may send a call, an `Inspect` and a promote's plan or fence, no other recovery event (C-3),
/// and no catch-up, restore or landing (review-s2 F-008 gap, A-R418: each is listed, so an
/// allow-list edit that names one goes red); a node may not name another
/// node as sender, and kinds that name no sender pass. Unit.
#[test]
fn a_sender_is_held_to_its_certificate_label() {
    use rdb_core::contracts::event::KernelEvent;
    use rdb_core::contracts::recovery::RecoveryEvent;
    let to = NodeId(1);
    let on_wire = |msg: Msg| match wire::outbound(to, msg).map_err(|refused| refused.0.to_string())
    {
        Ok(Outbound::Plain(wire)) => wire,
        other => panic!("a plain message: {other:?}"),
    };
    let app = Label::App("pilot".to_owned());
    let node2 = Label::Node(NodeId(2));
    let client = WireMsg::Client {
        to,
        partition: PartitionId(1),
        call: wire::WireCall::Status {
            identity: identity(1, 1),
            generation: None,
        },
        reply: 1,
    };
    let inspect = WireMsg::Inspect {
        to,
        partition: PartitionId(1),
        reply: 2,
    };
    let routed = |event: RecoveryEvent| {
        on_wire(Msg::Routed {
            partition: PartitionId(1),
            correlation: zero(),
            kind: KernelEvent::Recovery(event),
        })
    };
    // A promote sends a plan and a fence (A-R415 C-3); an app may send no other recovery event.
    let plan = routed(RecoveryEvent::Plan(Box::new(crate::admin::recovery_plan(
        zero(),
        zero(),
        Vec::new(),
        zero(),
        zero(),
        zero(),
        rdb_core::contracts::recovery::PriorRecord::fresh(),
    ))));
    let fence = routed(RecoveryEvent::FenceProven(Box::new(zero())));
    let inventory_failed = routed(RecoveryEvent::InventoryFailed { copy: CopyId(1) });
    let probe = routed(RecoveryEvent::ProbeUnavailable {
        copy: CopyId(1),
        seq: zero(),
    });
    for allowed in [&client, &inspect, &plan, &fence] {
        assert_eq!(
            super::sender_refused(&app, allowed, &admin_apps()),
            None,
            "{allowed:?}"
        );
        assert_eq!(
            super::sender_refused(&node2, allowed, &admin_apps()),
            None,
            "{allowed:?}"
        );
    }
    let progress = on_wire(Msg::Routed {
        partition: PartitionId(1),
        correlation: zero(),
        kind: zero(),
    });
    assert!(
        matches!(
            &progress,
            WireMsg::Routed {
                kind: rdb_core::contracts::event::KernelEvent::PeerProgress { .. },
                ..
            }
        ),
        "{progress:?}"
    );
    let catch_up = on_wire(Msg::CatchUp {
        asker: NodeId(2),
        partition: PartitionId(1),
        correlation: zero(),
        from: CopyId(2),
        to: CopyId(1),
        through: zero(),
        credential: zero(),
        seed: seed(),
    });
    let restore = on_wire(Msg::Restore {
        partition: PartitionId(1),
        seed: seed(),
    });
    let landing = on_wire(Msg::Landed {
        result: Box::new(landed()),
        partition: PartitionId(1),
        correlation: zero(),
        emitter: NodeId(2),
        not_before: zero(),
        owner_live_readd: true,
    });
    for peer in [
        on_wire(frame_from(2)),
        on_wire(ask_from(2)),
        progress,
        inventory_failed,
        probe,
        catch_up,
        restore,
        landing,
    ] {
        assert!(
            super::sender_refused(&app, &peer, &admin_apps()).is_some(),
            "app sends {peer:?}"
        );
        assert_eq!(
            super::sender_refused(&node2, &peer, &admin_apps()),
            None,
            "{peer:?}"
        );
    }
    for forged in [on_wire(frame_from(3)), on_wire(ask_from(3))] {
        let reason = super::sender_refused(&node2, &forged, &admin_apps()).expect("forged");
        assert!(reason.contains("node 3"), "{reason}");
    }
}

/// Issue #61 (#214 folded in): each snapshot message is held to the sender's certificate. The
/// offer and its pages name the source (node 1 here), a pull and a refusal the target (node 3).
/// From node 1 the offer and the page pass and the pull and the refusal are refused; from
/// node 3 the reverse; from node 2, a certified member naming neither, all four are refused,
/// each naming the node it claimed. An app may send none of them.
/// Cut: the snapshot arms removed from `sender_refused`, red (node 2's forgeries pass).
/// Unit.
#[test]
fn a_snapshot_message_is_held_to_its_certificate_label() {
    let on_wire = |msg: Msg| match wire::outbound(NodeId(4), msg) {
        Ok(Outbound::Plain(wire)) => wire,
        other => panic!("a plain message: {other:?}"),
    };
    let msgs: Vec<WireMsg> = snapshot_msgs(SnapshotRefusal::NotAhead)
        .into_iter()
        .map(on_wire)
        .collect();
    let names: Vec<&str> = msgs.iter().map(WireMsg::name).collect();
    assert_eq!(
        names,
        vec![
            "snapshot_offer",
            "snapshot_pull",
            "snapshot_chunk",
            "snapshot_offer_refused"
        ]
    );
    let passes = |peer: u32| -> Vec<bool> {
        msgs.iter()
            .map(|msg| {
                super::sender_refused(&Label::Node(NodeId(peer)), msg, &admin_apps()).is_none()
            })
            .collect()
    };
    assert_eq!(passes(1), vec![true, false, true, false], "from the source");
    assert_eq!(passes(3), vec![false, true, false, true], "from the target");
    assert_eq!(passes(2), vec![false; 4], "from neither");
    for (msg, claimed) in msgs.iter().zip([1, 3, 1, 3]) {
        let reason =
            super::sender_refused(&Label::Node(NodeId(2)), msg, &admin_apps()).expect("forged");
        assert!(reason.contains(&format!("node {claimed}")), "{reason}");
        assert!(
            super::sender_refused(&Label::App("pilot".to_owned()), msg, &admin_apps()).is_some(),
            "an app sends {msg:?}"
        );
    }
}

/// A-R479, the arm itself: a copy move and a rebuild pass only from an app on the admin list
/// (or from a node); an empty list, a library caller's default, refuses every app's. Other
/// calls from any app are untouched. Cut: no admin arm, red.
/// Unit.
#[test]
fn pr74_r479_only_an_admin_app_may_send_a_move_or_a_rebuild() {
    let call = |call: wire::WireCall| WireMsg::Client {
        to: NodeId(1),
        partition: PartitionId(1),
        call,
        reply: 1,
    };
    let moved = call(wire::WireCall::Move {
        identity: identity(1, 1),
        from: NodeId(3),
        to: NodeId(4),
    });
    let rebuilt = call(wire::WireCall::Rebuild {
        identity: identity(1, 1),
        node: NodeId(4),
    });
    let status = call(wire::WireCall::Status {
        identity: identity(1, 1),
        generation: None,
    });
    let admin = Label::App("admin".to_owned());
    let pilot = Label::App("pilot".to_owned());
    let node2 = Label::Node(NodeId(2));
    let none = BTreeSet::new();
    for msg in [&moved, &rebuilt] {
        assert_eq!(super::sender_refused(&admin, msg, &admin_apps()), None);
        assert_eq!(super::sender_refused(&node2, msg, &none), None);
        let reason = super::sender_refused(&pilot, msg, &admin_apps()).expect("pilot refused");
        assert!(
            reason.contains("app pilot is not an admin app on node 1"),
            "{reason}"
        );
        assert!(reason.contains("`lr` runs it as `admin`"), "{reason}");
        // Critic-479 A6: app `admin` refused by a node whose list leaves it out is not told
        // to run the call as `admin`, which it already is.
        let reason =
            super::sender_refused(&admin, msg, &none).expect("an empty list refuses admin");
        assert!(
            reason.contains("app admin is not an admin app on node 1"),
            "{reason}"
        );
        assert!(!reason.contains("as an admin app"), "{reason}");
    }
    assert_eq!(super::sender_refused(&pilot, &status, &none), None);
}

/// #177 (PR #238 review): the gate for an ack of a possible loss reads the list, as for a
/// move. With the list {ops}, app ops may send it; with an empty list, even an app named
/// `admin` is refused, told nothing was cleared. A node may always send it. That the ack then
/// clears the record is `i177_a_possible_loss_record_stands_through_a_reopen_until_its_own_generation_is_acked`.
/// Cut: an ack arm that tests `app == "admin"`, red. Unit.
#[test]
fn pr238_an_ack_possible_loss_passes_the_listed_admin_and_an_empty_list_refuses_admin() {
    let ack = WireMsg::Client {
        to: NodeId(1),
        partition: PartitionId(1),
        call: wire::WireCall::AckPossibleLoss {
            identity: identity(1, 1),
            generation: Generation(4),
        },
        reply: 1,
    };
    let ops = BTreeSet::from(["ops".to_owned()]);
    let none = BTreeSet::new();
    assert_eq!(
        super::sender_refused(&Label::App("ops".to_owned()), &ack, &ops),
        None
    );
    assert_eq!(
        super::sender_refused(&Label::Node(NodeId(2)), &ack, &none),
        None
    );
    for list in [&none, &ops] {
        let reason = super::sender_refused(&Label::App("admin".to_owned()), &ack, list)
            .expect("app admin is not on the list");
        assert!(
            reason.contains("app admin is not an admin app on node 1")
                && reason.contains("nothing was cleared"),
            "{reason}"
        );
    }
}

/// Revobot R3 4489400307: the gate reads the list, not the name `admin`. With the list {ops},
/// app ops may send a move and a rebuild, and app admin is refused both, told to add itself to
/// the node's admin apps. Cut: a gate that tests `app == "admin"`, red. Unit.
#[test]
fn pr74_r3_the_admin_list_names_who_may_move_not_the_name_admin() {
    let call = |call: wire::WireCall| WireMsg::Client {
        to: NodeId(1),
        partition: PartitionId(1),
        call,
        reply: 1,
    };
    let moved = call(wire::WireCall::Move {
        identity: identity(1, 1),
        from: NodeId(3),
        to: NodeId(4),
    });
    let rebuilt = call(wire::WireCall::Rebuild {
        identity: identity(1, 1),
        node: NodeId(4),
    });
    let ops_only = BTreeSet::from(["ops".to_owned()]);
    let ops = Label::App("ops".to_owned());
    let admin = Label::App("admin".to_owned());
    for msg in [&moved, &rebuilt] {
        assert_eq!(super::sender_refused(&ops, msg, &ops_only), None, "{msg:?}");
        let reason = super::sender_refused(&admin, msg, &ops_only).expect("admin refused");
        assert!(
            reason.contains("app admin is not an admin app on node 1")
                && reason.contains("add admin to the node's admin apps"),
            "{reason}"
        );
    }
}

/// #170 review (owner ruling 2026-11-20, fail closed): a change feed call passes only from an
/// app on the admin list, or from a node, whatever tenant it names; any other app is refused
/// with the reason naming #151, for its own tenant and for another. Other calls from that app
/// are untouched. Round 3: membership of the configured list decides, not the name: `ops`
/// passes under an ops-only list, and `admin` is refused under that list and under an empty one.
/// Cuts: no `Changes` arm in `sender_refused`, red (app `gw` passes); the arm's guard
/// `!admin_apps.contains(app)` as `app != "admin"`, red (`ops` refused, `admin` passes).
/// Unit.
#[test]
fn f87_2_r2_only_an_admin_app_may_read_the_change_feed() {
    let changes = |tenant: u32| WireMsg::Client {
        to: NodeId(2),
        partition: PartitionId(1),
        call: wire::WireCall::Changes {
            identity: RequestIdentity {
                tenant: TenantId(tenant),
                ..identity(1, 1)
            },
            from: crate::feed::FeedCursor::START.into(),
            max: 10,
        },
        reply: 1,
    };
    let admin = Label::App("admin".to_owned());
    let gw = Label::App("gw".to_owned());
    let node1 = Label::Node(NodeId(1));
    for tenant in [1, 2] {
        let msg = changes(tenant);
        assert_eq!(super::sender_refused(&admin, &msg, &admin_apps()), None);
        assert_eq!(super::sender_refused(&node1, &msg, &BTreeSet::new()), None);
        let reason = super::sender_refused(&gw, &msg, &admin_apps()).expect("gw refused");
        assert!(
            reason.contains("app gw may not read the change feed on node 2")
                && reason.contains("needs the admin certificate")
                && reason.contains("(#151)"),
            "{reason}"
        );
    }
    // Round 3 (r3 blocker 1, r4): membership of the configured list decides, not the name
    // `admin`. A configured non-default admin reads; `admin` left off that list, or off an
    // empty list, is refused.
    let ops = Label::App("ops".to_owned());
    let ops_only = BTreeSet::from(["ops".to_owned()]);
    let msg = changes(1);
    assert_eq!(super::sender_refused(&ops, &msg, &ops_only), None);
    for (list, which) in [(&ops_only, "ops-only"), (&BTreeSet::new(), "empty")] {
        let reason = super::sender_refused(&admin, &msg, list)
            .unwrap_or_else(|| panic!("admin read the feed under the {which} list"));
        assert!(
            reason.contains("app admin may not read the change feed on node 2"),
            "{which}: {reason}"
        );
    }
    let status = WireMsg::Client {
        to: NodeId(2),
        partition: PartitionId(1),
        call: wire::WireCall::Status {
            identity: identity(1, 1),
            generation: None,
        },
        reply: 1,
    };
    assert_eq!(super::sender_refused(&gw, &status, &admin_apps()), None);
}

/// The reason node 1's dialler holds for node `to`, once it is refused. Polls until the link is
/// refused or up, within 3 s scaled by `RETCD_TEST_DEADLINE_SCALE`: under load the handshake
/// alone took longer than a fixed 3 s (A-R257), and the row read `Waiting(None)` as a fault.
async fn refusal(side: &Side, to: u32) -> String {
    let patience = crate::host::test_patience(Duration::from_secs(3));
    let deadline = tokio::time::Instant::now() + patience;
    loop {
        match side.net.states().get(&NodeId(to)) {
            Some(LinkState::Refused(reason)) => return reason.clone(),
            Some(LinkState::Up(boot)) => panic!("the link must not come up: up at {boot:?}"),
            other => assert!(
                tokio::time::Instant::now() < deadline,
                "not refused within {patience:?}: {other:?}"
            ),
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// M10 S2 W4 handshake row (S4 F1): a process that presents node 3's certificate and claims
/// to be node 2 is refused, and the refusal names both. The label comes from the certificate,
/// never from the claim. Cut: trust the claim → the link comes up. Integration (~150 ms).
#[config_log::retcd_test(flavor = "multi_thread", worker_threads = 2)]
async fn a_claimed_label_the_certificate_does_not_name_is_refused_naming_both() {
    let dir = config_testkit::fs::temp_dir();
    certs_for(dir.path(), &[1, 2, 3]);
    let one = side(Spec::node(1, dir.path(), &[2, 3]), true).await;
    let addr = one.net.addr().expect("listening");
    let liar = Spec {
        claim: Some(Label::Node(NodeId(2))),
        cert_of: Some(Label::Node(NodeId(3))),
        ..Spec::node(2, dir.path(), &[1]).dialling(1, addr)
    };
    let liar = side(liar, false).await;
    let reason = refusal(&liar, 1).await;
    assert!(
        reason.contains("node-2") && reason.contains("node-3"),
        "names both: {reason}"
    );
    assert!(
        !matches!(one.net.states()[&NodeId(3)], LinkState::Up(_)),
        "no link as node 3 either"
    );
}

/// M10 S2 W4 handshake row: a process speaking a newer protocol_version is refused, and the
/// refusal names both sides and both versions. Cut: no version check → the link comes up.
/// Integration (~150 ms).
#[config_log::retcd_test(flavor = "multi_thread", worker_threads = 2)]
async fn a_newer_protocol_version_is_refused_naming_both_sides() {
    let dir = config_testkit::fs::temp_dir();
    certs_for(dir.path(), &[1, 2]);
    let one = side(Spec::node(1, dir.path(), &[2]), true).await;
    let addr = one.net.addr().expect("listening");
    let newer = Spec {
        version: PROTOCOL_VERSION + 1,
        ..Spec::node(2, dir.path(), &[1]).dialling(1, addr)
    };
    let newer = side(newer, false).await;
    let reason = refusal(&newer, 1).await;
    let want = format!(
        "node-2 speaks protocol_version {}, node-1 speaks {PROTOCOL_VERSION}",
        PROTOCOL_VERSION + 1
    );
    assert_eq!(reason, want);
}

/// M11 (ruling A-R449): a build speaking protocol_version 3, before `Move`/`Moved` were on the
/// wire, is refused at the handshake naming both versions, never linked to fail on a move.
/// Cut: `PROTOCOL_VERSION` left at 3 → the link comes up. Integration (~150 ms).
#[config_log::retcd_test(flavor = "multi_thread", worker_threads = 2)]
async fn m11_q1_a_peer_speaking_protocol_version_3_is_refused() {
    let dir = config_testkit::fs::temp_dir();
    certs_for(dir.path(), &[1, 2]);
    let one = side(Spec::node(1, dir.path(), &[2]), true).await;
    let addr = one.net.addr().expect("listening");
    let older = Spec {
        version: 3,
        ..Spec::node(2, dir.path(), &[1]).dialling(1, addr)
    };
    let older = side(older, false).await;
    let reason = refusal(&older, 1).await;
    assert_eq!(
        reason,
        format!("node-2 speaks protocol_version 3, node-1 speaks {PROTOCOL_VERSION}")
    );
}

/// Issue #61 A8b (lead ruling R16 item 1): an app one protocol version behind is refused at the
/// handshake as a peer is, so no build before #61's version ever reads the adoption state `trimmed` or
/// `WireNodeStatus::needs_operator`: the guarantee is the refusal, and there is no down-level
/// encoding to keep. The number is derived from `PROTOCOL_VERSION`.
/// Cut: the listener accepts an older hello (`refusal` skips the version) → the link comes up.
/// Integration (~150 ms).
#[config_log::retcd_test(flavor = "multi_thread", worker_threads = 2)]
async fn t61_an_app_one_protocol_version_behind_never_reads_trimmed() {
    let dir = config_testkit::fs::temp_dir();
    let label = Label::App("pilot".to_owned());
    certs::generate(dir.path(), &[Label::Node(NodeId(1)), label.clone()]).expect("certs");
    let one = side(Spec::node(1, dir.path(), &[]), true).await;
    let addr = one.net.addr().expect("listening");
    let previous = PROTOCOL_VERSION - 1;
    let older = Spec {
        claim: Some(label.clone()),
        cert_of: Some(label),
        version: previous,
        ..Spec::node(9, dir.path(), &[1]).dialling(1, addr)
    };
    let older = side(older, false).await;
    let reason = refusal(&older, 1).await;
    assert_eq!(
        reason,
        format!("app-pilot speaks protocol_version {previous}, node-1 speaks {PROTOCOL_VERSION}")
    );
}

/// Issue #107 slice 2b: a build one protocol_version behind this one is refused at the
/// handshake naming both versions. Written when that was 9, which may lack check B and the
/// refusal mark (ADR-rdb-0009 section 7) and cannot read `WireMsg::Landed::owner_live_readd`,
/// so it never links, and an owner's live re-add never probes it. Both versions are read from
/// `PROTOCOL_VERSION`, so the bump at merge keeps this row (lead rule, 2026-11-21).
/// Cut: the peer at `PROTOCOL_VERSION` → the link comes up.
/// Integration (~150 ms).
#[config_log::retcd_test(flavor = "multi_thread", worker_threads = 2)]
async fn issue107_a_peer_one_protocol_version_behind_is_refused() {
    let dir = config_testkit::fs::temp_dir();
    certs_for(dir.path(), &[1, 2]);
    let one = side(Spec::node(1, dir.path(), &[2]), true).await;
    let addr = one.net.addr().expect("listening");
    let older = Spec {
        version: PROTOCOL_VERSION - 1,
        ..Spec::node(2, dir.path(), &[1]).dialling(1, addr)
    };
    let older = side(older, false).await;
    let reason = refusal(&older, 1).await;
    assert_eq!(
        reason,
        format!(
            "node-2 speaks protocol_version {}, node-1 speaks {PROTOCOL_VERSION}",
            PROTOCOL_VERSION - 1
        )
    );
}

/// M10 S2 W4 handshake row (`--cert-dir other`): a certificate from another CA never gets a
/// link: the dialler is refused at once, naming the certificate (arch-s2 S2-1: "wrong cert
/// refused at handshake"; tester-s2 found it waited, then said "not reachable"). Integration.
#[config_log::retcd_test(flavor = "multi_thread", worker_threads = 2)]
async fn a_certificate_from_another_ca_gets_no_link() {
    let dir = config_testkit::fs::temp_dir();
    let ours = dir.path().join("ours");
    let other = dir.path().join("other");
    certs_for(&ours, &[1, 2]);
    certs_for(&other, &[1, 2]);
    let one = side(Spec::node(1, &ours, &[2]), true).await;
    let addr = one.net.addr().expect("listening");
    let stranger = side(Spec::node(2, &other, &[1]).dialling(1, addr), false).await;
    let error = stranger
        .net
        .wait_up(&[NodeId(1)], PATIENCE)
        .await
        .expect_err("no link");
    assert!(error.contains("node 1: refused"), "{error}");
    assert!(
        error.contains("certificate"),
        "names the certificate: {error}"
    );
    assert!(
        matches!(stranger.net.states()[&NodeId(1)], LinkState::Refused(_)),
        "a certificate the peer rejects does not heal by waiting"
    );
    assert!(!matches!(one.net.states()[&NodeId(2)], LinkState::Up(_)));
}

/// #80 S4 M12 (T10): a node added at runtime gets its certificate from `certs::issue_node`
/// on the operator's existing `--cert-dir`. Node 3, issued from the folder that signed nodes 1
/// and 2, links to node 1 both ways. Node 3 issued from another folder's CA dials the same
/// listener and is refused at once, naming the certificate, and node 1 never holds it up. The
/// other-CA half is the same check as `a_certificate_from_another_ca_gets_no_link`, here
/// for an issued certificate. Integration (~300 ms: real TLS on loopback).
/// Cut: `issue_node` signs with a freshly generated CA key instead of `ca.key`: the issued
/// node 3 is refused like a stranger, red, observed 2026-11-20.
#[config_log::retcd_test(flavor = "multi_thread", worker_threads = 2)]
async fn s80s4_a_node_certificate_from_another_ca_is_refused_by_the_listener() {
    let dir = config_testkit::fs::temp_dir();
    let ours = dir.path().join("ours");
    let other = dir.path().join("other");
    certs_for(&ours, &[1, 2]);
    certs_for(&other, &[1, 2]);
    certs::issue_node(&ours, NodeId(3)).expect("issue node 3 from our CA");
    certs::issue_node(&other, NodeId(3)).expect("issue node 3 from another CA");
    let one = side(Spec::node(1, &ours, &[2, 3]), true).await;
    let addr = one.net.addr().expect("listening");

    let stranger = side(Spec::node(3, &other, &[1]).dialling(1, addr), false).await;
    let error = stranger
        .net
        .wait_up(&[NodeId(1)], PATIENCE)
        .await
        .expect_err("another CA gets no link");
    assert!(
        error.contains("node 1: refused") && error.contains("certificate"),
        "names the certificate: {error}"
    );
    assert!(!matches!(one.net.states()[&NodeId(3)], LinkState::Up(_)));
    drop(stranger);

    let added = side(Spec::node(3, &ours, &[1]).dialling(1, addr), false).await;
    added
        .net
        .wait_up(&[NodeId(1)], PATIENCE)
        .await
        .expect("an issued node 3 links to node 1");
    one.net
        .wait_up(&[NodeId(3)], PATIENCE)
        .await
        .expect("node 1 sees node 3");
    assert_eq!(one.links.boot_of(NodeId(3)), Some(BootId(33)));
}

/// M10 S2, found walking `lr up`: node 3's link came up while its `Db` was still opening, so
/// node 1's recovery ask reached a process whose node could not take it yet and was dropped
/// (`net_deliver_unreachable`), and node 1 healed `DegradedRf2`. A node's link now comes up
/// only once its node is registered, so nothing sent on it arrives before the node can take it.
#[config_log::retcd_test(flavor = "multi_thread", worker_threads = 2)]
async fn a_node_link_comes_up_only_once_its_node_can_take_messages() {
    let dir = config_testkit::fs::temp_dir();
    certs_for(dir.path(), &[1, 2]);
    let mut one = side(Spec::node(1, dir.path(), &[2]).unregistered(), true).await;
    let addr = one.net.addr().expect("listening");
    let two = side(Spec::node(2, dir.path(), &[1]).dialling(1, addr), false).await;
    let early = two
        .net
        .wait_up(&[NodeId(1)], Duration::from_millis(600))
        .await;
    assert!(
        early.is_err(),
        "node 1 cannot take messages yet, so its link is not up: {early:?}"
    );
    assert_eq!(two.links.boot_of(NodeId(1)), None, "no handshake yet");

    one.register();
    two.net
        .wait_up(&[NodeId(1)], PATIENCE)
        .await
        .expect("up once node 1 is registered");
    let ask = || Msg::Restore {
        partition: PartitionId(1),
        seed: seed(),
    };
    two.links.send(NodeId(2), NodeId(1), ask()).expect("sent");
    let (got, _mail) = next(one.mail).await;
    assert_eq!(
        format!("{got:?}"),
        format!("{:?}", ask()),
        "delivered, not dropped"
    );
}

/// The dialling half of the row above: node 2's process dials node 1 only once node 2 is
/// registered, so node 1 never holds a link to a node that cannot take its messages yet.
#[config_log::retcd_test(flavor = "multi_thread", worker_threads = 2)]
async fn a_node_dials_only_once_its_node_can_take_messages() {
    let dir = config_testkit::fs::temp_dir();
    certs_for(dir.path(), &[1, 2]);
    let one = side(Spec::node(1, dir.path(), &[2]), true).await;
    let addr = one.net.addr().expect("listening");
    let mut two = side(
        Spec::node(2, dir.path(), &[1])
            .dialling(1, addr)
            .unregistered(),
        false,
    )
    .await;
    let early = one
        .net
        .wait_up(&[NodeId(2)], Duration::from_millis(600))
        .await;
    assert!(
        early.is_err(),
        "node 2 cannot take messages yet, so it has not dialled: {early:?}"
    );
    assert_eq!(one.links.boot_of(NodeId(2)), None, "no handshake yet");

    two.register();
    one.net
        .wait_up(&[NodeId(2)], PATIENCE)
        .await
        .expect("up once node 2 is registered");
    let ask = || Msg::Restore {
        partition: PartitionId(1),
        seed: seed(),
    };
    one.links.send(NodeId(1), NodeId(2), ask()).expect("sent");
    let (got, _mail) = next(two.mail).await;
    assert_eq!(
        format!("{got:?}"),
        format!("{:?}", ask()),
        "delivered, not dropped"
    );
}

/// PR #181 review round 4: fault `refuse-links` brings up no link, whichever end holds it, and
/// no handshake tells the other end its boot. First node 2, the dialler, holds it; then node 1,
/// the listener. Each time no link comes up within a window and the other end has no boot for
/// it; lifted, the link comes up and carries the boot. Logged (review round 6): the refusing
/// dialler's `net_dial_failed` with the fault's reason once, and no accept refused while only
/// it holds the fault; the refusing listener's `net_handshake_refused_by_fault`, info, at
/// least once (once per dial; the redial count depends on timing). Unit (~3 s).
/// Cuts: the dial-side check skipped, red in the first half; the accept-side check skipped,
/// red in the second.
#[config_log::retcd_test(flavor = "multi_thread", worker_threads = 2)]
async fn r5_refuse_links_brings_up_no_link_either_way_until_lifted() {
    const METHOD: &str = "r5_refuse_links_brings_up_no_link_either_way_until_lifted";
    let logged = |message: &str| -> Vec<serde_json::Value> {
        config_testkit::logs::lines_for_current_test(module_path!(), METHOD)
            .into_iter()
            .filter(|line| line["@m"] == message)
            .collect()
    };
    const WINDOW: Duration = Duration::from_millis(1_500);
    let patience = crate::host::test_patience(PATIENCE);
    let dir = config_testkit::fs::temp_dir();
    certs_for(dir.path(), &[1, 2]);

    // The dialler refuses.
    let one = side(Spec::node(1, dir.path(), &[2]), true).await;
    let addr = one.net.addr().expect("listening");
    let two = side(
        Spec::node(2, dir.path(), &[1])
            .dialling(1, addr)
            .faulted("refuse-links\n"),
        false,
    )
    .await;
    let early = one.net.wait_up(&[NodeId(2)], WINDOW).await;
    assert!(
        early.is_err(),
        "node 2 refuses links, so it dials none: {early:?}"
    );
    assert_eq!(
        one.net.boot_of(NodeId(2)),
        None,
        "node 1 never heard node 2's Hello"
    );
    let refused_dials: Vec<_> = logged("net_dial_failed")
        .into_iter()
        .filter(|line| {
            line["reason"]
                .as_str()
                .is_some_and(|reason| reason.starts_with("fault refuse-links"))
        })
        .collect();
    assert_eq!(
        refused_dials.len(),
        1,
        "once until its reason changes: {refused_dials:?}"
    );
    assert!(
        logged("net_handshake_refused_by_fault").is_empty(),
        "node 2 dialled nothing, so node 1 refused no accept"
    );
    two.faults.apply("");
    one.net
        .wait_up(&[NodeId(2)], patience)
        .await
        .expect("up once node 2's fault is lifted");
    assert_eq!(
        one.net.boot_of(NodeId(2)),
        Some(BootId(22)),
        "the Hello named node 2's boot"
    );
    drop((one, two));

    // The listener refuses.
    let one = side(
        Spec::node(1, dir.path(), &[2]).faulted("refuse-links\n"),
        true,
    )
    .await;
    let addr = one.net.addr().expect("listening");
    let two = side(Spec::node(2, dir.path(), &[1]).dialling(1, addr), false).await;
    let early = two.net.wait_up(&[NodeId(1)], WINDOW).await;
    assert!(
        early.is_err(),
        "node 1 refuses links, so it answers no Hello: {early:?}"
    );
    assert_eq!(
        two.net.boot_of(NodeId(1)),
        None,
        "node 2 never got node 1's Welcome"
    );
    let refused = logged("net_handshake_refused_by_fault");
    assert!(!refused.is_empty(), "node 1 refused node 2's Hello");
    assert!(
        refused
            .iter()
            .all(|line| line["@l"] == "Information" && line["peer"].is_string()),
        "{refused:?}"
    );
    one.faults.apply("");
    two.net
        .wait_up(&[NodeId(1)], patience)
        .await
        .expect("up once node 1's fault is lifted");
    assert_eq!(
        two.net.boot_of(NodeId(1)),
        Some(BootId(11)),
        "the Welcome named node 1's boot"
    );
}

/// tester-s2 S2-1 F: a handshake that cannot succeed is refused at once, saying why, instead of
/// waiting out `--ready-secs` as "not reachable". Node 1 dialled at node 3's address meets a
/// certificate for another name; an address held by something that does not speak TLS answers
/// garbage. Both name the address and ask whether it is that node of this run.
#[config_log::retcd_test(flavor = "multi_thread", worker_threads = 2)]
async fn a_handshake_that_cannot_succeed_is_refused_naming_the_address() {
    let dir = config_testkit::fs::temp_dir();
    certs_for(dir.path(), &[1, 2, 3]);
    let three = side(Spec::node(3, dir.path(), &[2]), true).await;
    let wrong = three.net.addr().expect("listening");
    let (plain, foreign) = config_testkit::ports::ephemeral_listener().await;
    tokio::spawn(async move {
        use tokio::io::AsyncWriteExt;
        // Held open after the answer: dropping a socket with the hello unread resets it on
        // Windows (os error 10053), and the dialler may see the reset before the garbage.
        let mut held = Vec::new();
        while let Ok((mut socket, _)) = plain.accept().await {
            let _ = socket.write_all(b"HTTP/1.1 400 Bad Request\r\n\r\n").await;
            held.push(socket);
        }
    });
    for (addr, names) in [(wrong, "certificate"), (foreign, "InvalidContentType")] {
        let two = side(Spec::node(2, dir.path(), &[1]).dialling(1, addr), false).await;
        let error = two
            .net
            .wait_up(&[NodeId(1)], PATIENCE)
            .await
            .expect_err("no link");
        assert!(error.contains("node 1: refused"), "{error}");
        assert!(error.contains(names), "says why ({names}): {error}");
        assert!(
            error.contains(&addr.to_string()) && error.contains("node-1 of this run"),
            "names the address and what was expected there: {error}"
        );
    }
    // tester-s2 paper cut: the cause was said twice, `X: X`. Cut: `error_chain` appends every
    // cause again and this goes red.
    let two = side(Spec::node(2, dir.path(), &[1]).dialling(1, foreign), false).await;
    let error = two
        .net
        .wait_up(&[NodeId(1)], PATIENCE)
        .await
        .expect_err("no link");
    assert_eq!(
        error.matches("InvalidContentType").count(),
        1,
        "the cause once: {error}"
    );
}

/// tester-s2 F1c: a port nothing listens on said `connect: transport error: tcp connect error:
/// tcp connect error: ...`, with no address and no node. It now says nothing is listening
/// there, naming the address and the node, once. It is still redialled until the caller's wait
/// ends (A-R273). Integration (~4 s on Windows: the OS answers a closed port late).
#[config_log::retcd_test(flavor = "multi_thread", worker_threads = 2)]
async fn a_port_nothing_listens_on_says_so_naming_the_address_and_node() {
    let dir = config_testkit::fs::temp_dir();
    certs_for(dir.path(), &[1, 2]);
    let (listener, addr) = config_testkit::ports::ephemeral_listener().await;
    drop(listener);
    let two = side(Spec::node(2, dir.path(), &[1]).dialling(1, addr), false).await;
    // The first dial's error lands after ~2-5 s on Windows (a closed loopback port answers
    // only after SYN retries), so wait for it rather than for a fixed time.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    let error = loop {
        if let Some(LinkState::Waiting(Some(error))) = two.net.states().get(&NodeId(1)) {
            break error.clone();
        }
        assert!(tokio::time::Instant::now() < deadline, "no dial error");
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    assert!(
        error.contains(&format!(
            "nothing is listening at {addr} (connection refused); is node-1 of this run"
        )),
        "{error}"
    );
    assert!(!error.contains("tcp connect error"), "{error}");
}

/// Walking the row above by hand: an address whose listener accepts and never answers (rEtcd's
/// plain HTTP health port) left the dial waiting forever, so the pilot waited out `--ready-secs`
/// and said only "not reachable yet". A connect now ends after `CONNECT`, naming the address.
/// Not a refusal: a slow node may answer next time. Integration (~2 s, the connect bound).
#[config_log::retcd_test(flavor = "multi_thread", worker_threads = 2)]
async fn an_address_that_never_answers_the_tls_hello_says_so() {
    let dir = config_testkit::fs::temp_dir();
    certs_for(dir.path(), &[1, 2]);
    let (silent, addr) = config_testkit::ports::ephemeral_listener().await;
    tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((socket, _)) = silent.accept().await {
            held.push(socket);
        }
    });
    let two = side(Spec::node(2, dir.path(), &[1]).dialling(1, addr), false).await;
    let error = two
        .net
        .wait_up(&[NodeId(1)], Duration::from_secs(4))
        .await
        .expect_err("no link");
    assert!(
        error.contains("node 1: not reachable: ")
            && error.contains("no TLS answer")
            && error.contains(&addr.to_string()),
        "{error}"
    );
}

/// A formation config on `dir`: all three nodes, no links, as `rdb_node --form` opens.
fn db_config(dir: &FsPath) -> crate::db::DbConfig {
    crate::db::DbConfig {
        partitions: None,
        ack_floor: true,
        dir: dir.to_path_buf(),
        hold: Vec::new(),
        timeouts: crate::Timeouts::default(),
        dedup_cap: None,
        dedup_retention: None,
        history_keep: None,
        history_budget_bytes: None,
        local: crate::db::ALL_NODES.to_vec(),
        links: None,
        client: crate::db::DEFAULT_CLIENT,
        boot: None,
        storage: crate::StorageOptions::default(),
        failover: None,
        addresses: None,
    }
}

/// One node process of a link row: its links, its `Db` and its boot.
struct NodeProcess {
    net: Arc<Net>,
    db: crate::db::Db,
    boot: BootId,
}

/// Start node `node`'s process on the formed folder `dir`, as `rdb_node` does: the links first
/// (serving on `listener`, linking every node in `addrs` and dialling the lower ones), then
/// its `Db` on its own copy at `next_boot(dir)`.
fn node_process(
    rt: &tokio::runtime::Runtime,
    dir: &FsPath,
    certs_dir: &FsPath,
    store: &Arc<dyn config_core::ConfigStore>,
    node: u32,
    listener: tokio::net::TcpListener,
    addrs: &BTreeMap<NodeId, String>,
) -> NodeProcess {
    let me = NodeId(node);
    let boot = crate::db::next_boot(dir).expect("next boot");
    let links = Links::new();
    let net = {
        let _entered = rt.enter();
        Net::start(
            NetConfig {
                label: Label::Node(me),
                boot,
                tls: certs::load(certs_dir, &Label::Node(me)).expect("certs"),
                peers: addrs.keys().copied().filter(|n| *n != me).collect(),
                dial: NetConfig::dial_lower(me, addrs),
                protocol_version: PROTOCOL_VERSION,
                faults: Faults::new(),
                admin_apps: admin_apps(),
            },
            &links,
            Some(listener),
        )
        .expect("net starts")
    };
    let config = crate::db::DbConfig {
        local: vec![me],
        links: Some(links),
        boot: Some(boot),
        ..db_config(dir)
    };
    let db = rt
        .block_on(crate::db::Db::open(
            config,
            Arc::clone(store),
            rt.handle().clone(),
        ))
        .unwrap_or_else(|e| panic!("node {node}'s process opens: {e}"));
    NodeProcess { net, db, boot }
}

/// #42 caller (rulings A-R251, A-R270), on tester-s2's sequence at 3b676c2: three node
/// processes, each with its own links under mutual TLS. Node 3's process stops; writes go on
/// through node 1 until the owner pauses them for the unheard copy. Node 3's process starts
/// again at a new boot. Node 1's links see a known peer back at another boot, log
/// `peer_rebooted` and post `PeerBooted` to node 1, whose host logs `peer_booted` and, as the
/// record owner whose plan pinned node 3's old boot, re-plans (`rejoin_revoke` ..
/// `rejoin_committed`). Writes then resume, and every write reads back. Cut: no post, so node 1
/// never hears of it and stays paused.
/// Integration (~15 s): a formation, three node opens until ready, the owner's pause, one
/// process restart and the re-plan, real TLS on loopback.
#[config_log::retcd_test]
fn a_restarted_peer_process_is_posted_to_the_owner_as_peer_booted() {
    const METHOD: &str = "a_restarted_peer_process_is_posted_to_the_owner_as_peer_booted";
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("runtime");
    let dir = config_testkit::fs::temp_dir();
    let certs_dir = dir.path().join("certs");
    certs_for(&certs_dir, &[1, 2, 3]);
    let data = dir.path().join("db");
    let store: Arc<dyn config_core::ConfigStore> = Arc::new(config_testkit::MemStore::new());
    let patience = crate::host::test_patience(Duration::from_secs(30));
    {
        let mut formed = rt
            .block_on(crate::db::Db::open(
                db_config(&data),
                Arc::clone(&store),
                rt.handle().clone(),
            ))
            .expect("formation opens");
        formed.wait_ready(patience).expect("formation is ready");
        formed.shutdown();
    }

    let mut listeners: BTreeMap<NodeId, tokio::net::TcpListener> = BTreeMap::new();
    let mut addrs = BTreeMap::new();
    for node in crate::db::ALL_NODES {
        let (listener, addr) = rt.block_on(config_testkit::ports::ephemeral_listener());
        listeners.insert(node, listener);
        addrs.insert(node, addr.to_string());
    }
    let take = |listeners: &mut BTreeMap<NodeId, tokio::net::TcpListener>, n: u32| {
        listeners.remove(&NodeId(n)).expect("a listener")
    };
    let start = |node: u32, listener: tokio::net::TcpListener| {
        node_process(&rt, &data, &certs_dir, &store, node, listener, &addrs)
    };
    // The copies open before the owner heals, so its plan finds them up (A-R165).
    let mut two = start(2, take(&mut listeners, 2));
    let three = start(3, take(&mut listeners, 3));
    let mut one = start(1, take(&mut listeners, 1));
    one.db
        .wait_ready(patience)
        .expect("node 1's process heals and is ready");
    let old = three.boot;
    assert_eq!(one.net.boot_of(NodeId(3)), Some(old), "node 1 links node 3");
    one.db
        .put(b"before", b"1", None)
        .expect("a put with every copy up");

    // Node 3's process stops and starts again at a new boot. Nothing dials node 3 (the higher
    // id dials), so it may listen on a fresh port: its old one can still be held for a moment.
    let NodeProcess {
        net: three_net,
        db: mut three_db,
        ..
    } = three;
    // A-R388: the owner's pause clock starts at `before`, which node 3 stops too soon to make
    // durable, so the away writes have one pause budget (~2 s) from that put. The teardown
    // after node 3's node thread stops (its RocksDB close, the join, its links) took 2.8 s
    // beside load and spent all of it. So the teardown runs aside, and the writes start once
    // node 3's node thread has stopped: node 3 hears nothing from then on.
    let teardown = std::thread::spawn(move || {
        three_db.shutdown();
        drop(three_db);
        drop(three_net);
    });
    let stopped_by = std::time::Instant::now() + patience;
    loop {
        config_log::layer::flush_test_logs();
        let stopped = config_testkit::logs::lines_for_current_test(module_path!(), METHOD)
            .iter()
            .any(|line| line["@m"] == "node_stopped" && line["node"] == 3 && line["boot"] == old.0);
        if stopped {
            break;
        }
        assert!(
            std::time::Instant::now() < stopped_by,
            "node 3's node thread did not stop within {patience:?}"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    // Writes go on with node 3 away until the owner warns that node 3 lags the durable floor
    // (#79 option A: one copy of three away no longer pauses writes; B-R38's pause is gone).
    // A refusal that wrote nothing is sent again under a fresh id.
    let mut landed = 0u32;
    let warned_by = std::time::Instant::now() + patience;
    loop {
        match one.db.put(format!("away-{landed}").as_bytes(), b"1", None) {
            Ok(_) => landed += 1,
            Err(e) if e.error.no_mutation => {}
            Err(e) => panic!("a put with node 3 away, after {landed} landed: {e}"),
        }
        config_log::layer::flush_test_logs();
        let warned = config_testkit::logs::lines_for_current_test(module_path!(), METHOD)
            .iter()
            .any(|line| line["@m"] == "copy_durable_lagging" && line["holder"] == 3);
        if landed >= 1 && warned {
            break;
        }
        assert!(
            std::time::Instant::now() < warned_by,
            "node 1 never warned node 3 lagging: {landed} landed"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    teardown.join().expect("node 3's process stops");
    let (relisten, _) = rt.block_on(config_testkit::ports::ephemeral_listener());
    let mut again = start(3, relisten);
    assert!(
        again.boot > old,
        "a new boot: {:?} after {old:?}",
        again.boot
    );

    let deadline = std::time::Instant::now() + patience;
    let wanted = |line: &serde_json::Value| {
        let m = line["@m"].as_str().unwrap_or_default();
        (m == "peer_rebooted" && line["node"] == 3 && line["told"] == "[1]")
            || (m == "peer_booted" && line["node"] == 1 && line["peer"] == 3)
            || (m == "rejoin_revoke" && line["node"] == 1)
            || (m == "rejoin_committed" && line["node"] == 1)
    };
    let seen = loop {
        config_log::layer::flush_test_logs();
        let lines: Vec<serde_json::Value> =
            config_testkit::logs::lines_for_current_test(module_path!(), METHOD)
                .into_iter()
                .filter(|line| wanted(line))
                .collect();
        let has = |m: &str| lines.iter().any(|line| line["@m"] == m);
        if [
            "peer_rebooted",
            "peer_booted",
            "rejoin_revoke",
            "rejoin_committed",
        ]
        .iter()
        .all(|m| has(m))
        {
            break lines;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "node 1 did not hear node 3's new boot within {patience:?}: {lines:?}"
        );
        std::thread::sleep(Duration::from_millis(50));
    };
    let rebooted = seen
        .iter()
        .find(|line| line["@m"] == "peer_rebooted")
        .expect("peer_rebooted");
    assert_eq!(rebooted["old"], old.0, "{rebooted}");
    assert_eq!(rebooted["boot"], again.boot.0, "{rebooted}");

    // Node 3 rejoined as a shadow, and the owner re-plans it regular once it caught up: a
    // second commit, fenced while it runs. A call inside it gets that window's documented
    // answers, not a resume: `LEASE_EXPIRED` (gate run 2026-10-26: `shadow_promote`, then
    // `read before` refused 12 ms later), `UNAVAILABLE` "not yet marked activated", or a put
    // denied `GenerationChanged` that answers `UNKNOWN_OUTCOME` at its deadline. 7 of 36
    // under load. Wait for that commit to finish before writing or reading, as m10_r394_e2
    // does.
    let promoted_by = std::time::Instant::now() + patience;
    loop {
        let owner = one
            .db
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
            std::time::Instant::now() < promoted_by,
            "node 3 never re-planned regular, or node 1 never served after: pinned {:?}, \
             fence {:?}, admits {:?}",
            owner.pinned,
            owner.fence,
            owner.admits
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    // Node 3 rejoined: writes resume on every copy, and nothing written before is lost.
    let resumed_by = std::time::Instant::now() + patience;
    loop {
        match one.db.put(b"after", b"2", None) {
            Ok(_) => break,
            Err(e)
                if e.error.name() == "PROTECTION_PAUSED"
                    && std::time::Instant::now() < resumed_by =>
            {
                std::thread::sleep(Duration::from_millis(100));
            }
            Err(e) => panic!("writes did not resume after node 3 rejoined: {e}"),
        }
    }
    // A rejoin, not a give-up (A-R278): no catch-up was refused and no re-plan abandoned.
    config_log::layer::flush_test_logs();
    let gave_up: Vec<serde_json::Value> =
        config_testkit::logs::lines_for_current_test(module_path!(), METHOD)
            .into_iter()
            .filter(|line| line["@m"] == "rejoin_abandoned" || line["@m"] == "catch_up_refused")
            .collect();
    assert!(gave_up.is_empty(), "{gave_up:?}");
    let last = format!("away-{}", landed - 1);
    for key in ["before", "away-0", last.as_str(), "after"] {
        let got = one
            .db
            .get(key.as_bytes())
            .unwrap_or_else(|e| panic!("read {key}: {e}"));
        assert!(got.value.is_some(), "{key} reads back");
    }

    again.db.shutdown();
    one.db.shutdown();
    two.db.shutdown();
}

/// M11 T12 over processes (lead ruling on dev-a's open item 1): `admin rebuild 4` from an app
/// with no node of its own (`rdb_dev --nodes`, as `lr rebuild 4` runs it) reaches the owner in
/// its own process, and the owner notes spare node 4 for the free slot. Nodes 1 and 2 serve
/// with node 3 never started, so the owner's commit pins two copies; node 4 runs as a spare.
/// The app's rebuild answers that node 4 is noted; node 4's process restarts, as lr does, and
/// the owner pins it as a shadow and then regular: nodes 1, 2 and 4, and a put lands. Cut: the
/// app answers mode A from the owner's status look and asks the owner nothing (the route #65
/// had), red: node 4 is never pinned.
/// Integration (~10 s): a formation, three node opens, the app's open, one process restart,
/// the re-add's re-plan and the shadow's promote, real TLS on loopback.
#[config_log::retcd_test]
fn m11_t12_c_a_rebuild_onto_a_spare_reaches_the_owner_in_another_process() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("runtime");
    let dir = config_testkit::fs::temp_dir();
    let certs_dir = dir.path().join("certs");
    let app_label = Label::App("admin".to_owned());
    let mut labels: Vec<Label> = (1..=4).map(|n| Label::Node(NodeId(n))).collect();
    labels.push(app_label.clone());
    certs::generate(&certs_dir, &labels).expect("certs generate");
    let data = dir.path().join("db");
    let store: Arc<dyn config_core::ConfigStore> = Arc::new(config_testkit::MemStore::new());
    let patience = crate::host::test_patience(Duration::from_secs(30));
    {
        let mut formed = rt
            .block_on(crate::db::Db::open(
                db_config(&data),
                Arc::clone(&store),
                rt.handle().clone(),
            ))
            .expect("formation opens");
        formed.wait_ready(patience).expect("formation is ready");
        formed.shutdown();
    }

    const PEERS: [u32; 4] = [1, 2, 3, 4];
    let mut listeners: BTreeMap<NodeId, tokio::net::TcpListener> = BTreeMap::new();
    let mut addrs = BTreeMap::new();
    for node in PEERS {
        let (listener, addr) = rt.block_on(config_testkit::ports::ephemeral_listener());
        listeners.insert(NodeId(node), listener);
        addrs.insert(NodeId(node), addr.to_string());
    }
    let start = |node: u32, listener: tokio::net::TcpListener| {
        node_process(&rt, &data, &certs_dir, &store, node, listener, &addrs)
    };
    // The copies open before the owner heals, so its plan finds them up (A-R165).
    let mut four = start(4, listeners.remove(&NodeId(4)).expect("a listener"));
    let mut three = start(3, listeners.remove(&NodeId(3)).expect("a listener"));
    let mut two = start(2, listeners.remove(&NodeId(2)).expect("a listener"));
    let mut one = start(1, listeners.remove(&NodeId(1)).expect("a listener"));
    one.db
        .wait_ready(patience)
        .expect("node 1's process heals and is ready");
    // Node 3's process stops for good; a write finds it gone and the owner drops it about
    // `PEER_DROP_AFTER_MILLIS` later, leaving two copies pinned.
    three.db.shutdown();
    drop(three);
    let owner_pins = |one: &NodeProcess| -> Vec<(u32, rdb_core::contracts::ids::ReplicaRole)> {
        one.db
            .node_status()
            .into_iter()
            .find(|status| status.node == NodeId(1))
            .map(|status| {
                status
                    .pinned
                    .iter()
                    .map(|member| (member.node.0, member.role))
                    .collect()
            })
            .unwrap_or_default()
    };
    // #79 option A: one copy of three away no longer pauses writes, so puts go on until the
    // lagging clock drops node 3. A refusal that wrote nothing (the drop's re-plan: a pause,
    // a lapsed lease, or an unactivated generation) is sent again under a fresh id.
    let pinned_by = std::time::Instant::now() + patience;
    let mut landed = 0u32;
    while owner_pins(&one).len() != 2 {
        match one.db.put(format!("away-{landed}").as_bytes(), b"1", None) {
            Ok(_) => landed += 1,
            Err(e) if e.error.no_mutation => {}
            Err(e) => panic!("a put with node 3 away, after {landed} landed: {e}"),
        }
        assert!(
            std::time::Instant::now() < pinned_by,
            "node 1 did not pin two copies with node 3 down after {landed} puts: {:?}",
            owner_pins(&one)
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    assert!(landed >= 1, "no put landed with node 3 away");

    let app_links = Links::new();
    let app_net = {
        let _entered = rt.enter();
        Net::start(
            NetConfig {
                label: app_label.clone(),
                boot: BootId(0),
                tls: certs::load(&certs_dir, &app_label).expect("app certs"),
                peers: PEERS.iter().map(|n| NodeId(*n)).collect(),
                dial: addrs.clone(),
                protocol_version: PROTOCOL_VERSION,
                faults: Faults::new(),
                admin_apps: BTreeSet::new(),
            },
            &app_links,
            None,
        )
        .expect("the app's net starts")
    };
    let up: Vec<NodeId> = [1, 2, 4].map(NodeId).to_vec();
    rt.block_on(app_net.wait_up(&up, patience))
        .expect("the app links nodes 1, 2 and 4");
    let app_dir = config_testkit::fs::temp_dir();
    let mut app = rt
        .block_on(crate::db::Db::open(
            crate::db::DbConfig {
                local: Vec::new(),
                links: Some(app_links),
                client: ClientId(9),
                ..db_config(app_dir.path())
            },
            Arc::clone(&store),
            rt.handle().clone(),
        ))
        .expect("the app-only open");
    let line = app
        .rebuild(NodeId(4), false)
        .expect("rebuild 4 onto the spare");

    // As `lr rebuild 4` does: node 4's process stops and starts again on its own folder.
    four.db.shutdown();
    drop(four);
    let (relisten, _) = rt.block_on(config_testkit::ports::ephemeral_listener());
    let mut four = start(4, relisten);
    let regular_by = std::time::Instant::now() + patience;
    loop {
        let pins = owner_pins(&one);
        let nodes: Vec<u32> = pins.iter().map(|(node, _)| *node).collect();
        let four_regular =
            pins.contains(&(4, rdb_core::contracts::ids::ReplicaRole::RegularSecondary));
        if four_regular {
            assert_eq!(nodes, vec![1, 2, 4], "{pins:?}");
            break;
        }
        assert!(
            std::time::Instant::now() < regular_by,
            "node 4 was not pinned regular within {patience:?}: {pins:?}"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    one.db
        .wait_ready(patience)
        .expect("node 1 serves with node 4 regular");
    one.db
        .put(b"after", b"1", None)
        .expect("a put with node 4 regular");
    assert!(line.contains("node 4 is not pinned"), "{line}");

    app.shutdown();
    drop(app_net);
    four.db.shutdown();
    two.db.shutdown();
    one.db.shutdown();
}

/// A-R313, the hang in the row above (L5-3, killed at 900 s): node 2 dialled node 1 while node
/// 1's `Db` was still opening, gave up after `HANDSHAKE` and dialled again, so node 1 held two
/// handshakes from node 2 waiting on `serving`. Both went on once node 1 registered, and the
/// second link replaced the first while it was still live. `install` closed the old link while
/// it held the routes lock, `close` locked it again on the same thread, and that runtime worker
/// never came back: the reopen's heal waited on `boot_of` behind it, `wait_ready` timed out,
/// and the runtime's drop waited for the worker for ever. Now the old link is closed after the
/// lock is let go: the new link is the route, the old one is gone with its waiters, and the
/// routes answer. Cut: close under the lock, and the install never returns (red at `PATIENCE`,
/// not a hang). Unit (~1 ms): no sockets, no TLS.
#[config_log::retcd_test]
fn a_link_that_replaces_a_live_one_comes_up_and_the_routes_still_answer() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("runtime");
    let shared = Arc::new(super::Shared {
        label: Label::Node(NodeId(1)),
        admin_apps: admin_apps(),
        boot: BootId(11),
        protocol_version: PROTOCOL_VERSION,
        faults: Faults::new(),
        links: std::sync::Weak::new(),
        clock: crate::clock::HostClock::start(),
        routes: std::sync::Mutex::new(BTreeMap::from([(
            NodeId(2),
            super::Route {
                conn: None,
                queue: std::collections::VecDeque::new(),
                boot: None,
                refused: None,
                last_error: None,
            },
        )])),
        members: std::sync::Mutex::new(BTreeSet::from([NodeId(1), NodeId(2)])),
        members_revision: std::sync::atomic::AtomicU64::new(0),
        conns: std::sync::Mutex::new(BTreeMap::new()),
        next_conn: std::sync::atomic::AtomicU64::new(0),
        rt: rt.handle().clone(),
        span: tracing::Span::current(),
        on_boot: std::sync::Mutex::new(None),
        link_tasks: std::sync::Mutex::new(Some(Vec::new())),
        stop: tokio::sync::watch::channel(false).0,
        between_conn_and_route: std::sync::Mutex::new(None),
    });
    let boot = BootId(22);
    let (first_tx, _first_out) = tokio::sync::mpsc::unbounded_channel();
    let first = super::new_conn(&shared, Label::Node(NodeId(2)), first_tx)
        .expect("recorded: no shutdown ran");
    super::install(&shared, NodeId(2), &first, boot);
    let (waiter, answer) = mpsc::channel();
    super::lock(&first.pending).insert(1, super::Waiter::Status(waiter, None));

    // The second handshake, still live beside the first. On its own thread, so a lock that is
    // never let go fails the row at `PATIENCE` instead of hanging it.
    let (second_tx, _second_out) = tokio::sync::mpsc::unbounded_channel();
    let second = super::new_conn(&shared, Label::Node(NodeId(2)), second_tx)
        .expect("recorded: no shutdown ran");
    let (done, installed) = mpsc::channel();
    {
        let shared = Arc::clone(&shared);
        let second = Arc::clone(&second);
        let span = tracing::Span::current();
        std::thread::spawn(move || {
            let _entered = span.enter();
            super::install(&shared, NodeId(2), &second, boot);
            let routed = super::lock(&shared.routes)[&NodeId(2)]
                .conn
                .as_ref()
                .map(|conn| conn.id);
            let _ = done.send(routed);
        });
    }
    let routed = installed.recv_timeout(PATIENCE).unwrap_or_else(|_| {
        panic!("replacing a live link did not return within {PATIENCE:?}: the routes lock is held")
    });
    assert_eq!(routed, Some(second.id), "the newer link is node 2's route");
    let conns: Vec<u64> = super::lock(&shared.conns).keys().copied().collect();
    assert_eq!(conns, vec![second.id], "the replaced link is gone");
    assert!(
        matches!(
            answer.recv_timeout(Duration::ZERO),
            Err(mpsc::RecvTimeoutError::Disconnected)
        ),
        "a call waiting on the replaced link is let go, not left waiting"
    );
}

/// Close window (S3 acceptance finding 2): a call reaches `Net::send` while its link is closing,
/// after `close` let go the waiters it found and before the route stopped naming the link. The
/// call must be let go at once. It was left waiting on a dead link for the whole put timeout,
/// which `Db::send` answers `UNKNOWN_OUTCOME`. Unit: no sockets; red only at the put timeout.
#[config_log::retcd_test]
fn a_call_that_reaches_send_while_its_link_closes_is_let_go_at_once() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("runtime");
    let shared = Arc::new(super::Shared {
        label: Label::App("app".to_owned()),
        clock: crate::clock::HostClock::start(),
        admin_apps: admin_apps(),
        boot: BootId(0),
        protocol_version: PROTOCOL_VERSION,
        faults: Faults::new(),
        links: std::sync::Weak::new(),
        routes: std::sync::Mutex::new(BTreeMap::from([(
            NodeId(2),
            super::Route {
                conn: None,
                queue: std::collections::VecDeque::new(),
                boot: None,
                refused: None,
                last_error: None,
            },
        )])),
        members: std::sync::Mutex::new(BTreeSet::from([NodeId(1), NodeId(2)])),
        members_revision: std::sync::atomic::AtomicU64::new(0),
        conns: std::sync::Mutex::new(BTreeMap::new()),
        next_conn: std::sync::atomic::AtomicU64::new(0),
        rt: rt.handle().clone(),
        span: tracing::Span::current(),
        on_boot: std::sync::Mutex::new(None),
        link_tasks: std::sync::Mutex::new(Some(Vec::new())),
        stop: tokio::sync::watch::channel(false).0,
        between_conn_and_route: std::sync::Mutex::new(None),
    });
    let net = Arc::new(Net {
        shared: Arc::clone(&shared),
        tasks: std::sync::Mutex::new(Vec::new()),
        addr: None,
    });
    let (tx, _out) = tokio::sync::mpsc::unbounded_channel();
    let conn =
        super::new_conn(&shared, Label::Node(NodeId(2)), tx).expect("recorded: no shutdown ran");
    super::install(&shared, NodeId(2), &conn, BootId(22));

    let (reply, answer) = mpsc::channel();
    let (sent_tx, sent) = mpsc::channel();
    let call = Msg::Client(Client {
        partition: PartitionId(1),
        call: calls().remove(0),
        reply,
    });
    let in_the_window = Arc::clone(&net);
    *super::lock(&conn.between_close_halves) = Some(Box::new(move || {
        let _ = sent_tx.send(in_the_window.send(NodeId(2), call));
    }));
    super::close(&shared, &conn, "the peer was killed");
    let sent = sent
        .recv_timeout(Duration::ZERO)
        .expect("the call was made");

    let started = std::time::Instant::now();
    let waited = answer.recv_timeout(crate::db::Timeouts::default().put);
    assert!(
        matches!(waited, Err(mpsc::RecvTimeoutError::Disconnected)),
        "sent {sent:?}; after {:?} the caller had {waited:?}: its waiter sits on a closed link",
        started.elapsed()
    );
}

/// A handshake from node 2's certificate that this row holds open, as a dialler that has not
/// given up yet would; dropping both halves abandons it, as a dialler past `HANDSHAKE` has.
async fn handshake_as_node_2(
    certs: &FsPath,
    addr: std::net::SocketAddr,
) -> (
    tokio::sync::mpsc::UnboundedSender<super::pb::Envelope>,
    tonic::Streaming<super::pb::Envelope>,
) {
    let tls = certs::load(certs, &Label::Node(NodeId(2))).expect("certs");
    let channel = tonic::transport::Endpoint::from_shared(format!("https://{addr}"))
        .expect("endpoint")
        .tls_config(tls.client_tls_config_for(&certs::node_domain(NodeId(1))))
        .expect("tls")
        .connect()
        .await
        .expect("connects");
    let mut client = super::pb::rdb_net_client::RdbNetClient::new(channel);
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    let hello = Frame::Hello(wire::Hello {
        protocol_version: PROTOCOL_VERSION,
        label: Label::Node(NodeId(2)),
        boot: BootId(22),
    });
    tx.send(super::envelope(&hello)).expect("hello");
    let inbound = client
        .link(tonic::Request::new(
            tokio_stream::wrappers::UnboundedReceiverStream::new(rx),
        ))
        .await
        .expect("link")
        .into_inner();
    (tx, inbound)
}

/// 13f: a peer that passes the handshake and then says nothing, with no FIN, has its link
/// closed about 5 s after link-up: `net_link_down` with the clock echo as its reason. Cut:
/// never return on silence, and no `net_link_down` comes within `PATIENCE * 3`.
/// Integration (~5 s): the silence is the row's subject.
#[config_log::retcd_test(flavor = "multi_thread", worker_threads = 2)]
async fn row_13f_a_silent_peer_with_no_fin_is_closed_after_about_five_seconds() {
    const METHOD: &str = "row_13f_a_silent_peer_with_no_fin_is_closed_after_about_five_seconds";
    let dir = config_testkit::fs::temp_dir();
    certs_for(dir.path(), &[1, 2]);
    let one = side(Spec::node(1, dir.path(), &[2]), true).await;
    let addr = one.net.addr().expect("listening");
    let began = std::time::Instant::now();
    let silent = handshake_as_node_2(dir.path(), addr).await;
    let down = loop {
        let lines = config_testkit::logs::lines_for_current_test(module_path!(), METHOD);
        if let Some(line) = lines.iter().find(|line| line["@m"] == "net_link_down") {
            break line.clone();
        }
        assert!(
            began.elapsed() < PATIENCE * 3,
            "no net_link_down within {:?}",
            PATIENCE * 3
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    let waited = began.elapsed();
    assert!(
        down["reason"]
            .as_str()
            .unwrap_or_default()
            .contains("no clock echo"),
        "{down}"
    );
    assert!(
        waited >= Duration::from_secs(4),
        "closed after {waited:?}, before the silence could be 5 s"
    );
    drop(silent);
}

/// 13f's other side: a link held on both ends is delayed, not silent. The clock probes and
/// echoes pass outside the hold, so both ends keep hearing each other; it outlives
/// `PROBE_SILENCE` and no `net_link_down` comes. Cut: send the probe through the hold
/// (`conn.out`), red on the closed link.
/// Integration (~6 s): the wait past the silence limit is the row's subject.
#[config_log::retcd_test(flavor = "multi_thread", worker_threads = 2)]
async fn row_13f_a_link_held_on_both_ends_outlives_the_silence_limit() {
    const METHOD: &str = "row_13f_a_link_held_on_both_ends_outlives_the_silence_limit";
    let dir = config_testkit::fs::temp_dir();
    certs_for(dir.path(), &[1, 2]);
    let one = side(Spec::node(1, dir.path(), &[2]), true).await;
    let addr = one.net.addr().expect("listening");
    let two = side(Spec::node(2, dir.path(), &[1]).dialling(1, addr), false).await;
    one.net
        .wait_up(&[NodeId(2)], PATIENCE)
        .await
        .expect("the link comes up");
    one.faults.apply("hold 2\n");
    two.faults.apply("hold 1\n");
    tokio::time::sleep(super::PROBE_SILENCE + Duration::from_secs(1)).await;
    let closed: Vec<_> = config_testkit::logs::lines_for_current_test(module_path!(), METHOD)
        .into_iter()
        .filter(|line| line["@m"] == "net_link_down")
        .collect();
    assert!(closed.is_empty(), "a hold is a delay: {closed:?}");
}

/// #107 slice 2b manual walk: `mute` holds a link down, as a stopped process does. Node 2 dials
/// node 1. Once node `muted` goes mute, the link closes on silence (`PROBE_SILENCE`), and it
/// then stays down for longer than the shortest `unreachable_drop_after` a node accepts
/// ([`crate::host::MIN_UNREACHABLE_DROP_AFTER_MILLIS`]), so the owner's unreachable clock can
/// fire. Both ends: a muted dialler (2) dials nobody, and a muted listener (1) answers no
/// handshake. Before the fix the handshake ran while muted and the link was back in ~100 ms.
/// Cuts: drop the dial loop's `unmuted` wait, red (case 2); answer a hello while muted, red
/// (case 1).
/// Integration (~9 s): the silence limit, then the watch; the two cases run at once.
#[config_log::retcd_test(flavor = "multi_thread", worker_threads = 2)]
async fn issue107_a_muted_node_keeps_its_link_down_past_the_drop_clock() {
    async fn case(muted: u32) {
        let dir = config_testkit::fs::temp_dir();
        certs_for(dir.path(), &[1, 2]);
        let one = side(Spec::node(1, dir.path(), &[2]), true).await;
        let addr = one.net.addr().expect("listening");
        let two = side(Spec::node(2, dir.path(), &[1]).dialling(1, addr), false).await;
        one.net
            .wait_up(&[NodeId(2)], PATIENCE)
            .await
            .expect("the link comes up");
        // The side that is not muted watches the link, as the owner's drop clock does.
        let (silent, watcher, peer) = if muted == 1 {
            (&one, &two, NodeId(1))
        } else {
            (&two, &one, NodeId(2))
        };
        silent.faults.apply("mute\n");
        let up = |side: &Side| matches!(side.net.states().get(&peer), Some(LinkState::Up(_)));
        let patience = crate::host::test_patience(super::PROBE_SILENCE + PATIENCE);
        let deadline = tokio::time::Instant::now() + patience;
        while up(watcher) {
            assert!(
                tokio::time::Instant::now() < deadline,
                "node {muted} muted: the link never closed within {patience:?}"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let hold = Duration::from_millis(crate::host::MIN_UNREACHABLE_DROP_AFTER_MILLIS + 500);
        let until = tokio::time::Instant::now() + hold;
        while tokio::time::Instant::now() < until {
            assert!(
                !up(watcher),
                "node {muted} muted: the link came back up while muted"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        silent.faults.apply("");
        watcher
            .net
            .wait_up(&[peer], crate::host::test_patience(PATIENCE))
            .await
            .expect("the link comes back once the mute lifts");
    }
    tokio::join!(case(1), case(2));
}

/// PR #103 review: a hold on one end only, longer than `PROBE_SILENCE`, is still a delay. Node
/// 1 holds node 2; node 2 holds nothing, so its silence timer runs. An `Inspect` node 2 sends
/// waits in node 1's hold past the silence limit, is delivered when the hold lifts, and is
/// answered: the link never closed. Cut: answer a probe only through the hold, red: node 2
/// closes the link after ~5 s and the `Inspect` is lost with it.
/// Integration (~7 s): the wait past the silence limit is the row's subject.
#[config_log::retcd_test(flavor = "multi_thread", worker_threads = 2)]
async fn a_link_held_on_one_end_past_the_silence_limit_delivers_what_it_held() {
    const METHOD: &str = "a_link_held_on_one_end_past_the_silence_limit_delivers_what_it_held";
    let dir = config_testkit::fs::temp_dir();
    certs_for(dir.path(), &[1, 2]);
    let one = side(Spec::node(1, dir.path(), &[2]), true).await;
    let addr = one.net.addr().expect("listening");
    let two = side(Spec::node(2, dir.path(), &[1]).dialling(1, addr), false).await;
    one.net
        .wait_up(&[NodeId(2)], PATIENCE)
        .await
        .expect("the link comes up");
    two.net
        .wait_up(&[NodeId(1)], PATIENCE)
        .await
        .expect("the link comes up");
    one.faults.apply("hold 2\n");
    let (inspect, inspected) = mpsc::channel();
    two.links
        .post(
            NodeId(1),
            Msg::Inspect {
                partition: PartitionId(1),
                reply: inspect,
            },
        )
        .expect("posted");
    tokio::time::sleep(super::PROBE_SILENCE + Duration::from_secs(1)).await;
    one.faults.apply("");
    let mail = one.mail;
    let host = tokio::task::spawn_blocking(move || loop {
        match mail
            .recv_timeout(PATIENCE)
            .expect("the held Inspect arrives")
        {
            Msg::InspectPeer { peer, reply, .. } => {
                assert_eq!(peer, NodeId(2));
                reply.send(status()).expect("caller waits");
                return;
            }
            _ => continue,
        }
    });
    let answered = tokio::task::spawn_blocking(move || inspected.recv_timeout(PATIENCE))
        .await
        .expect("join");
    host.await.expect("host");
    assert!(
        answered.is_ok(),
        "the held Inspect was answered: {answered:?}"
    );
    let closed: Vec<_> = config_testkit::logs::lines_for_current_test(module_path!(), METHOD)
        .into_iter()
        .filter(|line| line["@m"] == "net_link_down")
        .collect();
    assert!(closed.is_empty(), "a hold is a delay: {closed:?}");
}

/// PR #103 review: an echo for a probe never sent (a future id) or already echoed (a duplicate)
/// is not a round. It neither refreshes the link's liveness nor changes a verdict, and a valid
/// echo after them is still taken. Cut: drop the id check in `Frame::ClockEcho`, red on the
/// Breach the duplicate would record. Unit: no sockets.
#[config_log::retcd_test]
fn a_future_or_duplicate_clock_echo_is_not_a_round() {
    use rdb_core::contracts::time::Tick;
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("runtime");
    let clock = crate::clock::HostClock::guarded(0);
    let guard = clock.guard().expect("a guard");
    guard.attach(3);
    let shared = Arc::new(super::Shared {
        label: Label::Node(NodeId(1)),
        clock,
        admin_apps: admin_apps(),
        boot: BootId(1),
        protocol_version: PROTOCOL_VERSION,
        faults: Faults::new(),
        links: std::sync::Weak::new(),
        routes: std::sync::Mutex::new(BTreeMap::new()),
        members: std::sync::Mutex::new(BTreeSet::from([NodeId(1), NodeId(2)])),
        members_revision: std::sync::atomic::AtomicU64::new(0),
        conns: std::sync::Mutex::new(BTreeMap::new()),
        next_conn: std::sync::atomic::AtomicU64::new(0),
        rt: rt.handle().clone(),
        span: tracing::Span::current(),
        on_boot: std::sync::Mutex::new(None),
        link_tasks: std::sync::Mutex::new(Some(Vec::new())),
        stop: tokio::sync::watch::channel(false).0,
        between_conn_and_route: std::sync::Mutex::new(None),
    });
    let (tx, _out) = tokio::sync::mpsc::unbounded_channel();
    let conn =
        super::new_conn(&shared, Label::Node(NodeId(2)), tx).expect("recorded: no shutdown ran");
    let long_ago = std::time::Instant::now()
        .checked_sub(Duration::from_secs(3))
        .expect("an instant 3 s back");
    let answered_at = || *super::lock(&conn.answered_at);
    *super::lock(&conn.answered_at) = long_ago;
    let echo = |id: u64, offset_ms: u64| {
        let sent = shared.clock.now();
        Frame::ClockEcho {
            id,
            sent,
            at: Tick(sent.0 + offset_ms),
        }
    };
    let agree = Some(crate::clock::Verdict::Agree);

    // Probe 1 is out and echoed, agreeing.
    conn.probe_sent
        .store(1, std::sync::atomic::Ordering::Relaxed);
    super::handle(&shared, &conn, echo(1, 0), None, None).expect("handled");
    assert_eq!(guard.verdict_of(NodeId(2)), agree);
    assert!(answered_at() > long_ago, "a matched echo is liveness");

    // Its duplicate, 5 s ahead, and an echo of probe 2, never sent: neither counts.
    *super::lock(&conn.answered_at) = long_ago;
    super::handle(&shared, &conn, echo(1, 5_000), None, None).expect("handled");
    super::handle(&shared, &conn, echo(2, 5_000), None, None).expect("handled");
    assert_eq!(guard.verdict_of(NodeId(2)), agree, "no Breach recorded");
    assert_eq!(answered_at(), long_ago, "no liveness either");

    // Probe 2 goes out; its echo is a round again.
    conn.probe_sent
        .store(2, std::sync::atomic::Ordering::Relaxed);
    super::handle(&shared, &conn, echo(2, 5_000), None, None).expect("handled");
    assert_eq!(
        guard.verdict_of(NodeId(2)),
        Some(crate::clock::Verdict::Breach)
    );
    assert!(answered_at() > long_ago);
}

/// The id of the link node `net` routes node 2 by, read on a thread of its own so a lock that
/// is never let go fails the row instead of hanging it.
fn route_to_2(net: &Arc<Net>) -> Option<u64> {
    let net = Arc::clone(net);
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        let id = super::lock(&net.shared.routes)[&NodeId(2)]
            .conn
            .as_ref()
            .map(|conn| conn.id);
        let _ = tx.send(id);
    });
    rx.recv_timeout(PATIENCE)
        .expect("the routes answer within PATIENCE")
}

/// Poll `route_to_2(net)` until `wanted` holds or `PATIENCE` passes.
fn until_route(net: &Arc<Net>, what: &str, wanted: impl Fn(Option<u64>) -> bool) -> Option<u64> {
    let deadline = std::time::Instant::now() + PATIENCE;
    loop {
        let id = route_to_2(net);
        if wanted(id) {
            return id;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "{what} within {PATIENCE:?}: node 1 routes node 2 by {id:?}"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// A-R320, both install orders of an abandoned handshake beside node 2's live dial (see
/// [`a_link_that_replaces_a_live_one_comes_up_and_the_routes_still_answer`]). Whichever installs
/// second, nodes 1 and 2 end with one live link and a route both ways: a message crosses each
/// way within `PATIENCE`.
fn an_abandoned_handshake_beside_a_live_link_leaves_routes_both_ways(abandoned_first: bool) {
    let runtime = Bounded(Some(
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .expect("runtime"),
    ));
    let rt = runtime.0.as_ref().expect("runtime");
    let dir = config_testkit::fs::temp_dir();
    certs_for(dir.path(), &[1, 2]);
    let one = rt.block_on(side(Spec::node(1, dir.path(), &[2]), true));
    let addr = one.net.addr().expect("listening");
    let dial_2 = || {
        rt.block_on(side(
            Spec::node(2, dir.path(), &[1]).dialling(1, addr),
            false,
        ))
    };
    let two = if abandoned_first {
        let abandoned = rt.block_on(handshake_as_node_2(dir.path(), addr));
        let first = until_route(&one.net, "the held handshake installs", |id| id.is_some());
        let two = dial_2();
        until_route(&one.net, "node 2's dial replaces it", |id| {
            id.is_some_and(|id| id != first.expect("installed"))
        });
        drop(abandoned);
        two
    } else {
        let two = dial_2();
        let live = until_route(&one.net, "node 2's dial installs", |id| id.is_some());
        let abandoned = rt.block_on(handshake_as_node_2(dir.path(), addr));
        // Node 1 numbers links as it accepts them, and the held handshake is the only one it
        // accepts while node 2's live link is up, so it takes the next id. Node 2 dials again
        // about 100 ms after its link is replaced, so a slow poll can first see that redial.
        // Waiting for the first id seen after `live` to go away then waits on the good link for
        // ever (A-R356: 5 of 100 under load, `routes node 2 by Some(3)`).
        let abandoned_id = live.expect("installed") + 1;
        until_route(&one.net, "the held handshake replaces it", |id| id != live);
        drop(abandoned);
        until_route(&one.net, "node 1 has a live route to node 2 again", |id| {
            id.is_some_and(|id| id != abandoned_id)
        });
        two
    };

    let ask = || Msg::Restore {
        partition: PartitionId(1),
        seed: seed(),
    };
    one.links.send(NodeId(1), NodeId(2), ask()).expect("sent");
    let got = two
        .mail
        .recv_timeout(PATIENCE)
        .expect("node 1 reaches node 2: it has a route to node 2 again");
    assert_eq!(format!("{got:?}"), format!("{:?}", ask()));
    two.links.send(NodeId(2), NodeId(1), ask()).expect("sent");
    let got = one
        .mail
        .recv_timeout(PATIENCE)
        .expect("node 2 reaches node 1");
    assert_eq!(format!("{got:?}"), format!("{:?}", ask()));
}

/// A runtime that, dropped, waits at most a second for its workers: one a cut leaves stuck on
/// a lock must fail the row, not hang it, panicking or not.
struct Bounded(Option<tokio::runtime::Runtime>);

impl Drop for Bounded {
    fn drop(&mut self) {
        if let Some(rt) = self.0.take() {
            rt.shutdown_timeout(Duration::from_secs(1));
        }
    }
}

/// The held handshake installs first and node 2's dial replaces it. Cut: close a replaced link
/// under the routes lock (before 27620de), and the routes never answer again.
/// Integration (~0.1 s: real TLS on loopback).
#[config_log::retcd_test]
fn an_abandoned_handshake_installed_first_leaves_routes_both_ways() {
    an_abandoned_handshake_beside_a_live_link_leaves_routes_both_ways(true);
}

/// L5-3's order: the abandoned handshake installs second and replaces node 2's live link.
/// Closing the live link ends its stream, so node 2 dials again and node 1 gets a route back.
/// Cut: close only forgets the link, node 2 still holds it up and never dials, and node 1's
/// message to node 2 waits for ever. Integration (~0.1 s: real TLS on loopback).
#[config_log::retcd_test]
fn an_abandoned_handshake_installed_second_leaves_routes_both_ways() {
    an_abandoned_handshake_beside_a_live_link_leaves_routes_both_ways(false);
}

/// A node's accepted socket has Nagle off, or a write of 16 KiB or more waits on the peer's
/// delayed ACK. Read back from the stream `Net::start` serves: the option is per socket and a
/// peer cannot see it, which is why this is not a row over a link.
#[config_log::retcd_test]
async fn an_accepted_socket_has_nodelay_set() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("listener address");
    let mut accepted = std::pin::pin!(super::accepted_streams(listener));

    let _client = tokio::net::TcpStream::connect(addr).await.expect("connect");

    let socket = tokio_stream::StreamExt::next(&mut accepted)
        .await
        .expect("a socket")
        .expect("accepted");
    assert!(
        socket.nodelay().expect("read the option"),
        "Nagle is still on"
    );
}

/// Issue #61 S2 (PR-A A8a): every snapshot message crosses the wire field for field, in its own
/// kind, and the refusal carries each reason, `tail_held` included though A8a never sends it, so
/// A8b changes no wire shape. Cut: a kind not appended last moves an index, red in `across`.
/// Unit.
#[test]
fn t61_snapshot_wire_round_trip() {
    let to = NodeId(2);
    let reasons = [
        SnapshotRefusal::NotAdopted,
        SnapshotRefusal::NotPrimary,
        SnapshotRefusal::NotAhead,
        SnapshotRefusal::BadBarrier,
        SnapshotRefusal::TailHeld,
        SnapshotRefusal::Chain,
        SnapshotRefusal::Install,
        SnapshotRefusal::InstallRetryable,
    ];
    let mut kinds = BTreeSet::new();
    for reason in reasons {
        for msg in snapshot_msgs(reason) {
            let before = format!("{msg:?}");
            match across(to, msg) {
                (Inbound::Plain(at, after), kind) => {
                    assert_eq!(at, to);
                    assert_eq!(format!("{after:?}"), before);
                    kinds.insert(kind);
                }
                (other, _) => panic!("{before} landed as {other:?}"),
            }
        }
    }
    assert_eq!(
        kinds,
        (10..14).collect(),
        "the four snapshot kinds, appended last"
    );
}

/// Issue #87 slice 2, design S-D from any host: an app that holds no copy, linked over mutual
/// TLS as `admin` (on the nodes' admin apps), reads node 2's feed through `Db::changes` with
/// `Source::Node(2)`. Node 2 is a secondary in another process. It answers the owner's puts in
/// order, with their object ids and request ids; a refusal is `UNAVAILABLE` claiming no
/// mutation. Node 4, a spare process that holds no copy, answers `UNAVAILABLE` with rule
/// `Definitive` and the step to read another copy, claiming no mutation.
/// #170 review (owner ruling 2026-11-20, fail closed): `admin` is served for tenant 2 as well
/// (empty pages past every record: tenant 2 wrote nothing). App `gw`, linked the same way but
/// not on the admin apps, is refused `INVALID_ARGUMENT` with no mutation and the reason naming
/// #151, for tenant 1 and tenant 2, from node 2 and from the owner.
/// Cut: no `Changes` arm in `sender_refused`, red (`gw` is served).
/// Integration (~10 s): a formation, four node opens, the app's open, real TLS on loopback.
#[config_log::retcd_test]
fn f87_2_an_app_tails_a_secondary_in_another_process_over_links() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("runtime");
    let dir = config_testkit::fs::temp_dir();
    let certs_dir = dir.path().join("certs");
    let app_label = Label::App("admin".to_owned());
    let gw_label = Label::App("gw".to_owned());
    let mut labels: Vec<Label> = (1..=4).map(|n| Label::Node(NodeId(n))).collect();
    labels.push(app_label.clone());
    labels.push(gw_label.clone());
    certs::generate(&certs_dir, &labels).expect("certs generate");
    let data = dir.path().join("db");
    let store: Arc<dyn config_core::ConfigStore> = Arc::new(config_testkit::MemStore::new());
    let patience = crate::host::test_patience(Duration::from_secs(30));
    {
        let mut formed = rt
            .block_on(crate::db::Db::open(
                db_config(&data),
                Arc::clone(&store),
                rt.handle().clone(),
            ))
            .expect("formation opens");
        formed.wait_ready(patience).expect("formation is ready");
        formed.shutdown();
    }

    const PEERS: [u32; 4] = [1, 2, 3, 4];
    let mut listeners: BTreeMap<NodeId, tokio::net::TcpListener> = BTreeMap::new();
    let mut addrs = BTreeMap::new();
    for node in PEERS {
        let (listener, addr) = rt.block_on(config_testkit::ports::ephemeral_listener());
        listeners.insert(NodeId(node), listener);
        addrs.insert(NodeId(node), addr.to_string());
    }
    let start = |node: u32, listener: tokio::net::TcpListener| {
        node_process(&rt, &data, &certs_dir, &store, node, listener, &addrs)
    };
    let mut four = start(4, listeners.remove(&NodeId(4)).expect("a listener"));
    let mut three = start(3, listeners.remove(&NodeId(3)).expect("a listener"));
    let mut two = start(2, listeners.remove(&NodeId(2)).expect("a listener"));
    let mut one = start(1, listeners.remove(&NodeId(1)).expect("a listener"));
    one.db
        .wait_ready(patience)
        .expect("node 1's process is ready");
    let puts: Vec<crate::db::PutOk> = [b"x", b"y", b"z"]
        .iter()
        .map(|object| one.db.put(*object, b"v", None).expect("a put on node 1"))
        .collect();
    let last = puts.last().expect("three puts").seq;

    let app_dirs = [
        config_testkit::fs::temp_dir(),
        config_testkit::fs::temp_dir(),
    ];
    let open_app = |label: &Label, client: u32, app_dir: &std::path::Path| {
        let app_links = Links::new();
        let app_net = {
            let _entered = rt.enter();
            Net::start(
                NetConfig {
                    label: label.clone(),
                    boot: BootId(0),
                    tls: certs::load(&certs_dir, label).expect("app certs"),
                    peers: PEERS.iter().map(|n| NodeId(*n)).collect(),
                    dial: addrs.clone(),
                    protocol_version: PROTOCOL_VERSION,
                    faults: Faults::new(),
                    admin_apps: BTreeSet::new(),
                },
                &app_links,
                None,
            )
            .expect("the app's net starts")
        };
        let up: Vec<NodeId> = PEERS.map(NodeId).to_vec();
        rt.block_on(app_net.wait_up(&up, patience))
            .expect("the app links every node");
        let app = rt
            .block_on(crate::db::Db::open(
                crate::db::DbConfig {
                    local: Vec::new(),
                    links: Some(app_links),
                    client: ClientId(client),
                    ..db_config(app_dir)
                },
                Arc::clone(&store),
                rt.handle().clone(),
            ))
            .expect("the app-only open");
        (app_net, app)
    };
    let (app_net, mut app) = open_app(&app_label, 9, app_dirs[0].path());
    let (gw_net, mut gw) = open_app(&gw_label, 10, app_dirs[1].path());

    let (mut records, mut at) = (Vec::new(), crate::feed::FeedCursor::START);
    let (mut refused, deadline) = (0, std::time::Instant::now() + patience);
    while at.seq < last {
        assert!(
            std::time::Instant::now() < deadline,
            "node 2's feed never reached {last:?} from the app: at {at:?}, {refused} refused"
        );
        match app.changes(PartitionId(1), at, 256, crate::db::Source::Node(NodeId(2))) {
            Ok(crate::feed::FeedPage::Records {
                records: page,
                next,
                ..
            }) => {
                records.extend(page);
                at = next;
            }
            Ok(other) => panic!("node 2 answered the app {other:?}"),
            Err(error) if error.kind == rdb_core::contracts::errors::ErrorKind::Unavailable => {
                assert!(error.no_mutation, "{error:?}");
                refused += 1;
                std::thread::sleep(Duration::from_millis(20));
            }
            Err(error) => panic!("node 2 refused the app: {error:?}"),
        }
    }
    let seqs: Vec<Seq> = records.iter().map(|record| record.at.seq).collect();
    assert_eq!(seqs, puts.iter().map(|put| put.seq).collect::<Vec<_>>());
    for (record, put) in records.iter().zip(&puts) {
        assert_eq!(record.request.request, put.request, "{record:?}");
        assert_eq!(record.at.generation, put.generation, "{record:?}");
    }
    let objects: Vec<&[u8]> = records
        .iter()
        .flat_map(|record| record.writes.iter().map(|write| write.object.as_ref()))
        .collect();
    assert_eq!(objects, [b"x".as_slice(), b"y", b"z"]);

    // #170 review: the admin app is served for another tenant too; tenant 2 wrote nothing.
    let deadline = std::time::Instant::now() + patience;
    let mut at = crate::feed::FeedCursor::START;
    while at.seq < last {
        assert!(std::time::Instant::now() < deadline, "tenant 2 at {at:?}");
        match app.changes_as(
            TenantId(2),
            PartitionId(1),
            at,
            256,
            crate::db::Source::Node(NodeId(2)),
        ) {
            Ok(crate::feed::FeedPage::Records { records, next, .. }) => {
                assert!(records.is_empty(), "tenant 2 sees {records:?}");
                at = next;
            }
            Ok(other) => panic!("node 2 answered admin for tenant 2: {other:?}"),
            Err(error) if error.kind == rdb_core::contracts::errors::ErrorKind::Unavailable => {
                std::thread::sleep(Duration::from_millis(20));
            }
            Err(error) => panic!("node 2 refused admin for tenant 2: {error:?}"),
        }
    }
    // An app not on the admin apps is refused, for its own tenant and another, whichever copy.
    for tenant in [1, 2] {
        for source in [crate::db::Source::Node(NodeId(2)), crate::db::Source::Owner] {
            let error = gw
                .changes_as(
                    TenantId(tenant),
                    PartitionId(1),
                    crate::feed::FeedCursor::START,
                    256,
                    source,
                )
                .expect_err("gw is not an admin app");
            assert_eq!(
                (error.kind, error.no_mutation),
                (
                    rdb_core::contracts::errors::ErrorKind::InvalidArgument,
                    true
                ),
                "tenant {tenant} from {source:?}: {error:?}"
            );
            assert!(
                error.detail.contains("app gw may not read the change feed")
                    && error.detail.contains("(#151)"),
                "{error:?}"
            );
        }
    }

    let error = app
        .changes(
            PartitionId(1),
            crate::feed::FeedCursor::START,
            256,
            crate::db::Source::Node(NodeId(4)),
        )
        .expect_err("node 4 holds no copy");
    assert_eq!(
        error.kind,
        rdb_core::contracts::errors::ErrorKind::Unavailable,
        "{error:?}"
    );
    assert!(error.no_mutation, "{error:?}");
    assert!(error.to_string().contains("node 4"), "{error}");
    // Definitive over the wire too: the app switches source rather than calling node 4 again.
    assert_eq!(
        error.retry,
        rdb_core::contracts::errors::RetryRule::Definitive,
        "{error:?}"
    );
    assert!(
        error
            .to_string()
            .contains("read from the owner or another member"),
        "{error}"
    );

    app.shutdown();
    gw.shutdown();
    drop(app_net);
    drop(gw_net);
    four.db.shutdown();
    three.db.shutdown();
    two.db.shutdown();
    one.db.shutdown();
}

/// `Net::shutdown` rows (#81, PR #171 review): node 1's `Net` with no sockets and a route to
/// node 2, on a current-thread runtime.
fn shutdown_rig() -> (tokio::runtime::Runtime, Arc<Net>) {
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("runtime");
    let net = Net::unsocketed(NodeId(1), BootId(11), &[NodeId(2)], rt.handle().clone());
    (rt, net)
}

/// A v14 status with no protobuf receipt, or one for another boot, must never authorize
/// the caller's one startup reopen. The ordinary positional status remains readable.
#[test]
fn startup_rejoin_requires_a_receipt_for_the_callers_boot() {
    use prost::Message;
    #[derive(Clone, PartialEq, Message)]
    struct LegacyEnvelope {
        #[prost(bytes = "bytes", tag = "1")]
        body: Bytes,
    }

    let (_rt, net) = shutdown_rig();
    let (id, mut outgoing) = net.link_up_unsocketed(NodeId(2), BootId(22));
    let conn = super::lock(&net.shared.conns)[&id].clone();
    for (receipt, allowed) in [
        (None, false),
        (Some(BootId(10)), false),
        (Some(BootId(11)), true),
    ] {
        {
            let (done, result) = mpsc::channel();
            let net_client = Arc::clone(&net);
            let patience = crate::host::test_patience(PATIENCE);
            let deadline = std::time::Instant::now() + patience;
            std::thread::spawn(move || {
                let status =
                    net_client.confirmed_startup_status(NodeId(2), PartitionId(1), deadline);
                let _ = done.send(status.is_some());
            });
            let request = loop {
                match outgoing.try_recv() {
                    Ok(request) => break request,
                    Err(tokio::sync::mpsc::error::TryRecvError::Empty)
                        if std::time::Instant::now() < deadline =>
                    {
                        std::thread::sleep(Duration::from_millis(1))
                    }
                    other => panic!("status request did not arrive: {other:?}"),
                }
            };
            let Frame::Msg(WireMsg::Inspect {
                reply: correlation, ..
            }) = wire::decode(&request.body).expect("legacy request")
            else {
                panic!("expected an ordinary inspection");
            };
            let legacy = Frame::Reply {
                correlation,
                reply: WireReply::Status(Box::new(wire::WireNodeStatus::from(&status()))),
            };
            conn.faults.apply("hold all");
            conn.out_with_receipt(legacy.clone(), receipt);
            assert!(matches!(
                outgoing.try_recv(),
                Err(tokio::sync::mpsc::error::TryRecvError::Empty)
            ));
            conn.faults.apply("");
            conn.release();
            let bytes = outgoing.try_recv().expect("released reply").encode_to_vec();
            let old = LegacyEnvelope::decode(bytes.as_slice()).expect("old protobuf reader");
            assert_eq!(wire::decode(&old.body).unwrap(), legacy);
            let response = super::Envelope::decode(bytes.as_slice()).expect("new protobuf reader");
            let received = wire::decode(&response.body).expect("new reader");
            super::handle(
                &net.shared,
                &conn,
                received,
                None,
                response.confirmed_peer_boot.map(BootId),
            )
            .expect("status delivered");
            assert_eq!(
                result.recv_timeout(patience).expect("inspection finished"),
                allowed
            );
        }
    }
}

/// Run on another thread so a regression that blocks on a held mutex fails its
/// watchdog and unwinds the lock holder. Return the caller's own elapsed time.
fn timed_startup_refusal(net: &Arc<Net>, budget: Duration) -> Duration {
    let net = Arc::clone(net);
    let (done, answer) = mpsc::channel();
    std::thread::spawn(move || {
        let start = std::time::Instant::now();
        let refused = net
            .confirmed_startup_status(NodeId(2), PartitionId(1), start + budget)
            .is_none();
        let _ = done.send((refused, start.elapsed()));
    });
    let (refused, elapsed) = answer
        .recv_timeout(crate::host::test_patience(PATIENCE))
        .expect("startup inspection blocked");
    assert!(refused);
    elapsed
}

#[test]
fn startup_inspection_refuses_a_contended_route_within_its_budget() {
    let (_rt, net) = shutdown_rig();
    let (_id, mut outgoing) = net.link_up_unsocketed(NodeId(2), BootId(22));
    let budget = crate::host::test_patience(Duration::from_millis(500));
    let _route = super::lock(&net.shared.routes);
    assert!(timed_startup_refusal(&net, budget) < budget);
    assert!(matches!(
        outgoing.try_recv(),
        Err(tokio::sync::mpsc::error::TryRecvError::Empty)
    ));
}

#[test]
fn startup_inspection_refuses_a_contended_dispatch_within_its_budget() {
    let (_rt, net) = shutdown_rig();
    let (id, mut outgoing) = net.link_up_unsocketed(NodeId(2), BootId(22));
    let conn = super::lock(&net.shared.conns)[&id].clone();
    let budget = crate::host::test_patience(Duration::from_millis(500));
    let _dispatch = super::lock(&conn.held);
    assert!(timed_startup_refusal(&net, budget) < budget);
    assert!(super::lock(&conn.pending).is_empty());
    assert!(matches!(
        outgoing.try_recv(),
        Err(tokio::sync::mpsc::error::TryRecvError::Empty)
    ));
}

#[test]
fn startup_inspection_refuses_an_expired_deadline_without_dispatch() {
    let (_rt, net) = shutdown_rig();
    let (id, mut outgoing) = net.link_up_unsocketed(NodeId(2), BootId(22));
    let conn = super::lock(&net.shared.conns)[&id].clone();
    let elapsed = timed_startup_refusal(&net, Duration::ZERO);
    assert!(
        elapsed < crate::host::test_patience(Duration::from_millis(100)),
        "expired call took {elapsed:?}"
    );
    assert!(super::lock(&conn.pending).is_empty());
    assert!(matches!(
        outgoing.try_recv(),
        Err(tokio::sync::mpsc::error::TryRecvError::Empty)
    ));
}

thread_local! {
    // Count actual postcard encodes on this test thread, including discarded encodings.
    static ENCODE_COUNT: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static PAUSE_ENCODE_UNTIL: std::cell::Cell<Option<std::time::Instant>> = const { std::cell::Cell::new(None) };
    static BEFORE_STARTUP_RECEIVE: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = const { std::cell::RefCell::new(None) };
}

pub(super) fn on_encode() {
    ENCODE_COUNT.set(ENCODE_COUNT.get() + 1);
    if let Some(deadline) = PAUSE_ENCODE_UNTIL.take() {
        std::thread::sleep(deadline.saturating_duration_since(std::time::Instant::now()));
    }
}

pub(super) fn before_startup_receive() {
    if let Some(pause) = BEFORE_STARTUP_RECEIVE.take() {
        pause();
    }
}

fn startup_reply(correlation: u64) -> Frame {
    Frame::Reply {
        correlation,
        reply: WireReply::Status(Box::new(wire::WireNodeStatus::from(&status()))),
    }
}

fn inspect_id(frame: Frame) -> u64 {
    let Frame::Msg(WireMsg::Inspect { reply, .. }) = frame else {
        panic!("expected Inspect, got {frame:?}");
    };
    reply
}

/// Place the scheduler at a known point after the request is registered.
fn inspect_with_receive_hook(
    net: &Arc<Net>,
    budget: Duration,
    hook: impl FnOnce(std::time::Instant) + Send + 'static,
) -> Receiver<Option<crate::host::NodeStatus>> {
    let (done, answer) = mpsc::channel();
    let client = Arc::clone(net);
    std::thread::spawn(move || {
        let deadline = std::time::Instant::now() + budget;
        BEFORE_STARTUP_RECEIVE.set(Some(Box::new(move || hook(deadline))));
        let status = client.confirmed_startup_status(NodeId(2), PartitionId(1), deadline);
        let _ = done.send(status);
    });
    answer
}

/// The waiter has registered, sent exactly one Inspect and calculated its remaining budget.
/// A scheduler pause can then let a matching answer arrive before recv_timeout starts.
#[test]
fn startup_inspection_rejects_a_matching_reply_delivered_after_its_deadline() {
    let (_rt, net) = shutdown_rig();
    let (id, mut outgoing) = net.link_up_unsocketed(NodeId(2), BootId(22));
    let conn = super::lock(&net.shared.conns)[&id].clone();
    let (waiting, sent) = mpsc::channel();
    let (resume, resumed) = mpsc::channel();
    let watchdog = crate::host::test_patience(PATIENCE);
    let budget = crate::host::test_patience(Duration::from_millis(200));
    let answer = inspect_with_receive_hook(&net, budget, move |deadline| {
        waiting.send(deadline).expect("test receiver");
        resumed.recv_timeout(watchdog).expect("resume the caller");
    });
    let deadline = sent.recv_timeout(watchdog).expect("probe dispatched");
    let request = outgoing.try_recv().expect("one Inspect");
    let correlation = inspect_id(wire::decode(&request.body).expect("inspect body"));
    std::thread::sleep(deadline.saturating_duration_since(std::time::Instant::now()));
    assert!(std::time::Instant::now() >= deadline);
    super::handle(
        &net.shared,
        &conn,
        startup_reply(correlation),
        None,
        Some(BootId(11)),
    )
    .unwrap();
    resume.send(()).unwrap();
    assert!(answer
        .recv_timeout(watchdog)
        .expect("startup result")
        .is_none());
    assert!(super::lock(&conn.pending).is_empty());
    assert!(outgoing.try_recv().is_err(), "exactly one request was sent");
}

#[test]
fn startup_inspection_checks_its_deadline_before_enqueue_and_send() {
    let (_rt, net) = shutdown_rig();
    let (id, mut outgoing) = net.link_up_unsocketed(NodeId(2), BootId(22));
    let conn = super::lock(&net.shared.conns)[&id].clone();
    for fault in ["", "hold all"] {
        conn.faults.apply(fault);
        let deadline = std::time::Instant::now();
        assert!(conn
            .try_inspect(super::StartupProbe {
                to: NodeId(2),
                partition: PartitionId(1),
                correlation: 1,
                deadline
            })
            .is_err());
        assert!(super::lock(&conn.held).is_empty(), "expired probe was held");
        assert!(outgoing.try_recv().is_err(), "expired probe was sent");
    }
}

#[config_log::retcd_test]
fn startup_inspection_expires_while_encoding() {
    let (_rt, net) = shutdown_rig();
    let (id, mut outgoing) = net.link_up_unsocketed(NodeId(2), BootId(22));
    let conn = super::lock(&net.shared.conns)[&id].clone();
    let deadline =
        std::time::Instant::now() + crate::host::test_patience(Duration::from_millis(100));
    PAUSE_ENCODE_UNTIL.set(Some(deadline));
    assert!(
        conn.try_inspect(super::StartupProbe {
            to: NodeId(2),
            partition: PartitionId(1),
            correlation: 42,
            deadline,
        })
        .is_err(),
        "probe sent after encoding exhausted its budget"
    );
    assert!(
        PAUSE_ENCODE_UNTIL.get().is_none(),
        "probe must reach the encoder"
    );
    assert!(outgoing.try_recv().is_err());
}

#[test]
fn startup_inspection_refuses_contended_pending_fault_and_transmit_locks() {
    let (_rt, net) = shutdown_rig();
    let (id, mut outgoing) = net.link_up_unsocketed(NodeId(2), BootId(22));
    let conn = super::lock(&net.shared.conns)[&id].clone();
    let budget = crate::host::test_patience(Duration::from_millis(500));
    let mut check = |name| {
        assert!(
            timed_startup_refusal(&net, budget) < budget,
            "{name} lock blocked"
        );
        assert!(outgoing.try_recv().is_err(), "{name} allowed a send");
    };
    {
        let _pending = super::lock(&conn.pending);
        check("pending");
    }
    {
        let _fault = conn.faults.lock();
        check("fault");
    }
    {
        let _tx = super::lock(&conn.tx);
        check("transmit");
    }
    assert!(super::lock(&conn.pending).is_empty());
}

#[test]
fn startup_inspection_leaves_no_waiter_on_muted_or_closed_transmit() {
    for held in [false, true] {
        for fault in ["mute", "closed sender", "closed receiver"] {
            let (_rt, net) = shutdown_rig();
            let (id, mut outgoing) = net.link_up_unsocketed(NodeId(2), BootId(22));
            let conn = super::lock(&net.shared.conns)[&id].clone();
            let hold = if held { "hold all" } else { "" };
            conn.faults.apply(hold);
            match fault {
                "mute" => conn.faults.apply(&format!("{hold}\nmute")),
                "closed sender" => {
                    super::lock(&conn.tx).take();
                }
                _ => outgoing.close(),
            }
            let budget = crate::host::test_patience(Duration::from_millis(500));
            assert!(timed_startup_refusal(&net, budget) < budget, "{fault}");
            assert!(
                super::lock(&conn.pending).is_empty(),
                "{fault} retained a waiter"
            );
            assert!(
                super::lock(&conn.held).is_empty(),
                "{fault} kept a held probe"
            );
            assert!(outgoing.try_recv().is_err(), "{fault} sent a probe");
        }
    }
}

#[test]
fn startup_inspection_queues_behind_an_existing_hold_and_releases_in_order() {
    let (_rt, net) = shutdown_rig();
    let (id, mut outgoing) = net.link_up_unsocketed(NodeId(2), BootId(22));
    let conn = super::lock(&net.shared.conns)[&id].clone();
    let watchdog = crate::host::test_patience(PATIENCE);
    let marker = |id| Frame::ClockProbe {
        id,
        sent: super::Tick(1),
    };
    conn.faults.apply("hold all");
    conn.out(marker(41));
    conn.faults.apply("");
    let (waiting, sent) = mpsc::channel();
    let answer = inspect_with_receive_hook(&net, watchdog, move |_| {
        let _ = waiting.send(());
    });
    sent.recv_timeout(watchdog).expect("queued inspection");
    conn.out(marker(42));
    assert!(
        outgoing.try_recv().is_err(),
        "probe bypassed existing backlog"
    );
    conn.release();
    let mut next = || wire::decode(&outgoing.try_recv().expect("released frame").body).unwrap();
    assert_eq!(next(), marker(41));
    let correlation = inspect_id(next());
    assert_eq!(next(), marker(42));
    assert!(
        matches!(
            outgoing.try_recv(),
            Err(tokio::sync::mpsc::error::TryRecvError::Empty)
        ),
        "unexpected trailing release"
    );
    super::handle(
        &net.shared,
        &conn,
        startup_reply(correlation),
        None,
        Some(BootId(11)),
    )
    .unwrap();
    assert!(answer.recv_timeout(watchdog).unwrap().is_some());
    assert!(super::lock(&conn.pending).is_empty());
}

#[test]
fn startup_inspection_discards_an_expired_held_probe_on_release() {
    let (_rt, net) = shutdown_rig();
    let (id, mut outgoing) = net.link_up_unsocketed(NodeId(2), BootId(22));
    let conn = super::lock(&net.shared.conns)[&id].clone();
    conn.faults.apply("hold all");
    let budget = crate::host::test_patience(PATIENCE);
    let (waiting, sent) = mpsc::channel();
    let answer = inspect_with_receive_hook(&net, budget, move |_| {
        let _ = waiting.send(());
    });
    sent.recv_timeout(budget).unwrap();
    assert_eq!(super::lock(&conn.held).len(), 1);
    assert_eq!(super::lock(&conn.pending).len(), 1);
    expire_held_probe(&conn);
    conn.faults.apply("");
    conn.release();
    assert!(answer.recv_timeout(budget).unwrap().is_none());
    assert!(outgoing.try_recv().is_err(), "expired inspection escaped");
    assert!(super::lock(&conn.pending).is_empty());
}

fn expire_held_probe(conn: &super::Conn) {
    let mut held = super::lock(&conn.held);
    let Some(super::HeldFrame::Inspect(probe)) = held.front_mut() else {
        panic!("startup probe must already be held");
    };
    probe.deadline = std::time::Instant::now();
}

fn assert_startup_refusal(test: &str, conn: &super::Conn, correlation: u64, expected: &str) {
    let lines: Vec<_> = config_testkit::logs::lines_for_current_test(module_path!(), test)
        .into_iter()
        .filter(|line| {
            line["conn"] == conn.id
                && line["correlation"] == correlation
                && matches!(
                    line["@m"].as_str(),
                    Some(
                        "net_startup_probe_expired"
                            | "net_held_startup_probe_muted"
                            | "net_startup_probe_link_closed"
                    )
                )
        })
        .collect();
    assert_eq!(lines.len(), 1, "expected one {expected} event: {lines:?}");
    assert_eq!(lines[0]["@m"], expected);
    assert_eq!(lines[0]["@l"], "Debug");
    assert_eq!(lines[0]["@logger"], super::STARTUP_PROBE_LOG_TARGET);
    assert_eq!(lines[0]["peer"], conn.peer.to_string());
}

#[config_log::retcd_test]
fn startup_refuses_a_closed_link_before_enqueue_and_logs_once() {
    const TEST: &str = "startup_refuses_a_closed_link_before_enqueue_and_logs_once";
    let (_rt, net) = shutdown_rig();
    let (id, mut outgoing) = net.link_up_unsocketed(NodeId(2), BootId(22));
    let conn = super::lock(&net.shared.conns)[&id].clone();
    outgoing.close();
    let deadline = std::time::Instant::now() + crate::host::test_patience(PATIENCE);
    assert!(net
        .confirmed_startup_status(NodeId(2), PartitionId(1), deadline)
        .is_none());
    assert!(super::lock(&conn.pending).is_empty());
    assert!(super::lock(&conn.held).is_empty());
    assert!(outgoing.try_recv().is_err());
    assert_startup_refusal(TEST, &conn, 1, "net_startup_probe_link_closed");
}

#[config_log::retcd_test]
fn startup_dropped_held_probes_log_each_refusal_once() {
    const TEST: &str = "startup_dropped_held_probes_log_each_refusal_once";
    let (_rt, net) = shutdown_rig();
    let (id, mut outgoing) = net.link_up_unsocketed(NodeId(2), BootId(22));
    let conn = super::lock(&net.shared.conns)[&id].clone();
    let budget = crate::host::test_patience(PATIENCE);
    for (reason, expected) in [
        ("expired", "net_startup_probe_expired"),
        ("muted", "net_held_startup_probe_muted"),
        ("closed sender", "net_startup_probe_link_closed"),
        ("closed receiver", "net_startup_probe_link_closed"),
    ] {
        conn.faults.apply("hold all");
        let (waiting, sent) = mpsc::channel();
        let answer = inspect_with_receive_hook(&net, budget, move |_| {
            let _ = waiting.send(());
        });
        sent.recv_timeout(budget).unwrap();
        let correlation = *super::lock(&conn.pending)
            .keys()
            .next()
            .expect("registered");
        let mut disconnected = None;
        match reason {
            "expired" => expire_held_probe(&conn),
            "closed sender" => disconnected = super::lock(&conn.tx).take(),
            "closed receiver" => outgoing.close(),
            _ => {}
        }
        conn.faults
            .apply(if reason == "muted" { "mute" } else { "" });
        conn.release();
        if let Some(sender) = disconnected {
            *super::lock(&conn.tx) = Some(sender);
        }
        conn.release();
        assert!(answer.recv_timeout(budget).unwrap().is_none());
        assert!(super::lock(&conn.pending).is_empty());
        assert!(outgoing.try_recv().is_err());
        assert_startup_refusal(TEST, &conn, correlation, expected);
    }
}

#[test]
fn startup_receipt_observer_ignores_earlier_correlations_and_wrong_boots() {
    let (_rt, net) = shutdown_rig();
    let (id, mut outgoing) = net.link_up_unsocketed(NodeId(2), BootId(22));
    let conn = super::lock(&net.shared.conns)[&id].clone();
    // A timed-out reply may still be on the wire when the next gate arms its observer.
    let _elapsed =
        timed_startup_refusal(&net, crate::host::test_patience(Duration::from_millis(80)));
    let mut read_id =
        || inspect_id(wire::decode(&outgoing.try_recv().expect("inspect").body).unwrap());
    let old = read_id();
    let (notify, _queued) = mpsc::channel();
    conn.faults.watch_held_startup_receipts(Some(notify));
    let watchdog = crate::host::test_patience(PATIENCE);
    let (waiting, sent) = mpsc::channel();
    let answer = inspect_with_receive_hook(&net, watchdog, move |_| {
        let _ = waiting.send(());
    });
    sent.recv_timeout(watchdog)
        .expect("current probe registered");
    let current = read_id();
    assert_ne!(old, current);
    let observe = |reply, boot| {
        super::startup_hold_observer(
            &net.shared,
            &conn,
            &startup_reply(reply),
            Some(BootId(boot)),
        )
    };
    assert!(observe(old, 11).is_none(), "stale reply spent the hold");
    assert!(observe(current, 12).is_none(), "wrong boot spent the hold");
    // Both links have the same peer, boot and pending correlation. Only one owns this probe.
    let (tx, _wire) = tokio::sync::mpsc::unbounded_channel();
    let other = super::new_conn(&net.shared, conn.peer.clone(), tx).unwrap();
    let (status, _answer) = mpsc::channel();
    let (boot, _receipt) = mpsc::channel();
    super::lock(&other.pending).insert(current, super::Waiter::Status(status, Some(boot)));
    assert!(
        super::startup_hold_observer(
            &net.shared,
            &other,
            &startup_reply(current),
            Some(BootId(11))
        )
        .is_none(),
        "other connection spent the hold"
    );
    assert!(!conn.faults.holds(&conn.peer));
    assert!(
        observe(current, 11).is_some(),
        "current reply must arm the hold"
    );
    assert!(conn.faults.holds(&conn.peer));
    conn.faults.apply("");
    // An outstanding matching waiter can outlive the observer's bound deadline.
    conn.faults
        .bind_startup_observer(id, current, std::time::Instant::now());
    assert!(
        observe(current, 11).is_none(),
        "expired observer spent the hold"
    );
    assert!(!conn.faults.holds(&conn.peer));
    super::handle(
        &net.shared,
        &conn,
        startup_reply(current),
        None,
        Some(BootId(11)),
    )
    .unwrap();
    assert!(answer.recv_timeout(watchdog).unwrap().is_some());
}

#[test]
fn startup_reply_encodes_only_when_the_link_will_write_it() {
    let (_rt, net) = shutdown_rig();
    let (id, mut outgoing) = net.link_up_unsocketed(NodeId(2), BootId(22));
    let conn = super::lock(&net.shared.conns)[&id].clone();
    let frame = startup_reply(7);
    let receipt = Some(BootId(11));
    ENCODE_COUNT.set(0);
    conn.faults.apply("mute");
    conn.out_with_receipt(frame.clone(), receipt);
    assert_eq!(ENCODE_COUNT.get(), 0, "muted reply was encoded");
    conn.faults.apply("hold all");
    conn.out_with_receipt(frame, receipt);
    assert_eq!(
        ENCODE_COUNT.get(),
        0,
        "held reply was encoded before release"
    );
    assert!(outgoing.try_recv().is_err());
    conn.faults.apply("");
    conn.release();
    assert_eq!(ENCODE_COUNT.get(), 1, "released reply must be encoded once");
    assert_eq!(
        outgoing.try_recv().expect("released").confirmed_peer_boot,
        Some(11)
    );
}

/// Node 2's link on `net` is gone: no route up, no connection left, and the link's stream
/// `out` has ended.
fn no_link_to_2(net: &Net, out: &mut tokio::sync::mpsc::UnboundedReceiver<super::Envelope>) {
    assert!(
        !matches!(net.states()[&NodeId(2)], LinkState::Up(_)),
        "node 2's route is not up: {:?}",
        net.states()
    );
    assert_eq!(net.connection(NodeId(2)), None);
    assert_eq!(net.conn_count(), 0, "no connection is left");
    assert!(
        matches!(
            out.try_recv(),
            Err(tokio::sync::mpsc::error::TryRecvError::Disconnected)
        ),
        "the link's stream has ended"
    );
}

/// PR #171 review (registration racing `Net::shutdown`): a link to node 2 registers on its own
/// thread and is held after its connection is recorded and before its route is published;
/// `Net::shutdown` runs; then the registration goes on. It is refused: node 2's route is not
/// `Up`, no connection is left, and the link's stream has ended, so no call waits on it.
/// Unit (no sockets).
/// Cut: no stop-flag check in `new_conn` or `install`; the route is `Up` after the shutdown,
/// red.
#[config_log::retcd_test]
fn a_registration_racing_shutdown_leaves_no_link_up() {
    let (_rt, net) = shutdown_rig();
    let (arrived_tx, arrived) = mpsc::channel();
    let (release_tx, release) = mpsc::channel::<()>();
    net.hold_next_registration(move || {
        let _ = arrived_tx.send(());
        release
            .recv_timeout(PATIENCE)
            .expect("the row releases the registration");
    });
    let registering = {
        let net = Arc::clone(&net);
        let span = tracing::Span::current();
        std::thread::spawn(move || {
            let _entered = span.enter();
            net.link_up_unsocketed(NodeId(2), BootId(22))
        })
    };
    arrived
        .recv_timeout(PATIENCE)
        .expect("the registration is held");
    assert_eq!(net.conn_count(), 1, "its connection is recorded");
    net.shutdown();
    release_tx.send(()).expect("the registration waits");
    let (id, mut out) = registering.join().expect("the registration thread");
    assert_eq!(id, 0, "the registration is refused");
    no_link_to_2(&net, &mut out);
}

/// PR #171 review: a link task that panics after its link came up never reaches its own
/// `close`. `Net::shutdown` still ends the link: it closes every recorded connection, whatever
/// became of the task that recorded it. The task is a plain spawned task that registers as the
/// link task does ([`Net::link_up_unsocketed`]) and then panics. Unit (no sockets).
/// Cut: `shutdown` closes no connection (it only aborts tasks); node 2's route stays `Up`, red.
#[config_log::retcd_test]
fn a_link_whose_task_panicked_is_still_closed_by_shutdown() {
    let (rt, net) = shutdown_rig();
    let (handed, out) = mpsc::channel();
    let task = {
        let net = Arc::clone(&net);
        rt.spawn(async move {
            let (_, out) = net.link_up_unsocketed(NodeId(2), BootId(22));
            handed.send(out).expect("the row holds the stream");
            panic!("the link task panics after its link came up");
        })
    };
    let joined = rt.block_on(task);
    assert!(
        joined.as_ref().is_err_and(|error| error.is_panic()),
        "{joined:?}"
    );
    let mut out = out.recv_timeout(PATIENCE).expect("the link's stream");
    assert!(
        matches!(net.states()[&NodeId(2)], LinkState::Up(BootId(22))),
        "the panicked task's link is still up before the shutdown"
    );
    net.shutdown();
    no_link_to_2(&net, &mut out);
}

/// How many `net_shutdown` lines the current row logged.
fn shutdowns_logged(test: &str) -> usize {
    config_testkit::logs::lines_for_current_test(module_path!(), test)
        .iter()
        .filter(|line| line["@m"].as_str() == Some("net_shutdown"))
        .count()
}

/// PR #171 review (lifecycle): `Net::shutdown` twice. The second does nothing: one
/// `net_shutdown` line, and the link stays down. Unit (no sockets).
/// Cut: no once-only guard in `shutdown`; two lines, red.
#[config_log::retcd_test]
fn net_shutdown_twice_is_one_shutdown() {
    const TEST: &str = "net_shutdown_twice_is_one_shutdown";
    let (_rt, net) = shutdown_rig();
    let (_, mut out) = net.link_up_unsocketed(NodeId(2), BootId(22));
    net.shutdown();
    net.shutdown();
    assert_eq!(shutdowns_logged(TEST), 1);
    no_link_to_2(&net, &mut out);
}

/// PR #171 review (lifecycle): `Net::shutdown`, then the last `Arc<Net>` dropped. `Drop` runs
/// the shutdown again and it does nothing: one `net_shutdown` line, no panic. Unit.
/// Cut: no once-only guard in `shutdown`; two lines, red.
#[config_log::retcd_test]
fn net_shutdown_then_drop_is_one_shutdown() {
    const TEST: &str = "net_shutdown_then_drop_is_one_shutdown";
    let (_rt, net) = shutdown_rig();
    let (_, mut out) = net.link_up_unsocketed(NodeId(2), BootId(22));
    net.shutdown();
    let weak = Arc::downgrade(&net);
    drop(net);
    assert!(weak.upgrade().is_none(), "the row held the last Arc<Net>");
    assert_eq!(shutdowns_logged(TEST), 1);
    assert!(matches!(
        out.try_recv(),
        Err(tokio::sync::mpsc::error::TryRecvError::Disconnected)
    ));
}

/// PR #171 review (lifecycle): a `Net` started with no listener (it only dials, as `rdb_node
/// --form` does) shuts down: its own tasks, the dial to node 1 and the release loop, both end,
/// one `net_shutdown` line names no link ended, and nothing panics. The dial never stops by
/// itself (nothing listens at its address, so it backs off and dials again), so only the
/// shutdown's abort ends it. Integration (~10 ms: no handshake is made).
/// Cut: `shutdown` neither drains nor aborts its tasks; red at "every task of the `Net` ends".
#[config_log::retcd_test(flavor = "multi_thread", worker_threads = 2)]
async fn net_shutdown_with_no_server() {
    const TEST: &str = "net_shutdown_with_no_server";
    let dir = config_testkit::fs::temp_dir();
    certs_for(dir.path(), &[1, 2]);
    let side = side(
        Spec::node(2, dir.path(), &[1]).dialling(1, "127.0.0.1:9".parse().expect("an address")),
        false,
    )
    .await;
    let tasks = side.net.own_tasks();
    assert_eq!(tasks.len(), 2, "the dial and the release loop, no serve");
    side.net.shutdown();
    let deadline = std::time::Instant::now() + crate::host::test_patience(PATIENCE);
    while !tasks.iter().all(tokio::task::AbortHandle::is_finished) {
        assert!(
            std::time::Instant::now() < deadline,
            "every task of the `Net` ends: {} of {} still running",
            tasks.iter().filter(|task| !task.is_finished()).count(),
            tasks.len()
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let lines: Vec<serde_json::Value> =
        config_testkit::logs::lines_for_current_test(module_path!(), TEST)
            .into_iter()
            .filter(|line| line["@m"].as_str() == Some("net_shutdown"))
            .collect();
    assert_eq!(lines.len(), 1, "{lines:?}");
    assert_eq!(lines[0]["ended"], 0, "{lines:?}");
    assert!(
        !matches!(side.net.states()[&NodeId(1)], LinkState::Up(_)),
        "no link to node 1"
    );
}

/// PR #171 review (lifecycle): a `Net` serving on a runtime, with a link up to a peer, dropped
/// on a thread outside any runtime. `Drop` runs the shutdown there without panicking: it only
/// signals and aborts, which needs no runtime context. One `net_shutdown` line, and the peer
/// loses its route. Integration (~150 ms: real TLS on loopback).
/// Cut: `Drop` awaits the serve task's end with `Handle::current().block_on`; it panics with no
/// runtime, red at "dropped without a panic".
#[config_log::retcd_test]
fn net_drop_outside_a_runtime() {
    const TEST: &str = "net_drop_outside_a_runtime";
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("runtime");
    let dir = config_testkit::fs::temp_dir();
    certs_for(dir.path(), &[1, 2]);
    let one = rt.block_on(side(Spec::node(1, dir.path(), &[2]), true));
    let addr = one.net.addr().expect("node 1 listens");
    let two = rt.block_on(side(
        Spec::node(2, dir.path(), &[1]).dialling(1, addr),
        false,
    ));
    rt.block_on(two.net.wait_up(&[NodeId(1)], PATIENCE))
        .expect("node 2 reaches node 1");
    let span = tracing::Span::current();
    let dropped = std::thread::spawn(move || {
        let _entered = span.enter();
        assert!(
            tokio::runtime::Handle::try_current().is_err(),
            "this thread is outside any runtime"
        );
        drop(one);
    })
    .join();
    assert!(dropped.is_ok(), "dropped without a panic");
    assert_eq!(shutdowns_logged(TEST), 1);
    let deadline = std::time::Instant::now() + PATIENCE;
    while two.net.connection(NodeId(1)).is_some() {
        assert!(
            std::time::Instant::now() < deadline,
            "node 2 still holds a link to node 1"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
}
