//! `rdb_dev`: three rDB nodes and three rEtcd voters in one process, driven line by line.
//!
//! ```text
//! cargo run -p rdb-api --example rdb_dev -- [--dir D] [--log-dir L] [--script F] [--keep]
//!                                           [--hold 1-2,1-3] [--put-timeout-ms N]
//!                                           [--dedup-cap N] [--dedup-retention-ms N]
//!                                           [--history-keep-ms N]
//!                                           [--history-reclaim-max-sst-bytes N]
//!                                           [--control host:port[,host:port...]] [--requests F]
//!                                           [--control-tls T]
//!                                           [--abort-after-commit] [--pause-before-sync N=MS]
//!                                           [--nodes N=E[,N=E...] --cert-dir D [--app NAME]]
//!                                           [--partitions N]
//! cargo run -p rdb-api --example rdb_dev -- --help
//! cargo run -p rdb-api --example rdb_dev -- admin replica-status [--minimum G S]
//!                                           --control E [--control-tls T]
//!                                           --nodes N=E[,N=E...] --cert-dir D [--app NAME]
//!                                           [--log-dir D]
//! ```
//!
//! `--help` (or `-h`) prints this text to stdout and exits 0; arguments after it are not read.
//!
//! `--control E` uses an external rEtcd (such as `scripts/local-cluster.sh up`) at the client
//! endpoints E instead of three in-process voters. `--dir` is then never removed, so a second
//! run with the same `--dir` and E reopens it. The `control` verbs reach rdb_dev's own voters
//! and are refused under `--control`, except a bare `control`, which lists E's partitions/
//! and grants/ records. Each endpoint must be host:port. `--control-tls T` dials E over mutual
//! TLS with `T/ca.pem`, `T/client.pem` and `T/client.key`, the cluster id read from the client
//! certificate (#80 S2, ADR-rdb-0024; `rdb_node --gen-certs --control-cluster` writes them); it
//! needs `--control`. Without it the link is plaintext, which a TLS-only rEtcd refuses. rdb_dev
//! refuses no plaintext link itself. Without `--control`, a `--dir` that
//! held anything before this run is never removed either; `Db::open` decides whether it can be
//! opened. An empty `--dir` made beforehand is removed like one this run created.
//!
//! `--partitions N` forms the database with N partitions (1 to 512; issue #79). Partition P's
//! primary is node ((P-1) mod 3) + 1. Above 1 every call must say which affinity group it is in:
//! `--group G` right after the verb on `put`, `get`, `doc`, `map`, `set`, `members`, `list`,
//! `items` and `status`, and a `G:` prefix on each `txn` op. `admin where G` prints the group's
//! hash, partition and primary; `admin route G` prints `Db::route`'s answer for it, the owner
//! and token `partitions/{p}` names (#83). Value verbs also take `--as N` after the verb, a write under
//! the app's request id N.
//!
//! `--keep` keeps `--dir` after the run. rdb_dev's own voters still go at exit, and the
//! folder's copies need the rEtcd that made them, so a later run cannot open a kept folder
//! without `--control`: to reopen a folder, run both runs with the same `--control E`.
//!
//! `--requests F` appends every write request this run records for `retry` to F, one JSON
//! line each, synced, after its answer, so a later run with the same `--requests F` resends an
//! earlier run's request unchanged: `retry <request>` after a reopen (M10 S1-4). The request
//! names the generation it was sent in, and a reopen starts a new one, so the resend answers
//! `GENERATION_CHANGED` and applies nothing (spec §5.3); `status <request>` then says what
//! became of it. A fresh compile under the same id is no resend: it reads the object's moved
//! version, so its digest differs and it answers `REQUEST_ID_REUSE`.
//! F holds keys and values, so it is not a log; use one F per `--dir`. A write still in
//! flight when the process dies is not in F. Past the dedup retention a request is no longer
//! recognised (`--dedup-retention-ms`).
//! A line of F that does not read, such as a last line a kill cut short, is skipped with a
//! `warn` naming its line; the other requests still retry. An append to F that fails is said
//! with `err`, and the run exits 1.
//!
//! `--nodes 1=E1,2=E2,3=E3 --cert-dir D [--app NAME]` is app-only mode (A-R245), for node
//! processes such as `scripts/local-rdb.sh up` starts: this process runs no node and opens its
//! `Db` with links that dial node N at peer address EN, as app NAME (default `admin`,
//! certificate `D/app-NAME.*`). It needs `--control`, and refuses `--hold`, `--dedup-cap`,
//! `--dedup-retention-ms`, `--abort-after-commit` and `--pause-before-sync`, which set up a
//! node this process runs. It waits up to 5 s for every link, then says one line per node,
//! `link node=N up boot=B` or `link node=N down: <last dial error>`, and goes on either way: a
//! dead node is what an admin run replaces. `admin status` says the records and those lines.
//! `node restart`, `link hold` and `link drop` act on a node this process runs, so under
//! `--nodes` each answers `err <line>: <verb> refused under --nodes: ..` and the run exits 1.
//!
//! The standalone `admin replica-status` checks the live positions of regular replicas in a
//! single-partition database without opening a `Db`. Add `--minimum G S` before the connection
//! flags to verify that all three current regular copies reached sequence S in generation G.
//!
//! `--client-id N` is a slice 2 flag this build does not run yet: it is refused with
//! `not built yet: --client-id N; nothing was started`, and the run exits 2.
//!
//! `--abort-after-commit` is a dev and test hook (A-R184): the process aborts as soon as a
//! recovery commits, before the new generation is linked or marked activated. With `--control`
//! and the same `--dir`, the next run must roll that commit forward. Nothing is printed when it
//! fires; the abort may lose the last log lines.
//!
//! `--pause-before-sync N=MS` is a dev and test hook (A-R198): node N's next barrier sync (the
//! fsync a recovery waits on before it commits) sleeps MS ms first, once, as a slow disk would.
//! It is said at start and logged as `pause_before_sync_armed` (warn); the sleep itself is
//! logged as `test_sync_paused` with `node` and `millis`. N is 1, 2 or 3; repeat the flag for
//! more nodes. A bootstrap and a reopen both sync before they commit.
//!
//! `--dedup-cap N` lowers T1's dedup cap, the retained answers allowed before a new write is
//! `OVERLOADED`, so a full index can be reached by hand. Above 65536 the open is refused.
//! `--dedup-retention-ms N` keeps every retained answer N ms instead of 24 h. A published
//! write's dedup entry and status go with the owner's trim duty (`host_duty kind=trim`, once a
//! second). A `CONDITION_FAILED` answer goes N ms after it was given, even when nothing
//! publishes after it, so a cap filled by condition failures alone also frees up by hand. A
//! `retry` of a trimmed request is no longer recognised and is sent afresh; every rdb_dev write
//! carries a version condition, so it answers `CONDITION_FAILED` rather than applying twice.
//!
//! `--history-keep-ms N` keeps each node's History N ms instead of 30 minutes
//! (`DbConfig::history_keep`, issue #61). A copy down for longer than N ms may find its primary
//! has trimmed past it, and is then rebuilt from a snapshot (`snapshot_transfer_installed`) instead
//! of walking the History it missed. Unset keeps the 30-minute default; a release build reads the
//! flag the same way, since it is the example's and not the library's.
//!
//! Limits, checked before anything is compiled, sent or read: an object id is at most 1,024
//! bytes, for every write and read; a `doc`, `map`, `set` or `list` write carries at most 255
//! ops, and a `txn` at most 255 puts. A map or set write also writes its root, so with distinct
//! keys the compile's 255-write cap refuses it first, at 255 keys. `members` and `items` take
//! `--limit` 1,000 at most, a count of items, not bytes. A text or byte map key or set member,
//! in a write or in `members --after`, is at most 1,024 bytes (`é` counts 2). A `put` or `txn`
//! value is at most 1,044,480 bytes (`MAX_VALUE`), a whole `put` or `txn` at most 1 MiB by the
//! upper-bound sum (`MAX_WRITE`), and a `blob chunk` at most 1,044,480 bytes. A request over a
//! size limit answers `TOO_LARGE`, a `--limit` over 1,000 `INVALID_ARGUMENT`, and the detail
//! ends `request R not sent` (a write) or `request R not read` (a read): R is the id it used up. A write also prints `request=-`; a
//! read prints no `request=` field, so its R is in the detail only.
//!
//! Any command answered with an error prints its `err` line, the run goes on to the next line,
//! and the run exits 1. That is every data command (`put`, `put&`, `txn`, `get`, `status`, a
//! value or `blob` verb, ...), every `control` verb (a refusal under `--control` too), every
//! `admin` verb, `node restart` and `wait ready`. A lost reply from `client drop-reply`
//! counts as an error: the app holds one.
//!
//! Commands are read from `--script` or stdin, one per line. A `#` at the start of a
//! word starts a comment; one inside a word, as in `{"tag":"#1"}`, or inside a `"..."`
//! string, as in `{"m":"hello #world"}`, is kept, so a comment after JSON needs a space
//! before its `#`: `{"a":1} # note`, not `{"a":1}# note`. Words split on
//! spaces; `"..."` makes one word, so `""` is an empty object or value. A value verb (`doc`,
//! `map`, `set`, `members`, `list`, `items`) reads its JSON values from the line as written,
//! quotes and all:
//!
//! ```text
//! put <object> <value> [--if-version N]   write a byte string
//! barrier [--group G] <generation> <seq> [<timeout-ms>]
//!                                         `Db::wait_durable` on a put's position
//! changes <partition> [--from G:S:HEX] [--at N] [--max K]
//!                                         one page of the change feed (#87) after the
//!                                         cursor (default the start), from the owner or node
//!                                         N: `seq= gen= digest= writes=` per record, then
//!                                         `next=G:S:HEX more=`; or one `behind`, `trimmed`
//!                                         or `rewound to=G:S:HEX` line. In process or against
//!                                         a running cluster (`lr do`); `--at N` reaches any
//!                                         node, in this process or over the links. Over
//!                                         the links only an admin app may read it (#151);
//!                                         `lr` runs as `admin`
//! put --as <n> <object> <value> [--if-version N]
//!                                         the same put under request id app_request_id(n),
//!                                         your own number n below 2^63, used once; recorded
//!                                         for `retry` like any put
//! put& <object> <value> [--if-version N]  the same put in the background: prints `bg
//!                                         <object>: queued` and returns at once, and `bg
//!                                         <object>: <answer>` when it lands; not remembered
//!                                         for `retry`. Queued is not sent: `sleep` before a
//!                                         next command that needs the put in flight
//! txn [--deadline-ms N] <op>...           write every op as one transaction, or none. An op
//!                                         is [<group>:]<object>=<value>[@<version>]: the
//!                                         object ends at the first `=`, a group is only a
//!                                         leading `digits:` (default 1), and a version only a
//!                                         trailing `@digits`. The deadline defaults to the put
//!                                         timeout; past 30000 it is refused
//! txn& [--deadline-ms N] <op>...          the same txn in the background, as `put&`: `bg txn:
//!                                         queued`, then `bg txn: <answer>`; not remembered
//! retry [<request>]                       send a write's request again, unchanged: the
//!                                         latest one's, or the one this session sent as
//!                                         <request>, or with `--requests F` the one an
//!                                         earlier run sent as <request>. With nothing to
//!                                         send it says `nothing to retry` and fails nothing
//! retry --id <request>                    the same as `retry <request>`
//! retry [<request>] --deadline-ms N       the same request with a fresh deadline of N ms
//! retry [<request>] --payload <value>     the same put and request id with another value,
//!                                         compiled afresh (REQUEST_ID_REUSE); not remembered.
//!                                         A `put --as` put's only: under an id this Db
//!                                         numbered it is refused and nothing is sent
//!                                         (A-R195), and never a txn's
//! doc <object> [--absent | --expect V] <op>...
//!                                         change a JSON document, ops in order, as one write.
//!                                         An op is `--json J` (the whole document), `set
//!                                         <path> J`, `remove <path>` or `incr <path> N`; a path
//!                                         is `/a/0`. `--absent`: only if missing; `--expect
//!                                         V`: only at version V; neither: at the version the
//!                                         owner sees. `retry` resends it unchanged; `retry
//!                                         --payload` refuses it
//! map|set <object> [--absent | --expect V] <op>...
//!                                         change a map or a set, ops in order, as one write.
//!                                         An op is `put K J`, `add K`, `del K` or `need K
//!                                         present|absent`; K is a JSON scalar, or
//!                                         `{"$bytes":"<hex>"}` for a byte string. A map takes
//!                                         `put`, a set `add`: the other is refused
//!                                         (`KindMismatch`). No ops with `--absent` creates an
//!                                         empty one. Guards and `retry` as for `doc`
//! members <object> [--after K] [--limit N]
//!                                         a page of a map or set in key order (type, then
//!                                         value: `3` before `1.5`), after K or
//!                                         from the first, N at most (default 100): `map
//!                                         version=V count=C listed=L ...`, then `  K = J` per
//!                                         entry or `  K` per member
//! list <object> [--absent | --expect V] <op>...
//!                                         change a list, ops in order, as one write. An op is
//!                                         `push J`, `insert P J`, `remove P`, `replace P J` or
//!                                         `move P Q`. A negative P counts from the end (`-1`
//!                                         is the last item), read against the list as the
//!                                         earlier ops left it. No ops with `--absent` creates
//!                                         an empty list. Guards and `retry` as for `doc`
//! items <object> [--from P | --token G:V:P] [--limit N]
//!                                         a page of a list from position P (default 0; `-1`
//!                                         the last) or from a page's token, N at most
//!                                         (default 100): `list version=V count=C listed=L
//!                                         ...`, then `  P J` per item (`inline=false` when it
//!                                         has its own record), then `token=G:V:P` when items
//!                                         remain. A token the list moved past answers
//!                                         `STALE_CONTINUATION`: read again from the start
//! blob upload <object> [--absent | --expect V] --upload U --chunk-size N <text>
//!       [--stop-after K]                  store <text> as a blob: chunk i is its bytes from
//!                                         i*N, each one write (`chunk i ok ...`), then the
//!                                         publish (`publish ok ...`). U, the upload id, is 32
//!                                         hex digits the caller picks. The guard is the
//!                                         publish's; chunks take none. It stops at a refused
//!                                         chunk. `--stop-after K` sends K chunks, then prints
//!                                         the `blob publish` line to finish with. `""` is a
//!                                         blob of no chunks
//! blob chunk <object> --upload U --index I <text>
//!                                         store one chunk. The same bytes again answer
//!                                         `unchanged (already stored)`, and send nothing
//! blob publish <object> [--absent | --expect V] --upload U --size N --chunk-size N
//!       --sha256 H                        publish upload U as the blob; H is 64 hex digits.
//!                                         That blob already there and published answers
//!                                         `unchanged (already published)`; already there
//!                                         but not yet published, `UNKNOWN_OUTCOME` with
//!                                         `request=-`: ask `status` of the publish that
//!                                         wrote it. While reads are refused, as after a
//!                                         fence, it answers as `read` does. Each sends
//!                                         nothing
//! blob gc <object> --floor F             delete one batch of the object's chunks its blob
//!                                         does not name, at versions up to F. Nothing left to
//!                                         delete answers `unchanged (nothing to collect)`
//! read <object> [--offset O --len L]      read a blob at the publication barrier: `blob
//!                                         version=V size=S chunks=N upload=U ...`, with
//!                                         `bytes="..."` for a range of at least one byte.
//!                                         Without `--offset`/`--len` it reads the manifest
//!                                         only, so a damaged chunk shows on a range read only
//! get <object>                         read at the publication barrier: `value=` for a byte
//!                                         string, `doc=<json>` for any other document; another
//!                                         kind is refused, naming `members`, `items` or `read`
//! get <object> --previous                 read the previously published view at once, never
//!                                         waiting for a write in flight (ReadPrevious)
//! status <request> [<generation>]         what became of a request this session sent
//! nodes                                   each node's view of partition 1, with the boot its
//!                                         running process has. `mode=? roles=?` stands for
//!                                         the partition mode and each copy's pinned role
//!                                         (regular or shadow), not reported by this build yet
//! node restart <n>                        stop node n and start it again on its data at its
//!                                         boot plus one; prints `node n boot b`. The new
//!                                         process holds no role at first (A-R275):
//!                                         - a restarted secondary rejoins by itself once
//!                                           the owner re-plans: writes pause briefly
//!                                           (`PROTECTION_PAUSED`), then resume once the
//!                                           copy syncs. Until then reads keep answering,
//!                                           unless a write was in flight that no other
//!                                           copy can take yet: then fresh reads answer
//!                                           `UNKNOWN_OUTCOME` and `get --previous` still
//!                                           answers;
//!                                         - a restarted owner stays out until the folder
//!                                           is opened again: no node holds a grant and
//!                                           every read is `UNAVAILABLE`. To write again,
//!                                           quit and start rdb_dev again.
//!                                         Every `PROTECTION_PAUSED`, `UNAVAILABLE`,
//!                                         `UNKNOWN_OUTCOME` or `NOT_PRIMARY` after it names
//!                                         the restart, and so does a `status` of `Unknown`
//!                                         for a request this session sent: that is not
//!                                         evidence of a lost write. After one secondary's
//!                                         restart it resolves once the other can take the
//!                                         write; after the owner's, or both secondaries',
//!                                         it waits for a restarted node to rejoin. Refused
//!                                         until the first `ready`
//! admin status                            read-only: the partitions/ and grants/ records
//!                                         through this Db's store, as `control` prints them,
//!                                         and the members line (M11): `members 1=owner
//!                                         2=regular 4=shadow; not pinned 3 (as node 1 pins
//!                                         them)`, or `(as partitions/1 names them; ..)` when
//!                                         the owner does not answer, then each `--nodes`
//!                                         link's `link node=N ..` line
//! admin move <from> <to>                  M11: move partition 1's copy from node <from> to
//!                                         node <to> (a spare, `lr up --nodes K`): <to> joins
//!                                         as a shadow, catches up from seq 1, then one
//!                                         commit pins it regular and leaves <from> out.
//!                                         Prints `moving: ..` lines until `moved: node <to>
//!                                         regular, node <from> left out; partition 1 is at
//!                                         generation G now` (G is the current generation,
//!                                         which a later restart moves on).
//!                                         Asking again resumes. A finished move asked
//!                                         again (a replayed plan) says `already moved ..`
//!                                         and exits 0, while the owner that ran it serves.
//!                                         The owner's copy is refused (promote first); a
//!                                         refusal prints `err admin move ..`, exits 1.
//!                                         Only an admin app may run it (`rdb_node
//!                                         --admin-apps`); `lr` runs as `admin`
//! admin clear-grant <n>                   remove grants/<n> if node n's old process left it
//!                                         and it may go: `absent`, `current` (the running
//!                                         process's own), `cleared rev=R`, `conflict`, or
//!                                         `refused ...`. Only `not-proven-expired` clears by
//!                                         waiting, and says how long; `frozen` never clears
//!                                         in M9 (no takeover runs), `partition-in-transfer
//!                                         pP` waits for pP to be `serving` again. Clearing
//!                                         never lets a restarted owner write again in M9
//! admin clear <o>                        clear a damaged object: prove it damaged, then
//!                                         delete all of it, healthy entries too. Its root
//!                                         or any one entry being damaged is enough. To keep
//!                                         the rest, write over a bad map entry or set member
//!                                         first (`map put`/`del` or `set del` of its key);
//!                                         to keep the rest under a damaged root, copy the
//!                                         healthy entries out first with `members --after`,
//!                                         carrying on past a bad key with `--after` that
//!                                         key. A byte 0/3 or newer
//!                                         build's record anywhere in the object refuses the
//!                                         clear: open it with the newer build. It deletes
//!                                         one batch of its records per call, each at the version
//!                                         it was read at (`clear ok ...`). Repeat until `clear
//!                                         unchanged (nothing to clear; nothing sent)`. A
//!                                         healthy object answers `CONDITION_FAILED`, a newer
//!                                         build's record `INCOMPATIBLE_VERSION`, both with
//!                                         `request=-`. Nothing left but not yet published
//!                                         answers `UNKNOWN_OUTCOME` with `request=-`: if an
//!                                         earlier clear sent deletes, ask its `status`. While
//!                                         reads are refused, as after a fence, it answers as
//!                                         `read` does. `retry` resends it unchanged
//! admin repair-element map|set <o> <K>    repair one bad map entry or set member and keep the
//!                                         rest: one `del` of K, which deletes it and writes
//!                                         the root at its count less one in the same write
//!                                         (ADR-rdb-0013 decision 11). K is JSON, as `map`
//!                                         takes it. `repair ok ...`; a K not stored answers
//!                                         `CONDITION_FAILED` (`op 0: the element is absent`)
//!                                         and writes nothing. A newer build's entry is
//!                                         refused `INCOMPATIBLE_VERSION` and kept. A damaged
//!                                         root, or a list item, still takes `admin clear`
//! admin damage <o> [--element K | --item P] [--as digest|kind0|newer] [--api-version N]
//!                                         dev only: overwrite the object's stored root, or
//!                                         with --element its stored map entry or set member
//!                                         K (JSON, as `map` takes it), or with --item list
//!                                         item P's own record, with a sealed document
//!                                         whose digest fails (`digest`, the default), whose
//!                                         kind is 0x00 (`kind0`), or whose codec is 0x02,
//!                                         digest correct (`newer`: a newer build's record). A
//!                                         set member holding any bytes is damage too. A set
//!                                         member has no envelope, so on a set --element takes
//!                                         `digest` only; `kind0` and `newer` are refused, and
//!                                         nothing is written. For a newer build's set, damage
//!                                         the root with --as newer. With
//!                                         --element the root's own bytes are written again
//!                                         in the same write, so a read meets that fault and
//!                                         a `map put`/`del` of K repairs a `digest` entry. A
//!                                         missing record is refused, and so is an item kept
//!                                         inside its block (`no stored record`). --item does
//!                                         not write the list's root, so whatever `--as` says,
//!                                         a read answers `element version V is above its
//!                                         root's version`; the item digest path is rdb-value's
//!                                         row d2_a_write_refuses_a_damaged_item_record_as_
//!                                         the_read_does
//!                                         --api-version N sends the write as API version N
//!                                         (default 1): any other is another build's request
//!                                         (newer or older), refused before apply
//! admin damage-chunk <o> --upload U --index I
//!                                         dev only: overwrite that stored chunk with other
//!                                         bytes, so a range read over it (`--offset`/`--len`)
//!                                         is `CORRUPT_BLOB`. A plain `read` reads the
//!                                         manifest only and does not see it
//! control                                 the partitions/ and grants/ records in rEtcd, read
//!                                         from the rEtcd leader now, never through the Db's
//!                                         store. Under `--control` it reads E through
//!                                         rdb_dev's client, as `admin status` does. A partitions/ record ends `root={..}`: the
//!                                         base, owner boot, instance and run its recovery
//!                                         wrote, or `root=-` when it carries none
//! control voters                          `voters leader=N running=[..] bound=N`: the rEtcd
//!                                         leader, the running voters, and the voter the Db's
//!                                         control store calls now
//! control stop <voter>                    stop one rEtcd voter (1, 2 or 3). The Db's store
//!                                         moves off it first; refused if no other runs
//! control start <voter>                   start a stopped voter again on its own data
//! control gap                             compact rEtcd through its current revision, then
//!                                         drop the Db's watches: a re-watch from an older
//!                                         cursor is refused `RevisionCompacted` and reloads
//! control drop-watches                    end the Db's watch streams; they re-watch from
//!                                         their cursors with no reload
//! control fail list <unavailable|deadline|notleader|invalid|off>
//!                                         every list the Db's store sends answers that error,
//!                                         until `off`. `control` reads are not affected
//! control fail put <prefix> <lose-reply|drop|off> [n]
//!                                         the next n puts (default 1) the Db's store sends
//!                                         under <prefix>, such as `grants/` or
//!                                         `partitions/`, answer `DeadlineExceededUnknownOutcome`:
//!                                         `lose-reply` after rEtcd applied the put, `drop`
//!                                         without sending it. Then the fault is spent; `off`
//!                                         ends it sooner
//! control lifecycle <p> <serving|fencing|drained>
//!                                         rewrite partitions/<p>'s lifecycle on the rEtcd
//!                                         leader, at its revision. Put `serving` back after
//! control freeze-grant <n>                set grants/<n>'s frozen bit on the rEtcd leader, at
//!                                         its revision. Nothing in M9 undoes it: run it last
//! link hold|heal <a>-<b> | link heal all | links
//! link drop <a>-<b>                       lose every peer message node a sends to node b,
//!                                         one direction only, until `link heal` of the pair
//!                                         or `link heal all`; the sender is never told. A
//!                                         hold delays, a drop loses. `links` prints both
//! put-loop <count> <gap-ms> [<object>]    count puts to the object (default `loop`), gap-ms
//!                                         apart, the i-th writing i; each prints `put-loop
//!                                         i=I at_ms=T ms=M <answer>`: T the wall clock (Unix
//!                                         ms) it was sent at, M how long its answer took.
//!                                         Not remembered for `retry`
//! probe-all <for-ms> <gap-ms> <object>    #80 S3: for for-ms, one thread per partition puts
//!                                         i = 1, 2, .. to <object> in a group of that
//!                                         partition, gap-ms apart. Each i keeps one app
//!                                         request id across its retries, so a resend after a
//!                                         lost reply is deduplicated, never applied twice; a
//!                                         refused i is sent again one gap later, until it
//!                                         lands or the time is up. Each put waits the put
//!                                         timeout (`--put-timeout-ms`). Then one line per
//!                                         partition, `probe partition=P group=G ok=N err=E
//!                                         max_gap_ms=M first_err_at_ms=T first_ok_after_err_at_ms=U
//!                                         last_ok_i=I owner=O token=K errs=<KIND:n,..>`, and
//!                                         `probe: P partitions, max_gap_ms=M`. Times are wall
//!                                         clock Unix ms (`-` when none); a gap is the longest
//!                                         time with no acknowledged put, from the start, between
//!                                         acks, and to the end; owner and token are `admin
//!                                         route`'s at the end. A partition whose last put was
//!                                         refused fails the command. Not remembered for `retry`
//! client drop-reply                       the next `put` that applies loses its reply on the
//!                                         way to the app: it prints the `UNKNOWN_OUTCOME` the
//!                                         app then holds, with its request, and `status` says
//!                                         what became of it. A put that did not apply prints
//!                                         its own answer and leaves the drop armed
//! admin readiness                         each partition's owner and whether it takes writes
//! admin promote <n> [--partition <p>] [--drop <m>]
//!                                         make node n own a partition while its owner is dead
//!                                         or cut off. The new configuration keeps every
//!                                         member but m, by default the prior owner. It
//!                                         waits out the prior owner's grant first, so it
//!                                         can take the grant's length and some seconds.
//!                                         Prints `promoted: node n owns partition 1 at
//!                                         generation G (was node P); node m dropped`.
//!                                         A refusal prints `err admin promote: <error>`
//!                                         and the run exits 1. Under `--nodes` (`lr
//!                                         promote`) it runs the same way over the links
//! admin rebuild <n> [--wipe]              take node n's copy of partition 1 out and back:
//!                                         the owner drops n first when it is pinned (or
//!                                         replaces a quarantined recovery without it),
//!                                         then n restarts and rejoins as a shadow until it
//!                                         is caught up. --wipe moves n's folder to
//!                                         <dir>/aside/ first; it is never deleted. A
//!                                         quarantined partition's copy is always moved
//!                                         aside, --wipe or not: its history is the one
//!                                         that disagrees. Prints
//!                                         `rebuilt: node n ...` once n is pinned regular
//!                                         again, naming the copies kept and the aside
//!                                         folder. Refused, nothing done, for the owner
//!                                         (promote first), a re-plan running, a partition
//!                                         on two copies, or a quarantine whose evidence
//!                                         does not name n. Under `--nodes` it asks the
//!                                         owner, which takes only a node it does not pin:
//!                                         one already left out, or a spare (M11), which
//!                                         it notes for a free slot; `lr rebuild n
//!                                         [--wipe]` then stops n, has the fence checked
//!                                         (`--wipe --fence`), moves the folder aside
//!                                         and starts n. Under `--nodes`, only an admin
//!                                         app may run it (`rdb_node --admin-apps`); `lr`
//!                                         runs as `admin`
//! admin forget-tail --partition 1 --through <H> [--give-up-live-copy]
//! admin forget-tail --partition 1 --no-intact-copy
//!                                         issue #105: the only way out of a read-only
//!                                         partition no live copy can bring back. The owner
//!                                         re-plans once, giving up, for good: with
//!                                         --through, every held tail at or below seq H;
//!                                         with --no-intact-copy, the rule that a copy of
//!                                         the last writable generation must answer. Both
//!                                         may be given. Prints `forget-tail: partition 1
//!                                         re-plans from generation G: <what is given
//!                                         up>`. Refused, nothing given up, for H at or
//!                                         below the cutoff, a live copy reporting a tail
//!                                         that could come back (adoptable, not ready or
//!                                         unchecked; unless --give-up-live-copy; a tail
//!                                         whose adoption was refused needs no flag), or
//!                                         the intact rule not holding the partition.
//!                                         Under `--nodes`, only an admin app may run it
//! admin ack-possible-loss --partition 1 --generation <G>
//!                                         #177: clear the possible-loss record a failover
//!                                         onto a copy whose host may have rebooted left
//!                                         (`failover_possible_loss`, `possible_loss=` in
//!                                         `nodes`), once the group is re-checked. Prints
//!                                         `ack-possible-loss: partition 1 generation G
//!                                         cleared`. Refused, nothing cleared, when the
//!                                         record names another generation; none standing
//!                                         is not an error once all nodes have been checked.
//!                                         An unreadable registered node leaves absence unknown
//!                                         (UNAVAILABLE); a malformed nodes/ key gives
//!                                         INCOMPATIBLE_VERSION. No ack is sent in either case.
//!                                         Under `--nodes`, only an admin app may run it
//! admin trim-history --through N [--node n]
//!                                         debug builds only (issue #61): delete partition 1's
//!                                         History below seq N on node n, or on every node this
//!                                         process runs, keeping the record at N; answers
//!                                         `trimmed: node n history_floor N` per node
//! admin fork-copy <n>                     debug builds only (#65 mode C walk): rewrite node
//!                                         n's head record as a validly chained different
//!                                         one; `node restart n` then rejoins it and the
//!                                         owner quarantines; `admin rebuild n` gets out
//! admin damage-copy N --seq S
//! node restart N --wipe | node stop N | control cut N
//!                                         slice 2 verbs this build does not run yet: each
//!                                         answers `not built yet: <verb>; nothing was done`,
//!                                         and the run exits 1
//! wait recovered|ready [<seconds>]        block until the partition gets there
//!                                         (default 30). `wait ready` asks Db::wait_ready: after
//!                                         node 1 restarted, or a failed heal, it stops at once,
//!                                         says the next step, and the run exits 1. Every 10 s
//!                                         it waits it says `still waiting for ready: recovery
//!                                         phase P`, node 1's phase then
//! sleep <millis>
//! quit
//! ```
//!
//! While it runs, a poller prints the partition's progress as it changes: `recovered gen=N`,
//! `waiting to admit writes (l1=.. authority=..)`, and `ready` once node 1 admits writes: its L1
//! admits and its A1 holds a grant. `not ready: writes not admitted` when either half stops, the
//! waiting line then saying which. When node 1's grant is fenced, that line says why. While A1
//! still polls its own record it adds that writes resume by themselves, so the node is not
//! restarted (a restarted owner stays out until the folder is opened again); once the poll has
//! stopped, or for a frozen, foreign-boot or other-authority record, it says nothing in M9
//! replaces the grant and writes stay stopped for the run. After a secondary restarts,
//! L1 still admits writes for a while, so the line reads `ready for now; writes pause soon, at
//! the latest about 2 s after the next write, because ..` until they do: about 2 s after the
//! restart, or, after a fence, about 2 s after the next write (tester q8). A put before `ready`
//! is refused, never left hanging. A recovery committed below `Active` that does not activate
//! prints `stalled node=N recovery_rebuild_stalled ...`, and again whenever the line changes:
//!
//! - when F1 pinned its rebuild, at F1's rebuild deadline (the discovery window, ~2 s) with
//!   `unproven=[..]`, the copies that have not proved the pinned point;
//! - when F1 never pinned it, after `REBUILD_PIN_WAIT_MILLIS` (5 s), with `waited_ms=` and
//!   "F1 never pinned its rebuild".
//!
//! The line clears when the partition activates, or when a newer recovery starts watching its
//! own rebuild, and the poller then prints `stall cleared node=N recovery=.. recovered=..
//! admits=..`.
//!
//! The Db's control store follows the rEtcd leader (`support/hostile_store.rs`): a call a
//! voter answers `NotLeader`, or refuses because it stopped, sends the next call to the leader
//! then, logged as `control_store_rebind`.
//!
//! The JSONL log goes to `<log-dir>/rdb_dev.jsonl`; its path is printed to stderr as `log=`.
//!
//! Membership and placement (#80 S4): `admin add-node`, `admin remove-node`, `admin rebalance`,
//! `admin drain` and `admin placement`. A bare `admin` line in a session prints every admin
//! verb's usage, these included.
//!
//! `rdb_dev admin plan <inventory.json> [--max-moves K]` (M11, model only) starts nothing and
//! talks to no cluster. It reads an inventory file (nodes, and where each partition's copies and
//! primary are; format in `docs/rdb/placement-plan.md`), plans at most K steps (no limit without
//! the flag), prints one line per step with its reason (`admin move <from> <to>`, the session
//! line above, for a copy move of partition 1, a `step:` line for anything no live command
//! takes), then
//! `after:` with the skews and one `residual:` line per claim left unmet. Nothing is applied. A file that does not read, or an inventory that does not add up,
//! prints `rdb_dev admin plan: ..` to stderr and exits 2.

#[path = "support/hostile_store.rs"]
mod hostile_store;
#[path = "../../rdb-value/examples/doc_scenario/json.rs"]
mod json;
#[path = "support/replica_status.rs"]
mod replica_status;

use std::io::{BufRead, Write as _};
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use config_core::{
    ConfigStore, GetRequest, ListRequest, MutationOutcome, NodeId as VoterId, PutRequest,
};
use config_testkit::cluster::{Cluster, StorageKind};
use config_testkit::TestTimers;
use rdb_api::admin::{self, Clearance};
use rdb_api::host::NodeStatus;
use rdb_api::net::faults::Faults;
use rdb_api::net::wire::Label;
use rdb_api::net::{certs, LinkState, Net, NetConfig, PROTOCOL_VERSION};
use rdb_api::transport::Links;
use rdb_api::{
    ApiError, Change, CollectionKind, Db, DbConfig, Delta, ElemOp, Expected, Int, ListEdit, Look,
    Op, OpenError, Path, PutError, ReadOk, Timeouts, Token, TxnPut, Value,
};
use rdb_core::authority::grant::{ClearRefusal, GrantRecord};
use rdb_core::authority::partition::{PartitionLifecycle, PartitionRecord, PartitionRoot};
use rdb_core::contracts::authority::DenyReason;
use rdb_core::contracts::control::ControlKey;
use rdb_core::contracts::errors::RetryRule;
use rdb_core::contracts::event::Budgets;
use rdb_core::contracts::ids::{
    AffinityId, BootId, Generation, NodeId, PartitionId, ReplicaRole, RequestId,
};
use rdb_core::contracts::txn::{TxnRequest, TxnStatus};
use sha2::{Digest as _, Sha256};

use hostile_store::{HostileStore, ListFault, PutFault};

/// The control voters' Raft timers. Faster than the harness default, whose failover can outlast
/// A1's write horizon (walk 1L): `tests::control_failover_millis` is 1000 ms here, 3000 ms there.
const CONTROL_TIMERS: TestTimers = TestTimers {
    heartbeat: Duration::from_millis(100),
    election_timeout_min: Duration::from_millis(300),
    election_timeout_max: Duration::from_millis(500),
};

#[derive(Debug)]
struct Args {
    dir: PathBuf,
    log_dir: PathBuf,
    script: Option<PathBuf>,
    keep: bool,
    hold: Vec<(NodeId, NodeId)>,
    /// How long a put waits for its answer. Short values reach the Db's own timeout,
    /// before the kernel answers (walk w24).
    put_timeout: Option<std::time::Duration>,
    /// T1's dedup cap, lowered as a dev budget.
    dedup_cap: Option<usize>,
    /// How long a published write's answer is retained, shortened as a dev budget.
    dedup_retention: Option<Duration>,
    /// `--history-keep-ms N`: how long each node keeps its History, shortened so a trim and a
    /// snapshot rebuild can be reached by hand (issue #61). Unset keeps the 30-minute default.
    history_keep: Option<Duration>,
    history_reclaim_max_sst_bytes: Option<u64>,
    /// `--control E`: an external rEtcd's client endpoints. The run then starts no voters and
    /// never removes `--dir`, so a later run can reopen it.
    control: Option<Vec<String>>,
    /// `--control-tls T` (#80 S2): mutual TLS to `--control`, from `certs::load_control(T)`.
    control_tls: Option<PathBuf>,
    /// `--requests F`: where each recorded write request is appended, for a later run's `retry`.
    requests: Option<PathBuf>,
    /// `--abort-after-commit`: abort the whole process once a recovery commits, before it is
    /// linked or marked activated (A-R184). The next open must roll it forward.
    abort_after_commit: bool,
    /// `--pause-before-sync <node>=<ms>`, repeatable: that node's next barrier sync sleeps
    /// `ms` before it fsyncs, once (A-R198).
    pause_before_sync: Vec<(NodeId, Duration)>,
    /// `--nodes N=E,..`: app-only mode (A-R245). This process runs no node; it reaches node N
    /// at peer address E over mTLS links, as app `--app`. Empty: the three nodes run here.
    nodes: std::collections::BTreeMap<NodeId, String>,
    /// `--cert-dir D`: the run's certificates, read for `--nodes`.
    cert_dir: Option<PathBuf>,
    /// `--app NAME`: the app certificate `--nodes` dials as. `admin move` and `admin rebuild`
    /// need an admin app (`rdb_node --admin-apps`, which `lr` sets to `admin`; A-R479, A-R480).
    app: String,
    /// `--partitions N`: how many partitions to form (issue #79).
    partitions: Option<u32>,
    /// `--help` or `-h`: print [`usage`] and exit 0, running nothing.
    help: bool,
}

/// The usage: this file's own `//!` header, so the help and the source comment cannot drift.
/// The header's code fences are left out; everything else is printed as written.
fn usage() -> String {
    include_str!("rdb_dev.rs")
        .lines()
        .take_while(|line| line.starts_with("//!"))
        .map(|line| {
            line.strip_prefix("//! ")
                .or_else(|| line.strip_prefix("//!"))
                .unwrap_or(line)
        })
        .filter(|line| !line.starts_with("```"))
        .fold(String::new(), |mut text, line| {
            text.push_str(line);
            text.push('\n');
            text
        })
}

fn parse(mut args: impl Iterator<Item = String>) -> Result<Args, String> {
    let pid = std::process::id();
    let mut parsed = Args {
        dir: PathBuf::from(format!("C:/rdb_test_data/m9/dev-{pid}")),
        log_dir: PathBuf::from(format!("C:/rdb_test_data/m9/logs-{pid}")),
        script: None,
        keep: false,
        hold: Vec::new(),
        put_timeout: None,
        dedup_cap: None,
        dedup_retention: None,
        history_keep: None,
        history_reclaim_max_sst_bytes: None,
        control: None,
        control_tls: None,
        requests: None,
        abort_after_commit: false,
        pause_before_sync: Vec::new(),
        nodes: std::collections::BTreeMap::new(),
        cert_dir: None,
        app: "admin".to_owned(),
        partitions: None,
        help: false,
    };
    while let Some(arg) = args.next() {
        let mut value = |name: &str| args.next().ok_or_else(|| format!("{name} needs a value"));
        match arg.as_str() {
            "--dir" => parsed.dir = PathBuf::from(value("--dir")?),
            "--log-dir" => parsed.log_dir = PathBuf::from(value("--log-dir")?),
            "--script" => parsed.script = Some(PathBuf::from(value("--script")?)),
            "--keep" => parsed.keep = true,
            "--partitions" => {
                let text = value("--partitions")?;
                parsed.partitions = Some(
                    text.parse()
                        .map_err(|_| format!("--partitions takes a count, not {text:?}"))?,
                );
            }
            "--help" | "-h" => {
                parsed.help = true;
                return Ok(parsed);
            }
            "--abort-after-commit" => parsed.abort_after_commit = true,
            "--pause-before-sync" => parsed
                .pause_before_sync
                .push(parse_pause(&value("--pause-before-sync")?)?),
            "--requests" => parsed.requests = Some(PathBuf::from(value("--requests")?)),
            "--control" => {
                let endpoints: Vec<String> = value("--control")?
                    .split(',')
                    .map(str::trim)
                    .filter(|e| !e.is_empty())
                    .map(str::to_owned)
                    .collect();
                if endpoints.is_empty() {
                    return Err("--control takes host:port[,host:port...]".to_owned());
                }
                // Tester paper cut (W1 --control): `--control notanendpoint` was taken, and
                // the run said only `unavailable` once it tried to open.
                if let Some(bad) = endpoints.iter().find(|e| !is_host_port(e)) {
                    return Err(format!(
                        "--control: {bad:?} is not host:port; --control takes \
                         host:port[,host:port...]"
                    ));
                }
                parsed.control = Some(endpoints);
            }
            "--put-timeout-ms" => {
                let text = value("--put-timeout-ms")?;
                let millis = text
                    .parse::<u64>()
                    .map_err(|_| format!("--put-timeout-ms takes a number, not {text:?}"))?;
                parsed.put_timeout = Some(std::time::Duration::from_millis(millis));
            }
            "--dedup-cap" => {
                let text = value("--dedup-cap")?;
                parsed.dedup_cap = Some(
                    text.parse::<usize>()
                        .map_err(|_| format!("--dedup-cap takes a number, not {text:?}"))?,
                );
            }
            "--dedup-retention-ms" => {
                let text = value("--dedup-retention-ms")?;
                let millis = text
                    .parse::<u64>()
                    .map_err(|_| format!("--dedup-retention-ms takes a number, not {text:?}"))?;
                parsed.dedup_retention = Some(Duration::from_millis(millis));
            }
            "--history-keep-ms" => {
                let text = value("--history-keep-ms")?;
                let millis = text
                    .parse::<u64>()
                    .map_err(|_| format!("--history-keep-ms takes a number, not {text:?}"))?;
                parsed.history_keep = Some(Duration::from_millis(millis));
            }
            "--history-reclaim-max-sst-bytes" => {
                let text = value("--history-reclaim-max-sst-bytes")?;
                let bytes = text.parse::<u64>().ok().filter(|bytes| *bytes > 0);
                parsed.history_reclaim_max_sst_bytes = Some(bytes.ok_or_else(|| {
                    format!(
                        "--history-reclaim-max-sst-bytes takes a positive byte limit, not {text:?}"
                    )
                })?);
                if !cfg!(unix) {
                    return Err("background History reclaim is supported only on Unix".into());
                }
            }
            "--hold" => {
                for pair in value("--hold")?.split(',') {
                    parsed.hold.push(parse_pair(pair)?);
                }
            }
            "--nodes" => {
                for pair in value("--nodes")?
                    .split(',')
                    .filter(|p| !p.trim().is_empty())
                {
                    let (node, addr) = pair
                        .trim()
                        .split_once('=')
                        .ok_or_else(|| format!("--nodes: {pair:?} is not N=host:port"))?;
                    let node = parse_any_node(node).map_err(|e| format!("--nodes: {e}"))?;
                    parsed.nodes.insert(node, addr.trim().to_owned());
                }
            }
            "--cert-dir" => parsed.cert_dir = Some(PathBuf::from(value("--cert-dir")?)),
            "--control-tls" => parsed.control_tls = Some(PathBuf::from(value("--control-tls")?)),
            "--app" => parsed.app = value("--app")?,
            // A slice 2 flag this build does not run yet (W7 day 1): refused by name before
            // anything starts, never as an unknown argument.
            flag @ "--client-id" => {
                value(flag)?;
                return Err(format!("not built yet: {flag} N; nothing was started"));
            }
            other => return Err(format!("unknown argument {other:?}")),
        }
    }
    // Review r1: without --control the run starts its own plaintext voters, so a TLS folder
    // would be read by nothing.
    if parsed.control_tls.is_some() && parsed.control.is_none() {
        return Err("--control-tls needs --control: the rEtcd it dials over TLS".to_owned());
    }
    app_only_check(&parsed)?;
    Ok(parsed)
}

/// `--nodes` needs `--cert-dir` and `--control`, and refuses each flag that sets up a node this
/// process runs: with `--nodes` it runs none, so such a flag would do nothing (A-R245).
fn app_only_check(args: &Args) -> Result<(), String> {
    if args.nodes.is_empty() {
        return match (&args.cert_dir, args.app.as_str()) {
            (Some(_), _) => Err("--cert-dir is read only with --nodes".to_owned()),
            (None, "admin") => Ok(()),
            (None, _) => Err("--app is read only with --nodes".to_owned()),
        };
    }
    if args.cert_dir.is_none() {
        return Err("--nodes needs --cert-dir: the run's certificates".to_owned());
    }
    if args.control.is_none() {
        return Err("--nodes needs --control: the rEtcd the nodes use".to_owned());
    }
    let local_only = [
        ("--hold", !args.hold.is_empty()),
        ("--dedup-cap", args.dedup_cap.is_some()),
        ("--dedup-retention-ms", args.dedup_retention.is_some()),
        ("--history-keep-ms", args.history_keep.is_some()),
        (
            "--history-reclaim-max-sst-bytes",
            args.history_reclaim_max_sst_bytes.is_some(),
        ),
        ("--abort-after-commit", args.abort_after_commit),
        ("--pause-before-sync", !args.pause_before_sync.is_empty()),
    ];
    match local_only.iter().find(|(_, set)| *set) {
        Some((flag, _)) => Err(format!(
            "{flag} sets up a node this process runs; with --nodes it runs none"
        )),
        None => Ok(()),
    }
}

/// The rEtcd client for `--control E`: plaintext, or mutual TLS under `--control-tls T` with
/// the cluster id from the client certificate (#80 S2, ADR-rdb-0024).
fn connect_control(
    endpoints: &[String],
    tls: Option<&std::path::Path>,
) -> Result<config_client::GrpcClient, String> {
    let Some(dir) = tls else {
        return config_client::GrpcClient::connect(
            endpoints.to_vec(),
            config_client::GrpcClientOptions::default(),
        )
        .map_err(|e| e.to_string());
    };
    let tls = rdb_api::net::certs::load_control(dir).map_err(|e| format!("--control-tls: {e}"))?;
    let client = config_client::GrpcClient::connect(
        endpoints.to_vec(),
        config_client::GrpcClientOptions {
            tls: config_client::TlsMode::MutualTls(tls.mtls),
            ..config_client::GrpcClientOptions::default()
        },
    )
    .map_err(|e| e.to_string())?
    .with_cluster_id(tls.cluster);
    tracing::info!(cluster = %tls.cluster, principal = %tls.principal, "control_tls");
    Ok(client)
}

/// Whether `text` is `host:port`: a host, a colon, and a port number from 1 to 65535.
fn is_host_port(text: &str) -> bool {
    text.rsplit_once(':')
        .is_some_and(|(host, port)| !host.is_empty() && port.parse::<u16>().is_ok_and(|p| p > 0))
}

/// A node of a run with spares (M11 WS A): 1 to [`rdb_api::db::MAX_NODES`]. [`parse_node`]
/// keeps 1 to 3 for every command that acts on a member.
fn parse_any_node(text: &str) -> Result<NodeId, String> {
    let max = rdb_api::db::MAX_NODES;
    match text.trim().parse::<u32>() {
        Ok(n) if (1..=max).contains(&n) => Ok(NodeId(n)),
        _ => Err(format!("{text:?}: a node is 1 to {max}")),
    }
}

fn parse_node(text: &str) -> Result<NodeId, String> {
    match text.trim().parse::<u32>() {
        Ok(n @ 1..=3) => Ok(NodeId(n)),
        _ => Err(format!("{text:?}: a node is 1, 2 or 3")),
    }
}

/// `--pause-before-sync`'s `<node>=<ms>`; every refusal names the flag.
fn parse_pause(text: &str) -> Result<(NodeId, Duration), String> {
    let (node, millis) = text
        .split_once('=')
        .ok_or_else(|| format!("--pause-before-sync takes <node>=<ms>, not {text:?}"))?;
    let node = parse_node(node).map_err(|e| format!("--pause-before-sync: {e}"))?;
    let millis = millis.trim().parse::<u64>().map_err(|_| {
        format!("--pause-before-sync: {millis:?} is not a number of ms, in {text:?}")
    })?;
    Ok((node, Duration::from_millis(millis)))
}

fn parse_pair(text: &str) -> Result<(NodeId, NodeId), String> {
    let (a, b) = text
        .split_once('-')
        .ok_or_else(|| format!("{text:?}: a link is <a>-<b>"))?;
    let (a, b) = (parse_node(a)?, parse_node(b)?);
    if a == b {
        return Err(format!("{text:?}: a link joins two different nodes"));
    }
    Ok((a, b))
}

/// `admin plan <file> [--max-moves K]`: reads an inventory, prints the plan, applies nothing.
/// Runs before any argument parsing, log or cluster: it reads one file and writes stdout.
fn admin_plan(rest: &[String]) -> ExitCode {
    use rdb_core::placement;
    const USAGE: &str = "usage: rdb_dev admin plan <inventory.json> [--max-moves K]";
    let fail = |message: String| {
        eprintln!("rdb_dev admin plan: {message}");
        ExitCode::from(2)
    };
    let mut file = None;
    let mut max_moves = None;
    let mut words = rest.iter();
    while let Some(word) = words.next() {
        match word.as_str() {
            "--max-moves" => match words.next().map(|k| k.parse::<usize>()) {
                Some(Ok(k)) => max_moves = Some(k),
                _ => return fail(format!("--max-moves takes a whole number; {USAGE}")),
            },
            other if other.starts_with("--") || file.is_some() => {
                return fail(format!("unexpected {other:?}; {USAGE}"));
            }
            other => file = Some(other.to_owned()),
        }
    }
    let Some(file) = file else {
        return fail(format!("no inventory file; {USAGE}"));
    };
    let text = match std::fs::read_to_string(&file) {
        Ok(text) => text,
        Err(e) => return fail(format!("{file}: {e}")),
    };
    let inventory: placement::Inventory = match serde_json::from_str(&text) {
        Ok(inventory) => inventory,
        Err(e) => return fail(format!("{file}: not an inventory: {e}")),
    };
    let plan = match placement::plan(&inventory, max_moves.unwrap_or(usize::MAX)) {
        Ok(plan) => plan,
        Err(e) => return fail(format!("{file}: {e}")),
    };
    println!(
        "plan: {} nodes, {} partitions, max moves {}; model only, nothing is applied",
        inventory.nodes.len(),
        inventory.partitions.len(),
        max_moves.map_or_else(|| "none".to_owned(), |k| k.to_string())
    );
    println!(
        "before: copy skew {}, primary skew {}",
        placement::copy_skew(&inventory),
        placement::primary_skew(&inventory)
    );
    for step in &plan.steps {
        println!("{}", step.line());
    }
    println!(
        "after: {} moves, copy skew {}, primary skew {}",
        plan.steps.len(),
        placement::copy_skew(&plan.after),
        placement::primary_skew(&plan.after)
    );
    let counts = |counts: std::collections::BTreeMap<u32, usize>| {
        counts
            .iter()
            .map(|(node, count)| format!("{node}={count}"))
            .collect::<Vec<_>>()
            .join(" ")
    };
    println!(
        "after: copies per node {}",
        counts(placement::copy_counts(&plan.after))
    );
    println!(
        "after: primaries per node {}",
        counts(placement::primary_counts(&plan.after))
    );
    for residual in &plan.residuals {
        println!("residual: {}", residual.describe());
    }
    if plan.residuals.is_empty() {
        println!("residual: none");
    }
    ExitCode::SUCCESS
}

fn main() -> ExitCode {
    let raw: Vec<String> = std::env::args().skip(1).collect();
    if let [admin, plan, rest @ ..] = raw.as_slice() {
        if admin == "admin" && plan == "plan" {
            return admin_plan(rest);
        }
    }
    let (replica_status, flags) = match raw.as_slice() {
        [admin, command, rest @ ..] if admin == "admin" && command == "replica-status" => {
            match replica_status::take_minimum(rest) {
                Ok((minimum, flags)) => (Some(minimum), flags),
                Err(message) => {
                    eprintln!("rdb_dev: {message}");
                    return ExitCode::from(2);
                }
            }
        }
        _ => (None, raw.as_slice()),
    };
    let args = match parse(flags.iter().cloned()) {
        Ok(args) => args,
        Err(message) => {
            eprintln!("rdb_dev: {message}");
            return ExitCode::from(2);
        }
    };
    if args.help {
        print!("{}", usage());
        return ExitCode::SUCCESS;
    }
    // An existing --dir goes to `Db::open`, which decides whether it can be reopened (M10
    // S1-1); rdb_dev refuses nothing about it itself.
    let mut config = config_log::LogConfig::for_application("rdb_dev");
    config.dir.clone_from(&args.log_dir);
    config.file_name = "rdb_dev.jsonl".to_string();
    let guard = match config_log::init(config) {
        Ok(guard) => guard,
        Err(e) => {
            eprintln!("rdb_dev: log init: {e}");
            return ExitCode::from(2);
        }
    };
    eprintln!("log={}", args.log_dir.join("rdb_dev.jsonl").display());
    if let Some(minimum) = replica_status {
        return run_replica_status(&args, minimum);
    }
    // The gate's port range keeps the voters' port-0 binds out of the host's busy dynamic pool.
    // `run` names the voters' stores under --dir itself; this keeps the harness's own scratch
    // folder there too, never %TEMP%. Only `main` sets it: it is this process's, not a row's.
    if std::env::var_os("RETCD_TEST_PORT_RANGE").is_none() {
        std::env::set_var("RETCD_TEST_PORT_RANGE", "20000-26999");
    }
    if std::env::var_os("RETCD_TEST_DATA_DIR").is_none() {
        std::env::set_var("RETCD_TEST_DATA_DIR", args.dir.join("control"));
    }
    let code = run(&args, Db::open);
    drop(guard);
    code
}

fn run_replica_status(args: &Args, minimum: Option<replica_status::Minimum>) -> ExitCode {
    let result = (|| {
        let endpoints = args
            .control
            .as_deref()
            .filter(|_| !args.nodes.is_empty())
            .ok_or("admin replica-status requires --control and --nodes")?;
        let store = connect_control(endpoints, args.control_tls.as_deref())?;
        if let Some(refusal) = admin::control_tls_refusal(
            args.nodes.iter().map(|(&node, addr)| (node, addr.as_str())),
            store.capabilities().transport_security,
        ) {
            return Err(refusal);
        }
        let rt = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .map_err(|error| format!("runtime: {error}"))?;
        replica_status::check_control_policy(&rt, &store)?;
        let links = connect_app(&rt, args)?;
        let net = links.net().ok_or("no authenticated peer links")?;
        replica_status::observe(&rt, &net, &store, minimum)
    })();
    let lines = result.unwrap_or_else(|error| vec![format!("err admin replica-status: {error}")]);
    if answer_all(&lines) {
        ExitCode::SUCCESS
    } else {
        ExitCode::from(1)
    }
}

/// The run, with `open` in place of [`Db::open`] so a row can fail it.
fn run<Open, Opening>(args: &Args, open: Open) -> ExitCode
where
    Open: FnOnce(DbConfig, Arc<dyn ConfigStore>, tokio::runtime::Handle) -> Opening,
    Opening: std::future::Future<Output = Result<Db, OpenError>>,
{
    let rt = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("rdb_dev: runtime: {e}");
            return ExitCode::from(1);
        }
    };
    // App-only (A-R245): links to the node processes, up before the open, as pilot_kv's are.
    let links = if args.nodes.is_empty() {
        None
    } else {
        match connect_app(&rt, args) {
            Ok(links) => Some(links),
            Err(e) => {
                eprintln!("rdb_dev: --nodes: {e}");
                return ExitCode::from(2);
            }
        }
    };
    let config = DbConfig {
        failover: None,
        partitions: args.partitions,
        ack_floor: true,
        dir: args.dir.clone(),
        hold: args.hold.clone(),
        timeouts: Timeouts {
            put: args.put_timeout.unwrap_or(Timeouts::default().put),
            ..Timeouts::default()
        },
        dedup_cap: args.dedup_cap,
        dedup_retention: args.dedup_retention,
        history_keep: args.history_keep,
        history_budget_bytes: None,
        local: if links.is_some() {
            Vec::new()
        } else {
            rdb_api::db::ALL_NODES.to_vec()
        },
        links,
        client: rdb_api::db::DEFAULT_CLIENT,
        boot: None,
        storage: rdb_api::StorageOptions {
            history_reclaim_max_sst_bytes: args.history_reclaim_max_sst_bytes,
            ..rdb_api::StorageOptions::default()
        },
        addresses: None,
    };
    // Before the voters start (PC-2): a refused option starts nothing.
    if let Err(e) = config.check() {
        eprintln!("rdb_dev: open: {e}");
        return ExitCode::from(1);
    }
    // Whether --dir held anything before this run: such a directory is never removed (M10
    // S1-1), whatever `open` decides about it.
    let existed = std::fs::read_dir(&args.dir).is_ok_and(|mut d| d.next().is_some());
    // Before the open, with `--dir` spelled as `DbConfig::dir` is: the hook matches on it.
    if args.abort_after_commit {
        rdb_api::host::abort_after_commit(&args.dir);
        tracing::warn!(dir = %args.dir.display(), "abort_after_commit_armed");
        say("abort-after-commit: this process aborts once a recovery commits");
    }
    for &(node, pause) in &args.pause_before_sync {
        let node_dir = args.dir.join("nodes").join(node.0.to_string());
        rdb_api::host::pause_before_sync(&node_dir, pause);
        let ms = u64::try_from(pause.as_millis()).unwrap_or(u64::MAX);
        tracing::warn!(node = node.0, ms, "pause_before_sync_armed");
        say(&format!(
            "pause-before-sync: node {}'s next barrier sync sleeps {ms} ms before it fsyncs",
            node.0
        ));
    }
    let (store, local) = match &args.control {
        Some(endpoints) => match connect_control(endpoints, args.control_tls.as_deref()) {
            Ok(client) => {
                say(&format!(
                    "control: external rEtcd at {}",
                    endpoints.join(",")
                ));
                (Arc::new(client) as Arc<dyn ConfigStore>, None)
            }
            Err(e) => {
                eprintln!("rdb_dev: --control: {e}");
                return ExitCode::from(1);
            }
        },
        None => {
            // The voters' data goes under --dir by name, not through RETCD_TEST_DATA_DIR: the
            // environment is the process's, and the rows that call `run` share one process.
            let voters = voters_dir(&args.dir);
            let mut builder = Cluster::builder()
                .nodes(3)
                .storage(StorageKind::ROCKS)
                .timers(CONTROL_TIMERS);
            for id in 1..=3 {
                let node = voters.join(format!("node-{id}"));
                if let Err(e) = std::fs::create_dir_all(&node) {
                    eprintln!("rdb_dev: create {}: {e}", node.display());
                    return ExitCode::from(1);
                }
                builder = builder.data_dir(VoterId(id), node);
            }
            let cluster = Arc::new(rt.block_on(builder.start()));
            let leader = rt.block_on(cluster.leader());
            let hostile = Arc::new(HostileStore::new(&cluster, leader));
            say(&format!("control up: 3 voters, leader {leader:?}"));
            (
                Arc::clone(&hostile) as Arc<dyn ConfigStore>,
                Some((cluster, hostile, voters)),
            )
        }
    };
    tracing::info!(
        dir = %args.dir.display(),
        existed,
        external_control = args.control.is_some(),
        holds = ?args.hold,
        "rdb_dev_start"
    );
    let mut db = match rt.block_on(open(config, Arc::clone(&store), rt.handle().clone())) {
        Ok(db) => db,
        Err(e) => {
            eprintln!("rdb_dev: open: {e}");
            close(store, local, rt, args, existed);
            return ExitCode::from(1);
        }
    };
    // A fresh folder bootstraps; a folder with data takes over from its last run (M10 S1-1).
    // App-only, the open starts no recovery: the node processes run partition 1.
    if !args.nodes.is_empty() {
        say(&format!(
            "app-only: this process runs no node; it reaches partition 1's nodes as app {:?}",
            args.app
        ));
    } else if db.heal_state() == rdb_api::db::HealState::NotNeeded {
        match db.partition_count() {
            1 => say("bootstrap: partition 1 recovery started"),
            n => say(&format!(
                "bootstrap: {n} partitions, recovery started on each primary"
            )),
        }
    } else {
        say("reopen: partition 1 takes over from the last run (heal started)");
        // A-R467: a reopen does not re-add a dropped copy, so the open says so.
        if let Some(out) = left_out_line(&db, &rt, &*store) {
            say(&format!("reopen: {out}"));
        }
    }
    let progress = Progress::default();
    let stop = AtomicBool::new(false);
    let control = local.as_ref().map(|(cluster, hostile, _)| Control {
        cluster,
        store: hostile,
    });
    // A `put&` or `txn&` can answer after the last line: read once the scope has joined it.
    let bg_failed = AtomicBool::new(false);
    let code = std::thread::scope(|scope| {
        scope.spawn(|| poll(&db, &progress, &stop));
        let code = repl(
            scope,
            args,
            &db,
            &rt,
            &store,
            control.as_ref(),
            &progress,
            &bg_failed,
        );
        stop.store(true, Ordering::Relaxed);
        code
    });
    let code = if code == ExitCode::SUCCESS && bg_failed.load(Ordering::Relaxed) {
        ExitCode::from(1)
    } else {
        code
    };
    db.shutdown();
    drop(db);
    close(store, local, rt, args, existed);
    code
}

/// End the run once the Db is gone, whether it opened or not (F-006). The direct client holds
/// the voter's store open: drop every handle on it before the cluster closes its stores, or
/// their RocksDB files outlive the run. Then `--dir` goes, unless `--keep`, `--control`, or
/// it held anything before the run (`existed`): such a directory is the user's, and under
/// `--control` it is meant to be reopened. An empty `--dir` made beforehand goes like a new one.
///
/// The store holds the cluster weakly, so the cluster comes back here unless a call is
/// resolving the leader at this instant; that is waited out for up to 2 s, and past it the
/// voters are not shut down and the run says so.
fn close(
    store: Arc<dyn ConfigStore>,
    local: Option<(Arc<Cluster>, Arc<HostileStore>, PathBuf)>,
    rt: tokio::runtime::Runtime,
    args: &Args,
    existed: bool,
) {
    drop(store);
    if let Some((cluster, hostile, voters)) = local {
        drop(hostile);
        let started = Instant::now();
        let mut shared = cluster;
        let cluster = loop {
            match Arc::try_unwrap(shared) {
                Ok(cluster) => break Some(cluster),
                Err(still) if started.elapsed() >= Duration::from_secs(2) => {
                    eprintln!(
                        "rdb_dev: the cluster is still shared ({} handles); voters not shut down",
                        Arc::strong_count(&still)
                    );
                    break None;
                }
                Err(still) => {
                    shared = still;
                    std::thread::sleep(Duration::from_millis(50));
                }
            }
        };
        if let Some(cluster) = cluster {
            rt.block_on(cluster.shutdown());
            // The cluster leaves a directory it was handed to its caller; with the stores
            // closed, it goes, `--keep` or not, as the cluster's own data root did.
            remove(&voters);
        }
    }
    drop(rt);
    if args.keep || args.control.is_some() {
        return;
    }
    if !existed {
        remove(&args.dir);
    }
}

/// `nodes` under `--nodes`: no node runs here, so none answers a status look from this process
/// (walk a2: each said `boot=? did not answer in time; try again`, which read as a fault).
const APP_ONLY_NODES: &str =
    "nodes: none runs in this process (--nodes); `admin status` says each node's link";

/// How long `--nodes` waits for every link to come up before it goes on with those that are.
const LINK_WAIT: Duration = Duration::from_secs(5);

/// `--nodes`: links that dial every node as app `--app`, modelled on pilot_kv's `connect`
/// (A-R245). Unlike the pilot, a node that is not up is no failure: an admin run is how a dead
/// owner is replaced, so each link's state is said and the run goes on. `Err` only when the
/// certificates cannot be read or the links cannot start.
fn connect_app(rt: &tokio::runtime::Runtime, args: &Args) -> Result<Arc<Links>, String> {
    let label = Label::App(args.app.clone());
    let cert_dir = args
        .cert_dir
        .as_deref()
        .ok_or("--nodes needs --cert-dir: the run's certificates")?;
    let tls = certs::load(cert_dir, &label).map_err(|e| format!("--cert-dir: {e}"))?;
    let peers: Vec<NodeId> = args.nodes.keys().copied().collect();
    let links = Links::new();
    let net = {
        let _entered = rt.enter();
        Net::start(
            NetConfig {
                label,
                boot: BootId(0),
                tls,
                peers: peers.iter().copied().collect(),
                dial: args.nodes.clone(),
                protocol_version: PROTOCOL_VERSION,
                faults: Faults::new(),
                // An app receives no calls (A-R479).
                admin_apps: std::collections::BTreeSet::new(),
            },
            &links,
            None,
        )
        .map_err(|e| format!("links: {e}"))?
    };
    let waited = rt.block_on(net.wait_up(&peers, LINK_WAIT));
    let lines = link_lines(&net.states());
    tracing::info!(app = %args.app, all_up = waited.is_ok(), links = ?lines, "rdb_dev_links");
    lines.iter().for_each(|line| say(line));
    Ok(links)
}

/// What the REPL's `control` verbs reach: the voters, and the Db's store over them.
struct Control<'a> {
    cluster: &'a Arc<Cluster>,
    store: &'a HostileStore,
}

/// A folder for this run's voters under `<dir>/control` that no earlier run left behind.
fn voters_dir(dir: &std::path::Path) -> PathBuf {
    let control = dir.join("control");
    (0_u32..)
        .map(|n| control.join(format!("voters-{}-{n}", std::process::id())))
        .find(|path| !path.exists())
        .expect("a free voters folder")
}

/// Remove `dir`, retrying for up to 2 s while Windows still holds a file the voters closed.
fn remove(dir: &std::path::Path) {
    let started = Instant::now();
    loop {
        match std::fs::remove_dir_all(dir) {
            Ok(()) => return,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return,
            Err(e) if started.elapsed() >= Duration::from_secs(2) => {
                eprintln!("rdb_dev: remove {}: {e}", dir.display());
                return;
            }
            Err(_) => std::thread::sleep(Duration::from_millis(100)),
        }
    }
}

fn say(line: &str) {
    let mut out = std::io::stdout().lock();
    let _ = writeln!(out, "{line}");
    let _ = out.flush();
}

/// Says a command's answer and whether it was not an error: every error answer starts `err `
/// (A-R268: any command answered with an error makes the run exit 1).
fn answer(line: &str) -> bool {
    say(line);
    !line.starts_with("err ")
}

/// [`answer`] for an answer of several lines: says them all, and is false if any is an error.
fn answer_all(lines: &[String]) -> bool {
    // Counted, not `all`: `all` stops at the first error and the rest would go unsaid.
    lines.iter().filter(|line| !answer(line)).count() == 0
}

/// What the poller has seen.
#[derive(Debug, Default)]
struct Progress {
    inner: Mutex<Seen>,
}

#[derive(Debug, Default, Clone)]
struct Seen {
    recovered: Option<Generation>,
    ready: bool,
    waiting: Option<String>,
    /// The reason last printed on a `ready` or `not ready` line.
    reason: Option<String>,
    faults: Vec<String>,
    /// Each node's stall line as last printed, until it clears.
    stalled: std::collections::BTreeMap<u32, String>,
    /// While `wait ready` runs: its own `reached ready` line says ready, so the poller does not
    /// (k237, lead ruling on the G4 follow-up: the poller's `ready` printed before it).
    awaiting_ready: bool,
    /// The node `admin promote` is making the owner, from the promote's start until the owner
    /// read is that node. Between the two the prior owner is fenced `Frozen` and the new one
    /// does not hold the newer generation yet, so the owner read said "writes stay stopped"
    /// (bug bash #65 walk A). The poller says no owner line meanwhile; the promote's own line
    /// answers. A refused promote clears it.
    promoting: Option<NodeId>,
}

impl Progress {
    fn seen(&self) -> Seen {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }
}

/// Print the partition's progress lines as it changes, every 100 ms.
fn poll(db: &Db, progress: &Progress, stop: &AtomicBool) {
    while !stop.load(Ordering::Relaxed) {
        poll_once(db, progress);
        std::thread::sleep(Duration::from_millis(100));
    }
}

/// Whether every node that restarted is back: `owner` did not restart, and its pinned
/// configuration holds each restarted node at the boot it runs now as a regular secondary. The
/// poller's "writes pause soon ... because node N restarted" is then stale, so it is not said
/// (bug bash #65: it stayed the last word after `rebuilt` pinned node 3 again). The refusals'
/// restart note is the `Db`'s and still names the restart.
fn rejoined(owner: &NodeStatus, base: BootId, boot_of: impl Fn(NodeId) -> Option<BootId>) -> bool {
    let restarted = restarted_nodes(base, &boot_of);
    !restarted.is_empty()
        && !restarted.contains(&owner.node)
        && restarted.iter().all(|&node| {
            owner.pinned.iter().any(|member| {
                member.node == node
                    && Some(member.boot) == boot_of(node)
                    && member.role == rdb_core::contracts::ids::ReplicaRole::RegularSecondary
            })
        })
}

/// Sets [`Seen::promoting`].
fn set_promoting(progress: &Progress, promoting: Option<NodeId>) {
    progress
        .inner
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .promoting = promoting;
}

/// The node the poller and notes read as the owner: the `primary` holding the newest
/// generation, else node 1. After `admin promote` the prior owner still says `primary`, with a
/// fenced grant, and holds the older generation (its `recovered` ties the new owner's); reading
/// it printed "writes stay stopped" while the new owner took writes (bug bash #65 walk A).
fn owner_status(nodes: &[NodeStatus]) -> Option<&NodeStatus> {
    nodes
        .iter()
        .filter(|node| node.role == "primary")
        .max_by_key(|node| {
            (
                node.holds.map(|holds| holds.generation),
                std::cmp::Reverse(node.node),
            )
        })
        .or_else(|| nodes.iter().find(|node| node.node == NodeId(1)))
}

/// Print each progress line that changed since it was last printed. The poller calls it every
/// 100 ms, and the REPL before each command, so a change the last command made is said before
/// the next command's output, not inside it. The status is read under the lock, so a line from
/// an older reading never prints after a newer one (tester G4: a `not ready` line read while
/// `admin damage` was in flight printed inside the next `members` listing, after it published).
fn poll_once(db: &Db, progress: &Progress) {
    let mut seen = progress
        .inner
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let nodes = db.node_status();
    for node in &nodes {
        if let Some(fault) = &node.fault {
            let line = format!("fault node={} {fault}", node.node.0);
            if !seen.faults.contains(&line) {
                say(&line);
                seen.faults.push(line);
            }
        }
        if let Some(line) = stall_change(seen.stalled.get(&node.node.0), node) {
            say(&line);
            match &node.stalled {
                Some(stalled) => seen.stalled.insert(node.node.0, stalled.clone()),
                None => seen.stalled.remove(&node.node.0),
            };
        }
    }
    if let Some(to) = seen.promoting {
        if owner_status(&nodes).map(|owner| owner.node) != Some(to) {
            return;
        }
        seen.promoting = None;
    }
    if let Some(owner) = owner_status(&nodes) {
        if owner.recovered.is_some() && owner.recovered != seen.recovered {
            seen.recovered = owner.recovered;
            say(&format!(
                "recovered gen={}",
                owner.recovered.map_or(0, |g| g.0)
            ));
        }
        let admits = owner.admits == Some(true);
        if let Some(line) = ready_step(
            &mut seen,
            db.base_boot(),
            owner,
            db.restart_note()
                .filter(|_| !rejoined(owner, db.base_boot(), |node| db.boot_of(node)))
                .as_deref(),
            &db.links().held(),
            &db.links().dropped(),
        ) {
            say(&line);
        }
        if seen.recovered.is_some() && !admits {
            let why = waiting_line(owner);
            if seen.waiting.as_ref() != Some(&why) {
                say(&why);
                seen.waiting = Some(why);
            }
        }
    } else if db.restart_failed(NodeId(1)) {
        if let Some(line) = stopped_owner_step(&mut seen, db.restart_note().as_deref()) {
            say(&line);
        }
    }
}

/// L1's pause age, in whole seconds rounded up, under the budgets [`Db::open`] runs every node
/// with: a write made while a copy is out stays unsafe and pauses writes this long after it.
const PAUSE_AGE_SECS: u64 = Budgets::SPEC_DEFAULTS.pause_age_millis.div_ceil(1000);

/// What a line says when nothing in M9 brings writes back.
const STUCK: &str =
    "writes stay stopped for this run: to write again, quit and start rdb_dev again";

/// What a line says while writes are paused on a copy that is out, which M10 ends by itself.
const RESUMES: &str = "writes are paused and resume by themselves once the owner re-plans \
                       (the copy rejoins, or is dropped after 10 s out); `wait ready` waits";

/// The reason a `ready` or `not ready` line carries, when a user could act on it wrongly. Each
/// part is derived from the state that decides it (tester walk 7, W7-D1, W7-D2).
///
/// After a restart (`restart_note`), while node 1 still admits writes, L1 pauses them soon: on
/// its own within about 2 s of the restart (walk 6c, tester r1, with no write), and at the
/// latest about [`PAUSE_AGE_SECS`] after the next write, which stays unsafe with a copy out
/// (tester r3). So the line promises "soon" and that bound, never a pause tied only to the
/// next write (W7-D1). Once node 1 does not admit, the line says writes stay stopped only when
/// that holds: the owner itself restarted. L1 paused or reprotecting with a copy out says writes
/// resume ([`RESUMES`]): M10 re-plans or drops the copy (bb, #69 r4). Not admitting because of a fence the poll can lift (FR, tester r3)
/// promises the resume and then the pause (W7-D2).
///
/// A fenced grant. While A1's self-replace poll is live it looks stuck but is not: A1 replaces
/// the grant itself once the old one's expiry is proven, and a restart there would end recovery
/// for the run (Message 6). The line promises that only while the poll is live and the reason
/// is not one [`never_replaced`] names (F-004): once the poll stopped (a frozen, foreign or
/// deleted record, F-016), nothing in M9 lifts the fence.
///
/// With no restart, L1 paused or reprotecting while `held` holds a link of node 1's keeps writes
/// out until those links heal and the copies catch up (W8-D2): the line names the links, fenced
/// or not, as a condition. Without a held link (startup) the copies catch up by themselves.
///
/// Not fenced, with A1's self-replace stopped (W8-D1): stuck, as [`gave_up_line`] says.
///
/// F1 blocked comes first (W10-D1): stuck, as [`blocked_line`] says, over any other reason.
/// F1 resolving its activation resumes by itself ([`resolving_line`]), over the fence's resume
/// line and the held-link line, but never over a stuck state: a fence nothing lifts, a stopped
/// self-replace, or a restart with L1 refusing. After a restart, the pause follows the resume.
fn ready_reason(
    owner: &NodeStatus,
    base: BootId,
    admits: bool,
    restart_note: Option<&str>,
    held: &[(NodeId, NodeId)],
    dropped: &[(NodeId, NodeId)],
) -> Option<String> {
    let fence = owner.fence.filter(|_| !admits);
    if let Some(line) = blocked_line(owner).filter(|_| !admits) {
        return Some(match restart_note {
            Some(note) => format!("{line}; {note}"),
            None => line,
        });
    }
    let gave_up =
        (!admits && fence.is_none() && owner.replace_stopped).then(|| gave_up_line(owner));
    let resolving = resolving_line(owner, held, dropped)
        .filter(|_| !admits && fence.is_none_or(|reason| fence_lifts(owner, reason)));
    let Some(note) = restart_note else {
        if let Some(line) = gave_up
            .or(resolving)
            .or_else(|| waits_on_line(owner, held, dropped))
        {
            return Some(line);
        }
        return match (fence, links_wait(owner, held, dropped)) {
            (Some(reason), _) => Some(fence_line(owner, reason, held, dropped)),
            (None, Some((mode, links))) if !admits => Some(format!(
                "l1={mode} and {links}: writes wait for node {}'s copies to catch \
                 up, which needs those links: heal them (link heal all)",
                owner.node.0
            )),
            (None, _) => None,
        };
    };
    let pause = format!(
        "pause soon, at the latest about {PAUSE_AGE_SECS} s after the next write, because {note}"
    );
    if admits {
        return Some(format!("writes {pause}"));
    }
    // M11 final walk: against this open's base boot, never boot 1, or every node of a reopened
    // folder reads as a restarted owner and a secondary's rebuild printed this line.
    if owner.boot != base {
        return Some(format!("{note}; {STUCK}"));
    }
    // M10 (bb #65 paper cut, #69 walk r4): a copy out no longer stops writes for the run. The
    // owner re-plans with the restarted copy, or drops a copy that stays out, and L1 resumes.
    if let Some(mode) = l1_rejecting(owner) {
        return Some(format!("{note}; l1={mode}: {RESUMES}"));
    }
    if let Some(line) = gave_up {
        return Some(format!("{line}; {note}"));
    }
    if let Some(line) = resolving {
        return Some(format!("{line}; once they resume, they {pause}"));
    }
    Some(match fence {
        Some(reason) if fence_lifts(owner, reason) => {
            format!(
                "{}; once they resume, they {pause}",
                fence_line(owner, reason, held, dropped)
            )
        }
        Some(reason) => format!("{}; {note}", fence_line(owner, reason, held, dropped)),
        None => format!("if they come back, they {pause}"),
    })
}

/// L1's mode while it refuses writes, `paused` or `reprotecting`: with a copy out it waits on
/// that copy and its links, and after a restart nothing in M9 brings the copy back.
fn l1_rejecting(owner: &NodeStatus) -> Option<&str> {
    owner
        .protection
        .as_deref()
        .filter(|mode| matches!(*mode, "paused" | "reprotecting"))
}

/// L1's mode while it refuses writes, and which of `owner`'s links `held` holds or `dropped`
/// drops, when there are both: writes then wait on those links (W8-D2). A dropped direction
/// keeps the copies from catching up as a held link does (M9 S3 resume-line table). The
/// second part reads `links 1-2 are held`, `links 2->1 are dropped`, or both joined by `and`.
fn links_wait<'a>(
    owner: &'a NodeStatus,
    held: &[(NodeId, NodeId)],
    dropped: &[(NodeId, NodeId)],
) -> Option<(&'a str, String)> {
    let mode = l1_rejecting(owner)?;
    Some((mode, node_links(owner, held, dropped)?))
}

/// Which of `owner`'s links `held` holds or `dropped` drops: `links 1-2 are held`,
/// `links 2->1 are dropped`, or both joined by `and`. `None` when there are none.
fn node_links(
    owner: &NodeStatus,
    held: &[(NodeId, NodeId)],
    dropped: &[(NodeId, NodeId)],
) -> Option<String> {
    let names = |links: &[(NodeId, NodeId)], between: &str| -> Vec<String> {
        links
            .iter()
            .filter(|(a, b)| *a == owner.node || *b == owner.node)
            .map(|(a, b)| format!("{}{between}{}", a.0, b.0))
            .collect()
    };
    let parts: Vec<String> = [
        (names(held, "-"), "held"),
        (names(dropped, "->"), "dropped"),
    ]
    .into_iter()
    .filter(|(links, _)| !links.is_empty())
    .map(|(links, how)| format!("links {} are {how}", links.join(", ")))
    .collect();
    (!parts.is_empty()).then(|| parts.join(" and "))
}

/// The line for node 1's queue frozen on a write it applied and has not published
/// (`waits_on`), with its grant not fenced: every write is refused until that write publishes,
/// whatever A1 and L1 say (U1, ruling A-R109). It names the request, as `in_flight` holds it,
/// and its seq. With a link of node 1's held or dropped the copies cannot take it, so the line
/// names those links and says healing them resolves it; without one, it publishes once the
/// copies take it.
fn waits_on_line(
    owner: &NodeStatus,
    held: &[(NodeId, NodeId)],
    dropped: &[(NodeId, NodeId)],
) -> Option<String> {
    let seq = owner.waits_on.filter(|_| owner.fence.is_none())?;
    let node = owner.node.0;
    let what = match owner.in_flight {
        // The kernel's own start record carries a reserved id, not a client's (PB-3).
        Some(request)
            if request == rdb_core::contracts::ids::RequestIdentity::START_RECORD.request =>
        {
            format!("the start record's outcome (seq {})", seq.0)
        }
        // Status does not know an admin damage write: it is another client's (S6 P-3).
        Some(request) if is_damage_request(request) => {
            format!("an admin damage write's outcome (seq {})", seq.0)
        }
        Some(request) => format!("request {}'s outcome (seq {})", request.0, seq.0),
        None => format!("the outcome of seq {}", seq.0),
    };
    Some(match node_links(owner, held, dropped) {
        Some(links) => format!(
            "partition 1 waits on {what}, which node {node} applied and has not published, and \
             {links}; writes resume once it publishes, which needs those links: heal them (link \
             heal all)"
        ),
        None => format!(
            "partition 1 waits on {what}, which node {node} applied and has not published; \
             writes resume once node {node}'s copies take it and it publishes"
        ),
    })
}

/// The line for F1 `Blocked(<reason>)` on node 1: recovery cannot finish, so writes stay out
/// whatever the grant, the links or L1 do (W10-D1). Since A-R102 an unanswered activation
/// resolves instead ([`resolving_line`]), so this is only the recovery CAS or a real dead end.
/// It names the reason and promises no way out.
fn blocked_line(owner: &NodeStatus) -> Option<String> {
    let recovery = owner.recovery.as_deref()?;
    recovery
        .starts_with("Blocked(")
        .then(|| format!("node {}'s recovery is {recovery}, so {STUCK}", owner.node.0))
}

/// The line for F1 `ActivationUnresolved` on node 1: the activation CAS went unanswered (tester
/// r24n: the store down), and F1 reads and proposes again by itself once the store answers
/// (A-R102), so writes come back with no restart. With L1 paused or reprotecting and a link of
/// node 1's held, writes also wait on those links, so the line names both (W11-D1, tester w6:
/// links held again mid-outage, `PROTECTION_PAUSED` after the store answered).
fn resolving_line(
    owner: &NodeStatus,
    held: &[(NodeId, NodeId)],
    dropped: &[(NodeId, NodeId)],
) -> Option<String> {
    if owner.recovery.as_deref() != Some("ActivationUnresolved") {
        return None;
    }
    let node = owner.node.0;
    Some(match links_wait(owner, held, dropped) {
        Some((mode, links)) => format!(
            "node {node}'s recovery is waiting for the control store to confirm activation, \
             l1={mode} and {links}; writes resume only once the store answers \
             and node {node}'s copies catch up, which needs those links: heal them (link heal \
             all)"
        ),
        None => format!(
            "node {node}'s recovery is waiting for the control store to confirm activation; \
             writes resume by themselves once it answers"
        ),
    })
}

/// The line for A1 `unheld` with its self-replace stopped (`replace_stopped`): a freeze, or a
/// record not this boot's, landed between grants, and A1 will not try again (W8-D1, tester
/// r6_3200). Nothing in M9 replaces the grant.
fn gave_up_line(owner: &NodeStatus) -> String {
    let node = owner.node.0;
    format!(
        "node {node}'s grant is {} and node {node} stopped trying for one: its grant record is \
         frozen or not its own; nothing in M9 replaces it, so {STUCK}",
        owner.authority
    )
}

/// Whether A1's self-replace can still lift a fence for `reason`: its poll is live, and the
/// record is not one it answers `Never` ([`never_replaced`]).
const fn fence_lifts(owner: &NodeStatus, reason: DenyReason) -> bool {
    owner.fence_polling && !never_replaced(reason)
}

/// The fenced grant's line: it resumes by itself while [`fence_lifts`], else it is stuck. With
/// L1 paused or reprotecting and a link of node 1's held, the grant comes back by itself and
/// writes still wait on those links (W8-D2, tester r9: `held(grant 3)`, `l1=paused`, writes back
/// only after `link heal all`).
fn fence_line(
    owner: &NodeStatus,
    reason: DenyReason,
    held: &[(NodeId, NodeId)],
    dropped: &[(NodeId, NodeId)],
) -> String {
    let node = owner.node.0;
    if let (true, Some((mode, links))) =
        (fence_lifts(owner, reason), links_wait(owner, held, dropped))
    {
        format!(
            "node {node}'s grant is {}, l1={mode} and {links}; writes resume only \
             once the old grant's expiry is proven and node {node}'s copies catch up, which needs \
             those links: heal them (link heal all); do not restart node {node}: a restarted \
             owner stays out until the folder is opened again",
            owner.authority
        )
    } else if fence_lifts(owner, reason) {
        format!(
            "node {node}'s grant is {}; writes resume by themselves once the old grant's expiry \
             is proven, so do not restart node {node}: a restarted owner stays out until the \
             folder is opened again",
            owner.authority
        )
    } else {
        format!(
            "node {node}'s grant is {}; nothing in M9 replaces it, so {STUCK}",
            owner.authority
        )
    }
}

/// A fence reason whose grant record A1's self-replace answers `Never` (`grant::self_replace`):
/// frozen, another boot's, or under another authority generation. The first poll stops on it,
/// so the line says so from the fence on rather than for one renewal interval later.
const fn never_replaced(reason: DenyReason) -> bool {
    matches!(
        reason,
        DenyReason::Frozen | DenyReason::BootMismatch | DenyReason::AuthorityGenerationChanged
    )
}

/// The `ready` or `not ready` line to print for `owner`, given what was printed last, and what
/// `seen` now holds as printed: on each change of `admits`, and again when a new reason appears
/// (a restart while ready, a fence after the line, a restart after a fence). A reason that goes
/// away prints the bare line, so a promise it made never outlives its state (W8-D1, tester
/// r6_3200: the fence's resume line stayed the last word after A1 stopped, `unheld`).
fn ready_step(
    seen: &mut Seen,
    base: BootId,
    owner: &NodeStatus,
    restart_note: Option<&str>,
    held: &[(NodeId, NodeId)],
    dropped: &[(NodeId, NodeId)],
) -> Option<String> {
    // A queue frozen on a write admits nothing, whatever A1 and L1 say (U1).
    let admits = owner.admits == Some(true) && owner.waits_on.is_none();
    step_line(
        seen,
        admits,
        ready_reason(owner, base, admits, restart_note, held, dropped),
    )
}

/// The poller's line once node 1's restart failed: no process runs it, so `node_status` leaves
/// it out, and writes stay stopped for the run (W7-D3). `restart_note` names the failed
/// restart; it is never `None` after one.
fn stopped_owner_step(seen: &mut Seen, restart_note: Option<&str>) -> Option<String> {
    let note = restart_note?;
    step_line(seen, false, Some(format!("{note}; {STUCK}")))
}

/// The `ready` or `not ready` line for `admits` and `reason`, given what `seen` holds as
/// printed, as [`ready_step`] describes. A bare `ready` waits while `wait ready` runs: that
/// wait ends with its own line and records it as printed ([`wait_ready_line`]).
fn step_line(seen: &mut Seen, admits: bool, reason: Option<String>) -> Option<String> {
    if admits == seen.ready && reason == seen.reason {
        return None;
    }
    if seen.awaiting_ready && admits && reason.is_none() {
        return None;
    }
    let line = match (admits, &reason) {
        (true, None) => "ready".to_owned(),
        (true, Some(why)) => format!("ready for now; {why}"),
        (false, None) => "not ready: writes not admitted".to_owned(),
        (false, Some(why)) => format!("not ready: writes not admitted: {why}"),
    };
    seen.ready = admits;
    seen.reason = reason;
    Some(line)
}

/// The line to print when a node's stall line changes, given the one printed last. Not a node
/// fault (the node keeps serving), so it is not kept with them: a stall that clears says so,
/// or the last stall line would still read as writes paused after the partition healed.
fn stall_change(printed: Option<&String>, node: &NodeStatus) -> Option<String> {
    match (printed, &node.stalled) {
        (Some(was), Some(now)) if was == now => None,
        (_, Some(now)) => Some(format!("stalled node={} {now}", node.node.0)),
        (Some(_), None) => Some(format!(
            "stall cleared node={} recovery={} recovered={} admits={}",
            node.node.0,
            node.recovery.as_deref().unwrap_or("-"),
            node.recovered
                .map_or_else(|| "-".to_owned(), |g| g.0.to_string()),
            node.admits
                .map_or_else(|| "-".to_owned(), |a| a.to_string()),
        )),
        (None, None) => None,
    }
}

fn waiting_line(owner: &NodeStatus) -> String {
    format!(
        "waiting to admit writes (l1={} authority={} {})",
        owner.protection.as_deref().unwrap_or("inert"),
        owner.authority,
        owner.holds.map_or_else(
            || "holds=nothing".to_owned(),
            |h| format!("applied={} durable={}", h.applied, h.durable)
        ),
    )
}

/// `gen= epoch= applied= durable=` of what the node holds, or `holds=nothing` before it holds
/// a lineage: a secondary adopts no generation, so zeros there would read as real (OB2).
fn holds_part(node: &NodeStatus) -> String {
    node.holds.map_or_else(
        || "holds=nothing".to_owned(),
        |h| {
            // #177: a holding read from a restored store keeps no owner epoch; say so, never 0.
            let epoch = h
                .owner_epoch
                .map_or_else(|| "restored".to_owned(), |epoch| epoch.0.to_string());
            format!(
                "gen={} epoch={epoch} applied={} durable={}",
                h.generation.0, h.applied, h.durable
            )
        },
    )
}

/// One command per line; the exit code is 1 when any command failed to parse or a data command
/// (a put, read, write, txn, retry, status or blob verb) was answered with an error, and 2 at
/// once when a line cannot be read. A background put runs on `scope`, so the run waits for it
/// before shutting down; its error sets `bg_failed`, which the caller reads once it has.
#[allow(clippy::too_many_arguments)]
fn repl<'scope, 'env>(
    scope: &'scope std::thread::Scope<'scope, 'env>,
    args: &Args,
    db: &'env Db,
    rt: &tokio::runtime::Runtime,
    shared: &Arc<dyn ConfigStore>,
    control: Option<&Control<'_>>,
    progress: &Progress,
    bg_failed: &'env AtomicBool,
) -> ExitCode {
    // `admin add-node` and `remove-node` take the `Arc`; every other verb the store itself.
    let store: &dyn ConfigStore = &**shared;
    let input: Box<dyn BufRead> = match &args.script {
        Some(path) => match std::fs::File::open(path) {
            Ok(file) => Box::new(std::io::BufReader::new(file)),
            Err(e) => {
                eprintln!("rdb_dev: --script {}: {e}", path.display());
                return ExitCode::from(2);
            }
        },
        None => Box::new(std::io::BufReader::new(std::io::stdin())),
    };
    let mut sent = Sent {
        file: args.requests.clone(),
        ..Sent::default()
    };
    let mut bad = false;
    // `client drop-reply`: the next put that applies loses its reply on the way to the app.
    let mut drop_reply = false;
    let deadline = args.put_timeout.unwrap_or(Timeouts::default().put);
    for line in input.lines() {
        let line = match command(line) {
            Ok(Some(line)) => line,
            Ok(None) => continue,
            Err(e) => {
                tracing::error!(error = %e, "repl_input_failed");
                eprintln!("rdb_dev: {e}");
                return ExitCode::from(2);
            }
        };
        // What the last command changed is said before this one's output (tester G4).
        poll_once(db, progress);
        if args.script.is_some() {
            say(&format!("> {line}"));
        }
        log_command(&line);
        // A value verb reads its JSON from the raw line (risk R1), so it skips `split_words`.
        if let Some(verb) = line
            .split_whitespace()
            .next()
            .filter(|verb| VALUE_VERBS.contains(verb))
        {
            let done = value_scope(&line, db.partition_count()).and_then(|(line, group, id)| {
                let read = match verb {
                    "members" => Some(parse_members(&line)),
                    "items" => Some(parse_items(&line)),
                    _ => None,
                };
                if let Some(read) = read {
                    if id.is_some() {
                        return Err(format!("{verb} reads, so it takes no --as"));
                    }
                    read.map(|(object, look)| {
                        let answer = match group {
                            Some(group) => db.read_in(group, object.as_bytes(), look),
                            None => db.read(object.as_bytes(), look),
                        };
                        bad |= answer.is_err();
                        read_line(answer);
                    })
                } else {
                    parse_change(&line).map(|(object, expect, change)| {
                        let object = object.as_bytes();
                        let answer = match (group, id) {
                            (group, Some(id)) => {
                                let group = group.unwrap_or(rdb_api::db::DEFAULT_GROUP);
                                db.write_as_in(group, id, object, change, expect)
                            }
                            (Some(group), None) => db.write_in(group, object, change, expect),
                            (None, None) => db.write(object, change, expect),
                        };
                        bad |= !write_line(db, answer, &mut sent);
                    })
                }
            });
            if let Err(e) = done {
                say(&format!("usage: {e}; {}", usage_of(verb)));
                bad = true;
            }
            continue;
        }
        // Its K is JSON, read from the raw line as a value verb reads it.
        if line
            .split_whitespace()
            .take(2)
            .eq(["admin", "repair-element"])
        {
            match parse_repair(&line) {
                Ok((object, change)) => {
                    let answer = db.write(object.as_bytes(), change, None);
                    bad |= !kind_write_line(
                        db,
                        "repair ",
                        REPAIR_NOTHING,
                        answer,
                        &mut sent,
                        Kind::Value,
                    );
                }
                Err(e) => {
                    say(&format!("usage: {e}; {REPAIR_USAGE}"));
                    bad = true;
                }
            }
            continue;
        }
        let words = match split_words(&line) {
            Ok(words) => words,
            Err(e) => {
                say(&format!("usage: {e}"));
                bad = true;
                continue;
            }
        };
        let words: Vec<&str> = words.iter().map(String::as_str).collect();
        // Nothing to retry is an answer, not a mistyped line: no `usage:`, and no exit 1.
        if let ["retry", rest @ ..] = words.as_slice() {
            match sent.adopt(rest) {
                Ok(warnings) => warnings.iter().for_each(|w| say(&format!("warn {w}"))),
                Err(e) => {
                    say(&format!("err {e}"));
                    bad = true;
                    continue;
                }
            }
            if let Some(nothing) = sent.nothing_to_retry(rest) {
                say(&nothing);
                continue;
            }
        }
        if let Some(verb) = app_only_refusal(&words).filter(|_| !args.nodes.is_empty()) {
            tracing::warn!(verb, "repl_app_only_refused");
            say(&format!("err {line}: {verb} {APP_ONLY_REFUSED}"));
            bad = true;
            continue;
        }
        if let Some(why) = needs_group(&words, db.partition_count()) {
            // Only the fixed message: the line can carry a value (ADR-0013, as `log_command`).
            tracing::warn!("repl_needs_group");
            say(&format!("err {line}: {why}"));
            bad = true;
            continue;
        }
        if let Some(verb) = not_built(&words) {
            tracing::warn!(verb, "repl_not_built");
            say(&format!("not built yet: {verb}; nothing was done"));
            bad = true;
            continue;
        }
        let outcome = match words.as_slice() {
            ["quit" | "exit"] => break,
            ["put", "--as", n, object, value, rest @ ..] => parse_app_id(n).and_then(|id| {
                let if_version = parse_if_version(rest)?;
                let answer = db.put_as(id, object.as_bytes(), value.as_bytes(), if_version);
                let kind = Kind::Put {
                    object: object.as_bytes().to_vec(),
                    if_version,
                };
                bad |= !app_put_line(db, answer, kind, &mut sent, &mut drop_reply);
                Ok(())
            }),
            ["put", "--as", ..] => Err("put --as <n> <object> <value> [--if-version N]".to_owned()),
            ["put", "--group", group, object, value, rest @ ..] => {
                parse_group(group).and_then(|group| {
                    let if_version = parse_if_version(rest)?;
                    let answer = put_adopted(
                        db,
                        Some(group),
                        object.as_bytes(),
                        value.as_bytes(),
                        if_version,
                    );
                    let kind = Kind::Put {
                        object: object.as_bytes().to_vec(),
                        if_version,
                    };
                    bad |= !app_put_line(db, answer, kind, &mut sent, &mut drop_reply);
                    Ok(())
                })
            }
            ["put", object, value, rest @ ..] => match parse_if_version(rest) {
                Ok(if_version) => {
                    let answer =
                        put_adopted(db, None, object.as_bytes(), value.as_bytes(), if_version);
                    let kind = Kind::Put {
                        object: object.as_bytes().to_vec(),
                        if_version,
                    };
                    bad |= !app_put_line(db, answer, kind, &mut sent, &mut drop_reply);
                    Ok(())
                }
                Err(e) => Err(e),
            },
            ["put-loop", count, gap, rest @ ..] => {
                parse_put_loop(count, gap, rest).map(|(count, gap, object)| {
                    bad |= !put_loop(db, count, gap, object);
                })
            }
            ["put-loop", ..] => Err(PUT_LOOP_USAGE.to_owned()),
            ["probe-all", rest @ ..] => parse_probe_all(rest).map(|(run_for, gap, object)| {
                bad |= !probe_all(db, run_for, gap, object, deadline);
            }),
            ["barrier", "--group", group, generation, seq, rest @ ..] => parse_group(group)
                .and_then(|group| barrier_line(db, group, generation, seq, rest))
                .map(|ok| bad |= !ok),
            ["barrier", generation, seq, rest @ ..] => {
                barrier_line(db, rdb_api::db::DEFAULT_GROUP, generation, seq, rest)
                    .map(|ok| bad |= !ok)
            }
            ["barrier", ..] => Err(BARRIER_USAGE.to_owned()),
            ["changes", partition, rest @ ..] => changes_line(db, partition, rest).map(|ok| bad |= !ok),
            ["changes", ..] => Err(CHANGES_USAGE.to_owned()),
            ["client", "drop-reply"] => {
                say(drop_reply_line(drop_reply));
                drop_reply = true;
                Ok(())
            }
            ["client", ..] => Err("client drop-reply".to_owned()),
            ["put&", object, value, rest @ ..] => parse_if_version(rest).map(|if_version| {
                let (object, value) = ((*object).to_owned(), (*value).to_owned());
                say(&format!("bg {object}: queued"));
                scope.spawn(move || {
                    let answer =
                        put_adopted(db, None, object.as_bytes(), value.as_bytes(), if_version);
                    if answer.is_err() {
                        bg_failed.store(true, Ordering::Relaxed);
                    }
                    say(&format!("bg {object}: {}", put_text(&answer)));
                    bg_note(db, &format!("bg {object}"), &answer);
                });
            }),
            ["txn", rest @ ..] => groupless_op(rest, db.partition_count())
                .and_then(|()| parse_txn(rest, deadline))
                .map(|(deadline, ops)| {
                let answer = db.txn(&txn_puts(&ops), deadline);
                bad |= !put_line(db, answer, Some((&mut sent, Kind::Txn)));
            }),
            ["txn&", rest @ ..] => groupless_op(rest, db.partition_count())
                .and_then(|()| parse_txn(rest, deadline))
                .map(|(deadline, ops)| {
                    say("bg txn: queued");
                    scope.spawn(move || {
                        let answer = db.txn(&txn_puts(&ops), deadline);
                        if answer.is_err() {
                            bg_failed.store(true, Ordering::Relaxed);
                        }
                        say(&format!("bg txn: {}", put_text(&answer)));
                        bg_note(db, "bg txn", &answer);
                    });
                }),
            ["retry", rest @ .., "--payload", value] => {
                sent.pick(rest).and_then(|(request, kind)| {
                    let id = request.identity.request;
                    let (object, if_version) = payload_put(kind, id)?;
                    bad |= !put_line(
                        db,
                        db.put_as(id, &object, value.as_bytes(), if_version),
                        None,
                    );
                    Ok(())
                })
            }
            ["retry", rest @ .., "--deadline-ms", millis] => match millis.parse::<u64>() {
                Ok(ms) => sent.pick(rest).map(|(request, _)| {
                    let deadline = Duration::from_millis(ms);
                    let answer = db.resend_within(request, deadline);
                    sent.resent_within(deadline, &answer);
                    bad |= !put_line(db, answer, None);
                }),
                Err(_) => Err("retry [<request>] --deadline-ms N: N is milliseconds".to_owned()),
            },
            ["retry", rest @ ..] => sent.pick(rest).map(|(request, kind)| {
                let answer = match kind {
                    Kind::Put { .. } | Kind::Value | Kind::Clear => db.resend(request),
                    // A txn waits as it was sent: its own deadline, not the put timeout.
                    Kind::Txn => {
                        let deadline = Duration::from_millis(request.remaining_millis);
                        db.resend_within(request, deadline)
                    }
                };
                bad |= !put_line(db, answer, None);
            }),
            ["get", "--group", group, object] => parse_group(group).map(|group| {
                let answer = db
                    .read_in(group, object.as_bytes(), Look::Doc)
                    .map_err(get_hint);
                bad |= answer.is_err();
                read_line(answer);
            }),
            ["get", object] => {
                let answer = db.read(object.as_bytes(), Look::Doc).map_err(get_hint);
                bad |= answer.is_err();
                read_line(answer);
                Ok(())
            }
            ["blob", "upload", object, rest @ ..] => {
                blob_upload(db, object, rest, &mut sent).map(|ok| bad |= !ok)
            }
            ["blob", "chunk", object, rest @ ..] => {
                blob_chunk(db, object, rest, &mut sent).map(|ok| bad |= !ok)
            }
            ["blob", "publish", object, rest @ ..] => {
                blob_publish(db, object, rest, &mut sent).map(|ok| bad |= !ok)
            }
            ["blob", "gc", object, rest @ ..] => {
                blob_gc(db, object, rest, &mut sent).map(|ok| bad |= !ok)
            }
            ["blob", ..] => Err(BLOB_USAGE.to_owned()),
            ["read", object, rest @ ..] => parse_range(rest).map(|look| {
                let answer = db.read(object.as_bytes(), look);
                bad |= answer.is_err();
                read_line(answer);
            }),
            ["read", ..] => Err(READ_USAGE.to_owned()),
            ["get", object, "--previous"] => {
                let answer = db.get_previous(object.as_bytes());
                bad |= answer.is_err();
                get_line(answer);
                Ok(())
            }
            ["status", "--group", group, rest @ ..] => parse_group(group)
                .and_then(|group| status_line(db, Some(group), &sent, rest))
                .map(|ok| bad |= !ok),
            ["status", rest @ ..] => status_line(db, None, &sent, rest).map(|ok| bad |= !ok),
            // App-only, every node is another process: their links are what this one knows.
            ["nodes"] if !args.nodes.is_empty() => {
                say(APP_ONLY_NODES);
                Ok(())
            }
            ["nodes"] => {
                let answered = db.node_status();
                for node in [1, 2, 3].map(NodeId) {
                    say(&answered
                        .iter()
                        .find(|status| status.node == node)
                        .map_or_else(
                            || missing_node_line(node, db.boot_of(node), db.restart_failed(node)),
                            |status| node_line(status, owner_status(&answered)),
                        ));
                }
                Ok(())
            }
            ["node", "restart", node] => parse_node(node).map(|node| {
                bad |= !answer(&match db.restart_node(node) {
                    Ok(boot) => format!("node {} boot {}", node.0, boot.0),
                    Err(e) => format!("err node restart {}: {e}", node.0),
                });
            }),
            ["node", ..] => Err("node restart <n>: n is 1, 2 or 3".to_owned()),
            ["admin", "where", group] => parse_group(group).map(|group| say(&where_line(db, group))),
            ["admin", "where", ..] => Err("admin where <group>".to_owned()),
            ["admin", "route", group] => parse_group(group).map(|group| {
                bad |= !answer(&route_line(db, group));
            }),
            ["admin", "route", ..] => Err("admin route <group>".to_owned()),
            ["admin", "clear-grant", node] => parse_node(node).map(|node| {
                bad |= !answer(&match rt.block_on(admin::clear_grant(db, store, node)) {
                    Ok(clearance) => clearance_line(clearance, node, db),
                    Err(e) => admin_error_line(node, &e),
                });
            }),
            ["admin", "damage-chunk", object, rest @ ..] => {
                damage_chunk(db, object, rest).map(|ok| bad |= !ok)
            }
            ["admin", "damage", _, ..] => damage_record(db, &line).map(|ok| bad |= !ok),
            ["admin", "fork-copy", node] => parse_node(node).map(|node| {
                bad |= !answer(&fork_copy_line(db, node));
            }),
            ["admin", "fork-copy", ..] => Err(FORK_COPY_USAGE.to_owned()),
            ["admin", "trim-history", rest @ ..] => {
                trim_history_lines(db, rest).map(|lines| bad |= !answer_all(&lines))
            }
            ["admin", "clear", object] => {
                let answer = db.write(object.as_bytes(), Change::Clear, None);
                bad |= !kind_write_line(
                    db,
                    "clear ",
                    "nothing to clear",
                    answer,
                    &mut sent,
                    Kind::Clear,
                );
                Ok(())
            }
            ["admin", "readiness"] => {
                readiness_lines(db).iter().for_each(|line| say(line));
                Ok(())
            }
            ["admin", "promote", rest @ ..] => {
                take_partition(rest).and_then(|(partition, rest)| {
                    parse_promote(&rest).map(|(to, drop)| (partition, to, drop))
                }).map(|(partition, to, drop)| {
                    set_promoting(progress, Some(to));
                    match promote_line(db, partition, to, drop) {
                        Ok(line) => say(&line),
                        Err(line) => {
                            set_promoting(progress, None);
                            say(&line);
                            bad = true;
                        }
                    }
                })
            }
            ["admin", "rebuild", rest @ ..] => parse_rebuild(rest).map(|(node, ask)| {
                let answer = match ask {
                    RebuildAsk::Here { wipe } => {
                        // Said before the owner answers, so it claims nothing a refusal then
                        // contradicts (bb walk paper cut).
                        say(&format!(
                            "rebuild: asking the owner to take node {} out of partition 1 and \
                             back{}; a refusal changes nothing, and an accepted rebuild waits \
                             until node {} is back",
                            node.0,
                            if wipe { ", wiped" } else { "" },
                            node.0
                        ));
                        db.rebuild(node, wipe)
                    }
                    RebuildAsk::Fence => db.rebuild_fence(node),
                };
                match answer {
                    Ok(line) => say(&line),
                    Err(error) => {
                        tracing::warn!(node = node.0, error = %error, "repl_rebuild_refused");
                        say(&format!("err admin rebuild {}: {error}", node.0));
                        bad = true;
                    }
                }
            }),
            ["admin", "status"] => {
                bad |= !answer_all(&admin_status_lines(rt, db, store));
                Ok(())
            }
            ["admin", "forget-tail", rest @ ..] => {
                parse_forget_tail(rest).map(|(release, give_up_live_copy)| {
                    match db.forget_tail(release, give_up_live_copy) {
                        Ok(line) => say(&line),
                        Err(error) => {
                            tracing::warn!(error = %error, "repl_forget_tail_refused");
                            say(&format!("err admin forget-tail: {error}"));
                            bad = true;
                        }
                    }
                })
            }
            ["admin", "ack-possible-loss", rest @ ..] => {
                parse_ack_possible_loss(rest).map(|generation| {
                    match db.ack_possible_loss(generation) {
                        Ok(()) => say(&format!(
                            "ack-possible-loss: partition 1 generation {} cleared",
                            generation.0
                        )),
                        Err(error) => {
                            tracing::warn!(error = %error, "repl_ack_possible_loss_refused");
                            say(&format!("err admin ack-possible-loss: {error}"));
                            bad = true;
                        }
                    }
                })
            }
            ["admin", "move", from, to] => parse_any_node(from).and_then(|from| {
                parse_any_node(to).map(|to| bad |= !move_lines(db, from, to, &say))
            }),
            ["admin", "add-node", rest @ ..] => parse_add_node(rest).map(|ask| {
                let added = admin::add_member(
                    db,
                    rt.handle(),
                    shared,
                    &ask.addr,
                    ask.machine.as_deref(),
                    &ask.unreachable_ok,
                    MEMBERSHIP_LOOK,
                );
                match added {
                    Ok(record) => {
                        tracing::info!(
                            node = record.node.0,
                            addr = %record.addr,
                            machine = %record.machine,
                            "repl_add_node"
                        );
                        say(&added_line(&record));
                    }
                    Err(error) => {
                        tracing::warn!(addr = %ask.addr, error = %error, "repl_add_node_refused");
                        say(&format!("err admin add-node: {error}"));
                        bad = true;
                    }
                }
            }),
            ["admin", "remove-node", rest @ ..] => {
                parse_remove_node(rest).map(|(node, unreachable_ok)| {
                    let removed = admin::remove_member(
                        db,
                        rt.handle(),
                        shared,
                        node,
                        &unreachable_ok,
                        MEMBERSHIP_LOOK,
                    );
                    match removed {
                        Ok(record) => {
                            tracing::info!(node = node.0, "repl_remove_node");
                            say(&removed_line(&record));
                        }
                        Err(error) => {
                            tracing::warn!(
                                node = node.0,
                                error = %error,
                                "repl_remove_node_refused"
                            );
                            say(&format!("err admin remove-node {}: {error}", node.0));
                            bad = true;
                        }
                    }
                })
            }
            ["admin", "rebalance", rest @ ..] => parse_rebalance(rest).map(|max_moves| {
                say(&rebalance_head(max_moves));
                let opts = admin::RebalanceOpts {
                    max_moves: max_moves.unwrap_or(usize::MAX),
                    draining: std::collections::BTreeSet::new(),
                };
                match admin::rebalance(db, rt.handle(), store, &opts) {
                    Ok(report) => {
                        tracing::info!(
                            moves = report.moved.len(),
                            refills = report.refilled.len(),
                            residuals = report.residuals.len(),
                            copy_skew = report.copy_skew,
                            primary_skew = report.primary_skew,
                            "repl_rebalance"
                        );
                        rebalance_lines(&report).iter().for_each(|line| say(line));
                    }
                    Err(error) => {
                        tracing::warn!(error = %error, "repl_rebalance_refused");
                        say(&format!("err admin rebalance: {error}"));
                        bad = true;
                    }
                }
            }),
            ["admin", "drain", rest @ ..] => parse_drain(rest).map(|node| {
                say(&drain_head(node));
                match admin::drain(db, rt.handle(), store, node) {
                    Ok(report) => {
                        tracing::info!(
                            node = node.0,
                            promoted_by_drain = ?report.promoted_by_drain,
                            promoted_elsewhere = ?report.promoted_elsewhere,
                            residuals = report.rebalance.residuals.len(),
                            "repl_drain"
                        );
                        drained_lines(node, &report).iter().for_each(|line| say(line));
                    }
                    Err(error) => {
                        tracing::warn!(node = node.0, error = %error, "repl_drain_refused");
                        say(&format!("err admin drain {}: {error}", node.0));
                        bad = true;
                    }
                }
            }),
            ["admin", "placement"] => {
                match rt.block_on(admin::inventory(store, &std::collections::BTreeSet::new())) {
                    Ok(inventory) => {
                        tracing::info!(
                            nodes = inventory.nodes.len(),
                            partitions = inventory.partitions.len(),
                            "repl_placement"
                        );
                        placement_lines(&inventory).iter().for_each(|line| say(line));
                    }
                    Err(error) => {
                        tracing::warn!(error = %error, "repl_placement_refused");
                        say(&format!("err admin placement: {error}"));
                        bad = true;
                    }
                }
                Ok(())
            }
            ["admin", "placement", ..] => Err(PLACEMENT_USAGE.to_owned()),
            ["admin", ..] => Err(format!(
                "admin status | {PROMOTE_USAGE} | {REBUILD_USAGE} | {MOVE_USAGE} | {FORGET_TAIL_USAGE} | {ACK_POSSIBLE_LOSS_USAGE} | {ADD_NODE_USAGE} | {REMOVE_NODE_USAGE} | {REBALANCE_USAGE} | {DRAIN_USAGE} | {PLACEMENT_USAGE} | admin clear-grant <n>: n is 1, 2 or 3 | admin \
                 clear <object> | \
                 {DAMAGE_USAGE} | \
                 {DAMAGE_RECORD_USAGE} | {REPAIR_USAGE}"
            )),
            ["control", ..] => match control {
                Some(control) => control_verb(&words, &line, rt, control).map(|ok| bad |= !ok),
                None => {
                    bad |= !answer_all(&external_control_lines(&words, &line, rt, store));
                    Ok(())
                }
            },
            ["links"] => {
                let names = |pairs: Vec<(NodeId, NodeId)>| {
                    pairs
                        .iter()
                        .map(|(a, b)| format!("{}-{}", a.0, b.0))
                        .collect::<Vec<_>>()
                };
                say(&format!(
                    "held={:?} dropped={:?}",
                    names(db.links().held()),
                    names(db.links().dropped())
                ));
                Ok(())
            }
            ["link", "heal", "all"] => {
                say(&format!("healed delivered={}", db.links().heal_all()));
                Ok(())
            }
            ["link", verb @ ("hold" | "heal" | "drop"), pair] => parse_pair(pair).map(|(a, b)| {
                if *verb == "hold" {
                    db.links().hold(a, b);
                    say(&format!("held {}-{}", a.0, b.0));
                } else if *verb == "drop" {
                    db.links().drop_direction(a, b);
                    say(&format!("dropping {}->{}", a.0, b.0));
                } else {
                    say(&format!(
                        "healed {}-{} delivered={}",
                        a.0,
                        b.0,
                        db.links().heal(a, b)
                    ));
                }
            }),
            ["wait", what @ ("recovered" | "ready"), rest @ ..] => {
                let secs = rest.first().map_or(Ok(30), |s| s.parse::<u64>());
                match secs {
                    Ok(secs) => {
                        let within = Duration::from_secs(secs);
                        let waited = if *what == "ready" {
                            wait_ready_line(
                                progress,
                                within,
                                WAIT_PROGRESS_EVERY,
                                |slice| db.wait_ready(slice),
                                say,
                            )
                        } else {
                            wait_recovered(progress, within, || db.heal_state())
                        };
                        // A-R467: ready below the copy count says which copy is out.
                        let waited = waited.map(|line| {
                            match left_out_line(db, rt, store).filter(|_| line.starts_with("reached ready")) {
                                Some(out) => format!("{line}; warning: {out}"),
                                None => line,
                            }
                        });
                        match waited {
                            Ok(line) => say(&line),
                            // A script must see that this open will never be ready (A-R191).
                            Err(line) => {
                                say(&line);
                                bad = true;
                            }
                        }
                        Ok(())
                    }
                    Err(_) => Err("wait takes whole seconds".to_owned()),
                }
            }
            ["sleep", millis] => match millis.parse::<u64>() {
                Ok(ms) => {
                    std::thread::sleep(Duration::from_millis(ms));
                    Ok(())
                }
                Err(_) => Err("sleep takes milliseconds".to_owned()),
            },
            _ => Err(format!("unknown command {line:?}")),
        };
        if let Err(e) = outcome {
            say(&format!("usage: {e}"));
            bad = true;
        }
    }
    exit_code(bad, &sent)
}

/// Why a line that names no group cannot run above one partition, in this prompt's own words
/// (issue #79); the `Db` refusals name library calls. `None` when the line may run.
fn needs_group(words: &[&str], partitions: u32) -> Option<String> {
    if partitions <= 1 {
        return None;
    }
    match words {
        ["put" | "get" | "status", "--group", ..] => None,
        [verb @ ("put&" | "put-loop" | "read"), ..] | [verb @ "put", "--as", ..] => Some(format!(
            "{verb} has no --group form and this database has {partitions} partitions: use put \
             --group G or get --group G; nothing was sent"
        )),
        [verb @ "get", _, "--previous"] => Some(format!(
            "{verb} --previous has no --group form and this database has {partitions} \
             partitions; nothing was sent"
        )),
        [verb @ ("put" | "get" | "status"), ..] => Some(format!(
            "{verb} needs --group G: this database has {partitions} partitions; nothing was sent"
        )),
        _ => None,
    }
}

/// The verb a slice-2 command names when this build does not run it yet, or `None` (M10 S2, W7
/// day 1). Such a command answers `not built yet: <verb>; nothing was done` and the run exits 1,
/// so a walk can be written before the verb works and goes red by name, never as `unknown
/// command`. Each line leaves this list when its verb is built.
fn not_built(words: &[&str]) -> Option<&'static str> {
    Some(match words {
        ["admin", "damage-copy", ..] => "admin damage-copy N --seq S",
        ["node", "restart", _, "--wipe"] => "node restart N --wipe",
        ["node", "stop", ..] => "node stop N",
        ["control", "cut", ..] => "control cut N",
        _ => return None,
    })
}

/// `admin promote`'s usage (A-R245).
const PROMOTE_USAGE: &str =
    "admin promote <n> [--partition <p>] [--drop <m>]: n and m are nodes 1 to 8; without \
                             --drop the prior owner is dropped";

/// `admin promote`'s `--partition P`, wherever it stands, and the words left without it.
fn take_partition<'a>(rest: &[&'a str]) -> Result<(Option<PartitionId>, Vec<&'a str>), String> {
    let Some(at) = rest.iter().position(|word| *word == "--partition") else {
        return Ok((None, rest.to_vec()));
    };
    let partition = rest
        .get(at + 1)
        .and_then(|word| word.parse::<u32>().ok())
        .filter(|partition| *partition >= 1)
        .ok_or_else(|| PROMOTE_USAGE.to_owned())?;
    let left = rest[..at].iter().chain(&rest[at + 2..]).copied().collect();
    Ok((Some(PartitionId(partition)), left))
}

/// `admin readiness`: one line per partition, then how many are ready.
fn readiness_lines(db: &Db) -> Vec<String> {
    readiness_text(&db.readiness())
}

/// [`readiness_lines`]' words for what `Db::readiness` saw. A partition that needs an operator
/// (issue #61, `PartitionReady::degraded`) gets a second line, `degraded: <command>`, whether or
/// not it is ready, so the operator sees it without reading logs.
fn readiness_text(seen: &[rdb_api::PartitionReady]) -> Vec<String> {
    let ready = seen.iter().filter(|partition| partition.ready).count();
    let total = seen.len();
    seen.iter()
        .flat_map(|partition| {
            let state = match &partition.reason {
                None => format!(
                    "partition {} owner {} ready",
                    partition.partition.0, partition.owner.0
                ),
                Some(reason) => format!(
                    "partition {} owner {} not ready: {reason:?}",
                    partition.partition.0, partition.owner.0
                ),
            };
            let degraded = partition
                .degraded
                .as_ref()
                .map(|needs| format!("partition {} degraded: {needs}", partition.partition.0));
            std::iter::once(state).chain(degraded)
        })
        .chain(std::iter::once(format!(
            "readiness: {ready} of {total} partitions ready"
        )))
        .collect()
}

/// `admin promote N [--drop M]`'s words after `promote`: the node to own partition 1, and the
/// node to drop, `None` for `Db::promote`'s default, the prior owner. A node cannot be both.
fn parse_promote(rest: &[&str]) -> Result<(NodeId, Option<NodeId>), String> {
    let (to, drop) = match rest {
        [to] => (parse_any_node(to)?, None),
        [to, "--drop", drop] => (parse_any_node(to)?, Some(parse_any_node(drop)?)),
        _ => return Err(PROMOTE_USAGE.to_owned()),
    };
    if drop == Some(to) {
        return Err(format!(
            "node {} cannot be promoted and dropped at once; {PROMOTE_USAGE}",
            to.0
        ));
    }
    Ok((to, drop))
}

/// `admin move`'s usage (M11).
const MOVE_USAGE: &str =
    "admin move <from> <to>: move partition 1's copy from node <from> to node <to> (1 to 8)";

/// How long `admin move` follows a move before it hands back; a move resumes when asked again.
const MOVE_FOLLOW: Duration = Duration::from_secs(120);

/// `admin move <from> <to>` (M11): ask the owner, then ask again about every 500 ms, saying
/// each new line, until the move is done, refused, or [`MOVE_FOLLOW`] passes. A `NOT_PRIMARY`
/// answer is asked again: the `Db` has read the new owner. `true` when the move is done.
fn move_lines(db: &Db, from: NodeId, to: NodeId, say: &dyn Fn(&str)) -> bool {
    let started = Instant::now();
    let mut last = String::new();
    let mut first = true;
    loop {
        match db.move_copy(from, to) {
            Ok(moved) => {
                let line = if moved.done && first {
                    format!("already {}", moved.line)
                } else {
                    moved.line
                };
                if line != last {
                    tracing::info!(from = from.0, to = to.0, done = moved.done, line = %line, "repl_move");
                    say(&line);
                    last = line;
                }
                if moved.done {
                    return true;
                }
            }
            Err(error)
                if error.kind == rdb_api::ErrorKind::NotPrimary
                    && started.elapsed() < MOVE_FOLLOW =>
            {
                tracing::info!(from = from.0, to = to.0, error = %error, "repl_move_reroute");
            }
            Err(error) => {
                tracing::warn!(from = from.0, to = to.0, error = %error, "repl_move_refused");
                say(&format!("err admin move {} {}: {error}", from.0, to.0));
                return false;
            }
        }
        first = false;
        if started.elapsed() >= MOVE_FOLLOW {
            say(&format!(
                "err admin move {} {}: not done after {:?}; it keeps running on the owner: run \
                 `admin move {} {}` again to follow it",
                from.0, to.0, MOVE_FOLLOW, from.0, to.0
            ));
            return false;
        }
        std::thread::sleep(Duration::from_millis(500));
    }
}

/// How long a membership verb waits for each live member's fresh status (#80 S4 T12, S-3): the
/// admin rows' `test_patience(5 s)`. `Db::timeouts` is crate-private, so this is the example's.
const MEMBERSHIP_LOOK: Duration = Duration::from_secs(5);

/// `admin add-node`'s usage (#80 S4 T12).
const ADD_NODE_USAGE: &str = "admin add-node --addr <host:port> [--machine <label>] \
                              [--unreachable-ok <n>]..: name each live member that is down";

/// `admin remove-node`'s usage (#80 S4 T12): the rdb_node path comes first, because drain
/// does not yet work for a node run as rdb_node (#226).
const REMOVE_NODE_USAGE: &str = "admin remove-node <n> [--unreachable-ok <m>]..: for a node run \
                                 as rdb_node, stop it, then remove-node <n> --unreachable-ok \
                                 <n>; for an in-process Db, run admin drain <n> first; \
                                 either way n must own no partition and no partitions/ record \
                                 may pin a copy on it (after a stop, wait until its copies are \
                                 dropped)";

/// `admin rebalance`'s usage (#80 S4 T12).
const REBALANCE_USAGE: &str = "admin rebalance [--max-moves <k>]";

/// `admin drain`'s usage (#80 S4 T12).
const DRAIN_USAGE: &str = "admin drain <n>: n is a node 1 to 8; for a node run as rdb_node, see \
                           #226: stop it and use remove-node --unreachable-ok";

/// `admin placement`'s usage (#80 S4 T12).
const PLACEMENT_USAGE: &str = "admin placement";

/// `admin add-node`'s words, read.
#[derive(Debug, PartialEq, Eq)]
struct AddNodeAsk {
    addr: String,
    machine: Option<String>,
    unreachable_ok: Vec<NodeId>,
}

/// The value after a flag: present and not itself a flag.
fn flag_value<'a>(
    words: &mut std::slice::Iter<'_, &'a str>,
    flag: &str,
    usage: &str,
) -> Result<&'a str, String> {
    match words.next() {
        Some(value) if !value.starts_with("--") => Ok(value),
        _ => Err(format!("{flag} takes a value; {usage}")),
    }
}

/// `admin add-node --addr H:P [--machine L] [--unreachable-ok N]..`'s words after `add-node`.
fn parse_add_node(rest: &[&str]) -> Result<AddNodeAsk, String> {
    let usage = |why: String| format!("{why}; {ADD_NODE_USAGE}");
    let (mut addr, mut machine, mut unreachable_ok) = (None, None, Vec::new());
    let mut words = rest.iter();
    while let Some(word) = words.next() {
        match *word {
            "--addr" if addr.is_none() => {
                addr = Some(flag_value(&mut words, "--addr", ADD_NODE_USAGE)?.to_owned());
            }
            "--machine" if machine.is_none() => {
                machine = Some(flag_value(&mut words, "--machine", ADD_NODE_USAGE)?.to_owned());
            }
            "--unreachable-ok" => {
                let node = flag_value(&mut words, "--unreachable-ok", ADD_NODE_USAGE)?;
                unreachable_ok.push(parse_any_node(node).map_err(usage)?);
            }
            other => return Err(usage(format!("unexpected {other:?}"))),
        }
    }
    let addr = addr.ok_or_else(|| usage("--addr is required".to_owned()))?;
    Ok(AddNodeAsk {
        addr,
        machine,
        unreachable_ok,
    })
}

/// `admin remove-node N [--unreachable-ok M]..`'s words after `remove-node`.
fn parse_remove_node(rest: &[&str]) -> Result<(NodeId, Vec<NodeId>), String> {
    let usage = |why: String| format!("{why}; {REMOVE_NODE_USAGE}");
    let Some((node, flags)) = rest.split_first() else {
        return Err(usage("name the node".to_owned()));
    };
    let node = parse_any_node(node).map_err(usage)?;
    let mut unreachable_ok = Vec::new();
    let mut words = flags.iter();
    while let Some(word) = words.next() {
        match *word {
            "--unreachable-ok" => {
                let other = flag_value(&mut words, "--unreachable-ok", REMOVE_NODE_USAGE)?;
                unreachable_ok.push(parse_any_node(other).map_err(usage)?);
            }
            other => return Err(usage(format!("unexpected {other:?}"))),
        }
    }
    Ok((node, unreachable_ok))
}

/// `admin rebalance [--max-moves K]`'s words after `rebalance`: `None` for no limit.
fn parse_rebalance(rest: &[&str]) -> Result<Option<usize>, String> {
    match rest {
        [] => Ok(None),
        ["--max-moves", k] => k
            .parse::<usize>()
            .map(Some)
            .map_err(|_| format!("--max-moves takes a whole number; {REBALANCE_USAGE}")),
        _ => Err(REBALANCE_USAGE.to_owned()),
    }
}

/// `admin drain N`'s words after `drain`.
fn parse_drain(rest: &[&str]) -> Result<NodeId, String> {
    match rest {
        [n] => parse_any_node(n).map_err(|e| format!("{e}; {DRAIN_USAGE}")),
        _ => Err(DRAIN_USAGE.to_owned()),
    }
}

/// `admin add-node`'s line on success.
fn added_line(record: &rdb_core::authority::node::NodeRecord) -> String {
    format!(
        "added node={} addr={} machine={}",
        record.node.0, record.addr, record.machine
    )
}

/// `admin remove-node`'s line on success: the record as it was before the remove.
fn removed_line(record: &rdb_core::authority::node::NodeRecord) -> String {
    format!(
        "removed node={} addr={} machine={}",
        record.node.0, record.addr, record.machine
    )
}

/// `admin rebalance`'s first line, said before it runs.
fn rebalance_head(max_moves: Option<usize>) -> String {
    format!(
        "rebalance: max moves {}, draining -",
        max_moves.map_or_else(|| "none".to_owned(), |k| k.to_string())
    )
}

/// A [`admin::RebalanceReport`] as `admin rebalance` and `admin drain` print it: one `moved`
/// line per committed copy move, one `refilled` line per refill, one `residual:` line per claim
/// left unmet (or `residual: none`), then the summary line, which counts all three.
fn rebalance_lines(report: &admin::RebalanceReport) -> Vec<String> {
    let mut lines: Vec<String> = report
        .moved
        .iter()
        .map(|step| {
            format!(
                "moved partition={} from={} to={} # {}",
                step.partition,
                step.from,
                step.to,
                step.why.describe()
            )
        })
        .chain(
            report
                .refilled
                .iter()
                .map(|(partition, to)| format!("refilled partition={partition} to={to}")),
        )
        .chain(report.residuals.iter().map(|r| format!("residual: {r}")))
        .collect();
    if report.residuals.is_empty() {
        lines.push("residual: none".to_owned());
    }
    lines.push(format!(
        "rebalance: moves={} refills={} residuals={} copy_skew={} primary_skew={}",
        report.moved.len(),
        report.refilled.len(),
        report.residuals.len(),
        report.copy_skew,
        report.primary_skew
    ));
    lines
}

/// `admin drain`'s first line, said before it runs.
fn drain_head(node: NodeId) -> String {
    format!(
        "drain: node {}; moving its copies off, then promoting what it owns, then refilling",
        node.0
    )
}

/// `admin drain`'s lines after its first: the report's last rebalance as [`rebalance_lines`]
/// prints it, then `drained`. The first pass (the moves before the freeze) is not listed:
/// [`admin::DrainReport`] keeps only the last rebalance, after the promotes.
fn drained_lines(node: NodeId, report: &admin::DrainReport) -> Vec<String> {
    let list = |partitions: &[u32]| {
        partitions
            .iter()
            .map(u32::to_string)
            .collect::<Vec<_>>()
            .join(",")
    };
    let mut lines = rebalance_lines(&report.rebalance);
    lines.push(format!(
        "drained node={} promoted_by_drain=[{}] promoted_elsewhere=[{}]",
        node.0,
        list(&report.promoted_by_drain),
        list(&report.promoted_elsewhere)
    ));
    lines
}

/// `admin placement`'s lines (#80 S4 T12): the inventory the records give, read only.
/// `placement: nodes=N partitions=P`, then one line per node,
/// `placement node=N machine=L state=S copies=C primaries=R`, where `S` is the inventory's
/// state word, one of `ok`, `draining`, `full` or `unhealthy` (`NodeState::name`), then
/// `placement: copy_skew=C primary_skew=S`. `copies` and `primaries` count every partition that
/// names the node, whatever its state, so a node that must empty still shows what it holds;
/// the skews are `placement`'s, over the nodes in service.
fn placement_lines(inventory: &rdb_core::placement::Inventory) -> Vec<String> {
    use rdb_core::placement;
    let holding = |id: u32| {
        let partitions = &inventory.partitions;
        (
            partitions.iter().filter(|p| p.copies.contains(&id)).count(),
            partitions.iter().filter(|p| p.primary == id).count(),
        )
    };
    std::iter::once(format!(
        "placement: nodes={} partitions={}",
        inventory.nodes.len(),
        inventory.partitions.len()
    ))
    .chain(inventory.nodes.iter().map(|node| {
        let (copies, primaries) = holding(node.id);
        format!(
            "placement node={} machine={} state={} copies={copies} primaries={primaries}",
            node.id,
            node.machine,
            node.state.name(),
        )
    }))
    .chain(std::iter::once(format!(
        "placement: copy_skew={} primary_skew={}",
        placement::copy_skew(inventory),
        placement::primary_skew(inventory)
    )))
    .collect()
}

/// `admin status`'s members line (M11): each node the owner's commit pins, with its role, then
/// each node this process knows of that it does not pin: a spare or a copy left out. When the
/// owner does not answer, as when it is lost and `lr` prints the promote that ends the wait,
/// the members come from `partitions/1`, which every commit writes through its CAS, and the
/// line says so (lead ruling on dev-a item 3: `promote_hint` names only a node with a copy).
fn members_line(db: &Db, rt: &tokio::runtime::Runtime, store: &dyn ConfigStore) -> String {
    let known: Vec<NodeId> = match db.links().net() {
        Some(net) => net.states().keys().copied().collect(),
        None => vec![NodeId(1), NodeId(2), NodeId(3)],
    };
    let in_process = db.links().net().is_none();
    let error = match db.pinned_members() {
        Ok((owner, pinned)) => {
            let pinned: Vec<(NodeId, ReplicaRole)> = pinned
                .iter()
                .map(|member| (member.node, member.role))
                .collect();
            return members_text(
                &pinned,
                &known,
                in_process,
                &format!("as node {} pins them", owner.0),
            );
        }
        Err(error) => error,
    };
    let body = rt
        .block_on(store.get(GetRequest {
            key: Bytes::from(ControlKey::Partition(PartitionId(1)).encode()),
        }))
        .ok()
        .and_then(|read| read.record)
        .map(|record| record.value);
    body.and_then(|body| record_members_line(&body, &known, in_process, &error.to_string()))
        .unwrap_or_else(|| format!("members: unknown: {error}"))
}

/// The members line from a `partitions/1` body, for an owner that did not answer (`why`).
/// `None` for a body that names no members (layout 3 and older).
fn record_members_line(
    body: &[u8],
    known: &[NodeId],
    in_process: bool,
    why: &str,
) -> Option<String> {
    let members = rdb_core::authority::partition::RecordMember::decode_all(body)?;
    let pinned: Vec<(NodeId, ReplicaRole)> = members
        .iter()
        .map(|member| (member.node, member.role))
        .collect();
    Some(members_text(
        &pinned,
        known,
        in_process,
        &format!("as partitions/1 names them; {why}"),
    ))
}

/// `members 1=owner 2=regular 4=shadow; not pinned 3 (<source>)`.
fn members_text(
    pinned: &[(NodeId, ReplicaRole)],
    known: &[NodeId],
    in_process: bool,
    source: &str,
) -> String {
    let roles = pinned
        .iter()
        .map(|(node, role)| format!("{}={}", node.0, role_word(*role)))
        .collect::<Vec<_>>()
        .join(" ");
    let pinned: Vec<NodeId> = pinned.iter().map(|(node, _)| *node).collect();
    if let Some(out) = out_line(&pinned, known, in_process) {
        return format!("members {roles}; {out} ({source})");
    }
    let out = known
        .iter()
        .filter(|node| !pinned.contains(node))
        .map(|node| node.0.to_string())
        .collect::<Vec<_>>();
    let out = if out.is_empty() {
        "none".to_owned()
    } else {
        out.join(" ")
    };
    format!("members {roles}; not pinned {out} ({source})")
}

/// A-R467: while partition 1 pins fewer copies than its copy count, an unpinned node may be a
/// copy to bring back. In process the three nodes are all copies and there are no spares, so
/// each unpinned one is named: `node 3 is out of partition 1: run `admin rebuild 3``. A reopen
/// does not re-add a dropped copy (M11 T6 pins the record's members), so this is how the reader
/// learns of it. Over lr (`in_process` false) this process knows nodes only by their links and
/// cannot tell a dropped copy from a spare (A-R469), so it names none and lists the unpinned
/// ones; the dropped node's own open logs `db_open_copy_left_out`. `None` at the full count: an
/// unpinned node is then a spare, which the members line says as `not pinned N`.
fn out_line(pinned: &[NodeId], known: &[NodeId], in_process: bool) -> Option<String> {
    let copies = rdb_api::admin::RF;
    if pinned.len() >= copies {
        return None;
    }
    let unpinned: Vec<&NodeId> = known.iter().filter(|node| !pinned.contains(node)).collect();
    if unpinned.is_empty() {
        return None;
    }
    if !in_process {
        let listed: Vec<String> = unpinned.iter().map(|node| node.0.to_string()).collect();
        return Some(format!(
            "partition 1 has {} of {copies} copies; not pinned: {}; if one of these held a copy, \
             run `admin rebuild N` for it",
            pinned.len(),
            listed.join(" ")
        ));
    }
    let out: Vec<String> = unpinned
        .iter()
        .map(|node| {
            format!(
                "node {} is out of partition 1: run `admin rebuild {}`",
                node.0, node.0
            )
        })
        .collect();
    Some(out.join("; "))
}

/// [`out_line`] from the members `partitions/1` pins, which every commit writes: read at the
/// open, before the owner has recovered, and after `wait ready`. `None` when the record is not
/// read, names no members (layout 3 and older), or leaves nothing out.
fn left_out_line(db: &Db, rt: &tokio::runtime::Runtime, store: &dyn ConfigStore) -> Option<String> {
    let known: Vec<NodeId> = match db.links().net() {
        Some(net) => net.states().keys().copied().collect(),
        None => vec![NodeId(1), NodeId(2), NodeId(3)],
    };
    let in_process = db.links().net().is_none();
    let body = rt
        .block_on(store.get(GetRequest {
            key: Bytes::from(ControlKey::Partition(PartitionId(1)).encode()),
        }))
        .ok()?
        .record?
        .value;
    let pinned: Vec<NodeId> = rdb_core::authority::partition::RecordMember::decode_all(&body)?
        .iter()
        .map(|member| member.node)
        .collect();
    out_line(&pinned, &known, in_process)
}

/// `admin rebuild`'s usage (#65).
const REBUILD_USAGE: &str = "admin rebuild <n> [--wipe [--fence]]: n is a node of the cluster, not the owner; `lr rebuild n --wipe` adds --fence once it has stopped n";

/// `admin ack-possible-loss`'s usage (#177).
const ACK_POSSIBLE_LOSS_USAGE: &str = "admin ack-possible-loss --partition 1 --generation <G>";

/// `admin ack-possible-loss`'s words after `ack-possible-loss`: the generation. `--partition`
/// is required and must be 1, the one partition this tool runs.
fn parse_ack_possible_loss(rest: &[&str]) -> Result<Generation, String> {
    let usage = |why: &str| format!("{why}; {ACK_POSSIBLE_LOSS_USAGE}");
    let (mut partition, mut generation) = (None, None);
    let mut words = rest.iter();
    while let Some(word) = words.next() {
        let value = |flag: &str, words: &mut std::slice::Iter<&str>| {
            let value = words
                .next()
                .ok_or_else(|| usage(&format!("{flag} takes a number")))?;
            value
                .parse::<u64>()
                .map_err(|_| usage(&format!("{flag} {value} is not a number")))
        };
        match *word {
            "--partition" => partition = Some(value("--partition", &mut words)?),
            "--generation" => generation = Some(value("--generation", &mut words)?),
            other => return Err(usage(&format!("unknown word {other}"))),
        }
    }
    match partition {
        Some(1) => {}
        Some(other) => {
            return Err(usage(&format!(
                "partition {other}: this tool runs partition 1"
            )))
        }
        None => return Err(usage("--partition is required")),
    }
    generation
        .map(Generation)
        .ok_or_else(|| usage("--generation is required"))
}

/// `admin forget-tail`'s usage (issue #105).
const FORGET_TAIL_USAGE: &str = "admin forget-tail --partition 1 (--through <H> [--give-up-live-copy] | --no-intact-copy | both)";

/// `admin forget-tail`'s words after `forget-tail`: the release and `--give-up-live-copy`.
/// `--partition` is required and must be 1, the one partition this tool runs.
fn parse_forget_tail(
    rest: &[&str],
) -> Result<(rdb_core::contracts::recovery::TailRelease, bool), String> {
    let usage = |why: &str| format!("{why}; {FORGET_TAIL_USAGE}");
    let mut release = rdb_core::contracts::recovery::TailRelease::default();
    let mut give_up_live_copy = false;
    let mut partition = None;
    let mut words = rest.iter();
    while let Some(word) = words.next() {
        match *word {
            "--partition" => {
                let value = words
                    .next()
                    .ok_or_else(|| usage("--partition takes a number"))?;
                partition = Some(
                    value
                        .parse::<u32>()
                        .map_err(|_| usage(&format!("--partition {value} is not a number")))?,
                );
            }
            "--through" => {
                let value = words.next().ok_or_else(|| usage("--through takes a seq"))?;
                let seq = value
                    .parse::<u64>()
                    .map_err(|_| usage(&format!("--through {value} is not a seq")))?;
                release.through = Some(rdb_core::contracts::ids::Seq(seq));
            }
            "--no-intact-copy" => release.no_intact_copy = true,
            "--give-up-live-copy" => give_up_live_copy = true,
            other => return Err(usage(&format!("unknown word {other}"))),
        }
    }
    match partition {
        Some(1) => {}
        Some(other) => {
            return Err(usage(&format!(
                "partition {other}: this tool runs partition 1"
            )))
        }
        None => return Err(usage("--partition is required")),
    }
    if release.through.is_none() && !release.no_intact_copy {
        return Err(usage("name what is given up"));
    }
    if give_up_live_copy && release.through.is_none() {
        return Err(usage("--give-up-live-copy goes with --through"));
    }
    Ok((release, give_up_live_copy))
}

/// What `admin rebuild` was asked: in this process, or the fence `lr rebuild N --wipe` checks
/// once it has stopped N.
#[derive(Debug, PartialEq, Eq)]
enum RebuildAsk {
    Here { wipe: bool },
    Fence,
}

/// `admin rebuild N [--wipe [--fence]]`'s words after `rebuild`.
fn parse_rebuild(rest: &[&str]) -> Result<(NodeId, RebuildAsk), String> {
    let node = |n: &str| parse_any_node(n).map_err(|e| format!("{e}; {REBUILD_USAGE}"));
    match rest {
        [n] => Ok((node(n)?, RebuildAsk::Here { wipe: false })),
        [n, "--wipe"] => Ok((node(n)?, RebuildAsk::Here { wipe: true })),
        [n, "--wipe", "--fence"] => Ok((node(n)?, RebuildAsk::Fence)),
        _ => Err(REBUILD_USAGE.to_owned()),
    }
}

/// `admin promote`'s one line on success (lead, A-R245, A-R256): the new owner, the generation
/// it committed, the prior owner and the member the new configuration leaves out.
fn promoted_line(promoted: &admin::Promoted) -> String {
    format!(
        "promoted: node {} owns partition {} at generation {} (was node {}); node {} dropped",
        promoted.owner.0,
        promoted.partition.0,
        promoted.generation.0,
        promoted.prior_owner.0,
        promoted.dropped.0
    )
}

/// `admin promote <n> [--drop <m>]`'s answer: `promoted: ..`, or `Err` with `err admin promote:
/// ..` and the error's own text, which names the next step; the run then exits 1.
fn promote_line(
    db: &Db,
    partition: Option<PartitionId>,
    to: NodeId,
    drop: Option<NodeId>,
) -> Result<String, String> {
    if db.partition_count() == 1 || partition.is_some() {
        say(&format!(
            "promote: node {} takes partition {}; this first waits out the prior owner's grant",
            to.0,
            partition.map_or(1, |partition| partition.0)
        ));
    }
    let answer = match partition {
        Some(partition) => db
            .promote_partition(partition, to, drop)
            .map_err(ApiError::from),
        None => db.promote(to, drop),
    };
    match answer {
        Ok(promoted) => {
            tracing::info!(
                owner = promoted.owner.0,
                prior_owner = promoted.prior_owner.0,
                dropped = promoted.dropped.0,
                generation = promoted.generation.0,
                "repl_promoted"
            );
            Ok(promoted_line(&promoted))
        }
        Err(error) => {
            tracing::warn!(
                error = %error,
                no_mutation = error.no_mutation,
                "repl_promote_refused"
            );
            Err(format!("err admin promote: {error}"))
        }
    }
}

/// The verb a command names when it acts on a node this process runs, refused under `--nodes`
/// (A-R245), or `None`. Under `--nodes` no node runs here, so such a verb would act on nothing.
/// The line answers `err <line>: <verb> refused under --nodes: ..` and the run exits 1.
fn app_only_refusal(words: &[&str]) -> Option<&'static str> {
    Some(match words {
        ["node", "restart", ..] => "node restart",
        ["link", "hold", ..] => "link hold",
        ["link", "drop", ..] => "link drop",
        _ => return None,
    })
}

/// Why [`app_only_refusal`]'s verbs are refused, after the verb's name.
const APP_ONLY_REFUSED: &str = "refused under --nodes: it acts on a node this process runs, and \
                                this process runs none";

/// How a REPL run ends: 1 when a line was bad or an append to `--requests F` failed (k214).
fn exit_code(bad: bool, sent: &Sent) -> ExitCode {
    if bad || sent.save_failed.get() {
        ExitCode::from(1)
    } else {
        ExitCode::SUCCESS
    }
}

/// Why a `control` verb is refused under `--control`: they reach rdb_dev's own voters, and an
/// external rEtcd is not rdb_dev's to freeze, stop or fault (M10 R3c).
const CONTROL_EXTERNAL: &str =
    "refused under --control: the store is an external rEtcd, not rdb_dev's own voters";

/// A `control` verb under `--control`: a bare `control` reads the external rEtcd's
/// `partitions/` and `grants/` records through `store`, as `admin status` does; the verbs
/// that change rdb_dev's own voters are refused (tester paper cut, W1 `--control`).
fn external_control_lines(
    words: &[&str],
    line: &str,
    rt: &tokio::runtime::Runtime,
    store: &dyn ConfigStore,
) -> Vec<String> {
    match words {
        ["control"] => record_lines(rt, store, "control"),
        _ => vec![format!(
            "err {line}: {CONTROL_EXTERNAL}; a bare `control` still lists its records"
        )],
    }
}

/// A `control` verb against rdb_dev's own voters.
fn control_verb(
    words: &[&str],
    line: &str,
    rt: &tokio::runtime::Runtime,
    control: &Control<'_>,
) -> Result<bool, String> {
    match words {
        ["control", "lifecycle", partition, word] => {
            parse_lifecycle(partition, word).map(|(partition, lifecycle)| {
                answer(&set_lifecycle(rt, control.cluster, partition, lifecycle))
            })
        }
        ["control", "lifecycle", ..] => Err(format!(
            "control lifecycle <p> <{}>",
            LIFECYCLE_WORDS.join("|")
        )),
        ["control", "freeze-grant", node] => {
            parse_node(node).map(|node| answer(&freeze_grant(rt, control.cluster, node)))
        }
        ["control", "freeze-grant", ..] => Err("control freeze-grant <n>".to_owned()),
        ["control"] => Ok(control_lines(rt, control.cluster)),
        ["control", "voters"] => Ok(answer(&voters_line(control))),
        ["control", "gap"] => Ok(answer(&gap(rt, control))),
        ["control", "drop-watches"] => Ok(answer(&format!(
            "dropped {} watches",
            control.store.drop_watches()
        ))),
        ["control", verb @ ("gap" | "drop-watches"), ..] => {
            Err(format!("control {verb}: takes no arguments"))
        }
        ["control", "fail", "list", word] => ListFault::parse(word).map(|fault| {
            control.store.fail_lists(fault);
            answer(&format!("fail list {word}"))
        }),
        ["control", "fail", "put", prefix, word, rest @ ..] => {
            parse_put_fault(word, rest).map(|(fault, count)| {
                control.store.fail_puts(prefix, fault, count);
                answer(&match fault {
                    Some(_) => format!("fail put {prefix} {word} {count}"),
                    None => format!("fail put {prefix} off"),
                })
            })
        }
        ["control", "fail", ..] => Err(format!(
            "control fail list <{}> | control fail put <prefix> <{}> [n]",
            ListFault::WORDS,
            PutFault::WORDS
        )),
        ["control", verb @ ("stop" | "start"), voter] => {
            parse_voter(control.cluster, voter).map(|voter| {
                answer(&if *verb == "stop" {
                    stop_voter(rt, control, voter)
                } else {
                    start_voter(rt, control.cluster, voter)
                })
            })
        }
        ["control", "stop" | "start", ..] => Err(format!(
            "control stop|start <voter>: exactly one voter, one of {:?}",
            control
                .cluster
                .ids()
                .iter()
                .map(|id| id.0)
                .collect::<Vec<_>>()
        )),
        _ => Err(format!("unknown command {line:?}")),
    }
}

/// The `repl_command` log line for one typed command: its verb, and the object it names as
/// `key_hex` (at most 32 bytes), never the line. A line carries keys, values, map keys and
/// paths, and a log never holds their text (ADR-0013, A-R154, D5). A verb the grammar does not
/// know logs as `unknown`, since a mistyped line can be anything.
fn log_command(line: &str) {
    let (verb, object) = command_fields(line);
    match object {
        Some(object) => {
            let key_hex = hex::encode(&object.as_bytes()[..object.len().min(32)]);
            tracing::info!(verb, key_hex = %key_hex, "repl_command");
        }
        None => tracing::info!(verb, "repl_command"),
    }
}

/// A command's verb as the grammar names it (`put`, `blob upload`, `wait ready`), and the
/// object it writes or reads, when it names one. A line `split_words` refuses names no object.
fn command_fields(line: &str) -> (&'static str, Option<String>) {
    const VERBS: [&str; 30] = [
        "put",
        "put&",
        "txn",
        "txn&",
        "retry",
        "doc",
        "map",
        "set",
        "members",
        "list",
        "items",
        "get",
        "read",
        "status",
        "nodes",
        "node",
        "admin",
        "control",
        "links",
        "link",
        "wait",
        "sleep",
        "quit",
        "exit",
        "blob",
        "client",
        "put-loop",
        "barrier",
        "probe-all",
        "changes",
    ];
    const SUBVERBS: [&str; 35] = [
        "put --as",
        "blob upload",
        "blob chunk",
        "blob publish",
        "blob gc",
        "admin clear-grant",
        "admin damage-chunk",
        "admin damage",
        "admin clear",
        "link hold",
        "link heal",
        "link drop",
        "node restart",
        "wait recovered",
        "wait ready",
        "control lifecycle",
        "control freeze-grant",
        "control fail",
        "control stop",
        "admin promote",
        "admin rebuild",
        "admin forget-tail",
        "admin ack-possible-loss",
        "admin damage-copy",
        "node stop",
        "control cut",
        "client drop-reply",
        "admin repair-element",
        "admin fork-copy",
        "admin add-node",
        "admin remove-node",
        "admin rebalance",
        "admin drain",
        "admin placement",
        "admin trim-history",
    ];
    let mut first = line.split_whitespace();
    let Some(verb) = first
        .next()
        .and_then(|verb| VERBS.iter().copied().find(|known| *known == verb))
    else {
        return ("unknown", None);
    };
    let pair = first.next().map(|sub| format!("{verb} {sub}"));
    let verb = pair
        .and_then(|pair| SUBVERBS.iter().copied().find(|known| *known == pair))
        .unwrap_or(verb);
    let at = match verb {
        "put" | "put&" | "get" | "read" | "doc" | "map" | "set" | "members" | "list" | "items" => 1,
        "blob upload" | "blob chunk" | "blob publish" | "blob gc" | "admin damage-chunk"
        | "admin damage" | "admin clear" => 2,
        "put --as" | "put-loop" | "admin repair-element" | "probe-all" => 3,
        _ => return (verb, None),
    };
    let object = split_words(line)
        .ok()
        .and_then(|mut words| (words.len() > at).then(|| words.swap_remove(at)));
    (verb, object)
}

/// One input line as a command: `None` for a blank or comment-only line. An unreadable line
/// is an error, never the end of input (F-007): a script that is not UTF-8, such as one
/// PowerShell 5.1 wrote as UTF-16LE, otherwise ran nothing and exited 0.
fn command(line: std::io::Result<String>) -> Result<Option<String>, String> {
    let line = line.map_err(|e| format!("input: {e}; scripts must be UTF-8"))?;
    let line = uncommented(&line).trim().to_owned();
    Ok((!line.is_empty()).then_some(line))
}

/// `line` up to its comment: a `#` at the start of a word and outside a `"..."` string, so JSON
/// such as `{"tag":"#1"}` or `{"m":"hello #world"}` is kept whole. A `\"` does not end a
/// string (S4 A-2, review F3).
fn uncommented(line: &str) -> &str {
    let (mut word_start, mut quoted, mut escaped) = (true, false, false);
    for (at, c) in line.char_indices() {
        if quoted {
            match c {
                _ if escaped => escaped = false,
                '\\' => escaped = true,
                '"' => quoted = false,
                _ => {}
            }
        } else if c == '#' && word_start {
            return &line[..at];
        } else if c == '"' {
            quoted = true;
        }
        word_start = c.is_whitespace();
    }
    line
}

/// The size limit `json.rs` reads an argument under. `rdb_dev` reads its values from the
/// line instead, so this only satisfies the shared file's import.
const MAX_JSON_TEXT: usize = 1 << 20;
/// What a JSON integer refusal advises instead. `rdb_dev` has no CBOR input, so not `--cbor-hex`
/// (tester P1-2).
const JSON_INTEGER_ADVICE: &str = "write 0 or write a float";

/// A JSON input refusal, as `json.rs` builds it.
#[derive(Debug)]
struct Failure {
    error: String,
    detail: String,
}

impl Failure {
    const fn refused(error: String, detail: String) -> Self {
        Self { error, detail }
    }
}

/// An argument as text, refused over `limit` bytes; `json.rs`'s import.
fn arg_text(arg: &str, limit: usize) -> Result<String, Failure> {
    if arg.len() > limit {
        return Err(Failure::refused(
            "InputTooLarge".into(),
            format!("over the {limit}-byte limit"),
        ));
    }
    Ok(arg.to_owned())
}

/// A value verb's line, read word by word. A JSON value is read from the raw text with
/// serde's stream reader (risk R1), so its quotes and spaces are kept: `split_words` would turn
/// `"b"` into `b`.
struct Words<'a> {
    rest: &'a str,
}

impl<'a> Words<'a> {
    const fn new(line: &'a str) -> Self {
        Self { rest: line }
    }

    /// The next word, up to whitespace.
    fn next(&mut self) -> Option<&'a str> {
        let text = self.rest.trim_start();
        if text.is_empty() {
            self.rest = text;
            return None;
        }
        let end = text.find(char::is_whitespace).unwrap_or(text.len());
        self.rest = &text[end..];
        Some(&text[..end])
    }

    /// The next word, which `what` needs.
    fn take(&mut self, what: &str) -> Result<&'a str, String> {
        self.next().ok_or_else(|| format!("missing {what}"))
    }

    /// The next JSON value, for `what`. A value that does not end at whitespace or the end of
    /// the line is refused: `1x` is not `1` then `x`.
    fn json(&mut self, what: &str) -> Result<Value, String> {
        let text = self.rest.trim_start();
        if text.is_empty() {
            return Err(format!("missing {what} (a JSON value)"));
        }
        let (value, used) =
            json::json_value(text).map_err(|f| format!("{what}: {}: {}", f.error, f.detail))?;
        let after = &text[used..];
        if !after.is_empty() && !after.starts_with(char::is_whitespace) {
            return Err(format!(
                "{what}: the JSON value ends at {:?}, not at a space",
                &text[..used]
            ));
        }
        self.rest = after;
        Ok(value)
    }

    /// The next map key or set member, for `what`: a JSON value, or `{"$bytes":"<hex>"}` for a
    /// byte string, the form a read prints (A-R121). Only at key position: a map is never a key,
    /// so the form cannot mean a map here, and no `$$` escape applies. A document value takes no
    /// `$bytes` input.
    fn key(&mut self, what: &str) -> Result<Value, String> {
        let value = self.json(what)?;
        let digits = match &value {
            Value::Map(map) => {
                let mut entries = map.iter();
                match (entries.next(), entries.next()) {
                    (Some((name, Value::Text(text))), None) if name.as_str() == "$bytes" => {
                        Some(text.clone())
                    }
                    (Some((name, _)), None) if name.as_str() == "$bytes" => {
                        return Err(format!(
                            r#"{what}: $bytes needs a hex string, as {{"$bytes":"00ff"}}"#
                        ));
                    }
                    _ => None,
                }
            }
            _ => None,
        };
        let Some(digits) = digits else {
            return Ok(value);
        };
        hex::decode(&digits)
            .map(Value::Bytes)
            .map_err(|e| format!("{what}: $bytes {digits:?} is not hex: {e}"))
    }
}

/// `--absent` or `--expect V`, once, before the ops; neither is `None`.
fn parse_expect(words: &mut Words<'_>) -> Result<Option<Expected>, String> {
    let before = words.rest;
    match words.next() {
        Some("--absent") => Ok(Some(Expected::Absent)),
        Some("--expect") => {
            let v = words.take("a version after --expect")?;
            v.parse()
                .map(|v| Some(Expected::Version(v)))
                .map_err(|_| format!("--expect {v:?} is not a version"))
        }
        _ => {
            words.rest = before;
            Ok(None)
        }
    }
}

/// `<group>`, an affinity group number.
fn parse_group(word: &str) -> Result<rdb_api::AffinityId, String> {
    word.parse()
        .map(rdb_api::AffinityId)
        .map_err(|_| format!("a group is a number, not {word:?}"))
}

/// The raw line with any leading `--group G` and `--as N` taken out, and what they named. Above
/// one partition a value verb must name its group (issue #79): which partition it means is
/// never guessed.
fn value_scope(
    line: &str,
    partitions: u32,
) -> Result<(String, Option<rdb_api::AffinityId>, Option<RequestId>), String> {
    let (verb, mut rest) = line
        .trim_start()
        .split_once(char::is_whitespace)
        .unwrap_or((line.trim_start(), ""));
    let mut take = |flag: &str| -> Result<Option<String>, String> {
        let trimmed = rest.trim_start();
        let Some(after) = trimmed
            .strip_prefix(flag)
            .filter(|after| after.starts_with(char::is_whitespace))
        else {
            return Ok(None);
        };
        let after = after.trim_start();
        let (value, tail) = after
            .split_once(char::is_whitespace)
            .ok_or_else(|| format!("{flag} needs a value and an object"))?;
        rest = tail;
        Ok(Some(value.to_owned()))
    };
    let group = take("--group")?.map(|g| parse_group(&g)).transpose()?;
    let id = take("--as")?.map(|n| parse_app_id(&n)).transpose()?;
    if partitions > 1 && group.is_none() {
        return Err(format!(
            "{verb} needs --group G: this database has {partitions} partitions; nothing was sent"
        ));
    }
    Ok((format!("{verb} {}", rest.trim_start()), group, id))
}

/// `admin where G`: the group's frozen hash, its partition, and that partition's primary.
fn where_line(db: &Db, group: rdb_api::AffinityId) -> String {
    let hash = rdb_api::affinity_hash(rdb_api::TENANT, group);
    let partition = rdb_api::partition_of(hash, db.partition_count());
    let owner = db
        .owner_of(partition)
        .map_or_else(|| "none".to_owned(), |node| node.0.to_string());
    format!(
        "group {} hash {hash:#018x} partition {} primary node {owner}",
        group.0, partition.0
    )
}

/// `admin route G` (#83): `Db::route`'s answer, the partition and the owner and token its record
/// names, and the owner's app address, or `err admin route G: <why>`. `addr none` when the
/// owner registered none, or when no read of the owner's address has succeeded yet in this
/// `Db` (a failed read serves the last good address, and before any there is none), so it
/// does not prove that no address is recorded. The address is the app's own bytes, so it is shown through
/// [`console_safe`]: a stored CR, LF or ESC cannot start a forged line or drive the terminal.
fn route_line(db: &Db, group: rdb_api::AffinityId) -> String {
    match db.route(group) {
        Ok(route) => format!(
            "route group {} partition {} owner node {} token {} addr {}",
            group.0,
            route.partition.0,
            route.owner.0,
            route.token,
            route
                .app_address()
                .map_or_else(|| "none".to_owned(), console_safe)
        ),
        Err(e) => format!("err admin route {}: {e}", group.0),
    }
}

/// `text` for one console line (#83 B2, PR #159 review): each control character and each
/// backslash as its Rust escape (`\r`, `\n`, `\u{1b}`, `\\`), each Unicode line separator and
/// bidi format control as a visible `\u{..}` escape ([`console_reorders`]), every other
/// character as it is. So the escape cannot be confused with a stored backslash, the line
/// stays one line, and what it shows is in the stored order.
fn console_safe(text: &str) -> String {
    text.chars()
        .map(|c| {
            if c.is_control() || c == '\\' {
                c.escape_debug().to_string()
            } else if console_reorders(c) {
                let code = u32::from(c);
                format!("\\u{{{code:x}}}")
            } else {
                c.to_string()
            }
        })
        .collect()
}

/// Characters that are not `is_control()`, yet break a console line or reorder what follows
/// (PR #159 review r2): the line and paragraph separators U+2028 and U+2029, and the bidi
/// format controls U+061C, U+200E, U+200F, U+202A to U+202E and U+2066 to U+2069.
fn console_reorders(c: char) -> bool {
    matches!(
        c,
        '\u{2028}'
            | '\u{2029}'
            | '\u{061c}'
            | '\u{200e}'
            | '\u{200f}'
            | '\u{202a}'..='\u{202e}'
            | '\u{2066}'..='\u{2069}'
    )
}

/// The first `txn` op that names no group, refused above one partition (issue #79).
fn groupless_op(rest: &[&str], partitions: u32) -> Result<(), String> {
    if partitions <= 1 {
        return Ok(());
    }
    let ops = match rest {
        ["--deadline-ms", _, ops @ ..] => ops,
        ops => ops,
    };
    let missing = ops.iter().find(|op| {
        !op.split_once(':')
            .is_some_and(|(digits, _)| is_digits(digits))
    });
    match missing {
        Some(op) => Err(format!(
            "txn op {op:?} names no group: this database has {partitions} partitions, so write \
             it as <group>:{op}; nothing was sent"
        )),
        None if ops.is_empty() => Err(format!(
            "txn with no ops names no group: this database has {partitions} partitions; \
             nothing was sent"
        )),
        None => Ok(()),
    }
}

/// The value verbs, each read from the raw line (risk R1).
const VALUE_VERBS: [&str; 6] = ["doc", "map", "set", "members", "list", "items"];

const DOC_USAGE: &str = "doc <object> [--absent | --expect V] <op>...; an op is --json J, \
                         set <path> J, remove <path> or incr <path> N";
const COLLECTION_USAGE: &str = "map|set <object> [--absent | --expect V] <op>...; an op is put K \
                                J, add K, del K or need K present|absent";
const MEMBERS_USAGE: &str = "members <object> [--after K] [--limit N]";
const LIST_USAGE: &str =
    "list <object> [--absent | --expect V] <op>...; an op is push J, insert P J, \
                          remove P, replace P J or move P Q; a negative P counts from the end";
const ITEMS_USAGE: &str = "items <object> [--from P | --token G:V:P] [--limit N]";

/// The usage line for `verb`'s refusals.
fn usage_of(verb: &str) -> &'static str {
    match verb {
        "doc" => DOC_USAGE,
        "members" => MEMBERS_USAGE,
        "list" => LIST_USAGE,
        "items" => ITEMS_USAGE,
        _ => COLLECTION_USAGE,
    }
}

/// `doc|map|set|list <object> [--absent | --expect V] <op>...`: the object, the guard and the change.
fn parse_change(line: &str) -> Result<(String, Option<Expected>, Change), String> {
    let mut words = Words::new(line);
    let verb = words.take("a verb")?;
    let object = words.take("<object>")?.to_owned();
    let expect = parse_expect(&mut words)?;
    let change = match verb {
        "doc" => Change::Doc(Delta(doc_ops(&mut words)?)),
        "map" => Change::Map(elem_ops(&mut words)?),
        "set" => Change::Set(elem_ops(&mut words)?),
        "list" => Change::List(list_edits(&mut words)?),
        other => return Err(format!("{other:?} is not a write")),
    };
    Ok((object, expect, change))
}

const REPAIR_USAGE: &str = "admin repair-element map|set <object> <K>";

/// What `admin repair-element` would say had it compiled to nothing; its `need K present` means
/// it never does.
const REPAIR_NOTHING: &str = "nothing to repair";

/// `admin repair-element map|set <object> <K>`: ADR-rdb-0013 decision 11's `repair_element`,
/// built over the write path's own repair (A-R137 Q1, M10 S2): one write, `need K present` then
/// `del K`, which deletes the bad entry or member and writes the root at its count less one,
/// and keeps every other entry. So one bad entry no longer costs the whole object (`admin
/// clear`). A K not stored fails the `need`: `CONDITION_FAILED`, nothing written. A newer
/// build's entry is refused `INCOMPATIBLE_VERSION`, as a `del` is, and nothing is deleted.
fn parse_repair(line: &str) -> Result<(String, Change), String> {
    let mut words = Words::new(line);
    words.take("admin")?;
    words.take("repair-element")?;
    let kind = words.take("map or set")?;
    let object = words.take("<object>")?.to_owned();
    let key = words.key("K")?;
    // `need K present` first: a `del` of a key that is not stored still writes the root, so
    // without it a mistyped K would answer `ok` and repair nothing (walk, W7).
    let ops = vec![ElemOp::NeedPresent(key.clone()), ElemOp::Remove(key)];
    if let Some(extra) = words.next() {
        return Err(format!("unexpected {extra:?} after K"));
    }
    let change = match kind {
        "map" => Change::Map(ops),
        "set" => Change::Set(ops),
        other => return Err(format!("{other:?} is not map or set")),
    };
    Ok((object, change))
}

/// A `doc` line's ops; at least one.
fn doc_ops(words: &mut Words<'_>) -> Result<Vec<Op>, String> {
    let mut ops = Vec::new();
    while let Some(word) = words.next() {
        let path = |words: &mut Words<'_>| {
            let text = words.take("a path")?;
            Path::parse(text).map_err(|e| format!("{e} in path {text:?}"))
        };
        ops.push(match word {
            "--json" => Op::Replace(words.json("--json")?),
            "set" => Op::Set(path(words)?, words.json("set")?),
            "remove" => Op::Remove(path(words)?),
            "incr" => {
                let at = path(words)?;
                let n = words.take("an integer")?;
                let by = n
                    .parse::<i128>()
                    .ok()
                    .and_then(Int::new)
                    .ok_or_else(|| format!("incr {n:?} is not an integer in -2^64..2^64-1"))?;
                Op::Increment(at, by)
            }
            "--absent" | "--expect" => return Err(format!("{word} goes before the ops")),
            other => return Err(format!("unexpected {other:?}")),
        });
    }
    if ops.is_empty() {
        return Err("no op".to_owned());
    }
    Ok(ops)
}

/// A `map` or `set` line's ops, possibly none (a create of an empty collection). Either verb
/// takes `put` and `add`, as `doc_scenario` does: the library refuses the other kind's op
/// (`KindMismatch`), so the refusal is the library's, not the tool's.
fn elem_ops(words: &mut Words<'_>) -> Result<Vec<ElemOp>, String> {
    let mut ops = Vec::new();
    while let Some(word) = words.next() {
        ops.push(match word {
            "put" => ElemOp::Put(words.key("put K")?, words.json("put's value J")?),
            "add" => ElemOp::Add(words.key("add K")?),
            "del" => ElemOp::Remove(words.key("del K")?),
            "need" => {
                let key = words.key("need K")?;
                match words.take("present or absent")? {
                    "present" => ElemOp::NeedPresent(key),
                    "absent" => ElemOp::NeedAbsent(key),
                    other => return Err(format!("need takes present or absent, not {other:?}")),
                }
            }
            "--absent" | "--expect" => return Err(format!("{word} goes before the ops")),
            other => return Err(format!("unexpected {other:?}")),
        });
    }
    Ok(ops)
}

/// `rdb_dev` lists this many elements when `--limit` is not given (arch §2: `limit` is uncapped
/// until S5).
const DEFAULT_LIMIT: usize = 100;

/// `members <object> [--after K] [--limit N]`: the object and the look.
fn parse_members(line: &str) -> Result<(String, Look), String> {
    let mut words = Words::new(line);
    words.next(); // `members`
    let object = words.take("<object>")?.to_owned();
    let (mut after, mut limit) = (None, None);
    while let Some(word) = words.next() {
        match word {
            "--after" if after.is_none() => after = Some(words.key("--after K")?),
            "--limit" if limit.is_none() => {
                let n = words.take("a count after --limit")?;
                limit = Some(
                    n.parse::<usize>()
                        .map_err(|_| format!("--limit {n:?} is not a count"))?,
                );
            }
            other => return Err(format!("unexpected {other:?}")),
        }
    }
    let limit = limit.unwrap_or(DEFAULT_LIMIT);
    Ok((object, Look::Members { after, limit }))
}

/// A `list` line's edits, possibly none (a create of an empty list). A position is an integer;
/// negative counts from the end, resolved by the owner (A-R116).
fn list_edits(words: &mut Words<'_>) -> Result<Vec<ListEdit>, String> {
    let position = |words: &mut Words<'_>, what: &str| {
        let text = words.take(what)?;
        text.parse::<i64>()
            .map_err(|_| format!("{what} {text:?} is not a position"))
    };
    let mut edits = Vec::new();
    while let Some(word) = words.next() {
        edits.push(match word {
            "push" => ListEdit::Push(words.json("push J")?),
            "insert" => ListEdit::Insert {
                at: position(words, "insert P")?,
                value: words.json("insert's value J")?,
            },
            "remove" => ListEdit::Remove {
                at: position(words, "remove P")?,
            },
            "replace" => ListEdit::Replace {
                at: position(words, "replace P")?,
                value: words.json("replace's value J")?,
            },
            "move" => ListEdit::Move {
                from: position(words, "move P")?,
                to: position(words, "move's Q")?,
            },
            "--absent" | "--expect" => return Err(format!("{word} goes before the ops")),
            other => return Err(format!("unexpected {other:?}")),
        });
    }
    Ok(edits)
}

/// `items <object> [--from P | --token G:V:P] [--limit N]`: the object and the look. Without
/// either start it reads from position 0.
fn parse_items(line: &str) -> Result<(String, Look), String> {
    let mut words = Words::new(line);
    words.next(); // `items`
    let object = words.take("<object>")?.to_owned();
    let (mut from, mut token, mut limit) = (None, None, None);
    while let Some(word) = words.next() {
        match word {
            "--from" if from.is_none() && token.is_none() => {
                let p = words.take("a position after --from")?;
                from = Some(
                    p.parse::<i64>()
                        .map_err(|_| format!("--from {p:?} is not a position"))?,
                );
            }
            "--token" if from.is_none() && token.is_none() => {
                token = Some(parse_token(words.take("G:V:P after --token")?)?);
            }
            "--limit" if limit.is_none() => {
                let n = words.take("a count after --limit")?;
                limit = Some(
                    n.parse::<usize>()
                        .map_err(|_| format!("--limit {n:?} is not a count"))?,
                );
            }
            other => return Err(format!("unexpected {other:?}")),
        }
    }
    let limit = limit.unwrap_or(DEFAULT_LIMIT);
    let look = match token {
        Some(token) => Look::ItemsAfter { token, limit },
        None => Look::Items {
            at: from.unwrap_or(0),
            limit,
        },
    };
    Ok((object, look))
}

/// `G:V:P`, as `items` prints a page's `token=`.
fn parse_token(text: &str) -> Result<Token, String> {
    let parts: Vec<&str> = text.split(':').collect();
    let [g, v, p] = parts.as_slice() else {
        return Err(format!("--token {text:?} is not G:V:P"));
    };
    let number = |part: &str| {
        part.parse::<u64>()
            .map_err(|_| format!("--token {text:?} is not G:V:P"))
    };
    Ok(Token {
        generation: Generation(number(g)?),
        version: number(v)?,
        position: number(p)?,
    })
}

/// A value write's answer, remembered for `retry` as [`Kind::Value`]. False when it was an
/// error.
fn write_line(db: &Db, answer: Result<Option<rdb_api::PutOk>, PutError>, sent: &mut Sent) -> bool {
    labelled_write_line(db, "", "nothing to write", answer, sent)
}

/// [`write_line`] with `label` before the answer, and `unchanged` saying why a write that
/// compiled to nothing was not sent. Such a write is the latest and sent nothing, so a bare
/// `retry` after it has nothing to send. Whether the write was sent or answered unchanged.
fn labelled_write_line(
    db: &Db,
    label: &str,
    unchanged: &str,
    answer: Result<Option<rdb_api::PutOk>, PutError>,
    sent: &mut Sent,
) -> bool {
    kind_write_line(db, label, unchanged, answer, sent, Kind::Value)
}

/// [`labelled_write_line`] for a write `retry` names as `kind`.
fn kind_write_line(
    db: &Db,
    label: &str,
    unchanged: &str,
    answer: Result<Option<rdb_api::PutOk>, PutError>,
    sent: &mut Sent,
    kind: Kind,
) -> bool {
    match answer {
        Ok(None) => {
            say(&format!("{label}unchanged ({unchanged}; nothing sent)"));
            sent.record(None, kind);
            true
        }
        Ok(Some(ok)) => {
            labelled_put_line(db, label, Ok(ok), Some((sent, kind)));
            true
        }
        Err(e) => {
            labelled_put_line(db, label, Err(e), Some((sent, kind)));
            false
        }
    }
}

const BLOB_USAGE: &str = "blob upload <object> [--absent | --expect V] --upload U --chunk-size N \
                          <text> [--stop-after K] | blob chunk <object> --upload U --index I \
                          <text> | blob publish <object> [--absent | --expect V] --upload U \
                          --size N --chunk-size N --sha256 H | blob gc <object> --floor F; U is \
                          32 hex digits, H 64";
const READ_USAGE: &str = "read <object> [--offset O --len L]";

/// A `blob` line's words after the object: `--absent` or `--expect V`, the `--name value`
/// flags in `takes`, each once, and at most one other word, the text.
#[derive(Debug, Default)]
struct BlobArgs<'a> {
    expect: Option<Expected>,
    flags: std::collections::BTreeMap<&'a str, &'a str>,
    text: Option<&'a str>,
}

impl<'a> BlobArgs<'a> {
    fn parse(words: &[&'a str], takes: &[&str]) -> Result<Self, String> {
        let mut args = Self::default();
        let mut words = words.iter();
        while let Some(&word) = words.next() {
            match word {
                "--absent" if args.expect.is_none() => args.expect = Some(Expected::Absent),
                "--expect" if args.expect.is_none() => {
                    let v = words.next().ok_or("missing a version after --expect")?;
                    let v = v
                        .parse()
                        .map_err(|_| format!("--expect {v:?} is not a version"))?;
                    args.expect = Some(Expected::Version(v));
                }
                flag if takes.contains(&flag) => {
                    let value = words
                        .next()
                        .ok_or_else(|| format!("missing a value after {flag}"))?;
                    if args.flags.insert(flag, value).is_some() {
                        return Err(format!("{flag} given twice"));
                    }
                }
                text if args.text.is_none() && !text.starts_with("--") => args.text = Some(text),
                other => return Err(format!("unexpected {other:?}")),
            }
        }
        Ok(args)
    }

    /// The value of `flag`, which must be given.
    fn flag(&self, flag: &str) -> Result<&'a str, String> {
        self.flags
            .get(flag)
            .copied()
            .ok_or_else(|| format!("missing {flag}"))
    }

    /// The number after `flag`, which must be given.
    fn number<T: std::str::FromStr>(&self, flag: &str) -> Result<T, String> {
        let text = self.flag(flag)?;
        text.parse()
            .map_err(|_| format!("{flag} {text:?} is not a number"))
    }

    fn text(&self) -> Result<&'a str, String> {
        self.text.ok_or_else(|| "missing <text>".to_owned())
    }

    /// `--upload U`: 32 hex digits, the 16-byte upload id (S4 A-7).
    fn upload(&self) -> Result<rdb_api::Upload, String> {
        let text = self.flag("--upload")?;
        hex_bytes(text).map_err(|e| format!("--upload {text:?}: {e}; it is 32 hex digits"))
    }
}

/// `text` as exactly `N` bytes of hex.
fn hex_bytes<const N: usize>(text: &str) -> Result<[u8; N], String> {
    let bytes = hex::decode(text).map_err(|e| e.to_string())?;
    <[u8; N]>::try_from(bytes).map_err(|bytes| format!("{} bytes, not {N}", bytes.len()))
}

/// `blob upload`: each chunk, then the publish, unless `--stop-after` stops it first. `Ok(false)`
/// when a write was answered with an error, as for each `blob` verb below.
fn blob_upload(db: &Db, object: &str, rest: &[&str], sent: &mut Sent) -> Result<bool, String> {
    let args = BlobArgs::parse(rest, &["--upload", "--chunk-size", "--stop-after"])?;
    let upload = args.upload()?;
    let text = args.text()?.as_bytes();
    let chunk_size: u64 = args.number("--chunk-size")?;
    let piece = usize::try_from(chunk_size)
        .ok()
        .filter(|n| *n > 0)
        .ok_or_else(|| format!("--chunk-size {chunk_size} is not a chunk length"))?;
    let stop_after = match args.flags.get("--stop-after") {
        Some(_) => Some(args.number::<usize>("--stop-after")?),
        None => None,
    };
    let size = u64::try_from(text.len()).expect("a line fits u64");
    let sha256: [u8; 32] = Sha256::digest(text).into();
    let chunks = text.chunks(piece).take(stop_after.unwrap_or(usize::MAX));
    for (index, bytes) in chunks.enumerate() {
        let change = Change::Chunk {
            upload,
            index: u32::try_from(index).map_err(|_| format!("chunk {index} is past u32"))?,
            bytes: Bytes::copy_from_slice(bytes),
        };
        let answer = db.write(object.as_bytes(), change, None);
        if !labelled_write_line(
            db,
            &format!("chunk {index} "),
            "already stored",
            answer,
            sent,
        ) {
            return Ok(false);
        }
    }
    if let Some(k) = stop_after {
        let k = k.min(text.len().div_ceil(piece));
        let guard = match args.expect {
            Some(Expected::Absent) => " --absent".to_owned(),
            Some(Expected::Version(v)) => format!(" --expect {v}"),
            None => String::new(),
        };
        say(&format!(
            "stopped after {k} chunks; finish with: blob publish {object}{guard} --upload {} \
             --size {size} --chunk-size {chunk_size} --sha256 {}",
            hex::encode(upload),
            hex::encode(sha256)
        ));
        return Ok(true);
    }
    let change = Change::Publish {
        upload,
        size,
        chunk_size,
        sha256,
    };
    let answer = db.write(object.as_bytes(), change, args.expect);
    Ok(labelled_write_line(
        db,
        "publish ",
        "already published",
        answer,
        sent,
    ))
}

/// `blob chunk`: one chunk. A guard is passed on for the owner to refuse.
fn blob_chunk(db: &Db, object: &str, rest: &[&str], sent: &mut Sent) -> Result<bool, String> {
    let args = BlobArgs::parse(rest, &["--upload", "--index"])?;
    let index: u32 = args.number("--index")?;
    let change = Change::Chunk {
        upload: args.upload()?,
        index,
        bytes: Bytes::copy_from_slice(args.text()?.as_bytes()),
    };
    let answer = db.write(object.as_bytes(), change, args.expect);
    Ok(labelled_write_line(
        db,
        &format!("chunk {index} "),
        "already stored",
        answer,
        sent,
    ))
}

/// `blob publish`: publish an upload whose chunks are stored.
fn blob_publish(db: &Db, object: &str, rest: &[&str], sent: &mut Sent) -> Result<bool, String> {
    let args = BlobArgs::parse(rest, &["--upload", "--size", "--chunk-size", "--sha256"])?;
    if args.text.is_some() {
        return Err("blob publish takes no <text>".to_owned());
    }
    let sha = args.flag("--sha256")?;
    let change = Change::Publish {
        upload: args.upload()?,
        size: args.number("--size")?,
        chunk_size: args.number("--chunk-size")?,
        sha256: hex_bytes(sha)
            .map_err(|e| format!("--sha256 {sha:?}: {e}; it is 64 hex digits"))?,
    };
    let answer = db.write(object.as_bytes(), change, args.expect);
    Ok(labelled_write_line(
        db,
        "publish ",
        "already published",
        answer,
        sent,
    ))
}

/// `blob gc`: one batch of the object's unreachable chunks at or below the floor. A guard is
/// passed on for the owner to refuse.
fn blob_gc(db: &Db, object: &str, rest: &[&str], sent: &mut Sent) -> Result<bool, String> {
    let args = BlobArgs::parse(rest, &["--floor"])?;
    if args.text.is_some() {
        return Err("blob gc takes no <text>".to_owned());
    }
    let change = Change::Gc {
        floor: args.number("--floor")?,
    };
    let answer = db.write(object.as_bytes(), change, args.expect);
    Ok(labelled_write_line(
        db,
        "gc ",
        "nothing to collect",
        answer,
        sent,
    ))
}

/// The lowest request id of `admin damage` and `damage-chunk`. Node status names an in-flight
/// request by id alone, with no client, so a note tells them apart by the ids this process
/// issued ([`is_damage_request`], S6 P-3, D8).
const DAMAGE_REQUEST_BASE: u64 = 1 << 32;

/// Damage ids one run may issue before it could reach those of a run started a millisecond
/// later.
const DAMAGE_IDS_PER_MILLI: u64 = 1 << 12;

/// The first damage id of a run started at `unix_millis`. Every run starts its own range, so a
/// later run never reuses an earlier run's id: the dedup index still holds that id under the
/// damage client, and a reuse was refused `GENERATION_CHANGED` with the earlier run's
/// generation (A-R191 2, tester d8b/d8c).
fn damage_start(unix_millis: u64) -> u64 {
    DAMAGE_REQUEST_BASE + unix_millis * DAMAGE_IDS_PER_MILLI
}

/// This run's first damage id, fixed at its first use.
fn this_runs_damage_start() -> u64 {
    static START: std::sync::OnceLock<u64> = std::sync::OnceLock::new();
    *START.get_or_init(|| {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("the clock reads after 1970");
        damage_start(u64::try_from(now.as_millis()).expect("millis since 1970 fit a u64"))
    })
}

/// How many damage ids this run has issued.
static DAMAGE_ISSUED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// A fresh request id for `admin damage` or `damage-chunk`, under their own client.
fn damage_request() -> RequestId {
    RequestId(this_runs_damage_start() + DAMAGE_ISSUED.fetch_add(1, Ordering::Relaxed))
}

/// Whether this process issued `request` for `admin damage` or `damage-chunk`. By origin, not
/// by size: from a folder's second open on, the `Db`'s own ids start at `(n-1)<<40`, and an id
/// alone was then read as a damage write (tester D8).
fn is_damage_request(request: RequestId) -> bool {
    let start = this_runs_damage_start();
    (start..start + DAMAGE_ISSUED.load(Ordering::Relaxed)).contains(&request.0)
}

/// `admin damage-chunk`: overwrite one stored chunk with other bytes, through a replicated
/// write, so a later read of the blob finds a chunk that fails its hash: `CORRUPT_BLOB`. A dev
/// tool only, to reach that answer by hand; the product never writes a chunk this way.
fn damage_chunk(db: &Db, object: &str, rest: &[&str]) -> Result<bool, String> {
    use rdb_core::contracts::errors::ErrorKind;
    use rdb_core::contracts::ids::{ClientId, RequestIdentity, TenantId};
    use rdb_core::contracts::txn::{Condition, Mutation};
    let args = BlobArgs::parse(rest, &["--upload", "--index"])?;
    if args.expect.is_some() || args.text.is_some() {
        return Err(DAMAGE_USAGE.to_owned());
    }
    let index: u32 = args.number("--index")?;
    let upload = args.flag("--upload")?;
    let root = rdb_value::keys::root_key(TenantId(1), AffinityId(1), object.as_bytes());
    let key = rdb_value::keys::chunk_key(&root, &args.upload()?, index);
    let value = rdb_value::envelope::seal(rdb_value::envelope::Kind::Chunk, b"damaged")
        .expect("seven bytes fit an envelope");
    let request = TxnRequest {
        api_version: rdb_core::contracts::version::API_VERSION,
        identity: RequestIdentity {
            tenant: TenantId(1),
            client: ClientId(2),
            request: damage_request(),
        },
        affinity: AffinityId(1),
        expected_generation: None,
        remaining_millis: 5_000,
        // PB-6: only a stored chunk is damaged; a missing one is refused, never written.
        conditions: vec![Condition::Present { key: key.clone() }],
        mutations: vec![Mutation::Put {
            key,
            value,
            expected_version: None,
        }],
        acked_below: None,
        pinned: Vec::new(),
    };
    // PB-5: no request id is printed. This write is under damage-chunk's own client, so
    // `status` and `retry` would look up another write under the same number.
    Ok(answer(&match db.resend(request) {
        Ok(ok) => format!(
            "damage-chunk ok p=1 gen={} seq={} {:?} request=- (damage-chunk's own client; \
             status does not know it)",
            ok.generation.0, ok.seq.0, ok.durability
        ),
        Err(PutError { error, .. }) if error.kind == ErrorKind::ConditionFailed => format!(
            "err admin damage-chunk: no stored chunk {index} for upload {upload} under {object}"
        ),
        Err(PutError { error, .. }) => format!(
            "err admin damage-chunk: {} retry={:?} request=- ({})",
            error.name(),
            error.retry,
            error.explain()
        ),
    }))
}

const DAMAGE_USAGE: &str = "admin damage-chunk <object> --upload U --index I";

/// `admin damage`: overwrite an object's stored root record, through a replicated write under
/// damage-chunk's own client, so a later read of it fails (M9 S6). A dev tool only; the product
/// never writes a record this way. `--as`:
/// - `digest` (the default): a sealed document with one payload byte flipped, so the digest
///   check fails: `CORRUPT_HISTORY`;
/// - `kind0`: `kind` `0x00`, digest recomputed: damage, since no build writes kind 0;
/// - `newer`: `codec_version` `0x02`, digest recomputed: a record a newer build could have
///   written, valid but unreadable here.
///
/// Only a stored record is overwritten: a missing one is refused, never written.
fn damage_record(db: &Db, line: &str) -> Result<bool, String> {
    use rdb_core::contracts::errors::ErrorKind;
    use rdb_core::contracts::ids::{ClientId, RequestIdentity, TenantId};
    use rdb_core::contracts::txn::{Condition, Mutation};
    use rdb_value::envelope::{digest, seal, Kind};
    // Read from the raw line, as a value verb is, so a quoted K keeps its quotes: `"b"` is the
    // text b, `1` the integer.
    let mut words = Words::new(line);
    let usage = || DAMAGE_RECORD_USAGE.to_owned();
    let (Some("admin"), Some("damage"), Some(object)) = (words.next(), words.next(), words.next())
    else {
        return Err(usage());
    };
    let (mut how, mut element, mut item, mut api_version) = (None, None, None, None);
    while let Some(flag) = words.next() {
        match (flag, words.rest.trim_start()) {
            ("--as", _) if how.is_none() => match words.next() {
                Some(word @ ("digest" | "kind0" | "newer")) => how = Some(word),
                _ => return Err(usage()),
            },
            ("--element", text) if element.is_none() && item.is_none() => {
                let value = words.key("--element K")?;
                let typed = text[..text.len() - words.rest.len()].trim_end();
                element = Some((value, typed));
            }
            ("--item", _) if item.is_none() && element.is_none() => {
                let p = words.next().ok_or_else(usage)?;
                item = Some(p.parse::<i64>().map_err(|_| usage())?);
            }
            ("--api-version", _) if api_version.is_none() => {
                let n = words.next().ok_or_else(usage)?;
                api_version = Some(n.parse::<u16>().map_err(|_| usage())?);
            }
            _ => return Err(usage()),
        }
    }
    let how = how.unwrap_or("digest");
    let payload = rdb_value::cbor::encode(&rdb_value::value::Value::Map(Default::default()))
        .expect("an empty map encodes");
    let mut bytes = seal(Kind::Document, &payload)
        .expect("an empty map fits an envelope")
        .to_vec();
    match how {
        "digest" => bytes[rdb_value::envelope::HEADER_LEN] ^= 0xFF,
        reseal => {
            if reseal == "kind0" {
                bytes[1] = 0x00;
            } else {
                bytes[2] = 0x02;
            }
            let head: [u8; 8] = bytes[..8].try_into().expect("a header is 40 bytes");
            let sum = digest(&head, &bytes[rdb_value::envelope::HEADER_LEN..]);
            bytes[8..rdb_value::envelope::HEADER_LEN].copy_from_slice(&sum);
        }
    }
    let root = rdb_value::keys::root_key(TenantId(1), AffinityId(1), object.as_bytes());
    // An element gets the same bytes: a map entry that does not open, or a set member that holds
    // bytes, either of which a read refuses. So no read is needed to learn the kind.
    let (key, what) = match (&element, item) {
        (Some((k, typed)), _) => (
            rdb_value::keys::element_key(&root, k)
                .map_err(|e| format!("admin damage: --element {e}"))?,
            format!("{object} element {typed}"),
        ),
        // M9 S7: an item's own record, found by one items read. An inline item has none, so its
        // key is not stored and the `Present` condition refuses it.
        (None, Some(at)) => {
            let what = format!("{object} item {at}");
            let page = match db.read(object.as_bytes(), Look::Items { at, limit: 1 }) {
                Ok(ReadOk {
                    seen: rdb_api::Seen::Items(page),
                    ..
                }) => page,
                Ok(ReadOk {
                    seen: rdb_api::Seen::Absent,
                    ..
                }) => {
                    return Ok(answer(&format!(
                        "err admin damage: no stored record at {what}"
                    )));
                }
                Ok(_) => return Err(format!("admin damage: --item: {object} is not a list")),
                Err(error) => {
                    // The lookup's own error, without a retry rule: nothing was written.
                    return Ok(answer(&format!(
                        "err admin damage: --item read {} ({})",
                        error.name(),
                        error.explain()
                    )));
                }
            };
            let Some(found) = page.items.first() else {
                return Ok(answer(&format!(
                    "err admin damage: no stored record at {what}"
                )));
            };
            (rdb_value::keys::item_key(&root, found.id), what)
        }
        (None, None) => (root.to_bytes(), object.to_owned()),
    };
    let mut mutations = vec![Mutation::Put {
        key: key.clone(),
        value: Bytes::from(bytes),
        expected_version: None,
    }];
    // An element written alone lands at a version above its root's, and a read names that
    // first (`element version V is above its root's`), never the fault `--as` asked for; a map
    // write over it is refused too. So the root's own bytes go in the same write, at the
    // version read: both carry the write's version (lead, on the 8e083a9 walk).
    if element.is_some() {
        match root_rewrite(db, object, &root, &what) {
            // A-R211: a set member has no envelope, so a sealed one there is only bytes, which
            // reads as damage whatever `--as` says. Refused before anything is written.
            Ok((_, CollectionKind::Set)) if matches!(how, "newer" | "kind0") => {
                return Err(format!(
                    "admin damage: {SET_MEMBER_AS}; not a member with --as {how}"
                ));
            }
            Ok((put, _)) => mutations.push(put),
            Err(said) => {
                return Ok(answer(&format!("err admin damage: {said}")));
            }
        }
    }
    let request = TxnRequest {
        // M9 S7: `--api-version N` sends the write as a newer (or older) build's request.
        api_version: api_version.unwrap_or(rdb_core::contracts::version::API_VERSION),
        identity: RequestIdentity {
            tenant: TenantId(1),
            client: ClientId(2),
            request: damage_request(),
        },
        affinity: AffinityId(1),
        expected_generation: None,
        remaining_millis: 5_000,
        // Only a stored record is damaged; a missing one is refused, never written.
        conditions: vec![Condition::Present { key }],
        mutations,
        acked_below: None,
        pinned: Vec::new(),
    };
    // No request id is printed, as for damage-chunk (PB-5): another client's number.
    Ok(answer(&match db.resend(request) {
        Ok(ok) => format!(
            "damage ok p=1 gen={} seq={} {:?} as={how} request=- (damage's own client; status \
             does not know it)",
            ok.generation.0, ok.seq.0, ok.durability
        ),
        Err(PutError { error, .. }) if error.kind == ErrorKind::ConditionFailed => {
            format!("err admin damage: no stored record at {what}")
        }
        Err(PutError { error, .. }) => format!(
            "err admin damage: {} retry={:?} request=- ({})",
            error.name(),
            error.retry,
            error.explain()
        ),
    }))
}

/// The map's or set's root record as it is stored, `{"keys": 1, "count": n}` sealed under its
/// kind (ADR-rdb-0013), written back at the version a root-only read saw. A read with no
/// element listed checks no element, so a root over an already damaged entry still reads.
fn root_rewrite(
    db: &Db,
    object: &str,
    root: &rdb_value::keys::RootKey,
    what: &str,
) -> Result<(rdb_core::contracts::txn::Mutation, CollectionKind), String> {
    use rdb_core::contracts::errors::ErrorKind;
    use rdb_value::collection::KEY_PROFILE_V1;
    use rdb_value::value::{Map, MapKey};
    let not_collection = format!("--element: {object} is not a map or a set");
    let look = Look::Members {
        after: None,
        limit: 0,
    };
    let found = match db.read(object.as_bytes(), look) {
        Ok(ReadOk {
            seen: rdb_api::Seen::Members(page),
            ..
        }) => page.collection,
        Ok(ReadOk {
            seen: rdb_api::Seen::Absent,
            ..
        }) => return Err(format!("no stored record at {what}")),
        Ok(_) => return Err(not_collection),
        Err(error) if error.kind == ErrorKind::InvalidArgument => return Err(not_collection),
        Err(error) => {
            return Err(format!(
                "--element root read {} ({})",
                error.name(),
                error.explain()
            ))
        }
    };
    let mut fields = Map::new();
    fields.insert(
        MapKey::new("keys"),
        Value::Integer(Int::new(KEY_PROFILE_V1).expect("1 is an integer")),
    );
    fields.insert(MapKey::new("count"), Value::Integer(Int::from(found.count)));
    let payload = rdb_value::cbor::encode(&Value::Map(fields)).expect("a two-field map encodes");
    let sealed = rdb_value::envelope::seal(found.kind.kind(), &payload)
        .expect("a root payload is a few bytes");
    Ok((
        rdb_core::contracts::txn::Mutation::Put {
            key: root.to_bytes(),
            value: sealed,
            expected_version: Some(found.version),
        },
        found.kind,
    ))
}

/// Why `admin damage <set> --element K` takes only `--as digest` (A-R211).
const SET_MEMBER_AS: &str = "a set member holds no envelope, so any bytes in it are damage; \
     damage a set member with --as digest, or a newer build's set with the root and --as newer";

/// `admin trim-history`'s usage (issue #61).
const TRIM_HISTORY_USAGE: &str =
    "admin trim-history --through N [--node n]: N a seq, n is 1, 2 or 3; debug builds only";

/// `admin trim-history --through N [--node n]` (issue #61): a debug-build hook that trims
/// partition 1's History on node n, or on every node this process runs, to N
/// ([`Db::trim_history`]). One line per node: `trimmed: node n history_floor N`, or `err ...`
/// for a node that refused. Release builds answer `err` and change nothing.
fn trim_history_lines(db: &Db, rest: &[&str]) -> Result<Vec<String>, String> {
    let (through, node) = match rest {
        ["--through", n] => (n, None),
        ["--through", n, "--node", node] | ["--node", node, "--through", n] => {
            (n, Some(parse_node(node)?))
        }
        _ => return Err(TRIM_HISTORY_USAGE.to_owned()),
    };
    let through: u64 = through.parse().map_err(|_| TRIM_HISTORY_USAGE.to_owned())?;
    #[cfg(debug_assertions)]
    {
        let nodes: Vec<NodeId> = match node {
            Some(node) => vec![node],
            None => db
                .node_status()
                .into_iter()
                .map(|status| status.node)
                .collect(),
        };
        Ok(nodes
            .into_iter()
            .map(|node| match db.trim_history(node, through) {
                Ok(floor) => format!("trimmed: node {} history_floor {floor}", node.0),
                Err(error) => format!("err admin trim-history node {}: {error}", node.0),
            })
            .collect())
    }
    #[cfg(not(debug_assertions))]
    {
        let _ = (db, through, node);
        Ok(vec![
            "err admin trim-history: a debug-build hook; this release build changes nothing"
                .to_owned(),
        ])
    }
}

/// `admin fork-copy`'s usage (#65 mode C walk).
const FORK_COPY_USAGE: &str = "admin fork-copy <n>: n is 1, 2 or 3; debug builds only";

/// `admin fork-copy <n>` (#65): a debug-build hook that rewrites node n's head record as a
/// validly chained different one, so n's copy diverges from the others. A restart of n then
/// rejoins it, the owner's recovery finds the divergence and quarantines, and `admin rebuild n`
/// is the way out (mode C). Release builds answer `err` and change nothing.
fn fork_copy_line(db: &Db, node: NodeId) -> String {
    #[cfg(debug_assertions)]
    {
        let Some(generation) = db
            .node_status()
            .into_iter()
            .find(|status| status.node == node)
            .and_then(|status| status.holds)
            .map(|holds| holds.generation)
        else {
            return format!(
                "err admin fork-copy {}: node {} holds no copy of partition 1 to fork",
                node.0, node.0
            );
        };
        match db.fork_record(node, generation) {
            Ok(seq) => format!(
                "forked: node {}'s record at seq {seq} (generation {}) now differs from the other \
                 copies; `node restart {}` rejoins it and the owner quarantines the partition",
                node.0, generation.0, node.0
            ),
            Err(error) => format!("err admin fork-copy {}: {error}", node.0),
        }
    }
    #[cfg(not(debug_assertions))]
    {
        let _ = db;
        format!(
            "err admin fork-copy {}: a debug-build hook; this release build changes nothing",
            node.0
        )
    }
}

const DAMAGE_RECORD_USAGE: &str = "admin damage <object> [--element K | --item P] \
     [--as digest|kind0|newer] [--api-version N]; K is a map key or set member, P a list \
     position, N 0..=65535";

/// `read`'s words after the object: nothing, the manifest alone, or `--offset O --len L`.
fn parse_range(rest: &[&str]) -> Result<Look, String> {
    let number = |flag: &str, text: &str| {
        text.parse::<u64>()
            .map_err(|_| format!("{flag} {text:?} is not a number"))
    };
    match rest {
        [] => Ok(Look::Range { offset: 0, len: 0 }),
        ["--offset", offset, "--len", len] | ["--len", len, "--offset", offset] => {
            Ok(Look::Range {
                offset: number("--offset", offset)?,
                len: number("--len", len)?,
            })
        }
        _ => Err(READ_USAGE.to_owned()),
    }
}

/// A `Db::read` answer as lines. A byte-string document prints as `get` always has; any other
/// document as JSON.
/// `get` reads a document. On another kind the read says only `a Map does not take this op`
/// (tester, embed.md walk), so the verb that reads that kind is named after it.
fn get_hint(mut error: ApiError) -> ApiError {
    let verb = [
        ("a Map does not take this op", "members <object>"),
        ("a Set does not take this op", "members <object>"),
        ("a List does not take this op", "items <object>"),
        ("a Blob does not take this op", "read <object>"),
    ]
    .into_iter()
    .find_map(|(said, verb)| (error.detail == said).then_some(verb));
    if let Some(verb) = verb {
        error.detail = format!(
            "{}; `get` reads a document, read this one with `{verb}`",
            error.detail
        );
    }
    error
}

fn read_line(answer: Result<ReadOk, ApiError>) {
    let ok = match answer {
        Ok(ok) => ok,
        Err(error) => {
            // `retry=` too: a stale token's `Reconcile` is the line's point (C-2).
            say(&format!(
                "err {} retry={:?} ({})",
                error.name(),
                error.retry,
                error.explain()
            ));
            return;
        }
    };
    let view = format!(
        "gen={} at={}{}",
        ok.generation.0,
        ok.at.0,
        if ok.waited { " waited" } else { "" }
    );
    match ok.seen {
        rdb_api::Seen::Absent => say(&format!("absent {view}")),
        rdb_api::Seen::Doc(doc) => match doc.value {
            Value::Bytes(bytes) => say(&format!(
                "value={} version={} {view}",
                String::from_utf8_lossy(&bytes),
                doc.version
            )),
            value => say(&format!(
                "doc={} version={} {view}",
                json::render(&value),
                doc.version
            )),
        },
        // `map version=V count=N`, then one line per element: `K = J` for a map entry, `K` for
        // a set member.
        rdb_api::Seen::Members(page) => {
            let root = page.collection;
            let kind = match root.kind {
                CollectionKind::Map => "map",
                CollectionKind::Set => "set",
            };
            say(&format!(
                "{kind} version={} count={} listed={} {view}",
                root.version,
                root.count,
                page.members.len()
            ));
            for member in page.members {
                match member.value {
                    Some(value) => say(&format!(
                        "  {} = {}",
                        json::render(&member.key),
                        json::render(&value)
                    )),
                    None => say(&format!("  {}", json::render(&member.key))),
                }
            }
        }
        // `list version=V count=C listed=L`, one `  P J` line per item (`inline=false` when the
        // item has its own record), then `token=G:V:P` when items remain.
        rdb_api::Seen::Items(page) => {
            let root = page.list;
            say(&format!(
                "list version={} count={} listed={} {view}",
                root.version,
                root.count,
                page.items.len()
            ));
            for item in page.items {
                say(&format!(
                    "  {} {}{}",
                    item.position,
                    json::render(&item.value),
                    if item.inline { "" } else { " inline=false" }
                ));
            }
            if let Some(next) = page.next {
                say(&format!(
                    "token={}:{}:{}",
                    next.generation.0, next.version, next.position
                ));
            }
        }
        // `objects n=N full=F`, then one `  id=… version=V kind=K` line each (#147).
        rdb_api::Seen::Objects { objects, full } => {
            say(&format!("objects n={} full={full} {view}", objects.len()));
            for listed in objects {
                let root = listed.root.map_or_else(
                    || "rootless".to_owned(),
                    |(version, kind)| format!("version={version} kind={kind:?}"),
                );
                say(&format!(
                    "  id={:?} {root}",
                    String::from_utf8_lossy(&listed.id)
                ));
            }
        }
        // `Db::read` refuses the looks that answer these.
        rdb_api::Seen::Versions { .. } => say("a list of versions"),
        rdb_api::Seen::VersionsOf(_) => say("versions"),
        // `blob version=V size=S chunks=N upload=U`, then `bytes="..."` for a non-empty range.
        rdb_api::Seen::Range { blob, bytes } => {
            let m = &blob.manifest;
            let range = if bytes.is_empty() {
                String::new()
            } else {
                format!(" bytes={:?}", String::from_utf8_lossy(&bytes))
            };
            say(&format!(
                "blob version={} size={} chunks={} upload={}{range} {view}",
                blob.version,
                m.size,
                m.chunks(),
                hex::encode(m.upload)
            ));
        }
    }
}

/// Split a command line on spaces; `"..."` is one word, and `""` an empty one.
fn split_words(line: &str) -> Result<Vec<String>, String> {
    let mut words = Vec::new();
    let mut chars = line.chars().peekable();
    while let Some(&c) = chars.peek() {
        if c.is_whitespace() {
            chars.next();
            continue;
        }
        let mut word = String::new();
        if c == '"' {
            chars.next();
            loop {
                match chars.next() {
                    Some('"') => break,
                    Some(c) => word.push(c),
                    None => return Err(format!("unclosed quote in {line:?}")),
                }
            }
        } else {
            while let Some(&c) = chars.peek() {
                if c.is_whitespace() {
                    break;
                }
                word.push(c);
                chars.next();
            }
        }
        words.push(word);
    }
    Ok(words)
}

/// One txn op as typed.
#[derive(Debug, Clone, PartialEq, Eq)]
struct TxnOp {
    group: u64,
    object: String,
    value: String,
    if_version: Option<u64>,
}

fn txn_puts(ops: &[TxnOp]) -> Vec<TxnPut<'_>> {
    ops.iter()
        .map(|op| TxnPut {
            group: AffinityId(op.group),
            object: op.object.as_bytes(),
            value: op.value.as_bytes(),
            if_version: op.if_version,
        })
        .collect()
}

/// `[--deadline-ms N] <op>...`, with `default` as the deadline when none is given. No ops is
/// not a usage error: the kernel refuses an empty transaction, and that is worth seeing.
fn parse_txn(rest: &[&str], default: Duration) -> Result<(Duration, Vec<TxnOp>), String> {
    const USAGE: &str = "txn [--deadline-ms N] [<group>:]<object>=<value>[@<version>]...";
    let (deadline, ops) = match rest {
        ["--deadline-ms", millis, ops @ ..] => (
            Duration::from_millis(
                millis
                    .parse()
                    .map_err(|_| format!("{USAGE}: --deadline-ms takes milliseconds"))?,
            ),
            ops,
        ),
        ops => (default, ops),
    };
    let ops = ops
        .iter()
        .map(|op| parse_op(op).map_err(|e| format!("{USAGE}: {e}")))
        .collect::<Result<_, _>>()?;
    Ok((deadline, ops))
}

/// `[<group>:]<object>=<value>[@<version>]` (S1 ruling A5): the object ends at the first `=`,
/// a group is only a leading `digits:`, and a version only a trailing `@digits`. Anything else
/// stays in the object or the value.
fn parse_op(op: &str) -> Result<TxnOp, String> {
    let (left, right) = op
        .split_once('=')
        .ok_or_else(|| format!("{op:?} has no `=`"))?;
    let (group, object) = match left.split_once(':') {
        Some((digits, object)) if is_digits(digits) => (
            digits
                .parse()
                .map_err(|_| format!("{op:?}: group {digits} is too large"))?,
            object,
        ),
        _ => (1, left),
    };
    let (value, if_version) = match right.rsplit_once('@') {
        Some((value, digits)) if is_digits(digits) => (
            value,
            Some(
                digits
                    .parse()
                    .map_err(|_| format!("{op:?}: version {digits} is too large"))?,
            ),
        ),
        _ => (right, None),
    };
    Ok(TxnOp {
        group,
        object: object.to_owned(),
        value: value.to_owned(),
        if_version,
    })
}

/// `control fail put <prefix> <word> [n]`'s fault and count: at least one put, 1 by default.
fn parse_put_fault(word: &str, rest: &[&str]) -> Result<(Option<PutFault>, u64), String> {
    let fault = PutFault::parse(word)?;
    let count = match rest {
        [] => 1,
        [n] => match n.parse::<u64>() {
            Ok(n) if n > 0 => n,
            _ => {
                return Err(format!(
                    "control fail put: n is a count of 1 or more, not {n:?}"
                ))
            }
        },
        _ => {
            return Err(format!(
                "control fail put <prefix> <{}> [n]",
                PutFault::WORDS
            ))
        }
    };
    Ok((fault, count))
}

fn is_digits(text: &str) -> bool {
    !text.is_empty() && text.bytes().all(|b| b.is_ascii_digit())
}

/// Whether `request` is an app's id, one `app_request_id` built, which `put_as` takes.
fn is_app_id(request: RequestId) -> bool {
    let bit = rdb_api::app_request_id(0).expect("0 is below 2^63").0;
    request.0 & bit != 0
}

/// The request id `put --as <n>` sends under: `app_request_id(n)` (A-R195a).
fn parse_app_id(n: &str) -> Result<RequestId, String> {
    n.parse::<u64>()
        .ok()
        .and_then(rdb_api::app_request_id)
        .ok_or_else(|| format!("put --as N: N is a number below 2^63, not {n}"))
}

fn parse_if_version(rest: &[&str]) -> Result<Option<u64>, String> {
    match rest {
        [] => Ok(None),
        ["--if-version", n] => n
            .parse()
            .map(Some)
            .map_err(|_| "--if-version takes a number".to_owned()),
        _ => Err("put <object> <value> [--if-version N]".to_owned()),
    }
}

/// What `retry <id> --payload` re-puts: the object and condition of the put `request` was
/// sent as. A txn has no single object, so it is refused (S1 guard G10).
/// Only under an app id: `put_as` refuses one this Db numbered (A-R195a).
fn payload_put(kind: Kind, request: RequestId) -> Result<(Vec<u8>, Option<u64>), String> {
    match kind {
        Kind::Put { object, if_version } if is_app_id(request) => Ok((object, if_version)),
        Kind::Put { .. } => Err(format!(
            "retry --payload sends a new value under request {}, an id this Db numbered itself, \
             and the Db refuses that: nothing was sent. Send the write under an id of your own \
             instead: put --as <n> <object> <value>, then retry it with --payload",
            request.0
        )),
        Kind::Txn => Err(format!(
            "retry --payload changes a put's value; request {} was a txn",
            request.0
        )),
        Kind::Value => Err(format!(
            "retry --payload changes a put's value; request {} was a value write: retry it \
             unchanged, or send a new write",
            request.0
        )),
        Kind::Clear => Err(format!(
            "retry --payload changes a put's value; request {} was a clear: retry it unchanged",
            request.0
        )),
    }
}

/// What a recorded request was sent as. Saved beside the request in `--requests F`.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
enum Kind {
    /// A put, with the object and condition it was put with, for `retry --payload`.
    Put {
        object: Vec<u8>,
        if_version: Option<u64>,
    },
    /// A txn.
    Txn,
    /// A `Db::write`: `doc`, `map`, `set`, `list` or a `blob` line. Resent unchanged, never with
    /// another payload (S4 A-5).
    Value,
    /// An `admin clear`, resent unchanged as a value write is.
    Clear,
}

/// Every write request this session sent, and which came last. `retry` replays the
/// latest, whatever it answered, or nothing when the latest sent nothing (PC11).
#[derive(Debug, Default)]
struct Sent {
    /// The request, and what it was sent as.
    by_id: std::collections::BTreeMap<u64, (TxnRequest, Kind)>,
    latest: Option<Option<u64>>,
    /// `--requests F`: each recorded request is appended here, and an id this run did not send
    /// is looked up here.
    file: Option<PathBuf>,
    /// An append to `--requests F` failed: the run exits 1 (k214).
    save_failed: std::cell::Cell<bool>,
    /// The lines of F already warned about: each is said once per run, not on every retry.
    warned: std::collections::BTreeSet<usize>,
}

/// `true` when `file` is not empty and its last byte is not a newline.
fn ends_mid_line(file: &mut std::fs::File) -> std::io::Result<bool> {
    use std::io::{Read as _, Seek as _, SeekFrom};
    if file.metadata()?.len() == 0 {
        return Ok(false);
    }
    file.seek(SeekFrom::End(-1))?;
    let mut last = [0u8; 1];
    file.read_exact(&mut last)?;
    Ok(last[0] != b'\n')
}

/// What `retry <rest>` names, its `--payload V` or `--deadline-ms N` aside.
#[derive(Debug, PartialEq, Eq)]
enum RetryTarget {
    /// The latest write.
    Latest,
    /// Request `id`, as `retry <id>` or `retry --id <id>`.
    Id(u64),
    /// Anything else: [`Sent::pick`] answers it with a usage line.
    Other,
}

fn retry_target(rest: &[&str]) -> RetryTarget {
    let target = match rest {
        [target @ .., "--payload" | "--deadline-ms", _] => target,
        target => target,
    };
    match target {
        [] => RetryTarget::Latest,
        [id] | ["--id", id] => id.parse().map_or(RetryTarget::Other, RetryTarget::Id),
        _ => RetryTarget::Other,
    }
}

impl Sent {
    fn record(&mut self, request: Option<TxnRequest>, kind: Kind) {
        let id = request.map(|request| {
            let id = request.identity.request.0;
            self.save(&request, &kind);
            self.by_id.insert(id, (request, kind));
            id
        });
        self.latest = Some(id);
    }

    /// A retry's answer: the request it carries is what was sent last under its id, so the
    /// next `retry` of that id sends it (D1). An answer with no request sent nothing, and
    /// changes nothing.
    fn resent(&mut self, answer: &Result<rdb_api::PutOk, PutError>) {
        let request = match answer {
            Ok(ok) => Some(&*ok.sent),
            Err(PutError { request, .. }) => request.as_deref(),
        };
        if let Some(request) = request {
            let id = request.identity.request.0;
            if let Some(entry) = self.by_id.get_mut(&id) {
                entry.0 = request.clone();
                self.latest = Some(Some(id));
            }
            if let Some((request, kind)) = self.by_id.get(&id) {
                self.save(request, kind);
            }
        }
    }

    /// A `retry --deadline-ms` answer. A deadline past `MAX_TXN_DEADLINE` is refused before
    /// anything is sent, and the request handed back is the one picked, unchanged, so nothing
    /// changes: the next bare `retry` still sends the latest (PR #36 F-002).
    fn resent_within(&mut self, deadline: Duration, answer: &Result<rdb_api::PutOk, PutError>) {
        if deadline <= rdb_api::MAX_TXN_DEADLINE {
            self.resent(answer);
        }
    }

    /// The plain answer when `retry <rest>` has nothing to send: no write yet, a latest write
    /// that sent no request, or a request id this session never sent. For that last one, the
    /// way to resend an earlier run's request is `retry --id`. `None` when there is something
    /// to send, or when `rest` is not a retry of a recorded request at all.
    fn nothing_to_retry(&self, rest: &[&str]) -> Option<String> {
        match retry_target(rest) {
            RetryTarget::Latest => match self.latest {
                None => Some("nothing to retry: this run has sent no write yet".to_owned()),
                Some(None) => Some(
                    "nothing to retry: the latest write was refused before it was sent".to_owned(),
                ),
                Some(Some(_)) => None,
            },
            RetryTarget::Id(id) if !self.by_id.contains_key(&id) => Some(match &self.file {
                Some(path) => format!(
                    "nothing to retry as request {id}: this run did not send it, and {} \
                         holds no request {id}",
                    path.display()
                ),
                None => format!(
                    "nothing to retry as request {id}: this run did not send it. To resend \
                         an earlier run's request, start that run and this one with --requests \
                         F, then retry {id}"
                ),
            }),
            RetryTarget::Id(_) | RetryTarget::Other => None,
        }
    }

    /// Take request `id` from `--requests F` when this run did not send it, so `retry` resends
    /// an earlier run's request unchanged. F's last line for `id` wins: a retry appends what it
    /// sent. A missing F holds nothing; an F that cannot be read is an error. A line that does
    /// not parse is skipped, and the answer names it among the warnings, by line only.
    fn adopt(&mut self, rest: &[&str]) -> Result<Vec<String>, String> {
        let (Some(path), RetryTarget::Id(id)) = (&self.file, retry_target(rest)) else {
            return Ok(Vec::new());
        };
        if self.by_id.contains_key(&id) {
            return Ok(Vec::new());
        }
        let text = match std::fs::read_to_string(path) {
            Ok(text) => text,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(e) => return Err(format!("--requests {}: {e}", path.display())),
        };
        let mut found = None;
        let mut warnings = Vec::new();
        let last = text.lines().count();
        for (at, line) in text.lines().enumerate() {
            let entry: (TxnRequest, Kind) = match serde_json::from_str(line) {
                Ok(entry) => entry,
                // Skipped, so one bad line never blocks the other ids (k214). Where and what
                // class of error, never serde's message: that quotes the text it met, and a
                // line holds keys and values.
                Err(e) => {
                    let line = at + 1;
                    if !self.warned.insert(line) {
                        continue;
                    }
                    let torn = line == last && !text.ends_with('\n') && e.is_eof();
                    tracing::warn!(line, torn, class = ?e.classify(), "requests_file_line_skipped");
                    warnings.push(if torn {
                        format!(
                            "--requests {} line {line}: cut short, as a kill during its write \
                             leaves it; skipped",
                            path.display()
                        )
                    } else {
                        format!(
                            "--requests {} line {line}: not a saved request ({:?} error at \
                             column {}); skipped",
                            path.display(),
                            e.classify(),
                            e.column()
                        )
                    });
                    continue;
                }
            };
            if entry.0.identity.request.0 == id {
                found = Some(entry);
            }
        }
        if let Some(entry) = found {
            self.by_id.insert(id, entry);
        }
        Ok(warnings)
    }

    /// Append `request` to `--requests F`, synced, when there is an F. A failed write is said
    /// on the run's output, logged, and makes the run exit 1: a later run could not retry it.
    fn save(&self, request: &TxnRequest, kind: &Kind) {
        let Some(path) = &self.file else {
            return;
        };
        let saved = serde_json::to_string(&(request, kind))
            .map_err(|e| e.to_string())
            .and_then(|line| {
                let mut file = std::fs::OpenOptions::new()
                    .create(true)
                    .read(true)
                    .append(true)
                    .open(path)
                    .map_err(|e| e.to_string())?;
                // A kill during an append leaves F ending mid-line. Start a line of our own, or
                // this request would be glued onto that tail and lost to a later run.
                let torn = ends_mid_line(&mut file).map_err(|e| e.to_string())?;
                writeln!(file, "{}{line}", if torn { "\n" } else { "" })
                    .and_then(|()| file.sync_data())
                    .map_err(|e| e.to_string())
            });
        if let Err(e) = saved {
            let request = request.identity.request.0;
            tracing::error!(error = %e, request, "requests_file_write_failed");
            self.save_failed.set(true);
            say(&format!(
                "err --requests {}: {e}; a later run cannot retry request {request}",
                path.display()
            ));
        }
    }

    fn pick(&self, rest: &[&str]) -> Result<(TxnRequest, Kind), String> {
        let id = match rest {
            [] => match self.latest {
                None => return Err("no write to retry yet".to_owned()),
                Some(None) => {
                    return Err("the latest write sent no request; nothing to retry".to_owned())
                }
                Some(Some(id)) => id,
            },
            [id] | ["--id", id] => id
                .parse()
                .map_err(|_| "retry [<request>]: a request id is a number".to_owned())?,
            _ => return Err("retry [<request>] [--payload <value> | --deadline-ms N]".to_owned()),
        };
        self.by_id
            .get(&id)
            .cloned()
            .ok_or_else(|| format!("this session sent no write as request {id}"))
    }
}

/// Print a put's or txn's answer, and remember what it sent when `record` names where. A
/// refusal is followed by a `note:` line when node 1's queue waits on a write it applied and
/// has not published ([`waits_note`]). False when the answer was an error: the run then exits 1.
fn put_line(
    db: &Db,
    answer: Result<rdb_api::PutOk, PutError>,
    record: Option<(&mut Sent, Kind)>,
) -> bool {
    labelled_put_line(db, "", answer, record)
}

/// A `put`'s answer as the app gets it. With `client drop-reply` armed and the put applied, the
/// reply is lost on the way to the app, which then holds the `UNKNOWN_OUTCOME` it would hold
/// after a timeout: the day-1 stand-in for S2-7's lost reply (M10 S2, W7). The request is
/// recorded either way, so `status` and `retry` reach it. A put that did not apply prints its
/// own answer and leaves the drop armed. False when the app holds an error, a lost reply too.
fn app_put_line(
    db: &Db,
    answer: Result<rdb_api::PutOk, PutError>,
    kind: Kind,
    sent: &mut Sent,
    drop_reply: &mut bool,
) -> bool {
    match answer {
        Ok(ok) if *drop_reply => {
            *drop_reply = false;
            tracing::info!(
                request = ok.request.0,
                seq = ok.seq.0,
                "client_reply_dropped"
            );
            say(&lost_reply_text(ok.request));
            sent.record(Some(*ok.sent), kind);
            false
        }
        answer => put_line(db, answer, Some((sent, kind))),
    }
}

/// What the app holds once an applied put's reply is lost: its request, and the step.
fn lost_reply_text(request: RequestId) -> String {
    let request = request.0;
    format!(
        "err UNKNOWN_OUTCOME retry=QueryStatus no_mutation=false request={request} (client \
         drop-reply: the put applied and its reply was lost before the app saw it; ask `status \
         {request}`, never send it under a new request id)"
    )
}

const PUT_LOOP_USAGE: &str = "put-loop <count> <gap-ms> [<object>]";

const BARRIER_USAGE: &str = "barrier [--group G] <generation> <seq> [<timeout-ms>]";

/// `barrier`: `Db::wait_durable` on a position, and its answer. `false` when it was refused.
fn barrier_line(
    db: &Db,
    group: rdb_api::AffinityId,
    generation: &str,
    seq: &str,
    rest: &[&str],
) -> Result<bool, String> {
    let timeout = match rest {
        [] => 5_000,
        [millis] => millis.parse().map_err(|_| BARRIER_USAGE.to_owned())?,
        _ => return Err(BARRIER_USAGE.to_owned()),
    };
    let position = (
        rdb_api::Generation(generation.parse().map_err(|_| BARRIER_USAGE.to_owned())?),
        rdb_api::Seq(seq.parse().map_err(|_| BARRIER_USAGE.to_owned())?),
    );
    let started = Instant::now();
    match db.wait_durable(group, position, Duration::from_millis(timeout)) {
        Ok(()) => {
            let millis = started.elapsed().as_millis();
            say(&format!(
                "durable generation={} seq={} millis={millis}",
                position.0 .0, position.1 .0
            ));
            Ok(true)
        }
        Err(error) => {
            say(&format!("err {} ({})", error.name(), error.explain()));
            Ok(false)
        }
    }
}

const CHANGES_USAGE: &str = "changes <partition> [--from G:S:HEX] [--at N] [--max K]";

/// A cursor as `changes` prints it: `generation:seq:digest-hex`.
fn cursor_text(cursor: &rdb_api::FeedCursor) -> String {
    format!(
        "{}:{}:{}",
        cursor.generation.0,
        cursor.seq.0,
        cursor.digest.to_hex()
    )
}

fn parse_cursor(text: &str) -> Result<rdb_api::FeedCursor, String> {
    let bad = || format!("--from {text:?}: want G:S:HEX, as `next=` prints it");
    let mut parts = text.split(':');
    let (Some(generation), Some(seq), Some(digest), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return Err(bad());
    };
    let digest: [u8; 32] = hex::decode(digest)
        .ok()
        .and_then(|raw| raw.try_into().ok())
        .ok_or_else(bad)?;
    Ok(rdb_api::FeedCursor {
        generation: rdb_api::Generation(generation.parse().map_err(|_| bad())?),
        seq: rdb_api::Seq(seq.parse().map_err(|_| bad())?),
        digest: rdb_core::contracts::digest::Digest(digest),
    })
}

/// `changes`: one page of `Db::changes`, printed record by record. `false` when refused.
/// `changes`'s flags after the partition: the cursor (default `START`), the copy to read
/// (`--at N`, any node; default the owner) and the most records (default a full page).
fn changes_args(rest: &[&str]) -> Result<(rdb_api::FeedCursor, rdb_api::Source, u32), String> {
    let (mut from, mut source, mut max) = (
        rdb_api::FeedCursor::START,
        rdb_api::Source::Owner,
        rdb_api::feed::FEED_PAGE_RECORDS,
    );
    let mut words = rest.iter();
    while let Some(word) = words.next() {
        let value = words.next().ok_or_else(|| CHANGES_USAGE.to_owned())?;
        match *word {
            "--from" => from = parse_cursor(value)?,
            "--at" => source = rdb_api::Source::Node(parse_any_node(value)?),
            "--max" => max = value.parse().map_err(|_| CHANGES_USAGE.to_owned())?,
            _ => return Err(CHANGES_USAGE.to_owned()),
        }
    }
    Ok((from, source, max))
}

fn changes_line(db: &Db, partition: &str, rest: &[&str]) -> Result<bool, String> {
    let partition = rdb_api::PartitionId(
        partition
            .parse()
            .map_err(|_| format!("{CHANGES_USAGE}: the partition is a number"))?,
    );
    let (from, source, max) = changes_args(rest)?;
    match db.changes(partition, from, max, source) {
        Ok(rdb_api::FeedPage::Records {
            records,
            next,
            more,
        }) => {
            for record in &records {
                let writes: Vec<String> = record
                    .writes
                    .iter()
                    .map(|write| String::from_utf8_lossy(&write.object).into_owned())
                    .collect();
                say(&format!(
                    "seq={} gen={} digest={} writes={}",
                    record.at.seq.0,
                    record.at.generation.0,
                    record.at.digest.to_hex(),
                    writes.join(",")
                ));
            }
            say(&format!("next={} more={more}", cursor_text(&next)));
            Ok(true)
        }
        Ok(rdb_api::FeedPage::Behind { head }) => {
            say(&format!("behind head={}", head.0));
            Ok(true)
        }
        Ok(rdb_api::FeedPage::Trimmed { floor }) => {
            say(&format!("trimmed floor={}", floor.0));
            Ok(true)
        }
        Ok(rdb_api::FeedPage::Rewound { to }) => {
            say(&format!("rewound to={}", cursor_text(&to)));
            Ok(true)
        }
        Err(error) => {
            say(&format!("err {} ({})", error.name(), error.explain()));
            Ok(false)
        }
    }
}

/// `put-loop`'s count, gap and object (default `loop`).
fn parse_put_loop<'a>(
    count: &str,
    gap: &str,
    rest: &[&'a str],
) -> Result<(u64, Duration, &'a str), String> {
    let count = count
        .parse::<u64>()
        .ok()
        .filter(|n| *n > 0)
        .ok_or_else(|| format!("{PUT_LOOP_USAGE}: count is a whole number above 0"))?;
    let gap = gap
        .parse::<u64>()
        .map_err(|_| format!("{PUT_LOOP_USAGE}: gap-ms is whole milliseconds"))?;
    let object = match rest {
        [] => "loop",
        [object] => object,
        _ => return Err(PUT_LOOP_USAGE.to_owned()),
    };
    Ok((count, Duration::from_millis(gap), object))
}

/// `put-loop`: `count` puts to `object`, `gap` apart, the i-th writing `i`. Each prints
/// `put-loop i=I at_ms=T ms=M <answer>`: T the wall clock (Unix ms) it was sent at, M how long
/// its answer took, the answer as `put` prints it. Logged as `repl_put_loop{i, at_ms, ms,
/// outcome}`, for S2-2 and S2-6 timings. Not recorded for `retry`. False when any put's answer
/// was an error; the loop goes on either way.
fn put_loop(db: &Db, count: u64, gap: Duration, object: &str) -> bool {
    let mut all_ok = true;
    for i in 1..=count {
        let at_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |since| {
                u64::try_from(since.as_millis()).unwrap_or(u64::MAX)
            });
        let started = Instant::now();
        let answer = put_adopted(db, None, object.as_bytes(), i.to_string().as_bytes(), None);
        let ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
        let outcome = answer
            .as_ref()
            .map_or_else(|refused| refused.error.name(), |_| "ok".to_owned());
        tracing::info!(i, at_ms, ms, outcome = %outcome, "repl_put_loop");
        say(&format!(
            "put-loop i={i} at_ms={at_ms} ms={ms} {}",
            put_text(&answer)
        ));
        all_ok &= answer.is_ok();
        if i < count {
            std::thread::sleep(gap);
        }
    }
    all_ok
}

const PROBE_ALL_USAGE: &str = "probe-all <for-ms> <gap-ms> <object>";

/// `probe-all`'s run time, gap and object. The time is whole milliseconds above 0.
fn parse_probe_all<'a>(rest: &[&'a str]) -> Result<(Duration, Duration, &'a str), String> {
    let [run_for, gap, object] = rest else {
        return Err(PROBE_ALL_USAGE.to_owned());
    };
    let run_for = run_for
        .parse::<u64>()
        .ok()
        .filter(|n| *n > 0)
        .ok_or_else(|| format!("{PROBE_ALL_USAGE}: for-ms is whole milliseconds above 0"))?;
    let gap = gap
        .parse::<u64>()
        .map_err(|_| format!("{PROBE_ALL_USAGE}: gap-ms is whole milliseconds"))?;
    Ok((
        Duration::from_millis(run_for),
        Duration::from_millis(gap),
        object,
    ))
}

/// The wall clock in Unix ms, as `put-loop`'s `at_ms` reads it.
fn unix_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| {
            u64::try_from(since.as_millis()).unwrap_or(u64::MAX)
        })
}

/// The app request numbers one `probe-all` run may use: `PROBE_IDS_PER_MILLI` from its start
/// millisecond, above the numbers `put --as` is given by hand, so a later run in this or another
/// process never reuses an id an earlier one sent.
const PROBE_REQUEST_BASE: u64 = 1 << 62;
const PROBE_IDS_PER_MILLI: u64 = 1 << 20;

/// The first group, counting from 1, whose partition is `partition` out of `partitions`, as
/// `admin where` computes it. `None` past a million groups, which no real count reaches.
fn probe_group(partition: PartitionId, partitions: u32) -> Option<rdb_api::AffinityId> {
    (1..=1_000_000_u64).map(rdb_api::AffinityId).find(|group| {
        rdb_api::partition_of(rdb_api::affinity_hash(rdb_api::TENANT, *group), partitions)
            == partition
    })
}

/// One partition's `probe-all` count. Times are Unix ms.
#[derive(Debug, Default, PartialEq, Eq)]
struct ProbeTally {
    ok: u64,
    err: u64,
    /// Each refusal's kind, and how many.
    errs: std::collections::BTreeMap<String, u64>,
    /// When the last ack came, or the run started.
    since_ok: u64,
    max_gap_ms: u64,
    first_err_at_ms: Option<u64>,
    first_ok_after_err_at_ms: Option<u64>,
    last_ok_i: u64,
    /// Whether the last answer was an ack.
    last_ok: bool,
}

impl ProbeTally {
    fn started(at_ms: u64) -> Self {
        Self {
            since_ok: at_ms,
            ..Self::default()
        }
    }

    /// Put `i` was acknowledged at `at_ms`.
    fn ok(&mut self, i: u64, at_ms: u64) {
        self.ok += 1;
        self.max_gap_ms = self.max_gap_ms.max(at_ms.saturating_sub(self.since_ok));
        self.since_ok = at_ms;
        self.last_ok_i = self.last_ok_i.max(i);
        if self.first_err_at_ms.is_some() && self.first_ok_after_err_at_ms.is_none() {
            self.first_ok_after_err_at_ms = Some(at_ms);
        }
        self.last_ok = true;
    }

    /// A put sent at `sent_ms` was refused with `kind`.
    fn err(&mut self, kind: &str, sent_ms: u64) {
        self.err += 1;
        *self.errs.entry(kind.to_owned()).or_default() += 1;
        self.first_err_at_ms.get_or_insert(sent_ms);
        self.last_ok = false;
    }

    /// The run ended at `end_ms`: the time since the last ack is a gap too.
    fn finish(&mut self, end_ms: u64) {
        self.max_gap_ms = self.max_gap_ms.max(end_ms.saturating_sub(self.since_ok));
    }

    fn line(&self, partition: PartitionId, group: rdb_api::AffinityId, route: &str) -> String {
        let at = |ms: Option<u64>| ms.map_or_else(|| "-".to_owned(), |ms| ms.to_string());
        let errs = if self.errs.is_empty() {
            "-".to_owned()
        } else {
            self.errs
                .iter()
                .map(|(kind, n)| format!("{kind}:{n}"))
                .collect::<Vec<_>>()
                .join(",")
        };
        format!(
            "probe partition={} group={} ok={} err={} max_gap_ms={} first_err_at_ms={} \
             first_ok_after_err_at_ms={} last_ok_i={} {route} errs={errs}",
            partition.0,
            group.0,
            self.ok,
            self.err,
            self.max_gap_ms,
            at(self.first_err_at_ms),
            at(self.first_ok_after_err_at_ms),
            self.last_ok_i,
        )
    }
}

/// `owner=O token=K` from `Db::route`, or `owner=- token=-` when it does not answer.
fn probe_route(db: &Db, group: rdb_api::AffinityId) -> String {
    match db.route(group) {
        Ok(route) => format!("owner={} token={}", route.owner.0, route.token),
        Err(error) => {
            tracing::warn!(group = group.0, error = %error, "repl_probe_route_failed");
            "owner=- token=-".to_owned()
        }
    }
}

/// One `probe-all` put's answer, as [`probe_partition`] counts it.
#[derive(Debug, Clone, PartialEq, Eq)]
enum ProbeAnswer {
    /// Acknowledged.
    Acked,
    /// Refused with this kind; the value is sent again under the same id.
    Refused(String),
    /// Refused with this kind, and the id cannot be sent again: the next value takes a new one.
    Spent(String),
}

/// One partition's `probe-all` loop: while `more()`, send value `i` (from 1) under app request
/// number `n` through `send(n, i)`, then sleep `gap`. An ack moves to the next value and a new
/// number from `next_id`; a refusal sends the same value under the **same** number again, so a
/// resend after a lost reply is deduplicated rather than applied twice (#80 S3).
fn probe_partition(
    gap: Duration,
    start_ms: u64,
    more: &mut dyn FnMut() -> bool,
    next_id: &dyn Fn() -> u64,
    send: &mut dyn FnMut(u64, u64) -> ProbeAnswer,
) -> ProbeTally {
    let mut tally = ProbeTally::started(start_ms);
    let mut i = 1_u64;
    let mut id = None;
    while more() {
        let n = *id.get_or_insert_with(next_id);
        let sent_ms = unix_ms();
        match send(n, i) {
            ProbeAnswer::Acked => {
                tally.ok(i, unix_ms());
                i += 1;
                id = None;
            }
            ProbeAnswer::Refused(kind) => tally.err(&kind, sent_ms),
            ProbeAnswer::Spent(kind) => {
                tally.err(&kind, sent_ms);
                i += 1;
                id = None;
            }
        }
        std::thread::sleep(gap);
    }
    tally.finish(unix_ms());
    tally
}

/// `probe-all`'s send of value `i` under app request number `n`: a one-put `txn_as` in `group`,
/// waiting `put_timeout`. `REQUEST_ID_REUSE` means an earlier send of this id applied, since
/// nothing else sends it, which `status` is asked to confirm: resolved is an ack, anything else
/// spends the id.
fn probe_send(
    db: &Db,
    partition: PartitionId,
    group: rdb_api::AffinityId,
    object: &str,
    put_timeout: Duration,
    n: u64,
    i: u64,
) -> ProbeAnswer {
    let request = rdb_api::app_request_id(n).expect("probe ids are below 2^63");
    let value = i.to_string();
    let answer = db.txn_as(
        request,
        &[TxnPut {
            group,
            object: object.as_bytes(),
            value: value.as_bytes(),
            if_version: None,
        }],
        put_timeout,
    );
    let refused = match answer {
        Ok(_) => return ProbeAnswer::Acked,
        Err(refused) => refused.error,
    };
    tracing::info!(partition = partition.0, i, request = request.0, kind = %refused.name(), "repl_probe_refused");
    if refused.kind != rdb_core::contracts::errors::ErrorKind::RequestIdReuse {
        return ProbeAnswer::Refused(refused.name());
    }
    let status = db.status_in(group, request, None);
    tracing::info!(partition = partition.0, i, status = ?status, "repl_probe_reuse_status");
    if matches!(status, Ok(TxnStatus::Resolved(_))) {
        ProbeAnswer::Acked
    } else {
        ProbeAnswer::Spent(refused.name())
    }
}

/// `probe-all` (#80 S3): one thread per partition runs [`probe_partition`] for `run_for`, with
/// [`probe_send`]. Logged as `repl_probe{partition, group, ok, err, max_gap_ms, last_ok_i}`.
/// False when any partition's last answer was a refusal.
fn probe_all(
    db: &Db,
    run_for: Duration,
    gap: Duration,
    object: &str,
    put_timeout: Duration,
) -> bool {
    let partitions = db.partition_count();
    let start_ms = unix_ms();
    let ids =
        std::sync::atomic::AtomicU64::new(PROBE_REQUEST_BASE + start_ms * PROBE_IDS_PER_MILLI);
    let started = Instant::now();
    // Each thread hands back its tally; the lines and logs come from this thread, in partition
    // order, so they land in the caller's log span.
    let tallies: Vec<(PartitionId, Option<(rdb_api::AffinityId, ProbeTally)>)> =
        std::thread::scope(|scope| {
            let tasks: Vec<_> = (1..=partitions)
                .map(PartitionId)
                .map(|partition| {
                    let ids = &ids;
                    scope.spawn(move || {
                        let group = probe_group(partition, partitions)?;
                        let tally = probe_partition(
                            gap,
                            start_ms,
                            &mut || started.elapsed() < run_for,
                            &|| ids.fetch_add(1, Ordering::SeqCst),
                            &mut |n, i| probe_send(db, partition, group, object, put_timeout, n, i),
                        );
                        Some((group, tally))
                    })
                })
                .collect();
            (1..=partitions)
                .map(PartitionId)
                .zip(tasks)
                .map(|(partition, task)| (partition, task.join().expect("a probe thread panicked")))
                .collect()
        });
    let mut all_ok = true;
    let mut max_gap_ms = 0;
    for (partition, probed) in &tallies {
        let Some((group, tally)) = probed else {
            tracing::error!(partition = partition.0, "repl_probe_no_group");
            say(&format!(
                "probe partition={} err: no group maps to it",
                partition.0
            ));
            all_ok = false;
            continue;
        };
        tracing::info!(
            partition = partition.0,
            group = group.0,
            ok = tally.ok,
            err = tally.err,
            max_gap_ms = tally.max_gap_ms,
            last_ok_i = tally.last_ok_i,
            "repl_probe"
        );
        say(&tally.line(*partition, *group, &probe_route(db, *group)));
        all_ok &= tally.last_ok;
        max_gap_ms = max_gap_ms.max(tally.max_gap_ms);
    }
    say(&format!(
        "probe: {partitions} partitions, max_gap_ms={max_gap_ms}"
    ));
    all_ok
}

/// [`put_line`] with `label` before the answer, as `chunk 0 ok ...`.
fn labelled_put_line(
    db: &Db,
    label: &str,
    answer: Result<rdb_api::PutOk, PutError>,
    record: Option<(&mut Sent, Kind)>,
) -> bool {
    let remember = |request: Option<TxnRequest>| {
        if let Some((sent, kind)) = record {
            sent.record(request, kind);
        }
    };
    say(&format!("{label}{}", put_text(&answer)));
    if answer.is_err() {
        if let Some(note) = waits_note(db) {
            say(&note);
        }
    }
    match answer {
        Ok(ok) => {
            remember(Some(*ok.sent));
            true
        }
        Err(PutError { request, .. }) => {
            remember(request.map(|request| *request));
            false
        }
    }
}

/// After a refusal, the reason when node 1's queue waits on a write it applied and has not
/// published (U1, ruling A-R109): the refusal names only its kind, `PROTECTION_PAUSED`, and not
/// the write the partition waits on, nor that healing the links resolves it.
fn waits_note(db: &Db) -> Option<String> {
    let nodes = db.node_status();
    let owner = owner_status(&nodes)?;
    let links = db.links();
    waits_on_line(owner, &links.held(), &links.dropped()).map(|line| format!("note: {line}"))
}

/// [`waits_note`] for a background `put&` or `txn&`, under the same `label` as its answer
/// line, so the note cannot be read as another command's.
fn bg_note(db: &Db, label: &str, answer: &Result<rdb_api::PutOk, PutError>) {
    if answer.is_err() {
        if let Some(note) = waits_note(db) {
            say(&format!("{label}: {note}"));
        }
    }
}

/// How long a put refused with "no generation adopted yet" is sent again (bb #65 paper cut).
const NOT_ADOPTED_PATIENCE: Duration = Duration::from_secs(3);

/// `db.put`, sent again for up to [`NOT_ADOPTED_PATIENCE`] while the answer is "no generation
/// adopted yet". Right after a promote the new owner adopts its generation a moment after it
/// answers, and that refusal is `no_mutation` (nothing was sent), so sending it again is safe.
/// Any other answer, and the last refusal after the patience, is returned as it came.
fn put_adopted(
    db: &Db,
    group: Option<rdb_api::AffinityId>,
    object: &[u8],
    value: &[u8],
    if_version: Option<u64>,
) -> Result<rdb_api::PutOk, PutError> {
    let started = Instant::now();
    let mut tries = 1_u32;
    loop {
        let answer = match group {
            Some(group) => db.put_in(group, object, value, if_version),
            None => db.put(object, value, if_version),
        };
        let not_adopted = answer.as_ref().err().is_some_and(|refused| {
            refused.error.no_mutation
                && refused
                    .error
                    .detail
                    .starts_with("no generation adopted yet")
        });
        if !not_adopted || started.elapsed() >= NOT_ADOPTED_PATIENCE {
            if tries > 1 {
                tracing::info!(tries, ok = answer.is_ok(), "repl_put_not_adopted_retried");
            }
            return answer;
        }
        tries += 1;
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// A put's answer as one line.
fn put_text(answer: &Result<rdb_api::PutOk, PutError>) -> String {
    match answer {
        Ok(ok) => format!(
            "ok p={} gen={} seq={} {:?} request={}",
            ok.partition.0, ok.generation.0, ok.seq.0, ok.durability, ok.request.0
        ),
        Err(PutError { error, request }) => {
            let id = request
                .as_ref()
                .map_or_else(|| "-".to_owned(), |r| r.identity.request.0.to_string());
            format!(
                "err {} retry={:?} no_mutation={} request={id} ({})",
                error.name(),
                error.retry,
                error.no_mutation,
                error.explain()
            )
        }
    }
}

fn get_line(answer: Result<rdb_api::GetOk, rdb_api::ApiError>) {
    match answer {
        Ok(ok) => match ok.value {
            Some((version, bytes)) => say(&format!(
                "value={} version={version} gen={} at={}{}",
                String::from_utf8_lossy(&bytes),
                ok.generation.0,
                ok.at.0,
                if ok.waited { " waited" } else { "" }
            )),
            None => say(&format!("absent gen={} at={}", ok.generation.0, ok.at.0)),
        },
        Err(error) => say(&format!("err {} ({})", error.name(), error.explain())),
    }
}

/// What `client drop-reply` answers. One armed drop at a time: arming again does not queue a
/// second, and says so (tester-s2 paper cut 2).
const fn drop_reply_line(armed: bool) -> &'static str {
    if armed {
        "client drop-reply: already armed; still only the next put that applies loses its reply"
    } else {
        "client drop-reply: the next put that applies loses its reply"
    }
}

/// `status`'s words, for a usage error (tester-s2: a bare `status` said "unknown command").
const STATUS_USAGE: &str = "status <request> [<generation>]";

/// `status`'s words after the verb: a request id and an optional generation. Bare, or with
/// anything else, it is [`STATUS_USAGE`].
fn parse_status(words: &[&str]) -> Result<(u64, Option<Generation>), String> {
    let [request, rest @ ..] = words else {
        return Err(STATUS_USAGE.to_owned());
    };
    let request = request
        .parse::<u64>()
        .map_err(|_| STATUS_USAGE.to_owned())?;
    let generation = match rest {
        [] => None,
        [g] => Some(Generation(
            g.parse()
                .map_err(|_| "a generation is a number".to_owned())?,
        )),
        _ => return Err(STATUS_USAGE.to_owned()),
    };
    Ok((request, generation))
}

/// `status <request> [<generation>]`'s answer. `Ok(false)` when the answer was an error.
fn status_line(
    db: &Db,
    group: Option<rdb_api::AffinityId>,
    sent: &Sent,
    words: &[&str],
) -> Result<bool, String> {
    let (request, generation) = parse_status(words)?;
    // The nodes first: a request node 1 holds in flight that publishes between the two looks is
    // then answered by the status, never called not in flight (Msg 8, W6-D1).
    let nodes = db.node_status();
    let status = match group {
        Some(group) => db.status_in(group, RequestId(request), generation),
        None => db.status(RequestId(request), generation),
    };
    match status {
        // After a restart, `Unknown` can be a write this session saw `ok` (tester W3-D2).
        Ok(TxnStatus::Unknown) => {
            // `None` when node 1 did not answer in time (F-025).
            let in_flight = nodes
                .iter()
                .find(|node| node.node == NodeId(1))
                .map(|owner| owner.in_flight == Some(RequestId(request)));
            let restarted = restarted_nodes(db.base_boot(), |node| db.boot_of(node));
            let note = db.restart_note();
            let ours = sent.by_id.contains_key(&request);
            say(&unknown_line(ours, in_flight, &restarted, note.as_deref()));
        }
        Ok(status) => say(&known_status_line(request, &status)),
        Err(error) => {
            say(&format!("err {} ({})", error.name(), error.explain()));
            return Ok(false);
        }
    }
    Ok(true)
}

/// A `status` answer other than `Unknown`, in plain numbers as a put's `ok` line (PB-2).
fn known_status_line(request: u64, status: &TxnStatus) -> String {
    use rdb_core::contracts::txn::Outcome;
    match status {
        TxnStatus::Resolved(result) => format!(
            "status resolved: {} p={} gen={} seq={} epoch={} {:?} request={request}",
            match result.outcome {
                Outcome::Published => "published",
                Outcome::RecoveredApplied => "recovered-applied",
            },
            result.partition.0,
            result.generation.0,
            result.seq.0,
            result.owner_epoch.0,
            result.durability,
        ),
        TxnStatus::Unresolved { seq } => {
            format!("status unresolved: seq={} request={request}", seq.0)
        }
        TxnStatus::Unknown => "status Unknown".to_owned(),
        TxnStatus::Expired => format!("status expired request={request}"),
    }
}

/// The nodes that restarted, from each node's boot (`boot_of`), never from the nodes that
/// answered `node_status`: that leaves out a node whose restart failed, and `status` of a write
/// in flight then said it waits for M10 while the other secondary could still take it.
fn restarted_nodes(base: BootId, boot_of: impl Fn(NodeId) -> Option<BootId>) -> Vec<NodeId> {
    [1, 2, 3]
        .map(NodeId)
        .into_iter()
        .filter(|&node| boot_of(node).is_some_and(|boot| boot != base))
        .collect()
}

/// `status Unknown`, with the restart note when there is one, unless this session never sent
/// the request (`ours` false): that outcome is known (tester walk 5). After the owner's
/// restart its outcome waits for a restarted node to rejoin. Otherwise it follows what node 1
/// holds (Msg 8, W6-D1): a request not `in_flight` there was refused before it was queued, or
/// never arrived, or was answered and its answer trimmed past retention, so it may have applied
/// (M9 close-out D1: `Sent` keeps no answer, so the line cannot tell these apart), and nothing
/// will resolve it.
/// One in flight waits for a rejoin after both secondaries' restarts, and
/// after one secondary's resolves once the other can take it, as when a held link heals
/// (W5-D1). `in_flight` is `None` when node 1 did not answer in time: whether it holds the
/// request is then not known, so the line promises nothing and says to ask again (F-025).
fn unknown_line(
    ours: bool,
    in_flight: Option<bool>,
    restarted: &[NodeId],
    restart_note: Option<&str>,
) -> String {
    let Some(note) = restart_note.filter(|_| ours) else {
        return "status Unknown".to_owned();
    };
    let others: Vec<u32> = [2, 3]
        .into_iter()
        .filter(|node| !restarted.contains(&NodeId(*node)))
        .collect();
    let owner_restarted = restarted.contains(&NodeId(1));
    match others.as_slice() {
        _ if !owner_restarted && in_flight.is_none() => format!(
            "status Unknown (node 1 did not answer in time, so whether it holds it in flight is \
             not known; try again; {note})"
        ),
        _ if !owner_restarted && in_flight == Some(false) => format!(
            "status Unknown (node 1 does not hold it in flight, so waiting will not change \
             this: it was refused before it was queued, or never arrived, or its answer was \
             trimmed after retention (it may have applied); {note})"
        ),
        [other] if !owner_restarted => format!(
            "status Unknown (not evidence of a lost write: it resolves once node {other}, which \
             did not restart, can take it; {note})"
        ),
        _ => format!(
            "status Unknown (not evidence of a lost write: its outcome cannot be known until a \
             restarted node rejoins: a restarted secondary does so by itself once the owner \
             re-plans, a restarted owner only once the folder is opened again; {note})"
        ),
    }
}

/// The `nodes` line for a node `node_status` left out, which it does both for a node whose
/// restart failed, so no process runs it (`failed`, F-013), and for one that did not answer in
/// time. A node left out is never dropped from the list silently (W7-D3).
fn missing_node_line(node: NodeId, boot: Option<BootId>, failed: bool) -> String {
    let boot = boot.map_or_else(|| "?".to_owned(), |boot| boot.0.to_string());
    if failed {
        format!(
            "node={} boot={boot} stopped: its restart as boot {boot} failed, so no process runs \
             it",
            node.0
        )
    } else {
        format!(
            "node={} boot={boot} did not answer in time; try again",
            node.0
        )
    }
}

/// The `role=` a `nodes` line shows for `node`. A node that still says `primary` while `owner`
/// (the [`owner_status`] read) is another node holding a newer generation was promoted away
/// from: its own word is stale, so the line shows the role the owner's pinned configuration
/// gives it (`none` when it pins it nowhere), and says the old word and who owns now (bug bash
/// #65 walk: node 1 showed `gen=1 role=primary` after `admin promote 2` while it served as a
/// secondary).
fn shown_role(node: &NodeStatus, owner: Option<&NodeStatus>) -> String {
    use rdb_core::contracts::ids::ReplicaRole;
    let held = |status: &NodeStatus| status.holds.map(|holds| holds.generation);
    let Some(owner) = owner.filter(|owner| {
        owner.node != node.node && node.role == "primary" && held(owner) > held(node)
    }) else {
        return node.role.to_owned();
    };
    let pinned = owner
        .pinned
        .iter()
        .find(|member| member.node == node.node)
        .map_or("none", |member| match member.role {
            ReplicaRole::Primary => "primary",
            ReplicaRole::RegularSecondary => "secondary",
            ReplicaRole::Shadow => "shadow",
        });
    let generation = |status: &NodeStatus| {
        status
            .holds
            .map_or_else(|| "-".to_owned(), |holds| holds.generation.0.to_string())
    };
    format!(
        "{pinned} (stale: says primary at gen={}; node {} owns partition 1 at gen={})",
        generation(node),
        owner.node.0,
        generation(owner)
    )
}

/// One node's line. `published=` is left off a secondary: P1 publishes nothing there, so its
/// `0@<gen>` would read as a real position (PC12).
///
/// `mode=? roles=?` stands where the partition mode (`ACTIVE`, `DEGRADED_RF2`, ..) and each
/// copy's pinned role (regular or shadow) go once `NodeStatus` carries them (M10 S2, W5): a `?`
/// says this build does not report them yet, so a walk reads it as no entry, not as nothing.
fn node_line(node: &NodeStatus, owner: Option<&NodeStatus>) -> String {
    let published = match node.published {
        _ if node.role == "secondary" => String::new(),
        Some((g, s)) => format!(" published={}@{}", s.0, g.0),
        None => " published=-".to_owned(),
    };
    format!(
        "node={} boot={} {} authority={} recovery={} recovered={} role={} l1={} admits={} mode=? \
         roles=?{published}{}{}{}{}",
        node.node.0,
        node.boot.0,
        holds_part(node),
        node.authority,
        node.recovery.as_deref().unwrap_or("-"),
        node.recovered
            .map_or_else(|| "-".to_owned(), |g| g.0.to_string()),
        shown_role(node, owner),
        node.protection.as_deref().unwrap_or("inert"),
        node.admits
            .map_or_else(|| "-".to_owned(), |a| a.to_string()),
        node.reload_pending
            .map_or_else(String::new, |n| format!(" reload pending attempt={n}")),
        node.fault
            .as_ref()
            .map_or_else(String::new, |f| format!(" FAULT={f}")),
        // #177: shown only while a record stands, so a walk greps for it.
        node.possible_loss.map_or_else(String::new, |loss| format!(
            " possible_loss=gen{}@{}:{}",
            loss.generation.0,
            loss.applied,
            loss.reason.as_str()
        )),
        node.possible_loss_error
            .as_ref()
            .map_or_else(String::new, |why| format!(" possible_loss_error={why}")),
    )
}

/// `control`: the records, read from the voter that is leader now through a client of its own,
/// never through the Db's store, so what that store is doing never hides them (critic A3).
fn control_lines(rt: &tokio::runtime::Runtime, cluster: &Cluster) -> bool {
    let Some(leader) = cluster.leader_now() else {
        return answer("err control: no rEtcd leader now; try again");
    };
    // Only this thread stops a voter, so the leader is still running here.
    let store = cluster.client(leader);
    answer_all(&record_lines(rt, &*store, "control"))
}

/// The `partitions/` and `grants/` records `store` holds, one line each, as `control` and
/// `admin status` print them. A list that fails is one `err <verb> list <prefix>: ..` line.
fn record_lines(rt: &tokio::runtime::Runtime, store: &dyn ConfigStore, verb: &str) -> Vec<String> {
    let mut lines = Vec::new();
    // #80 S1b: and each declared node's record, where it listens and its machine.
    for prefix in ["partitions/", "grants/", "nodes/"] {
        let listed = rt.block_on(store.list(ListRequest {
            prefix: Bytes::from_static(prefix.as_bytes()),
            max_items: 0,
            max_bytes: 0,
        }));
        match listed {
            Ok(response) => {
                for record in response.records {
                    let key = String::from_utf8_lossy(&record.key).into_owned();
                    let body = match prefix {
                        "partitions/" => partition_body(&record.value),
                        // #80 S4 (PR #244 review): a removed record (layout 3) is `removed`,
                        // apart from bytes nothing decodes.
                        "nodes/" => {
                            use rdb_core::authority::node::NodeRecord;
                            let line = |r: NodeRecord| {
                                format!("node={} addr={} machine={}", r.node.0, r.addr, r.machine)
                            };
                            NodeRecord::decode(&record.value).map(line).or_else(|| {
                                NodeRecord::decode_removed(&record.value)
                                    .map(|(r, _)| format!("removed {}", line(r)))
                            })
                        }
                        _ => GrantRecord::decode(&record.value).map(|r| format!("{r:?}")),
                    };
                    lines.push(format!(
                        "{key} rev={} {}",
                        record.mod_revision,
                        body.unwrap_or_else(|| "<undecodable>".to_owned())
                    ));
                }
            }
            Err(e) => lines.push(format!("err {verb} list {prefix}: {e}")),
        }
    }
    lines
}

/// `admin status`, read-only (A-R245): the records through this Db's own store, as an admin
/// sees them, then each link when the nodes run in other processes (`--nodes`).
fn admin_status_lines(
    rt: &tokio::runtime::Runtime,
    db: &Db,
    store: &dyn ConfigStore,
) -> Vec<String> {
    let mut lines = record_lines(rt, store, "admin status");
    lines.push(members_line(db, rt, store));
    match db.links().net() {
        Some(net) => lines.extend(link_lines(&net.states())),
        None => lines.push("links: the three nodes run in this process".to_owned()),
    }
    lines
}

/// One line per node `--nodes` dials, saying whether its link is up (A-R245). A node that is
/// down, such as one `lr kill` stopped, is said with the last dial error, not refused.
fn link_lines(states: &std::collections::BTreeMap<NodeId, LinkState>) -> Vec<String> {
    states
        .iter()
        .map(|(node, state)| match state {
            LinkState::Up(boot) => format!("link node={} up boot={}", node.0, boot.0),
            LinkState::Waiting(None) => format!("link node={} down: not reached yet", node.0),
            LinkState::Waiting(Some(error)) => format!("link node={} down: {error}", node.0),
            LinkState::Refused(why) => format!("link node={} refused: {why}", node.0),
        })
        .collect()
}

/// A `partitions/` body as `control` prints it: the record, then `root=` and the root a
/// layout-3 body carries, or `root=-` for a layout-2 body, which has none (M10 S2 triage:
/// `control` prints the root). The root is where the generation's history starts, the owner
/// boot and run that wrote it, and the rDB instance it belongs to.
fn partition_body(body: &[u8]) -> Option<String> {
    let record = PartitionRecord::decode(body)?;
    let root = PartitionRoot::decode(body).map_or_else(
        || "-".to_owned(),
        |root| {
            format!(
                "{{mode={:?} owner_boot={} base={} base_digest={} predecessor={}@{} instance={} \
                 run={}}}",
                root.mode,
                root.owner_boot.0,
                root.base_seq.0,
                hex::encode(root.base_digest.0),
                root.predecessor_cutoff.0,
                root.predecessor_generation.0,
                hex::encode(root.instance),
                root.run.0
            )
        },
    );
    Some(format!(
        "{record:?} root={root} members={}",
        members_suffix(body)
    ))
}

/// `admin status`'s and `control`'s ` members=` suffix on a `partitions/` line (#80 S3): each
/// node the record pins, in slot order, as `[node:role,..]` with the role `owner`, `regular` or
/// `shadow`, so a script can see RF3 restored. `-` for a body that names no members (layout 3
/// and older). It ends the line, so a row that reads a prefix keeps passing.
fn members_suffix(body: &[u8]) -> String {
    rdb_core::authority::partition::RecordMember::decode_all(body).map_or_else(
        || "-".to_owned(),
        |members| {
            let listed: Vec<String> = members
                .iter()
                .map(|member| format!("{}:{}", member.node.0, role_word(member.role)))
                .collect();
            format!("[{}]", listed.join(","))
        },
    )
}

/// A pinned role as the members lines say it.
const fn role_word(role: ReplicaRole) -> &'static str {
    match role {
        ReplicaRole::Primary => "owner",
        ReplicaRole::RegularSecondary => "regular",
        ReplicaRole::Shadow => "shadow",
    }
}

/// `admin clear-grant`'s error as one line, with its retry rule and mutation proof as a `put`
/// error prints them, and in plain words whether running it again can help (F-012): a permanent
/// store error and a transient one otherwise read alike. The words follow the retry rule and
/// the mutation proof together (F-027).
fn admin_error_line(node: NodeId, error: &ApiError) -> String {
    // From `retry` and `no_mutation` together (F-027): a delete that may have applied is worth
    // running again even when the call itself fails the same way, because the rerun reads the
    // record before it deletes anything.
    let transient = match error.retry {
        RetryRule::RefreshRoute | RetryRule::RetryAfterRecovery | RetryRule::BoundedJitter => {
            Some(true)
        }
        RetryRule::QueryStatus => None,
        RetryRule::Definitive
        | RetryRule::Reconcile
        | RetryRule::Quarantine
        | RetryRule::NotWired => Some(false),
    };
    let words = match (transient, error.no_mutation) {
        (None, _) => "run it again: it reads where the record stands before it deletes anything",
        (Some(true), true) => "running it again can help",
        (Some(true), false) => {
            "running it again can help, and shows whether the delete applied: it reads the \
             record first"
        }
        (Some(false), true) => "running it again will not help: it fails the same way each time",
        (Some(false), false) => {
            "run it again to see whether the delete applied: it reads the record first, and \
             only a record still there fails the same way again"
        }
    };
    format!(
        "err admin clear-grant {}: {} retry={:?} no_mutation={} ({}); {words}",
        node.0,
        error.name(),
        error.retry,
        error.no_mutation,
        // The detail, not `explain`: `{words}` is this line's step, and a second would
        // contradict it.
        error.detail
    )
}

/// `admin clear-grant`'s answer as one line. Only `not-proven-expired` clears with time, so
/// only it says when to try again (W2-D1); the raw `until` stays in the `grant_clear` log line.
fn clearance_line(clearance: Clearance, node: NodeId, db: &Db) -> String {
    match clearance {
        Clearance::Absent => "absent".to_owned(),
        Clearance::Current => format!(
            "current: the record is node {}'s running boot {}; it clears only after that node \
             restarts, and a restarted owner stays out until the folder is opened again",
            node.0,
            db.boot_of(node)
                .map_or_else(|| "?".to_owned(), |boot| boot.0.to_string())
        ),
        Clearance::Cleared(revision) => format!("cleared rev={}", revision.0),
        Clearance::Conflict => "conflict: the record moved; run it again".to_owned(),
        Clearance::Refused {
            refusal: ClearRefusal::NotProvenExpired,
            until_utc_ms,
        } => {
            let wait =
                u64::try_from(until_utc_ms).map_or(0, |until| until.saturating_sub(db.now().0));
            format!(
                "refused not-proven-expired: the grant may still be live; try again in {wait} ms"
            )
        }
        Clearance::Refused {
            refusal: ClearRefusal::Frozen,
            ..
        } => "refused frozen: this grant is frozen; M9 runs no takeover and nothing in M9 \
              unfreezes it, so it never clears in this run"
            .to_owned(),
        Clearance::Refused {
            refusal: ClearRefusal::PartitionInTransfer(partition),
            ..
        } => format!(
            "refused partition-in-transfer p{0}: p{0} is not serving; it clears only once p{0} \
             is back to serving (control lifecycle {0} serving), never by waiting",
            partition.0
        ),
    }
}

/// The words `control lifecycle` takes, in `PartitionLifecycle` order.
const LIFECYCLE_WORDS: [&str; 3] = ["serving", "fencing", "drained"];

fn parse_lifecycle(
    partition: &str,
    word: &str,
) -> Result<(PartitionId, PartitionLifecycle), String> {
    let usage = || format!("control lifecycle <p> <{}>", LIFECYCLE_WORDS.join("|"));
    let partition = partition
        .parse::<u32>()
        .map(PartitionId)
        .map_err(|_| format!("{}: {partition:?} is not a partition id", usage()))?;
    let lifecycle = match word {
        "serving" => PartitionLifecycle::Serving,
        "fencing" => PartitionLifecycle::Fencing,
        "drained" => PartitionLifecycle::FencingDrained,
        other => return Err(format!("{}: not {other:?}", usage())),
    };
    Ok((partition, lifecycle))
}

/// `control lifecycle`: read `partitions/<p>` on the rEtcd leader and write it back with
/// `lifecycle`, at the revision read. Example-only, like every raw `control` verb: no product
/// path writes a lifecycle other than `Serving` in M9. Returns the line to print.
fn set_lifecycle(
    rt: &tokio::runtime::Runtime,
    cluster: &Cluster,
    partition: PartitionId,
    lifecycle: PartitionLifecycle,
) -> String {
    let key = ControlKey::Partition(partition).encode();
    rewrite(rt, cluster, &key, |body| {
        let mut record = PartitionRecord::decode(body)?;
        record.lifecycle = lifecycle;
        // The body keeps its layout, its root and its members: `encode` alone writes layout 2
        // and drops the `PartitionRoot` the open wrote (review F-004), and `encode_with` drops
        // the members a layout-4 body pins (bug bash #64, A-R426 M1).
        let bytes = record.encode_over(body, None)?;
        Some((bytes, format!("{:?}", record.lifecycle)))
    })
}

/// `control freeze-grant`: [`admin::freeze_grant`] of `grants/<n>` on the rEtcd leader.
/// Returns the line to print.
fn freeze_grant(rt: &tokio::runtime::Runtime, cluster: &Cluster, node: NodeId) -> String {
    let key = ControlKey::Grant(node).encode();
    let Some(leader) = cluster.leader_now() else {
        return format!("err control {key}: no rEtcd leader now; try again");
    };
    let store = cluster.client(leader);
    match rt.block_on(admin::freeze_grant(&*store, node)) {
        Ok((record, revision)) => format!("{key} rev={revision} frozen boot={}", record.boot.0),
        Err(e) => format!("err control {key}: {e}"),
    }
}

/// Read `key` on the rEtcd leader, let `change` rewrite its body, and put the result at the
/// revision read. `change` answers `None` for a body it cannot decode.
fn rewrite(
    rt: &tokio::runtime::Runtime,
    cluster: &Cluster,
    key: &str,
    change: impl FnOnce(&[u8]) -> Option<(Bytes, String)>,
) -> String {
    let Some(leader) = cluster.leader_now() else {
        return format!("err control {key}: no rEtcd leader now; try again");
    };
    let store = cluster.client(leader);
    let read = match rt.block_on(store.get(GetRequest {
        key: Bytes::from(key.to_owned()),
    })) {
        Ok(read) => read,
        Err(e) => return format!("err control get {key}: {e}"),
    };
    let Some(found) = read.record else {
        return format!("err control {key}: absent");
    };
    let Some((value, what)) = change(&found.value) else {
        return format!(
            "err control {key}: rev={} does not decode",
            found.mod_revision
        );
    };
    let put = rt.block_on(store.put(PutRequest {
        key: Bytes::from(key.to_owned()),
        value,
        expected_mod_revision: Some(found.mod_revision),
        dedup: None,
    }));
    match put {
        Ok(response) if response.outcome == MutationOutcome::Applied => {
            tracing::info!(key, from = found.mod_revision, revision = response.revision, what = %what, "control_rewrite");
            format!("{key} rev={} {what}", response.revision)
        }
        Ok(response) => format!(
            "err control {key}: {:?} at rev={}",
            response.outcome, found.mod_revision
        ),
        Err(e) => format!("err control put {key}: {e}"),
    }
}

/// `control gap`: compact through the revision the leader reads now, then drop the Db's
/// watches. Returns the line to print; a failure, a panic in the harness included, is printed.
fn gap(rt: &tokio::runtime::Runtime, control: &Control<'_>) -> String {
    let cluster = Arc::clone(control.cluster);
    let compacted = rt.block_on(rt.spawn(async move {
        let leader = cluster
            .leader_now()
            .ok_or_else(|| "no rEtcd leader now; try again".to_owned())?;
        let read = cluster
            .client(leader)
            .get(GetRequest {
                key: Bytes::from_static(b"partitions/1"),
            })
            .await
            .map_err(|e| e.to_string())?;
        cluster
            .compact_now(read.read_revision)
            .await
            .map_err(|e| e.to_string())
    }));
    let compacted = match compacted {
        Ok(Ok(revision)) => revision,
        Ok(Err(e)) => return format!("err control gap: {e}"),
        Err(e) => return format!("err control gap: {e}"),
    };
    tracing::info!(revision = compacted, "control_compacted");
    let dropped = control.store.drop_watches();
    format!("compacted through revision {compacted}; dropped {dropped} watches")
}

/// `voters leader=N running=[..] bound=N`; `leader=-` while none is elected.
fn voters_line(control: &Control<'_>) -> String {
    format!(
        "voters leader={} running={:?} bound={}",
        control
            .cluster
            .leader_now()
            .map_or_else(|| "-".to_owned(), |l| l.0.to_string()),
        control
            .cluster
            .running_ids()
            .iter()
            .map(|id| id.0)
            .collect::<Vec<_>>(),
        control.store.bound().0
    )
}

/// A voter the cluster was started with.
fn parse_voter(cluster: &Cluster, text: &str) -> Result<VoterId, String> {
    let ids = cluster.ids();
    text.parse::<u64>()
        .ok()
        .map(VoterId)
        .filter(|id| ids.contains(id))
        .ok_or_else(|| {
            format!(
                "control stop|start <voter>: a voter is one of {:?}, not {text:?}",
                ids.iter().map(|id| id.0).collect::<Vec<_>>()
            )
        })
}

/// `control stop <voter>`: move the Db's store off it, then stop it. Returns the line to print.
/// A failure is printed, never a panic: the stop runs as a task, so even a panic inside the
/// harness comes back as an error.
fn stop_voter(rt: &tokio::runtime::Runtime, control: &Control<'_>, voter: VoterId) -> String {
    if !control.cluster.running_ids().contains(&voter) {
        return format!("err control stop {}: not running", voter.0);
    }
    let moved = match control.store.stopping(voter) {
        Ok(moved) => moved,
        Err(e) => {
            tracing::warn!(voter = voter.0, error = %e, "control_stop_refused");
            return format!("err control stop {}: refused: {e}", voter.0);
        }
    };
    let cluster = Arc::clone(control.cluster);
    let stopped = rt.block_on(rt.spawn(async move { cluster.stop_node(voter).await }));
    control.store.stopped(voter);
    let moved = moved.map_or_else(String::new, |to| {
        format!(" (control store moved to voter {} first)", to.0)
    });
    match stopped {
        Ok(()) => {
            tracing::info!(voter = voter.0, "control_voter_stopped");
            format!("stopped voter {}{moved}", voter.0)
        }
        Err(e) => {
            tracing::error!(voter = voter.0, error = %e, "control_voter_stop_failed");
            format!("err control stop {}: {e}{moved}", voter.0)
        }
    }
}

/// `control start <voter>`, on its own data directory. Returns the line to print; a failure,
/// a panic inside the harness included, is printed, never raised.
fn start_voter(rt: &tokio::runtime::Runtime, cluster: &Arc<Cluster>, voter: VoterId) -> String {
    if cluster.running_ids().contains(&voter) {
        return format!("voter {} is already running", voter.0);
    }
    let shared = Arc::clone(cluster);
    let started = rt.block_on(rt.spawn(async move { shared.try_start_node(voter).await }));
    let failed = match started {
        Ok(Ok(())) => None,
        Ok(Err(e)) => Some(e.to_string()),
        Err(e) => Some(e.to_string()),
    };
    match failed {
        None => {
            tracing::info!(voter = voter.0, "control_voter_started");
            format!("started voter {}", voter.0)
        }
        Some(e) => {
            tracing::error!(voter = voter.0, error = %e, "control_voter_start_failed");
            format!("err control start {}: {e}", voter.0)
        }
    }
}

/// `wait recovered`: the line it ends with. `Err` when the wait stopped because the open can never
/// get there (a failed heal): the run then exits 1.
fn wait_recovered(
    progress: &Progress,
    limit: Duration,
    heal: impl Fn() -> rdb_api::db::HealState,
) -> Result<String, String> {
    let started = Instant::now();
    loop {
        if progress.seen().recovered.is_some() {
            return Ok(format!(
                "reached recovered in {}ms",
                started.elapsed().as_millis()
            ));
        }
        // A failed heal never recovers: say why now, not after the whole wait (k151). Node 1
        // recovers only from the plan the heal hands it.
        if let rdb_api::db::HealState::Failed(error) = heal() {
            return Err(format!(
                "stopped waiting for recovered: {}; this open will not become ready",
                rdb_api::db::ReadyError::Heal(error)
            ));
        }
        if started.elapsed() >= limit {
            return Ok(format!(
                "timeout waiting for recovered after {}s",
                limit.as_secs()
            ));
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// `wait ready`'s line after a slice that ran out, from [`ReadyError::TimedOut`]'s documented
/// `owner` and `phase`: "unknown" is the owner answering no status look in that slice, which the
/// line says in words rather than as a fault (A-R245, #59); "none" is the owner running no
/// recovery. The owner is the node `wait_ready` asked: node 2 after a promote (A-R256).
///
/// [`ReadyError::TimedOut`]: rdb_api::db::ReadyError::TimedOut
fn still_waiting_line(owner: NodeId, phase: &str) -> String {
    let owner = owner.0;
    match phase {
        "unknown" => format!(
            "still waiting for ready: node {owner} answered no status look in that time (it may \
             be busy, for example syncing its copies, or down)"
        ),
        "none" => format!("still waiting for ready: node {owner} runs no recovery"),
        phase => format!("still waiting for ready: recovery phase {phase}"),
    }
}

/// How often `wait ready` says it is still waiting.
const WAIT_PROGRESS_EVERY: Duration = Duration::from_secs(10);

/// `wait ready`: the line it ends with, from `Db::wait_ready`, which answers the present rather
/// than rdb_dev's own latch (w3a03: after `node restart 1` the latch still said ready). `Err` when
/// this open can never be ready again: a failed heal, or node 1 restarted (`Stopped`, whose text
/// gives the next step). The run then exits 1. A timeout is said, and is not an error. A wait
/// that reached ready records that as printed, so the poller does not say it a second time, and
/// while it waits the poller holds back a bare `ready`, so it never comes before this line.
///
/// It asks `wait` for at most `every` at a time, and after each slice that ran out it says
/// `still waiting for ready: recovery phase P` with node 1's phase then: the tester saw ~40 s
/// with no line while rEtcd had no quorum. A timeout names the whole bound, not the last slice.
fn wait_ready_line(
    progress: &Progress,
    within: Duration,
    every: Duration,
    mut wait: impl FnMut(Duration) -> Result<(), rdb_api::db::ReadyError>,
    mut said: impl FnMut(&str),
) -> Result<String, String> {
    use rdb_api::db::ReadyError;
    progress
        .inner
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .awaiting_ready = true;
    let started = Instant::now();
    let mut left = within;
    let answer = loop {
        let slice = left.min(every);
        match wait(slice) {
            Err(ReadyError::TimedOut { owner, phase, .. }) if slice < left => {
                left -= slice;
                tracing::info!(
                    phase = phase.as_str(),
                    waited_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
                    "repl_wait_progress"
                );
                said(&still_waiting_line(owner, &phase));
            }
            Err(ReadyError::TimedOut { owner, phase, .. }) => {
                break Err(ReadyError::TimedOut {
                    within_ms: within.as_millis(),
                    owner,
                    phase,
                })
            }
            answered => break answered,
        }
    };
    let millis = started.elapsed().as_millis();
    {
        // Said by the caller, so the poller says it neither before nor after (k237): `ready`
        // with no reason is now what was printed. A later change, or a reason, is still the
        // poller's to say.
        let mut seen = progress
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        seen.awaiting_ready = false;
        if answer.is_ok() {
            seen.ready = true;
            seen.reason = None;
        }
    }
    let (outcome, line) = match &answer {
        Ok(()) => ("reached", Ok(format!("reached ready in {millis}ms"))),
        Err(e @ ReadyError::TimedOut { .. }) => (
            "timed_out",
            Ok(format!(
                "timeout waiting for ready after {}s: {e}",
                within.as_secs()
            )),
        ),
        Err(e @ ReadyError::Heal(_)) => (
            "stopped",
            Err(format!(
                "stopped waiting for ready: {e}; this open will not become ready"
            )),
        ),
        Err(e @ ReadyError::Stopped { .. }) => {
            ("stopped", Err(format!("stopped waiting for ready: {e}")))
        }
        // A-R196: its text ends "shut this Db down and open the folder again".
        Err(e @ ReadyError::Blocked { .. }) => {
            ("blocked", Err(format!("stopped waiting for ready: {e}")))
        }
        // A-R196(2a): its text says the data is kept and a reopen will not help.
        Err(e @ ReadyError::Quarantined { .. }) => (
            "quarantined",
            Err(format!("stopped waiting for ready: {e}")),
        ),
        // PR #60 review F3: its text names the fault and says to open the folder again once.
        Err(e @ ReadyError::Faulted { .. }) => {
            ("faulted", Err(format!("stopped waiting for ready: {e}")))
        }
    };
    let error = answer.err().map(|e| e.to_string());
    tracing::info!(
        what = "ready",
        outcome,
        millis = u64::try_from(millis).unwrap_or(u64::MAX),
        error = error.as_deref(),
        "repl_wait"
    );
    line
}

#[cfg(test)]
mod tests {
    /// Issue #79: above one partition the prompt asks for `--group G`, not a library call. Unit.
    #[test]
    fn a_line_with_no_group_is_refused_in_the_prompts_words_above_one_partition() {
        use super::needs_group;
        assert_eq!(needs_group(&["put", "k", "v"], 1), None);
        assert_eq!(needs_group(&["put", "--group", "2", "k", "v"], 2), None);
        assert_eq!(needs_group(&["get", "--group", "2", "k"], 2), None);
        assert_eq!(needs_group(&["admin", "status"], 2), None);
        for line in [&["put", "k", "v"][..], &["get", "k"], &["status"]] {
            let why = needs_group(line, 2).expect("refused");
            assert!(why.contains("needs --group G"), "{why}");
        }
        let why = needs_group(&["read", "k"], 2).expect("refused");
        assert!(why.contains("no --group form"), "{why}");
    }

    /// Issue #61 A8c (lead ask): `admin readiness` prints a partition's `degraded` command on a
    /// line of its own, ready or not, so an operator sees it without reading logs. Unit.
    /// Cut: `degraded` not printed, red.
    #[test]
    fn t61_readiness_prints_a_degraded_partitions_command() {
        use rdb_api::{NotReady, PartitionReady};
        let needs = "copy 3 on node 3 holds a tail through seq 40 past the history floor; run: \
                     admin forget-tail --group 1 --copy 3 --through 40";
        let seen = [
            PartitionReady {
                partition: PartitionId(1),
                owner: NodeId(2),
                ready: true,
                reason: None,
                degraded: Some(needs.to_owned()),
            },
            PartitionReady {
                partition: PartitionId(2),
                owner: NodeId(1),
                ready: false,
                reason: Some(NotReady::NoLink),
                degraded: None,
            },
        ];
        assert_eq!(
            super::readiness_text(&seen),
            vec![
                "partition 1 owner 2 ready".to_owned(),
                format!("partition 1 degraded: {needs}"),
                "partition 2 owner 1 not ready: NoLink".to_owned(),
                "readiness: 1 of 2 partitions ready".to_owned(),
            ]
        );
    }

    use super::*;

    /// The longest a stopped control leader can leave the voters without one, in ms. A follower
    /// that saw a committed leader waits out the leader lease (`election_timeout_max` in
    /// openraft 0.9) and then its own election timeout before it stands
    /// (`RaftCore::handle_tick_election`).
    const fn control_failover_millis(timers: TestTimers) -> u128 {
        timers.election_timeout_max.as_millis() * 2
    }

    /// The shortest time A1 still admits writes after the control leader stops, in ms: the grant,
    /// less the dispatch margin, the clock error and the one tick A1 keeps back, counted from a
    /// renewal that can be a whole renewal interval old when the leader stops.
    const fn write_horizon_floor_millis(budgets: &Budgets) -> u128 {
        (budgets.grant_millis
            - budgets.dispatch_margin_millis
            - budgets.clock_error_millis
            - 1
            - budgets.renew_millis) as u128
    }

    /// The rows that start voters hold this, so their runs do not overlap. No row sets
    /// `RETCD_TEST_DATA_DIR`: `run` names the voters' folder under `--dir` itself.
    static ENV: Mutex<()> = Mutex::new(());

    /// Whether `dir`'s `control` folder holds a voter store: a folder with a `node-1` in it.
    fn holds_voters(dir: &std::path::Path) -> bool {
        std::fs::read_dir(dir.join("control")).is_ok_and(|entries| {
            entries
                .flatten()
                .any(|entry| entry.path().join("node-1").is_dir())
        })
    }

    fn owner(stalled: Option<&str>, admits: bool) -> NodeStatus {
        NodeStatus {
            node: NodeId(1),
            boot: rdb_api::host::BOOT,
            fault: None,
            holds: None,
            authority: "valid".to_owned(),
            fence: None,
            fence_polling: false,
            replace_stopped: false,
            recovery: Some("Committed".to_owned()),
            recovered: Some(Generation(1)),
            role: "primary",
            protection: None,
            admits: Some(admits),
            published: None,
            in_flight: None,
            waits_on: None,
            stalled: stalled.map(str::to_owned),
            reload_pending: None,
            lengths: None,
            pinned: Vec::new(),
            config_version: None,
            qualifying_copy: None,
            clock_bound_lost: false,
            committed_without: rdb_core::contracts::recovery::NoteState::Unknown,
            tail_refused: None,
            possible_loss: None,
            needs_operator: None,
            possible_loss_error: None,
            members_revision: None,
        }
    }

    /// #177 (PR #238 review): the generation an ack names is kept exact at both ends of its
    /// range. Cut: parse through `u32`, red. Unit.
    #[test]
    fn pr238_an_ack_keeps_generation_0_and_u64_max_exact() {
        for generation in [0, u64::MAX] {
            let word = generation.to_string();
            assert_eq!(
                parse_ack_possible_loss(&["--partition", "1", "--generation", &word]),
                Ok(Generation(generation))
            );
        }
    }

    /// #177 (PR #238 review): a node's line. A holding with an owner epoch shows it; a
    /// restored one shows `epoch=restored`, never 0. A standing record shows
    /// `possible_loss=gen<G>@<applied>:<reason>` for each reason, and once it is cleared the
    /// line has no `possible_loss=`. Cut: `epoch=0` for a restored holding, red; the record
    /// left off the line, red. Unit.
    #[test]
    fn pr238_a_node_line_shows_the_epoch_or_restored_and_a_standing_record_until_cleared() {
        let mut node = owner(None, true);
        for (owner_epoch, shown) in [
            (Some(rdb_core::contracts::ids::OwnerEpoch(4)), " epoch=4 "),
            (None, " epoch=restored "),
        ] {
            node.holds = Some(rdb_api::host::Holding {
                generation: Generation(5),
                owner_epoch,
                applied: 3,
                durable: 3,
                restored: None,
            });
            let line = node_line(&node, None);
            assert!(line.contains(shown), "{line}");
        }
        for (reason, shown) in [
            (
                rdb_api::host::PossibleLossReason::OsBootChanged,
                " possible_loss=gen5@3:os_boot_changed",
            ),
            (
                rdb_api::host::PossibleLossReason::OsBootUnknown,
                " possible_loss=gen5@3:os_boot_unknown",
            ),
        ] {
            node.possible_loss = Some(rdb_api::host::PossibleLoss {
                copy: NodeId(1),
                generation: Generation(5),
                applied: 3,
                reason,
            });
            let line = node_line(&node, None);
            assert!(line.contains(shown), "{line}");
        }
        node.possible_loss = None;
        let line = node_line(&node, None);
        assert!(!line.contains("possible_loss="), "{line}");
        node.possible_loss_error = Some("marker read failed".into());
        assert!(node_line(&node, None).contains(" possible_loss_error=marker read failed"));
    }

    /// Bug bash #65: after `rebuilt: node 3 ...` the poller still said "writes pause soon ...
    /// because node 3 restarted", though the owner had pinned 3 regular at its new boot. The
    /// note is stale only once every restarted node is pinned at its current boot.
    #[test]
    fn rejoined_once_the_owner_pins_each_restarted_node_at_its_boot() {
        use rdb_core::contracts::ids::ReplicaRole;
        use rdb_core::contracts::membership::{CopyId, Member};
        let member = |node: u32, boot: u64, role| Member {
            copy: CopyId(u8::try_from(node - 1).expect("small")),
            node: NodeId(node),
            boot: BootId(boot),
            role,
        };
        let base = rdb_api::host::BOOT.0;
        let boots = |node: NodeId| Some(BootId(if node == NodeId(3) { base + 1 } else { base }));
        let mut owner = owner(None, true);
        // Still pinned at the old boot: the pause note holds.
        owner.pinned = vec![
            member(1, base, ReplicaRole::Primary),
            member(2, base, ReplicaRole::RegularSecondary),
            member(3, base, ReplicaRole::RegularSecondary),
        ];
        assert!(!rejoined(&owner, BootId(base), boots));
        // Back as a shadow: not yet.
        owner.pinned[2] = member(3, base + 1, ReplicaRole::Shadow);
        assert!(!rejoined(&owner, BootId(base), boots));
        owner.pinned[2] = member(3, base + 1, ReplicaRole::RegularSecondary);
        assert!(rejoined(&owner, BootId(base), boots));
        // Nothing restarted: no note to drop.
        assert!(!rejoined(&owner, BootId(base), |_| Some(BootId(base))));
        // The owner itself restarted: never dropped.
        assert!(!rejoined(&owner, BootId(base), |_| Some(BootId(base + 1))));
    }

    /// Bug bash #65 walk (tester, #65 thumbs-up): after `admin promote 2` the `nodes` line still
    /// read `role=primary` for node 1 at gen=1, which serves as a secondary. A primary that the
    /// owner read outranks shows the role the owner pins it as, and says it is stale; the owner,
    /// and a primary that ties it, keep their own word.
    #[test]
    fn nodes_marks_a_primary_the_promote_moved_from_as_stale() {
        use rdb_core::contracts::ids::ReplicaRole;
        use rdb_core::contracts::membership::{CopyId, Member};
        let holds = |generation| {
            Some(rdb_api::host::Holding {
                generation: Generation(generation),
                owner_epoch: Some(rdb_core::contracts::ids::OwnerEpoch(generation)),
                applied: 1,
                durable: 1,
                restored: None,
            })
        };
        let mut old = owner(None, false);
        old.holds = holds(1);
        let mut new = owner(None, true);
        new.node = NodeId(2);
        new.holds = holds(2);
        new.pinned = vec![Member {
            copy: CopyId(0),
            node: NodeId(1),
            boot: rdb_api::host::BOOT,
            role: ReplicaRole::RegularSecondary,
        }];
        let nodes = [old.clone(), new.clone()];
        let owner_read = owner_status(&nodes);
        assert!(
            node_line(&old, owner_read).contains(
                " role=secondary (stale: says primary at gen=1; node 2 owns partition 1 at \
                 gen=2) "
            ),
            "{}",
            node_line(&old, owner_read)
        );
        assert!(node_line(&new, owner_read).contains(" role=primary l1="));
        // Mid-promote, before node 2 holds the newer generation: neither is called stale.
        new.holds = holds(1);
        assert!(node_line(&new, Some(&old)).contains(" role=primary l1="));
        assert!(node_line(&old, Some(&new)).contains(" role=primary l1="));
    }

    /// Bug bash #65 walk A: after `admin promote 2`, node 1 still said `primary` with a fenced
    /// grant at its older generation, and the poller read it and printed "writes stay stopped"
    /// while node 2 took writes. The owner read is the newest `primary`.
    #[test]
    fn owner_status_follows_a_promote() {
        let holds = |generation| {
            Some(rdb_api::host::Holding {
                generation: Generation(generation),
                owner_epoch: Some(rdb_core::contracts::ids::OwnerEpoch(generation)),
                applied: 1,
                durable: 1,
                restored: None,
            })
        };
        // As `nodes` printed it after `admin promote 2 --drop 3`: both say `primary` and
        // recovered=2; node 1 is fenced(Frozen) at gen=1, node 2 holds gen=2.
        let mut old = owner(None, false);
        old.authority = "fenced(Frozen)".to_owned();
        old.recovered = Some(Generation(2));
        old.holds = holds(1);
        let mut new = owner(None, true);
        new.node = NodeId(2);
        new.recovered = Some(Generation(2));
        new.holds = holds(2);
        let mut third = owner(None, false);
        third.node = NodeId(3);
        third.role = "secondary";
        third.holds = holds(1);
        let nodes = [old.clone(), new, third.clone()];
        assert_eq!(owner_status(&nodes).map(|n| n.node), Some(NodeId(2)));
        // Before any promote, and with no primary at all, node 1 is read.
        assert_eq!(
            owner_status(&[old.clone(), third.clone()]).map(|n| n.node),
            Some(NodeId(1))
        );
        old.role = "none";
        assert_eq!(owner_status(&[third, old]).map(|n| n.node), Some(NodeId(1)));
    }

    /// Walk 1L (M9 S2a): `control stop` of the control leader fenced the owner `Expired` and
    /// writes never came back. The voters elected 2338 ms after the stop, 3 ms past A1's
    /// horizon, because the default timers make a failover take up to 3000 ms against a
    /// horizon that can be as short as 2299 ms. A new leader has to be in place with a whole
    /// renewal interval to spare, so the renewal sent to it commits before the horizon.
    ///
    /// The slack this relies on (review F-004): with `CONTROL_TIMERS` and the spec budgets it is
    /// 1500 ms (1000 ms failover + 500 ms renewal) against the 5299 ms horizon, so 3799 ms. The
    /// floor already takes off one renewal for the age of the last one, and the added renewal
    /// covers the 500 ms renewal tick. Nothing here counts the renewal's RPC and commit time
    /// on the new leader: those must fit in the 3799 ms, and no term is added for them.
    #[test]
    fn control_failover_leaves_a_renewal_inside_the_write_horizon() {
        let budgets = Budgets::SPEC_DEFAULTS;
        let failover = control_failover_millis(CONTROL_TIMERS);
        let renewed_by = failover + u128::from(budgets.renew_millis);
        let horizon = write_horizon_floor_millis(&budgets);
        assert!(
            renewed_by < horizon,
            "a control failover of up to {failover} ms plus one renewal ({renewed_by} ms) \
             outlasts the {horizon} ms A1 still admits after the leader stops"
        );
    }

    /// Issue #80, design row 17: the product's own timers. `control_failover_leaves_a_renewal_...`
    /// uses `rdb_dev`'s faster ones, and those hid that a 3000 ms grant cannot cover a failover
    /// on `RaftTimers::default()` (`TestTimers::DEFAULT` is the same three values; this crate has
    /// no `config-engine` dependency, by ADR-rdb-0002). Holds at the default; red at 3000.
    #[test]
    fn the_grant_covers_a_control_failover_under_default_timers() {
        let failover_and_renewal = |budgets: &Budgets| {
            control_failover_millis(TestTimers::DEFAULT) + u128::from(budgets.renew_millis)
        };
        let spec = Budgets::SPEC_DEFAULTS;
        assert_eq!(spec.grant_millis, 6_000, "the row is about the default");
        assert_eq!(write_horizon_floor_millis(&spec), 5_299);
        assert!(failover_and_renewal(&spec) < write_horizon_floor_millis(&spec));

        let old = Budgets {
            grant_millis: 3_000,
            ..spec
        };
        assert!(
            failover_and_renewal(&old) >= write_horizon_floor_millis(&old),
            "a 3000 ms grant does not cover it; this comparison is what the default answers"
        );
    }

    /// Paper cut after the tester's walk at 1ea889e: a stall that clears said nothing, so the
    /// last line on screen still read as writes paused after a heal. Each change prints once,
    /// and a stall that returns after clearing prints again.
    #[test]
    fn a_stall_that_clears_prints_a_cleared_line_and_a_new_stall_prints_again() {
        let stall =
            "recovery_rebuild_stalled ... its writes stay paused until the database is opened again";
        let mut printed: Option<String> = None;
        let mut lines = Vec::new();
        for node in [
            owner(None, false),
            owner(Some(stall), false),
            owner(Some(stall), false),
            owner(None, true),
            owner(None, true),
            owner(Some(stall), false),
        ] {
            if let Some(line) = stall_change(printed.as_ref(), &node) {
                lines.push(line);
            }
            printed = node.stalled.clone();
        }
        assert_eq!(
            lines,
            [
                format!("stalled node=1 {stall}"),
                "stall cleared node=1 recovery=Committed recovered=1 admits=true".to_owned(),
                format!("stalled node=1 {stall}"),
            ]
        );
    }

    /// Message 6 paper cut: a fenced owner printed a bare `not ready`, and a user may then restart
    /// the node, which ends recovery in M9. The fence prints its reason when it comes after the
    /// line, nothing more while it lasts, the bare line as it clears with writes still out
    /// (W8-D1), and a restart after it prints again.
    /// W7-D2 (tester r3): that restart left the poll live, and writes came back, so the line
    /// promises the resume and the pause after it, not that writes stay stopped.
    #[test]
    fn a_fenced_owner_says_writes_resume_by_themselves_and_not_to_restart() {
        let mut fenced = owner(None, false);
        fenced.authority = "fenced(Expired)".to_owned();
        fenced.fence = Some(DenyReason::Expired);
        fenced.fence_polling = true;
        let note = "node 2 restarted (now boot 2); a restarted copy rejoins by itself once the \
                    owner re-plans";
        let mut seen = Seen {
            ready: true,
            ..Seen::default()
        };
        let mut lines = Vec::new();
        for (node, restart) in [
            (owner(None, false), None),
            (fenced.clone(), None),
            (fenced.clone(), None),
            (owner(None, false), None),
            (fenced.clone(), Some(note)),
            (owner(None, true), None),
        ] {
            lines.extend(ready_step(
                &mut seen,
                rdb_api::host::BOOT,
                &node,
                restart,
                &[],
                &[],
            ));
        }
        assert_eq!(
            lines,
            [
                "not ready: writes not admitted".to_owned(),
                "not ready: writes not admitted: node 1's grant is fenced(Expired); writes \
                 resume by themselves once the old grant's expiry is proven, so do not restart \
                 node 1: a restarted owner stays out until the folder is opened again"
                    .to_owned(),
                "not ready: writes not admitted".to_owned(),
                format!(
                    "not ready: writes not admitted: node 1's grant is fenced(Expired); writes \
                     resume by themselves once the old grant's expiry is proven, so do not \
                     restart node 1: a restarted owner stays out until the folder is opened again; \
                     once they resume, they pause soon, at the latest about 2 s after the next \
                     write, because {note}"
                ),
                "ready".to_owned(),
            ]
        );
    }

    /// Msg 8, F-004 and F-016: "resume by themselves" only while A1's after-fence poll is live
    /// and the reason is one the self-replace can lift. `fenced(Frozen)` never resumes, even
    /// before its first poll stops; `fenced(Expired)` whose poll stopped (a later freeze or
    /// delete) prints a new line saying so. The host row
    /// `status_says_the_after_fence_poll_stopped_when_the_record_is_frozen_later` proves the
    /// poll field on a real host.
    #[test]
    fn a_fence_promises_resume_only_while_the_poll_is_live_and_can_lift_it() {
        let fenced = |reason: DenyReason, polling: bool| {
            let mut node = owner(None, false);
            node.authority = format!("fenced({reason:?})");
            node.fence = Some(reason);
            node.fence_polling = polling;
            node
        };
        let resume = |reason: &str| {
            format!(
                "not ready: writes not admitted: node 1's grant is fenced({reason}); writes \
                 resume by themselves once the old grant's expiry is proven, so do not restart \
                 node 1: a restarted owner stays out until the folder is opened again"
            )
        };
        let stuck = |reason: &str| {
            format!(
                "not ready: writes not admitted: node 1's grant is fenced({reason}); nothing in \
                 M9 replaces it, so writes stay stopped for this run: to write again, quit and \
                 start rdb_dev again"
            )
        };
        for (reason, name) in [
            (DenyReason::Frozen, "Frozen"),
            (DenyReason::BootMismatch, "BootMismatch"),
            (
                DenyReason::AuthorityGenerationChanged,
                "AuthorityGenerationChanged",
            ),
        ] {
            for polling in [true, false] {
                let mut seen = Seen::default();
                assert_eq!(
                    ready_step(
                        &mut seen,
                        rdb_api::host::BOOT,
                        &fenced(reason, polling),
                        None,
                        &[],
                        &[]
                    ),
                    Some(stuck(name)),
                    "{name}, polling={polling}"
                );
            }
        }
        let mut seen = Seen {
            ready: true,
            ..Seen::default()
        };
        let lines: Vec<String> = [
            fenced(DenyReason::Expired, true),
            fenced(DenyReason::Expired, true),
            fenced(DenyReason::Expired, false),
            fenced(DenyReason::Expired, false),
        ]
        .iter()
        .filter_map(|node| ready_step(&mut seen, rdb_api::host::BOOT, node, None, &[], &[]))
        .collect();
        assert_eq!(lines, [resume("Expired"), stuck("Expired")]);
    }

    /// Walk 10, W10-D1 (tester r24n, r24n2, r26): a read-only start with links held, the store
    /// down, then `link heal all`. F1's activation CAS went unanswered and F1 blocked
    /// (`recovery=Blocked(ControlUnknown)`), while the poller kept promising writes resume by
    /// themselves; once a grant was back it printed the bare line, and writes never came back.
    /// A blocked recovery says so, names its reason and says writes stay stopped, over the
    /// fence's resume line and the held-link line. It promises no way out. Driven directly from
    /// r24n's states. Unit.
    #[test]
    fn a_blocked_recovery_says_writes_stay_stopped_over_any_resume_promise() {
        let blocked = "not ready: writes not admitted: node 1's recovery is \
                       Blocked(ControlUnknown), so writes stay stopped for this run: to write \
                       again, quit and start rdb_dev again";
        let with = |authority: &str, recovery: &str, fence: Option<DenyReason>| {
            let mut node = owner(None, false);
            node.authority = authority.to_owned();
            node.recovery = Some(recovery.to_owned());
            node.protection = Some("paused".to_owned());
            node.fence = fence;
            node.fence_polling = fence.is_some();
            node
        };
        let fenced = |recovery: &str| with("fenced(Expired)", recovery, Some(DenyReason::Expired));
        let held_links = [(NodeId(1), NodeId(2)), (NodeId(1), NodeId(3))];
        let mut seen = Seen::default();
        let lines: Vec<String> = [
            (fenced("Rebuilding"), &held_links[..]),
            (fenced("ActivationProposed"), &[][..]),
            (fenced("Blocked(ControlUnknown)"), &[][..]),
            (with("unheld", "Blocked(ControlUnknown)", None), &[][..]),
            (
                with("held(grant 2)", "Blocked(ControlUnknown)", None),
                &[][..],
            ),
            (
                with("held(grant 2)", "Blocked(ControlUnknown)", None),
                &held_links[..],
            ),
        ]
        .iter()
        .filter_map(|(node, links)| {
            ready_step(&mut seen, rdb_api::host::BOOT, node, None, links, &[])
        })
        .skip(2)
        .collect();
        assert_eq!(lines, [blocked]);
        let note = "node 2 restarted (now boot 2); a restarted copy rejoins by itself once the \
                    owner re-plans";
        let stuck = with("held(grant 2)", "Blocked(ControlUnknown)", None);
        let mut healthy = stuck.clone();
        healthy.protection = Some("healthy".to_owned());
        for node in [stuck, healthy] {
            assert_eq!(
                ready_step(
                    &mut Seen::default(),
                    rdb_api::host::BOOT,
                    &node,
                    Some(note),
                    &[],
                    &[]
                ),
                Some(format!("{blocked}; {note}")),
                "{node:?}"
            );
        }
    }

    /// Walk 10, W10-D1 after the kernel fix (A-R102 and its addendum): r24n's activation CAS,
    /// unanswered with the store down, now leaves F1 in `ActivationUnresolved`, and F1 resolves
    /// by itself once the store answers. So the line says writes wait for the store and resume
    /// by themselves, over the fence's resume line, and `ready` follows once they do. A stuck
    /// state still wins: a fence nothing lifts, a self-replace that stopped, or a restart with
    /// L1 refusing keeps the stay-stopped line. After a restart with L1 healthy, the pause
    /// promise follows the resume. Driven directly from r24n's states. Unit.
    #[test]
    fn a_resolving_activation_says_writes_resume_once_the_store_answers() {
        let resolving = "node 1's recovery is waiting for the control store to confirm \
                         activation; writes resume by themselves once it answers";
        let with = |authority: &str, recovery: &str, fence: Option<DenyReason>| {
            let mut node = owner(None, false);
            node.authority = authority.to_owned();
            node.recovery = Some(recovery.to_owned());
            node.protection = Some("paused".to_owned());
            node.fence = fence;
            node.fence_polling = fence.is_some();
            node
        };
        let fenced = |recovery: &str| with("fenced(Expired)", recovery, Some(DenyReason::Expired));
        let held_links = [(NodeId(1), NodeId(2)), (NodeId(1), NodeId(3))];
        let mut serving = owner(None, true);
        serving.authority = "held(grant 2)".to_owned();
        serving.protection = Some("healthy".to_owned());
        let mut seen = Seen::default();
        let lines: Vec<String> = [
            (fenced("Rebuilding"), &held_links[..]),
            (fenced("ActivationProposed"), &[][..]),
            (fenced("ActivationUnresolved"), &[][..]),
            (with("held(grant 2)", "ActivationUnresolved", None), &[][..]),
            (serving, &[][..]),
        ]
        .iter()
        .filter_map(|(node, links)| {
            ready_step(&mut seen, rdb_api::host::BOOT, node, None, links, &[])
        })
        .skip(2)
        .collect();
        assert_eq!(
            lines,
            [
                format!("not ready: writes not admitted: {resolving}"),
                "ready".to_owned()
            ]
        );

        let reason = |node: &NodeStatus, note| {
            ready_reason(node, rdb_api::host::BOOT, false, note, &[], &[])
        };
        let note = "node 2 restarted (now boot 2); a restarted copy rejoins by itself once the \
                    owner re-plans";
        let mut healthy = with("held(grant 2)", "ActivationUnresolved", None);
        healthy.protection = Some("healthy".to_owned());
        assert_eq!(
            reason(&healthy, Some(note)),
            Some(format!(
                "{resolving}; once they resume, they pause soon, at the latest about \
                 {PAUSE_AGE_SECS} s after the next write, because {note}"
            ))
        );
        let paused = with("held(grant 2)", "ActivationUnresolved", None);
        assert_eq!(
            reason(&paused, Some(note)),
            Some(format!("{note}; l1=paused: {RESUMES}"))
        );
        let frozen = with(
            "fenced(Frozen)",
            "ActivationUnresolved",
            Some(DenyReason::Frozen),
        );
        assert_eq!(
            reason(&frozen, None),
            Some(format!(
                "node 1's grant is fenced(Frozen); nothing in M9 replaces it, so {STUCK}"
            ))
        );
        let mut stopped = with("unheld", "ActivationUnresolved", None);
        stopped.replace_stopped = true;
        assert_eq!(reason(&stopped, None), Some(gave_up_line(&stopped)));
    }

    /// Walk 11, W11-D1 (tester w6, w6r): while F1 resolved its activation with the store down,
    /// the tester held links 1-2 and 1-3 again. The resolving line, "writes resume by themselves
    /// once it answers", stayed the last word; when the store answered, F1 committed and writes
    /// stayed paused (`PROTECTION_PAUSED`) until `link heal all`. With L1 paused and a link of
    /// node 1's held, the resolving line names both conditions, as the fence line does (W8-D2).
    /// Driven directly from w6's states. Unit.
    #[test]
    fn a_resolving_activation_with_links_held_says_writes_also_wait_on_the_links() {
        let resolving = "node 1's recovery is waiting for the control store to confirm \
                         activation; writes resume by themselves once it answers";
        let both = "node 1's recovery is waiting for the control store to confirm activation, \
                    l1=paused and links 1-2, 1-3 are held; writes resume only once the store \
                    answers and node 1's copies catch up, which needs those links: heal them \
                    (link heal all)";
        let links = "l1=paused and links 1-2, 1-3 are held: writes wait for node 1's copies to \
                     catch up, which needs those links: heal them (link heal all)";
        let with = |authority: &str, recovery: &str, fence: Option<DenyReason>| {
            let mut node = owner(None, false);
            node.authority = authority.to_owned();
            node.recovery = Some(recovery.to_owned());
            node.protection = Some("paused".to_owned());
            node.fence = fence;
            node.fence_polling = fence.is_some();
            node
        };
        let resolving_fenced = with(
            "fenced(Expired)",
            "ActivationUnresolved",
            Some(DenyReason::Expired),
        );
        let committed = with("held(grant 3)", "Committed", None);
        let mut serving = owner(None, true);
        serving.authority = "held(grant 3)".to_owned();
        serving.protection = Some("healthy".to_owned());
        let held_links = [(NodeId(1), NodeId(2)), (NodeId(1), NodeId(3))];
        let mut seen = Seen::default();
        let lines: Vec<String> = [
            (&resolving_fenced, &[][..]),
            (&resolving_fenced, &held_links[..]),
            (&committed, &held_links[..]),
            (&serving, &[][..]),
        ]
        .iter()
        .filter_map(|(node, links)| {
            ready_step(&mut seen, rdb_api::host::BOOT, node, None, links, &[])
        })
        .collect();
        let not_ready = |why: &str| format!("not ready: writes not admitted: {why}");
        assert_eq!(
            lines,
            [
                not_ready(resolving),
                not_ready(both),
                not_ready(links),
                "ready".to_owned()
            ]
        );
    }

    /// Walk 8, W8-D1 (tester r6_3200): a freeze landed while A1 was between grants. A1 lost
    /// its self-replace CAS, answered the frozen record `NotOurs` and stopped, `unheld` for the
    /// rest of the run, and the fence's "resume by themselves" line stayed the last word because
    /// a reason that went away printed nothing. A reason that goes away while writes stay out
    /// is withdrawn with the bare line, so no promise outlives the state that made it.
    #[test]
    fn a_resume_promise_is_withdrawn_when_its_fence_goes_and_writes_stay_out() {
        // The tester's r6_3200 state, driven directly (the race took 0 of 16 live runs): A1
        // fenced with its poll live, then `unheld` with its self-replace stopped
        // (`replace_stopped`, kernel `self_replace_stopped`), then a later poll that changes
        // nothing. With and without a restart, the stuck line, once.
        let note = "node 2 restarted (now boot 2); a restarted copy rejoins by itself once the \
                    owner re-plans";
        let gave_up = "node 1's grant is unheld and node 1 stopped trying for one: its grant \
                       record is frozen or not its own; nothing in M9 replaces it, so writes \
                       stay stopped for this run: to write again, quit and start rdb_dev again";
        let mut fenced = owner(None, false);
        fenced.authority = "fenced(Expired)".to_owned();
        fenced.fence = Some(DenyReason::Expired);
        fenced.fence_polling = true;
        let mut stopped = owner(None, false);
        stopped.authority = "unheld".to_owned();
        stopped.replace_stopped = true;
        for restart in [None, Some(note)] {
            let mut seen = Seen {
                ready: true,
                ..Seen::default()
            };
            let lines: Vec<String> = [&fenced, &stopped, &stopped]
                .iter()
                .filter_map(|node| {
                    ready_step(&mut seen, rdb_api::host::BOOT, node, restart, &[], &[])
                })
                .skip(1)
                .collect();
            let want = restart.map_or_else(
                || format!("not ready: writes not admitted: {gave_up}"),
                |note| format!("not ready: writes not admitted: {gave_up}; {note}"),
            );
            assert_eq!(lines, [want], "restart={restart:?}");
        }
        // Fenced with the poll stopped keeps the fence's own stuck line.
        let mut fenced_stopped = fenced.clone();
        fenced_stopped.fence_polling = false;
        fenced_stopped.replace_stopped = true;
        assert_eq!(
            ready_step(
                &mut Seen::default(),
                rdb_api::host::BOOT,
                &fenced_stopped,
                None,
                &[],
                &[]
            ),
            Some(
                "not ready: writes not admitted: node 1's grant is fenced(Expired); nothing in M9 \
                 replaces it, so writes stay stopped for this run: to write again, quit and \
                 start rdb_dev again"
                    .to_owned()
            )
        );

        let mut fenced = owner(None, false);
        fenced.authority = "fenced(Expired)".to_owned();
        fenced.fence = Some(DenyReason::Expired);
        fenced.fence_polling = true;
        let mut unheld = owner(None, false);
        unheld.authority = "unheld".to_owned();
        let mut seen = Seen {
            ready: true,
            ..Seen::default()
        };
        let lines: Vec<String> = [fenced, unheld.clone(), unheld]
            .iter()
            .filter_map(|node| ready_step(&mut seen, rdb_api::host::BOOT, node, None, &[], &[]))
            .collect();
        assert_eq!(
            lines,
            [
                "not ready: writes not admitted: node 1's grant is fenced(Expired); writes \
                 resume by themselves once the old grant's expiry is proven, so do not restart \
                 node 1: a restarted owner stays out until the folder is opened again",
                "not ready: writes not admitted",
            ]
        );
    }

    /// Node 1's links held, as `link hold 1-2; link hold 1-3` leaves them.
    const HELD: [(NodeId, NodeId); 2] = [(NodeId(1), NodeId(2)), (NodeId(1), NodeId(3))];

    /// M9 S3 resume-line table, cell "drop" (dev walk `tab-drop-fence`): ACKs 2->1 and 3->1
    /// dropped, a write in flight, L1 paused, then the fence. The fence line promised writes
    /// resume by themselves; the grant came back (`held(grant 1706)`) and writes did not, until
    /// `link heal all`. A dropped direction keeps the copies from catching up as a held link
    /// does, so every line that names held links names dropped ones too: the fence line, the
    /// bare L1 line once the fence is gone, the resolving line, and both kinds at once.
    #[test]
    fn a_resume_line_with_l1_paused_and_links_dropped_says_writes_also_wait_on_the_links() {
        const DROPPED: [(NodeId, NodeId); 2] = [(NodeId(2), NodeId(1)), (NodeId(3), NodeId(1))];
        let paused = |authority: &str, recovery: &str, fence: Option<DenyReason>| {
            let mut node = owner(None, false);
            node.authority = authority.to_owned();
            node.recovery = Some(recovery.to_owned());
            node.protection = Some("paused".to_owned());
            node.fence = fence;
            node.fence_polling = fence.is_some();
            node
        };
        let fenced = paused("fenced(Expired)", "Committed", Some(DenyReason::Expired));
        let regranted = paused("held(grant 1706)", "Committed", None);
        let mut serving = owner(None, true);
        serving.protection = Some("healthy".to_owned());
        let mut seen = Seen::default();
        let lines: Vec<String> = [
            (&fenced, &DROPPED[..]),
            (&regranted, &DROPPED[..]),
            (&regranted, &DROPPED[..]),
            (&serving, &[][..]),
        ]
        .iter()
        .filter_map(|(node, dropped)| {
            ready_step(&mut seen, rdb_api::host::BOOT, node, None, &[], dropped)
        })
        .collect();
        assert_eq!(
            lines,
            [
                "not ready: writes not admitted: node 1's grant is fenced(Expired), l1=paused and \
                 links 2->1, 3->1 are dropped; writes resume only once the old grant's expiry is \
                 proven and node 1's copies catch up, which needs those links: heal them (link \
                 heal all); do not restart node 1: a restarted owner stays out until the folder \
                 is opened again",
                "not ready: writes not admitted: l1=paused and links 2->1, 3->1 are dropped: \
                 writes wait for node 1's copies to catch up, which needs those links: heal them \
                 (link heal all)",
                "ready",
            ]
        );

        let resolving = paused("held(grant 2)", "ActivationUnresolved", None);
        assert_eq!(
            ready_reason(&resolving, rdb_api::host::BOOT, false, None, &[], &DROPPED),
            Some(
                "node 1's recovery is waiting for the control store to confirm activation, \
                 l1=paused and links 2->1, 3->1 are dropped; writes resume only once the store \
                 answers and node 1's copies catch up, which needs those links: heal them (link \
                 heal all)"
                    .to_owned()
            )
        );
        assert_eq!(
            ready_reason(
                &regranted,
                rdb_api::host::BOOT,
                false,
                None,
                &[(NodeId(1), NodeId(2))],
                &[(NodeId(3), NodeId(1)), (NodeId(2), NodeId(3))]
            ),
            Some(
                "l1=paused and links 1-2 are held and links 3->1 are dropped: writes wait for \
                 node 1's copies to catch up, which needs those links: heal them (link heal all)"
                    .to_owned()
            ),
            "both kinds; a direction between two secondaries is not node 1's"
        );
    }

    /// M9 S3 resume-line table, cell "unresolved" (U1, ruling A-R109, kernel 935e65d): `put a 2`
    /// was in flight when node 1's ACKs were dropped, the fence froze the queue on its seq 3,
    /// and A1 replaced the grant. Every write is then refused until seq 3 publishes, whatever
    /// A1 and L1 say, so the line names the request and its seq, and says healing the links
    /// resolves it, and never `ready` while L1 admits. Once it publishes the queue thaws.
    #[test]
    fn a_resume_line_with_the_queue_frozen_on_a_write_names_it_and_the_links() {
        const DROPPED: [(NodeId, NodeId); 2] = [(NodeId(2), NodeId(1)), (NodeId(3), NodeId(1))];
        let waiting = |protection: &str, admits: bool| {
            let mut node = owner(None, admits);
            node.authority = "held(grant 6)".to_owned();
            node.protection = Some(protection.to_owned());
            node.in_flight = Some(RequestId(2));
            node.waits_on = Some(rdb_core::contracts::ids::Seq(3));
            node
        };
        let paused = waiting("paused", false);
        let admitting = waiting("healthy", true);
        let mut thawed = owner(None, true);
        thawed.protection = Some("healthy".to_owned());
        let mut seen = Seen::default();
        let lines: Vec<String> = [&paused, &admitting, &thawed]
            .iter()
            .filter_map(|node| {
                ready_step(&mut seen, rdb_api::host::BOOT, node, None, &[], &DROPPED)
            })
            .collect();
        let waits = "partition 1 waits on request 2's outcome (seq 3), which node 1 applied and \
                     has not published, and links 2->1, 3->1 are dropped; writes resume once it \
                     publishes, which needs those links: heal them (link heal all)";
        assert_eq!(
            lines,
            [
                format!("not ready: writes not admitted: {waits}"),
                "ready".to_owned()
            ],
            "L1 admitting does not make it ready"
        );
        assert_eq!(
            ready_reason(&paused, rdb_api::host::BOOT, false, None, &HELD, &[]),
            Some(
                "partition 1 waits on request 2's outcome (seq 3), which node 1 applied and has \
                 not published, and links 1-2, 1-3 are held; writes resume once it publishes, \
                 which needs those links: heal them (link heal all)"
                    .to_owned()
            )
        );
        let mut fenced = paused.clone();
        fenced.authority = "fenced(Expired)".to_owned();
        fenced.fence = Some(DenyReason::Expired);
        assert_eq!(
            waits_on_line(&fenced, &[], &DROPPED),
            None,
            "a fenced grant is the fence line's"
        );
    }

    /// Walk 8, W8-D2 (tester r9, walk 7's 4b): links held, a write in flight, then the fence.
    /// L1 was paused, and the fence line promised writes resume by themselves. The grant came
    /// back (`held(grant 3)`) and writes did not, until `link heal all`. With L1 paused or
    /// reprotecting and a link of node 1's held, under a live poll, the line names the links
    /// writes also wait on, and still says not to restart node 1. With no link of node 1's held,
    /// the copies catch up by themselves and the resume line stands.
    #[test]
    fn a_fence_with_l1_paused_and_links_held_says_writes_also_wait_on_the_links() {
        for mode in ["paused", "reprotecting"] {
            let mut node = owner(None, false);
            node.authority = "fenced(Expired)".to_owned();
            node.fence = Some(DenyReason::Expired);
            node.fence_polling = true;
            node.protection = Some(mode.to_owned());
            assert_eq!(
                ready_step(
                    &mut Seen::default(),
                    rdb_api::host::BOOT,
                    &node,
                    None,
                    &HELD,
                    &[]
                ),
                Some(format!(
                    "not ready: writes not admitted: node 1's grant is fenced(Expired), \
                     l1={mode} and links 1-2, 1-3 are held; writes resume only once the old \
                     grant's expiry is proven and node 1's copies catch up, which needs those \
                     links: heal them (link heal all); do not restart node 1: a restarted owner \
                     stays out until the folder is opened again"
                )),
                "l1={mode}"
            );
            for held in [&[][..], &[(NodeId(2), NodeId(3))][..]] {
                assert_eq!(
                    ready_step(
                        &mut Seen::default(),
                        rdb_api::host::BOOT,
                        &node,
                        None,
                        held,
                        &[]
                    ),
                    Some(
                        "not ready: writes not admitted: node 1's grant is fenced(Expired); \
                         writes resume by themselves once the old grant's expiry is proven, so \
                         do not restart node 1: a restarted owner stays out until the folder \
                         is opened again"
                            .to_owned()
                    ),
                    "l1={mode} held={held:?}"
                );
            }
        }
    }

    /// W8-D2 live re-walk (`r9/walks/w8/w8d2.out`): once A1 held grant 2 again, the fence's
    /// reason went, and the withdrawal (W8-D1) printed the bare line while L1 stayed paused for
    /// 20 s, until `link heal all`. Not admitting with L1 paused or reprotecting, a link of node
    /// 1's held and no restart, names the links writes wait on, as a condition and not a
    /// promise: a stopped A1 may also hold them out. At startup (`w8d2b.out`) L1 is paused, then
    /// reprotecting, with no link held, and catches up by itself: no reason.
    #[test]
    fn l1_paused_with_links_held_says_writes_wait_on_those_links() {
        let fenced = |mode: &str| {
            let mut node = owner(None, false);
            node.authority = "fenced(Expired)".to_owned();
            node.fence = Some(DenyReason::Expired);
            node.fence_polling = true;
            node.protection = Some(mode.to_owned());
            node
        };
        let held = |mode: &str, admits: bool| {
            let mut node = owner(None, admits);
            node.authority = "held(grant 2)".to_owned();
            node.protection = Some(mode.to_owned());
            node
        };
        let mut startup = Seen::default();
        assert_eq!(
            ready_step(
                &mut startup,
                rdb_api::host::BOOT,
                &held("paused", false),
                None,
                &[],
                &[]
            ),
            None
        );
        assert_eq!(
            ready_step(
                &mut startup,
                rdb_api::host::BOOT,
                &held("reprotecting", false),
                None,
                &[],
                &[]
            ),
            None
        );
        let wait = "not ready: writes not admitted: l1=paused and links 1-2, 1-3 are held: \
                    writes wait for node 1's copies to catch up, which needs those links: heal \
                    them (link heal all)";
        let mut seen = Seen {
            ready: true,
            ..Seen::default()
        };
        let lines: Vec<String> = [
            (held("paused", false), &HELD[..]),
            (fenced("paused"), &HELD[..]),
            (held("paused", false), &HELD[..]),
            (held("paused", false), &HELD[..]),
            (held("reprotecting", false), &[][..]),
            (held("healthy", true), &[][..]),
        ]
        .iter()
        .filter_map(|(node, links)| {
            ready_step(&mut seen, rdb_api::host::BOOT, node, None, links, &[])
        })
        .collect();
        assert_eq!(
            lines,
            [
                wait.to_owned(),
                "not ready: writes not admitted: node 1's grant is fenced(Expired), l1=paused \
                 and links 1-2, 1-3 are held; writes resume only once the old grant's expiry is \
                 proven and node 1's copies catch up, which needs those links: heal them (link \
                 heal all); do not restart node 1: a restarted owner stays out until the folder \
                 is opened again"
                    .to_owned(),
                wait.to_owned(),
                "not ready: writes not admitted".to_owned(),
                "ready".to_owned(),
            ]
        );
    }

    /// Message 7: after a secondary restarts, L1 keeps admitting writes for a while (walk 6c),
    /// and a bare `ready` then read as if writes would last. While admitted the line says they
    /// are about to pause and why; once L1 pauses, the not-ready line says so for the run.
    /// W7-D1 (tester r1): the pause came 1.89 s after the restart with no write at all, so the
    /// line promises only "soon", and an upper bound counted from the next write: a write with
    /// a copy out stays unsafe and pauses at L1's pause age (r3: 2.02 s).
    #[test]
    fn ready_after_a_restart_says_writes_pause_soon_not_only_after_the_next_write() {
        let note = "node 2 restarted (now boot 2); a restarted copy rejoins by itself once the \
                    owner re-plans";
        let mut paused = owner(None, false);
        paused.protection = Some("paused".to_owned());
        let mut seen = Seen::default();
        let mut lines = Vec::new();
        for (node, restart) in [
            (owner(None, true), None),
            (owner(None, true), Some(note)),
            (owner(None, true), Some(note)),
            (paused, Some(note)),
        ] {
            lines.extend(ready_step(
                &mut seen,
                rdb_api::host::BOOT,
                &node,
                restart,
                &[],
                &[],
            ));
        }
        assert_eq!(
            lines,
            [
                "ready".to_owned(),
                format!(
                    "ready for now; writes pause soon, at the latest about 2 s after the next \
                     write, because {note}"
                ),
                format!("not ready: writes not admitted: {note}; l1=paused: {RESUMES}"),
            ]
        );
    }

    /// Critic round 2 (mc2-modec.txt lines 43 and 83): after a reopen every node starts at the
    /// open's base boot, so counting restarts from boot 1 named all three nodes. The poller
    /// then said "writes pause soon ... because node 3 restarted" right after `rebuilt`
    /// (`rejoined` was never true, node 1 counting as restarted), and `status` Unknown waited
    /// for "a restarted owner". Counted from the base, only node 3 restarted: once node 1 pins
    /// it at its boot the pause note is not said, and `status` names node 2. Cut: compare with
    /// `host::BOOT` in `restarted_nodes` again: every assert reads all three nodes, red. Unit.
    #[test]
    fn after_a_reopen_only_a_node_restarted_in_this_open_counts() {
        use rdb_core::contracts::ids::ReplicaRole;
        use rdb_core::contracts::membership::{CopyId, Member};
        let base = BootId(65_537);
        let boots = |node: NodeId| {
            Some(if node == NodeId(3) {
                BootId(65_538)
            } else {
                base
            })
        };
        assert_eq!(restarted_nodes(base, boots), [NodeId(3)]);
        let member = |node: u32, boot: BootId, role| Member {
            copy: CopyId(u8::try_from(node - 1).expect("small")),
            node: NodeId(node),
            boot,
            role,
        };
        let mut owner = owner(None, true);
        owner.boot = base;
        owner.pinned = vec![
            member(1, base, ReplicaRole::Primary),
            member(2, base, ReplicaRole::RegularSecondary),
            member(3, BootId(65_538), ReplicaRole::RegularSecondary),
        ];
        assert!(rejoined(&owner, base, boots), "rebuilt node 3 is back");
        let note = "node 3 restarted (now boot 65538); a restarted copy rejoins by itself once \
                    the owner re-plans";
        assert_eq!(
            unknown_line(true, Some(true), &restarted_nodes(base, boots), Some(note)),
            format!(
                "status Unknown (not evidence of a lost write: it resolves once node 2, which \
                 did not restart, can take it; {note})"
            )
        );
    }

    /// A-R467: a copy the record leaves out while the partition pins fewer than its three
    /// copies is named with the step that brings it back, and reads differently from a spare,
    /// which the full count leaves `not pinned`. The open's line and `wait ready`'s warning use
    /// the same [`out_line`]. Cut: `out_line` answers `None`: the first assert reads `not
    /// pinned 3`, red. Unit.
    #[test]
    fn a_left_out_copy_is_named_with_its_step_and_a_spare_is_not() {
        let known = [NodeId(1), NodeId(2), NodeId(3), NodeId(4)];
        assert_eq!(
            members_text(
                &[
                    (NodeId(1), ReplicaRole::Primary),
                    (NodeId(2), ReplicaRole::RegularSecondary),
                ],
                &known[..3],
                true,
                "as node 1 pins them"
            ),
            "members 1=owner 2=regular; node 3 is out of partition 1: run `admin rebuild 3` (as \
             node 1 pins them)"
        );
        assert_eq!(
            members_text(
                &[
                    (NodeId(1), ReplicaRole::Primary),
                    (NodeId(2), ReplicaRole::RegularSecondary),
                    (NodeId(3), ReplicaRole::RegularSecondary),
                ],
                &known,
                true,
                "as node 1 pins them"
            ),
            "members 1=owner 2=regular 3=regular; not pinned 4 (as node 1 pins them)"
        );
        assert_eq!(
            out_line(&[NodeId(1), NodeId(2), NodeId(3)], &known, true),
            None
        );
    }

    /// A-R469 (tester D-R3-1): over lr this process knows nodes only by their links, so it
    /// cannot tell a copy the record left out from a spare that never held one. With 2 of 3
    /// pinned it names no node as out, and lists the unpinned ones with the step for the one
    /// that held a copy; that node's own open log names it (`db_open_copy_left_out`). The
    /// members line and `wait ready`'s warning use this same [`out_line`]. Cut: drop the
    /// `in_process` test, so lr names node 3 and spare 4 as out: red. Unit.
    #[test]
    fn over_lr_a_short_partition_names_no_node_as_out() {
        let known = [NodeId(1), NodeId(2), NodeId(3), NodeId(4)];
        let line = out_line(&[NodeId(1), NodeId(2)], &known, false);
        assert_eq!(
            line.as_deref(),
            Some(
                "partition 1 has 2 of 3 copies; not pinned: 3 4; if one of these held a copy, \
                 run `admin rebuild N` for it"
            )
        );
        assert_eq!(
            members_text(
                &[
                    (NodeId(1), ReplicaRole::Primary),
                    (NodeId(2), ReplicaRole::RegularSecondary),
                ],
                &known,
                false,
                "as node 1 pins them"
            ),
            format!(
                "members 1=owner 2=regular; {} (as node 1 pins them)",
                line.unwrap()
            )
        );
    }

    /// M11 final walk: after a reopen every node starts at that open's base boot (65537 on the
    /// second open), so a secondary's rebuild restart while L1 pauses printed "writes stay
    /// stopped for this run" and then, half a second later, "rebuilt ... writes are admitted
    /// again". The owner restarted only when its boot differs from the open's base. Cut: compare
    /// with `host::BOOT` again: the first assert reads the stuck line, red. Unit.
    #[test]
    fn a_reopened_owner_at_its_base_boot_is_not_stuck() {
        let base = BootId(65_537);
        let note = "node 3 restarted (now boot 65538); a restarted copy rejoins by itself once \
                    the owner re-plans";
        let mut paused = owner(None, false);
        paused.boot = base;
        paused.protection = Some("paused".to_owned());
        assert_eq!(
            ready_reason(&paused, base, false, Some(note), &[], &[]),
            Some(format!("{note}; l1=paused: {RESUMES}"))
        );
        let mut restarted = paused.clone();
        restarted.boot = BootId(65_538);
        assert_eq!(
            ready_reason(&restarted, base, false, Some(note), &[], &[]),
            Some(format!("{note}; {STUCK}"))
        );
    }

    /// W7-D1, W7-D2: every `ready`/`not ready` reason is derived from the state that decides it,
    /// checked against each state of the tester's walk-7 text matrix (s2b-tester.md, "Text
    /// matrix"). The stuck line ("writes stay stopped for this run") prints only where nothing
    /// brings writes back: the owner itself restarted, or a fence no self-replace lifts. L1
    /// paused or reprotecting with a copy out says writes resume (bb, #69 r4). A fence whose poll is live, with a
    /// secondary restarted (FR, r3), promises the resume and the pause after it. Unit.
    #[test]
    fn every_ready_line_matches_the_state_that_decides_it() {
        let note = "node 2 restarted (now boot 2); a restarted copy rejoins by itself once the \
                    owner re-plans";
        let failed = "node 2 stopped: its restart as boot 2 failed";
        let owner_note =
            "the owner, node 1, restarted (now boot 2); the owner stays out until the \
             folder is opened again";
        let stuck = "writes stay stopped for this run: to write again, quit and start rdb_dev \
                     again";
        let pause = |note: &str| {
            format!("pause soon, at the latest about 2 s after the next write, because {note}")
        };
        let resume = |reason: &str| {
            format!(
                "node 1's grant is fenced({reason}); writes resume by themselves once the old \
                 grant's expiry is proven, so do not restart node 1: a restarted owner stays out \
                 until the folder is opened again"
            )
        };
        let fenced_stuck = |reason: &str| {
            format!("node 1's grant is fenced({reason}); nothing in M9 replaces it, so {stuck}")
        };
        let with = |admits: bool, protection: Option<&str>, fence: Option<(DenyReason, bool)>| {
            let mut node = owner(None, admits);
            node.protection = protection.map(str::to_owned);
            if let Some((reason, polling)) = fence {
                node.authority = format!("fenced({reason:?})");
                node.fence = Some(reason);
                node.fence_polling = polling;
            }
            node
        };
        let mut restarted_owner = owner(None, false);
        restarted_owner.boot = BootId(2);
        restarted_owner.admits = None;
        restarted_owner.protection = None;
        let mut unheld = owner(None, false);
        unheld.authority = "unheld".to_owned();
        let expiring = Some((DenyReason::Expired, true));
        let rows: Vec<(&str, NodeStatus, Option<&str>, Option<String>)> = vec![
            (
                "H",
                with(true, Some("healthy"), None),
                None,
                Some("ready".to_owned()),
            ),
            (
                "HR",
                with(true, Some("healthy"), None),
                Some(note),
                Some(format!("ready for now; writes {}", pause(note))),
            ),
            (
                "SF admitting",
                with(true, Some("healthy"), None),
                Some(failed),
                Some(format!("ready for now; writes {}", pause(failed))),
            ),
            (
                "HP",
                with(false, Some("paused"), None),
                Some(note),
                Some(format!(
                    "not ready: writes not admitted: {note}; l1=paused: {RESUMES}"
                )),
            ),
            (
                "HP reprotecting",
                with(false, Some("reprotecting"), None),
                Some(note),
                Some(format!(
                    "not ready: writes not admitted: {note}; l1=reprotecting: {RESUMES}"
                )),
            ),
            (
                "SF paused",
                with(false, Some("paused"), None),
                Some(failed),
                Some(format!(
                    "not ready: writes not admitted: {failed}; l1=paused: {RESUMES}"
                )),
            ),
            (
                "FP",
                with(false, Some("healthy"), expiring),
                None,
                Some(format!(
                    "not ready: writes not admitted: {}",
                    resume("Expired")
                )),
            ),
            (
                "FS",
                with(false, Some("healthy"), Some((DenyReason::Expired, false))),
                None,
                Some(format!(
                    "not ready: writes not admitted: {}",
                    fenced_stuck("Expired")
                )),
            ),
            (
                "FZ",
                with(false, Some("healthy"), Some((DenyReason::Frozen, true))),
                None,
                Some(format!(
                    "not ready: writes not admitted: {}",
                    fenced_stuck("Frozen")
                )),
            ),
            (
                "U",
                unheld.clone(),
                None,
                Some("not ready: writes not admitted".to_owned()),
            ),
            (
                "U with a restart",
                unheld,
                Some(note),
                Some(format!(
                    "not ready: writes not admitted: if they come back, they {}",
                    pause(note)
                )),
            ),
            (
                "FR",
                with(false, Some("healthy"), expiring),
                Some(note),
                Some(format!(
                    "not ready: writes not admitted: {}; once they resume, they {}",
                    resume("Expired"),
                    pause(note)
                )),
            ),
            (
                "FR, L1 paused",
                with(false, Some("paused"), expiring),
                Some(note),
                Some(format!(
                    "not ready: writes not admitted: {note}; l1=paused: {RESUMES}"
                )),
            ),
            (
                "FR, poll stopped",
                with(false, Some("healthy"), Some((DenyReason::Expired, false))),
                Some(note),
                Some(format!(
                    "not ready: writes not admitted: {}; {note}",
                    fenced_stuck("Expired")
                )),
            ),
            (
                "RO",
                restarted_owner,
                Some(owner_note),
                Some(format!(
                    "not ready: writes not admitted: {owner_note}; {stuck}"
                )),
            ),
        ];
        for (state, node, restart, line) in rows {
            let admits = node.admits == Some(true);
            let mut seen = Seen {
                ready: !admits,
                ..Seen::default()
            };
            assert_eq!(
                ready_step(&mut seen, rdb_api::host::BOOT, &node, restart, &[], &[]),
                line,
                "state {state}"
            );
        }
    }

    /// Tester W3-D2 and walk 5: after a restart, `Unknown` for a request this session sent
    /// carries the note, and waits for a rejoin only after the owner's restart or both
    /// secondaries'.
    /// After one secondary's it names the copy that can still resolve it (W5-D1). A request
    /// never sent, or no restart, stays bare. Msg 8, W6-D1: one node 1 does not hold in flight
    /// promises nothing, unless the owner restarted; the Db row
    /// `a_retry_of_a_put_refused_paused_after_a_restart_does_not_promise_a_status` proves
    /// `in_flight` on a real Db.
    #[test]
    fn status_unknown_carries_the_restart_note_and_waits_for_m10_only_when_no_copy_can_resolve() {
        let note = Some("NOTE");
        assert_eq!(unknown_line(true, Some(true), &[], None), "status Unknown");
        assert_eq!(
            unknown_line(false, Some(false), &[NodeId(2)], note),
            "status Unknown"
        );
        assert_eq!(
            unknown_line(true, Some(true), &[NodeId(2)], note),
            "status Unknown (not evidence of a lost write: it resolves once node 3, which did \
             not restart, can take it; NOTE)"
        );
        assert_eq!(
            unknown_line(true, Some(true), &[NodeId(3)], note),
            "status Unknown (not evidence of a lost write: it resolves once node 2, which did \
             not restart, can take it; NOTE)"
        );
        let rejoin = "status Unknown (not evidence of a lost write: its outcome cannot be known \
                      until a restarted node rejoins: a restarted secondary does so by itself \
                      once the owner re-plans, a restarted owner only once the folder is opened \
                      again; NOTE)";
        assert_eq!(
            unknown_line(true, Some(true), &[NodeId(2), NodeId(3)], note),
            rejoin
        );
        assert_eq!(unknown_line(true, Some(true), &[NodeId(1)], note), rejoin);
        assert_eq!(
            unknown_line(true, Some(true), &[NodeId(1), NodeId(2)], note),
            rejoin
        );
        assert_eq!(unknown_line(true, Some(false), &[NodeId(1)], note), rejoin);
        let refused = "status Unknown (node 1 does not hold it in flight, so waiting will not \
                       change this: it was refused before it was queued, or never arrived, or \
                       its answer was trimmed after retention (it may have applied); NOTE)";
        assert_eq!(unknown_line(true, Some(false), &[NodeId(3)], note), refused);
        assert_eq!(
            unknown_line(true, Some(false), &[NodeId(2), NodeId(3)], note),
            refused
        );
    }

    /// F-025: `node_status` leaves out a node 1 that does not answer in time, and the line then
    /// read as "not in flight; waiting will not change this", which nothing showed. Without an
    /// answer it says so and to ask again; after the owner's own restart the rejoin line stands.
    /// Unit.
    #[test]
    fn status_unknown_says_try_again_when_node_1_did_not_answer() {
        let note = Some("NOTE");
        let silent = "status Unknown (node 1 did not answer in time, so whether it holds it in \
                      flight is not known; try again; NOTE)";
        assert_eq!(unknown_line(true, None, &[NodeId(3)], note), silent);
        assert_eq!(
            unknown_line(true, None, &[NodeId(2), NodeId(3)], note),
            silent
        );
        assert_eq!(
            unknown_line(false, None, &[NodeId(3)], note),
            "status Unknown"
        );
        assert_eq!(
            unknown_line(true, None, &[NodeId(1)], note),
            "status Unknown (not evidence of a lost write: its outcome cannot be known until a \
             restarted node rejoins: a restarted secondary does so by itself once the owner \
             re-plans, a restarted owner only once the folder is opened again; NOTE)"
        );
    }

    /// M9 close-out D1 (tester-m9c, `m9c-walks/d1-repro.txt`): after node 2's restart, `status`
    /// of a write this session saw `ok` (seq 2), once its answer was trimmed past
    /// `--dedup-retention-ms`, said only "refused before it was queued, or never arrived". The
    /// write had applied. Node 1 not holding a request this session sent must leave room for an
    /// applied write whose answer was trimmed. Unit.
    #[test]
    fn status_unknown_of_a_request_not_in_flight_allows_a_trimmed_answer() {
        for restarted in [&[NodeId(2)][..], &[NodeId(3)], &[NodeId(2), NodeId(3)]] {
            let line = unknown_line(true, Some(false), restarted, Some("NOTE"));
            assert!(
                line.contains("its answer was trimmed after retention (it may have applied)"),
                "{restarted:?}: {line}"
            );
            assert!(
                !line.contains("or never arrived;"),
                "refused or lost is not the only cause: {restarted:?}: {line}"
            );
        }
    }

    /// Msg 9 adjacent defect: `node_status` leaves out a node whose restart failed (SF), so a
    /// restart set built from it missed node 2, and `status` of a write in flight said it waits
    /// for M10 although node 3, which did not restart, can still take it. The set comes from
    /// each node's boot, answered or not. Unit; walk w13 (r9/walks) shows it live.
    #[test]
    fn a_failed_secondary_restart_counts_as_restarted_for_status() {
        // Node 2's restart failed: it answers no `node_status`, but its boot moved on.
        let boots = |node: NodeId| {
            Some(if node == NodeId(2) {
                BootId(2)
            } else {
                BootId(1)
            })
        };
        let restarted = restarted_nodes(rdb_api::host::BOOT, boots);
        assert_eq!(
            restarted,
            [NodeId(2)],
            "node 2 did not answer: its restart failed"
        );
        assert_eq!(
            unknown_line(true, Some(true), &restarted, Some("NOTE")),
            "status Unknown (not evidence of a lost write: it resolves once node 3, which did \
             not restart, can take it; NOTE)"
        );
    }

    /// W7-D3 (tester r12): after node 1's restart failed, the poller kept its last `ready`,
    /// because `node_status` leaves node 1 out and the poll printed nothing then. It now prints
    /// the stuck line once, naming the failed restart. `nodes` names a node left out, as
    /// stopped or as not answering, instead of dropping it (r11, r12). Unit; the live walk
    /// w12 (r9/walks) shows both on a real run.
    #[test]
    fn a_failed_owner_restart_says_not_ready_and_nodes_names_the_stopped_node() {
        let note = "the owner, node 1, stopped: its restart as boot 2 failed; the owner stays out \
                    until the folder is opened again";
        let mut seen = Seen::default();
        lines_ready(&mut seen);
        assert_eq!(
            stopped_owner_step(&mut seen, Some(note)),
            Some(format!(
                "not ready: writes not admitted: {note}; writes stay stopped for this run: to \
                 write again, quit and start rdb_dev again"
            ))
        );
        assert_eq!(
            stopped_owner_step(&mut seen, Some(note)),
            None,
            "printed once"
        );
        assert_eq!(
            missing_node_line(NodeId(1), Some(BootId(2)), true),
            "node=1 boot=2 stopped: its restart as boot 2 failed, so no process runs it"
        );
        assert_eq!(
            missing_node_line(NodeId(2), Some(BootId(1)), false),
            "node=2 boot=1 did not answer in time; try again"
        );
    }

    /// `seen` after a `ready` line, as the poller holds it before a failure.
    fn lines_ready(seen: &mut Seen) {
        assert_eq!(
            ready_step(
                seen,
                rdb_api::host::BOOT,
                &owner(None, true),
                None,
                &[],
                &[]
            ),
            Some("ready".to_owned())
        );
    }

    /// F-012 (tester walk 7): rdb_dev printed an admin error as `KIND (detail)` only, so a
    /// permanent store error and a transient one read alike. The line carries `retry=` and
    /// `no_mutation=` as a `put` error does, and says in words whether running it again helps.
    /// Unit.
    #[test]
    fn an_admin_error_says_whether_running_it_again_can_help() {
        let error = |retry, no_mutation| {
            let mut error = ApiError::new(
                rdb_core::contracts::errors::ErrorKind::Unavailable,
                "control store: list partitions/: x; nothing deleted",
            );
            error.retry = retry;
            error.no_mutation = no_mutation;
            error
        };
        assert_eq!(
            admin_error_line(NodeId(1), &error(RetryRule::BoundedJitter, true)),
            "err admin clear-grant 1: UNAVAILABLE retry=BoundedJitter no_mutation=true (control \
             store: list partitions/: x; nothing deleted); running it again can help"
        );
        assert_eq!(
            admin_error_line(NodeId(1), &error(RetryRule::NotWired, true)),
            "err admin clear-grant 1: UNAVAILABLE retry=NotWired no_mutation=true (control \
             store: list partitions/: x; nothing deleted); running it again will not help: it \
             fails the same way each time"
        );
        assert!(
            admin_error_line(NodeId(1), &error(RetryRule::QueryStatus, false)).ends_with(
                "no_mutation=false (control store: list partitions/: x; nothing deleted); \
                        run it again: it reads where the record stands before it deletes \
                        anything"
            )
        );
    }

    /// Re-review F-027: the words follow `retry` and `no_mutation` together, never `retry`
    /// alone. A permanent delete error is `NotWired` with `no_mutation=false`, and its detail
    /// says the delete may have applied and to run it again to read where it stands; "running
    /// it again will not help" then contradicted it. A rerun reads the record first, so it
    /// shows whether the delete applied; only a record still there fails the same way. Unit.
    #[test]
    fn an_admin_error_that_may_have_deleted_says_a_rerun_shows_whether_it_did() {
        let error = |retry| {
            let mut error = ApiError::new(
                rdb_core::contracts::errors::ErrorKind::Unavailable,
                "control store: delete grants/1 at revision 5: permission denied; the delete \
                 may have applied; run it again to read where it stands",
            );
            error.retry = retry;
            error.no_mutation = false;
            error
        };
        let permanent = admin_error_line(NodeId(1), &error(RetryRule::NotWired));
        assert_eq!(
            permanent,
            "err admin clear-grant 1: UNAVAILABLE retry=NotWired no_mutation=false (control \
             store: delete grants/1 at revision 5: permission denied; the delete may have \
             applied; run it again to read where it stands); run it again to see whether the \
             delete applied: it reads the record first, and only a record still there fails \
             the same way again"
        );
        let transient = admin_error_line(NodeId(1), &error(RetryRule::BoundedJitter));
        assert!(
            transient.ends_with(
                "; running it again can help, and shows whether the delete applied: it reads \
                 the record first"
            ),
            "{transient}"
        );
    }

    /// F-005, F-006: an open that fails tears the run down as a clean quit does, and without
    /// `--keep` leaves no directory. The voters' data goes under `--dir`, as `run` names it, so
    /// the row also proves the order: a store handle still open when the voters close keeps
    /// their RocksDB files, and on Windows `--dir` then cannot be removed.
    /// Integration (~2 s): three real rEtcd voters; the Db open is the injected failure.
    #[test]
    fn an_open_that_fails_exits_1_and_leaves_no_directory() {
        let _env = ENV
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let root = config_testkit::fs::temp_dir();
        let dir = root.path().join("run");
        let env_before = std::env::var_os("RETCD_TEST_DATA_DIR");
        let args = Args {
            dir: dir.clone(),
            log_dir: root.path().join("logs"),
            script: None,
            keep: false,
            hold: Vec::new(),
            put_timeout: None,
            dedup_cap: None,
            dedup_retention: None,
            history_keep: None,
            history_reclaim_max_sst_bytes: None,
            control: None,
            control_tls: None,
            requests: None,
            abort_after_commit: false,
            pause_before_sync: Vec::new(),
            nodes: std::collections::BTreeMap::new(),
            cert_dir: None,
            app: "admin".to_owned(),
            partitions: None,
            help: false,
        };
        let voters_under_dir = AtomicBool::new(false);
        let code = run(&args, |config, _, _| {
            voters_under_dir.store(holds_voters(&config.dir), Ordering::Relaxed);
            async { Err(OpenError::Node("node 2: injected".to_owned())) }
        });
        assert_eq!(code, ExitCode::from(1), "a failed open exits 1");
        assert!(
            voters_under_dir.load(Ordering::Relaxed),
            "the voters' data was not under {}",
            dir.display()
        );
        // Found by W1: a row that leaves this changed nests every later row's
        // folders one level deeper, and the fifth level passed MAX_PATH inside RocksDB.
        assert_eq!(
            std::env::var_os("RETCD_TEST_DATA_DIR"),
            env_before,
            "the row left RETCD_TEST_DATA_DIR changed"
        );
        assert!(
            !dir.exists(),
            "the failed open left {} behind",
            dir.display()
        );
    }

    /// D1 (S1 dev walk, fbf2b95): `txn --deadline-ms 0 a=5` was refused, `retry 4
    /// --deadline-ms 2000` published it at seq 3, and a plain `retry 4` then resent the
    /// deadline-0 request it was first sent with. Check 2 refused that before the dedup replay,
    /// so the retry answered DEADLINE_BEFORE_ADMISSION, not seq 3. The next retry sends what
    /// was sent last, whether that send was answered (D1's own path) or refused. Unit.
    #[test]
    fn the_next_retry_resends_the_deadline_the_last_retry_was_sent_with() {
        use rdb_core::contracts::ids::{ClientId, RequestIdentity, TenantId};
        let request = |remaining_millis| TxnRequest {
            api_version: rdb_core::contracts::version::API_VERSION,
            identity: RequestIdentity {
                tenant: TenantId(1),
                client: ClientId(1),
                request: RequestId(4),
            },
            affinity: AffinityId(1),
            expected_generation: Some(Generation(1)),
            remaining_millis,
            conditions: Vec::new(),
            mutations: Vec::new(),
            acked_below: None,
            pinned: Vec::new(),
        };
        let mut sent = Sent::default();
        sent.record(Some(request(0)), Kind::Txn);
        let deadline = |sent: &Sent| sent.pick(&["4"]).expect("request 4").0.remaining_millis;
        // D1: `retry 4 --deadline-ms 2000` published at seq 3.
        sent.resent(&Ok(rdb_api::PutOk {
            request: RequestId(4),
            partition: rdb_api::PartitionId(1),
            generation: Generation(1),
            owner_epoch: rdb_core::contracts::ids::OwnerEpoch(1),
            seq: rdb_core::contracts::ids::Seq(3),
            outcome: rdb_core::contracts::txn::Outcome::Published,
            durability: rdb_core::contracts::txn::Durability::BufferedOnTwo,
            sent: Box::new(request(2_000)),
        }));
        assert_eq!(
            deadline(&sent),
            2_000,
            "the answered retry's deadline is kept"
        );
        assert_eq!(sent.pick(&[]).expect("latest").0.remaining_millis, 2_000);
        // A refusal hands the request it sent back; that is the next retry's too.
        sent.resent(&Err(PutError {
            error: rdb_api::ApiError::invalid("refused after it was sent"),
            request: Some(Box::new(request(1_500))),
        }));
        assert_eq!(
            deadline(&sent),
            1_500,
            "the refused retry's deadline is kept"
        );
    }

    /// PR #36 F-002: `txn --deadline-ms 0 a=1` (request 1), `txn b=1` (request 2), then `retry 1
    /// --deadline-ms 30001`. The deadline is past `MAX_TXN_DEADLINE`, so nothing was sent, but
    /// the request it handed back made request 1 the latest, and a bare `retry` resent it, not
    /// request 2. A retry that sends still makes its request the latest. Unit.
    #[test]
    fn a_retry_refused_before_sending_leaves_the_latest_request_alone() {
        use rdb_core::contracts::ids::{ClientId, RequestIdentity, TenantId};
        let request = |id, remaining_millis| TxnRequest {
            api_version: rdb_core::contracts::version::API_VERSION,
            identity: RequestIdentity {
                tenant: TenantId(1),
                client: ClientId(1),
                request: RequestId(id),
            },
            affinity: AffinityId(1),
            expected_generation: Some(Generation(1)),
            remaining_millis,
            conditions: Vec::new(),
            mutations: Vec::new(),
            acked_below: None,
            pinned: Vec::new(),
        };
        let mut sent = Sent::default();
        sent.record(Some(request(1, 0)), Kind::Txn);
        sent.record(Some(request(2, 2_000)), Kind::Txn);
        let latest = |sent: &Sent| sent.pick(&[]).expect("latest").0.identity.request;
        let over = rdb_api::MAX_TXN_DEADLINE + Duration::from_millis(1);
        sent.resent_within(
            over,
            &Err(PutError {
                error: rdb_api::ApiError::invalid("past the maximum; nothing was sent"),
                request: Some(Box::new(request(1, 0))),
            }),
        );
        assert_eq!(latest(&sent), RequestId(2), "nothing was sent");
        // At the maximum it is sent: the refusal's request is the next retry's.
        sent.resent_within(
            rdb_api::MAX_TXN_DEADLINE,
            &Err(PutError {
                error: rdb_api::ApiError::invalid("refused after it was sent"),
                request: Some(Box::new(request(1, 30_000))),
            }),
        );
        assert_eq!(
            latest(&sent),
            RequestId(1),
            "a retry that sends is the latest"
        );
        assert_eq!(
            sent.pick(&["1"]).expect("request 1").0.remaining_millis,
            30_000
        );
    }

    /// The tester's PC-2: `--dedup-cap 65537` started three rEtcd voters, then the open refused
    /// the cap. The cap is checked first now, so a refused cap starts nothing and exits 1. With
    /// `--keep`, voters that had started would leave their data under `--dir`. Unit when green
    /// (~10 ms); its red run started the voters (~2 s).
    #[test]
    fn a_refused_dedup_cap_exits_1_before_any_voter_starts() {
        let _env = ENV
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let root = config_testkit::fs::temp_dir();
        let dir = root.path().join("run");
        let args = Args {
            dir: dir.clone(),
            log_dir: root.path().join("logs"),
            script: None,
            keep: true,
            hold: Vec::new(),
            put_timeout: None,
            dedup_cap: Some(65_537),
            dedup_retention: None,
            history_keep: None,
            history_reclaim_max_sst_bytes: None,
            control: None,
            control_tls: None,
            requests: None,
            abort_after_commit: false,
            pause_before_sync: Vec::new(),
            nodes: std::collections::BTreeMap::new(),
            cert_dir: None,
            app: "admin".to_owned(),
            partitions: None,
            help: false,
        };
        let opened = AtomicBool::new(false);
        let code = run(&args, |_, _, _| {
            opened.store(true, Ordering::Relaxed);
            async { Err(OpenError::Node("never reached".to_owned())) }
        });
        assert_eq!(code, ExitCode::from(1), "a refused cap exits 1");
        assert!(!opened.load(Ordering::Relaxed), "the open was never tried");
        assert!(
            !dir.join("control").exists(),
            "no voter started: {} exists",
            dir.join("control").display()
        );
    }

    /// S1 ruling A5 (guard G16): an op is `[<group>:]<object>=<value>[@<version>]`. The object
    /// ends at the first `=`, a group is only a leading `digits:`, and a version only a
    /// trailing `@digits`; anything else stays in the object or the value. Unit (~1 ms).
    #[test]
    fn a_txn_op_reads_a_group_and_a_version_only_where_the_grammar_puts_them() {
        let op = |group, object: &str, value: &str, if_version| TxnOp {
            group,
            object: object.to_owned(),
            value: value.to_owned(),
            if_version,
        };
        let default = Duration::from_millis(7);
        let (deadline, ops) = parse_txn(
            &["2:a=1@3", "a=x=y", "k:v=1", "a=b@c", "1x:a=1", "a=@1"],
            default,
        )
        .expect("all parse");
        assert_eq!(deadline, default);
        assert_eq!(
            ops,
            [
                op(2, "a", "1", Some(3)),
                op(1, "a", "x=y", None),
                op(1, "k:v", "1", None),
                op(1, "a", "b@c", None),
                op(1, "1x:a", "1", None),
                op(1, "a", "", Some(1)),
            ]
        );
        let (deadline, _) = parse_txn(&["--deadline-ms", "0", "a=1"], default).expect("deadline");
        assert_eq!(deadline, Duration::ZERO);
        assert!(parse_txn(&["a"], default).is_err(), "no `=`");
        assert!(
            parse_txn(&["99999999999999999999:a=1"], default).is_err(),
            "group too large"
        );
        assert!(
            parse_txn(&["--deadline-ms", "x", "a=1"], default).is_err(),
            "bad deadline"
        );
    }

    /// S1 ruling A7, guard G10: `retry <id> --payload` re-puts the object and condition of a
    /// put. A txn has no single object, so it is refused with a usage line. Unit (~1 ms).
    /// A-R195a: the put is one sent under an app id (`put --as`); a Db-numbered one is
    /// `retry_payload_under_a_db_numbered_id_says_to_put_as`'s.
    #[test]
    fn retry_payload_re_puts_a_put_and_refuses_a_txn() {
        let put = Kind::Put {
            object: b"a".to_vec(),
            if_version: Some(3),
        };
        let app = rdb_api::app_request_id(4).expect("an app id");
        assert_eq!(payload_put(put, app), Ok((b"a".to_vec(), Some(3))));
        let refused = payload_put(Kind::Txn, RequestId(5)).expect_err("a txn has no one object");
        assert!(refused.ends_with("request 5 was a txn"), "{refused}");
    }

    /// A-R195a: `retry <id> --payload` sends the put again with `put_as`, and `put_as` refuses
    /// an id this Db numbered itself (A-R195). So rdb_dev refuses it first, plainly, naming the
    /// next step, instead of passing on the API's `app_request_id` advice. Unit.
    #[test]
    fn retry_payload_under_a_db_numbered_id_says_to_put_as() {
        let put = Kind::Put {
            object: b"a".to_vec(),
            if_version: None,
        };
        let refused = payload_put(put, RequestId(4)).expect_err("a Db-numbered put");
        assert!(
            refused.contains("request 4")
                && refused.contains("put --as <n> <object> <value>")
                && refused.contains("nothing was sent"),
            "{refused}"
        );
        // The walk's first build printed this over three lines (an escaped `\n` in the source).
        assert!(
            !refused.contains('\n'),
            "one line, as the REPL prints it: {refused:?}"
        );
    }

    /// A-R195a: `put --as <n>` sends under `app_request_id(n)`; a number that is not one, or is
    /// 2^63 or more, is refused before anything is sent. Unit.
    #[test]
    fn put_as_takes_the_app_s_number_and_refuses_one_out_of_range() {
        assert_eq!(
            parse_app_id("7"),
            Ok(rdb_api::app_request_id(7).expect("7"))
        );
        for bad in ["x", "-1", "9223372036854775808"] {
            let refused = parse_app_id(bad).expect_err(bad);
            assert!(refused.starts_with("put --as N:"), "{bad}: {refused}");
        }
    }

    /// F-007: a script PowerShell 5.1 wrote as UTF-16LE is an input error, not the end of the
    /// input, so the run says so and exits 2 instead of running nothing and exiting 0. Unit.
    #[test]
    fn an_unreadable_line_is_an_input_error_not_the_end_of_input() {
        let utf16le: Vec<u8> = [0xFF, 0xFE]
            .into_iter()
            .chain(
                "put a 1\r\nquit\r\n"
                    .encode_utf16()
                    .flat_map(u16::to_le_bytes),
            )
            .collect();
        let first = std::io::BufRead::lines(std::io::Cursor::new(utf16le))
            .next()
            .expect("one line");
        let error = command(first).expect_err("a UTF-16LE line is not a command");
        assert!(error.starts_with("input: "), "{error}");
        assert_eq!(command(Ok("  # a comment".to_owned())), Ok(None));
        assert_eq!(
            command(Ok("put a 1 # set a".to_owned())),
            Ok(Some("put a 1".to_owned()))
        );
    }

    /// Review F3 (A-R133): a `#` inside a `"..."` string is kept, even at the start of a word;
    /// a `\"` does not end the string; and a `#` word after the string is still a comment. At
    /// 2cc5b24 the first two lines were cut at their `#`. Unit.
    #[test]
    fn a_hash_inside_a_json_string_is_kept_and_one_after_it_is_a_comment() {
        let command = |line: &str| command(Ok(line.to_owned()));
        let kept = |line: &str| Ok(Some(line.to_owned()));
        let spaced = r##"doc d --absent --json {"m":"hello #world"}"##;
        assert_eq!(command(spaced), kept(spaced), "a spaced # in a string");
        let escaped = r##"doc d --absent --json {"m":"say \" #hi"}"##;
        assert_eq!(
            command(escaped),
            kept(escaped),
            "a # after an escaped quote"
        );
        assert_eq!(
            command(r##"doc d --absent --json {"m":"a #b"}  # a real comment"##),
            kept(r##"doc d --absent --json {"m":"a #b"}"##),
            "a trailing comment"
        );
    }

    /// S4-1 1j, guard 6 (A-2): a `#` starts a comment only at the start of a word, so one
    /// inside a JSON value is kept, and the value is read from the raw line with its quotes
    /// (R1). Mutant m6 (cut at any `#`) fails the first assertion. Unit.
    #[test]
    fn a_hash_inside_a_word_is_kept_and_json_is_read_from_the_raw_line() {
        assert_eq!(
            command(Ok(
                r##"doc t --absent --json {"tag":"#1"}   # a comment"##.to_owned()
            )),
            Ok(Some(r##"doc t --absent --json {"tag":"#1"}"##.to_owned()))
        );
        assert_eq!(command(Ok("#only a comment".to_owned())), Ok(None));
        let (object, expect, change) =
            parse_change(r#"doc d --expect 2 incr /n 5 set /tags/1 "b""#).expect("a doc line");
        let path = |text| Path::parse(text).expect("a path");
        assert_eq!(
            (object.as_str(), expect, change),
            (
                "d",
                Some(Expected::Version(2)),
                Change::Doc(Delta(vec![
                    Op::Increment(path("/n"), Int::from(5_u64)),
                    Op::Set(path("/tags/1"), Value::Text("b".to_owned())),
                ]))
            ),
            "the quotes around \"b\" survive: it is text, not a bare word"
        );
        let refused =
            parse_change(r#"doc d set /a "a"x"#).expect_err("\"a\"x is not one JSON value");
        assert!(refused.contains("not at a space"), "{refused}");
    }

    /// S4-1 1s (A-5): `retry <R> --payload` refuses a value write; it is resent unchanged or not
    /// at all. Unit.
    #[test]
    fn retry_payload_refuses_a_value_write() {
        let refused =
            payload_put(Kind::Value, RequestId(5)).expect_err("a value write takes no payload");
        assert!(refused.contains("request 5 was a value write"), "{refused}");
    }

    /// A-R121: at key position only, `{"$bytes":"<hex>"}` is a byte-string key, the form a
    /// read prints. Bad hex is refused; `$$bytes` is no escape there, so it stays a map, which
    /// the owner refuses as a key. It fails if `Words::key` is `Words::json`. Unit.
    #[test]
    fn a_bytes_key_is_entered_as_a_read_prints_it() {
        let (_, _, change) =
            parse_change(r#"map m --absent put {"$bytes":"00ff"} 1"#).expect("a map line");
        assert_eq!(
            change,
            Change::Map(vec![ElemOp::Put(
                Value::Bytes(vec![0x00, 0xff]),
                Value::Integer(Int::from(1_u64))
            )])
        );
        let (_, look) = parse_members(r#"members m --after {"$bytes":"00"}"#).expect("a page");
        assert_eq!(
            look,
            Look::Members {
                after: Some(Value::Bytes(vec![0x00])),
                limit: DEFAULT_LIMIT
            }
        );
        let refused = parse_change(r#"set s add {"$bytes":"zz"}"#).expect_err("zz is not hex");
        assert!(refused.contains("is not hex"), "{refused}");
        // P3-2 (A-R124c): a `$bytes` that is not a string names the form it expects.
        let refused = parse_change(r#"set s add {"$bytes":1}"#).expect_err("1 is not hex text");
        assert!(
            refused.contains(r#"$bytes needs a hex string, as {"$bytes":"00ff"}"#),
            "{refused}"
        );
        let (_, _, escaped) = parse_change(r#"set s add {"$$bytes":"00"}"#).expect("a set line");
        assert!(
            matches!(&escaped, Change::Set(ops) if matches!(ops[..], [ElemOp::Add(Value::Map(_))])),
            "{escaped:?}"
        );
    }

    /// D5 (tester S1-8 at 066ab6e, ADR-0013, A-R154): `repl_command` logged the whole typed
    /// line, so 27 lines of one walk carried key and value text. Every command of the grammar
    /// is fed with keys, values, map keys and paths that all start `zq`, a pair this row's name
    /// and module do not contain: no line of the test's log may hold `zq`. Each command still
    /// logs one `repl_command` line with its verb, and a command that names an object logs it
    /// as `key_hex`. Unit (~10 ms).
    #[config_log::retcd_test]
    fn d5_a_typed_line_logs_its_verb_and_key_hex_never_its_text() {
        const METHOD: &str = "d5_a_typed_line_logs_its_verb_and_key_hex_never_its_text";
        let typed = [
            ("put zqk1 zqv1", "put", Some("zqk1")),
            ("put --as 7 zqk18 zqv18", "put --as", Some("zqk18")),
            ("put& zqk2 zqv2 --if-version 3", "put&", Some("zqk2")),
            ("txn zqk3=zqv3 2:zqk4=zqv4@1", "txn", None),
            (
                r#"doc zqk5 --absent set /zqpath "zqv5""#,
                "doc",
                Some("zqk5"),
            ),
            (r#"map zqk6 put "zqmember" "zqv6""#, "map", Some("zqk6")),
            (r#"members zqk7 --after "zqafter""#, "members", Some("zqk7")),
            ("get zqk8", "get", Some("zqk8")),
            ("read zqk9 --offset 0 --len 1", "read", Some("zqk9")),
            (
                "blob upload zqk10 --upload 000102030405060708090a0b0c0d0e0f --chunk-size 4 zqv10",
                "blob upload",
                Some("zqk10"),
            ),
            (
                r#"admin damage zqk11 --element "zqelem""#,
                "admin damage",
                Some("zqk11"),
            ),
            ("retry --payload zqv12", "retry", None),
            ("zqunknown zqk14", "unknown", None),
            (r#"put "zqk15 spaced" zqv15"#, "put", Some("zqk15 spaced")),
            (r#"put "zqk16unterminated zqv16"#, "put", None),
            ("status 4", "status", None),
            ("wait ready 60", "wait ready", None),
            // ADR-0013: a key logs its first 32 bytes only.
            (
                "get zqk17-6789012345678901234567890123456789",
                "get",
                Some("zqk17-6789012345678901234567890123456789"),
            ),
        ];
        for (line, _, _) in typed {
            log_command(line);
        }
        let lines = config_testkit::logs::lines_for_current_test(module_path!(), METHOD);
        let leaked: Vec<String> = lines
            .iter()
            .map(ToString::to_string)
            .filter(|text| text.contains("zq"))
            .collect();
        assert!(leaked.is_empty(), "key or value text logged: {leaked:#?}");
        let logged: Vec<_> = lines
            .iter()
            .filter(|line| line["@m"] == "repl_command")
            .collect();
        assert_eq!(
            logged.len(),
            typed.len(),
            "one repl_command line per command"
        );
        for (line, (typed, verb, key)) in logged.iter().zip(typed) {
            assert_eq!(line["verb"], verb, "{typed}");
            let key_hex = key.map(|key| hex::encode(&key.as_bytes()[..key.len().min(32)]));
            assert_eq!(line["key_hex"].as_str(), key_hex.as_deref(), "{typed}");
        }
    }

    /// Tester paper cut (S1-8 at 066ab6e): `retry` with nothing sent printed a `usage:` line
    /// and the run exited 1, as if the line were mistyped. Each way of having nothing to send
    /// is a plain `nothing to retry` answer, and a request id this run never sent points at
    /// `--requests F`. A recorded request is not nothing. Unit.
    #[test]
    fn retry_with_nothing_sent_says_so_plainly_and_names_requests_for_an_old_request() {
        use rdb_core::contracts::ids::{ClientId, RequestIdentity, TenantId};
        let mut sent = Sent::default();
        for rest in [&[][..], &["--deadline-ms", "100"], &["--payload", "v"]] {
            let said = sent.nothing_to_retry(rest).expect("nothing was sent");
            assert!(said.starts_with("nothing to retry: "), "{said}");
        }
        sent.record(None, Kind::Txn);
        let said = sent.nothing_to_retry(&[]).expect("the latest sent nothing");
        assert!(said.starts_with("nothing to retry: "), "{said}");
        for rest in [&["7"][..], &["--id", "7"], &["7", "--deadline-ms", "100"]] {
            let said = sent
                .nothing_to_retry(rest)
                .expect("request 7 was never sent");
            assert!(said.contains("--requests F, then retry 7"), "{said}");
        }
        let request = TxnRequest {
            api_version: rdb_core::contracts::version::API_VERSION,
            identity: RequestIdentity {
                tenant: TenantId(1),
                client: ClientId(1),
                request: RequestId(7),
            },
            affinity: AffinityId(1),
            expected_generation: Some(Generation(1)),
            remaining_millis: 0,
            conditions: Vec::new(),
            mutations: Vec::new(),
            acked_below: None,
            pinned: Vec::new(),
        };
        sent.record(Some(request), Kind::Txn);
        assert_eq!(sent.nothing_to_retry(&[]), None);
        assert_eq!(sent.nothing_to_retry(&["--id", "7"]), None);
        // Not a retry of a recorded request: `pick` answers these, with a usage line.
        assert_eq!(sent.nothing_to_retry(&["x"]), None);
    }

    /// Tester S1-4 (A-R171): a same-id resend after a reopen must send the request unchanged,
    /// and a fresh compile cannot: it reads the object's moved version, so the walk at 57da754
    /// answered `REQUEST_ID_REUSE` to the same object and value. `--requests F` carries each
    /// recorded request to a later run: that run adopts request 7 from F with the same digest,
    /// the last line for an id wins, and an id F lacks is a plain `nothing to retry`. A damaged
    /// line is the next row's. Unit (~5 ms, one temp file).
    #[test]
    fn a_later_run_adopts_an_earlier_runs_request_from_requests_file_unchanged() {
        use rdb_core::contracts::ids::{ClientId, RequestIdentity, TenantId};
        use rdb_core::contracts::txn::Mutation;
        let request = |id, value: &'static [u8]| TxnRequest {
            api_version: rdb_core::contracts::version::API_VERSION,
            identity: RequestIdentity {
                tenant: TenantId(1),
                client: ClientId(1),
                request: RequestId(id),
            },
            affinity: AffinityId(1),
            expected_generation: Some(Generation(1)),
            remaining_millis: 5_000,
            conditions: Vec::new(),
            mutations: vec![Mutation::Put {
                key: Bytes::from_static(b"k"),
                value: Bytes::from_static(value),
                expected_version: None,
            }],
            acked_below: None,
            pinned: Vec::new(),
        };
        let root = {
            let _env = ENV
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            config_testkit::fs::temp_dir()
        };
        let path = root.path().join("requests.json");
        let mut first = Sent {
            file: Some(path.clone()),
            ..Sent::default()
        };
        first.record(Some(request(6, b"six")), Kind::Txn);
        first.record(Some(request(7, b"old")), Kind::Txn);
        first.record(Some(request(7, b"new")), Kind::Value);
        first.record(None, Kind::Txn);

        let mut later = Sent {
            file: Some(path.clone()),
            ..Sent::default()
        };
        assert_eq!(later.adopt(&["7"]), Ok(Vec::new()));
        assert_eq!(later.nothing_to_retry(&["--id", "7"]), None);
        let (adopted, kind) = later.pick(&["7"]).expect("request 7 adopted");
        assert_eq!(
            adopted.request_digest(),
            request(7, b"new").request_digest(),
            "the last line for 7 is resent unchanged"
        );
        assert!(matches!(kind, Kind::Value), "{kind:?}");
        assert_eq!(later.adopt(&["9"]), Ok(Vec::new()));
        let said = later.nothing_to_retry(&["9"]).expect("F holds no 9");
        assert!(said.ends_with("holds no request 9"), "{said}");
    }

    /// Tester k214 (A-R189). A damaged line in `--requests F` blocked every retry, and a failed
    /// append to F printed `err` yet exited 0. Now a line that does not read is skipped with a
    /// warning that names its line, never its text, and the other ids still retry; a last line
    /// a kill cut short is said as such, once per run. A failed append makes the run exit 1. Unit
    /// (~5 ms).
    #[test]
    fn a_damaged_or_torn_line_in_requests_file_is_skipped_and_a_failed_append_exits_1() {
        use rdb_core::contracts::ids::{ClientId, RequestIdentity, TenantId};
        use rdb_core::contracts::txn::Mutation;
        let request = |id, value: &'static [u8]| TxnRequest {
            api_version: rdb_core::contracts::version::API_VERSION,
            identity: RequestIdentity {
                tenant: TenantId(1),
                client: ClientId(1),
                request: RequestId(id),
            },
            affinity: AffinityId(1),
            expected_generation: Some(Generation(1)),
            remaining_millis: 5_000,
            conditions: Vec::new(),
            mutations: vec![Mutation::Put {
                key: Bytes::from_static(b"zqkey"),
                value: Bytes::from_static(value),
                expected_version: None,
            }],
            acked_below: None,
            pinned: Vec::new(),
        };
        let root = {
            let _env = ENV
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            config_testkit::fs::temp_dir()
        };
        let path = root.path().join("requests.json");
        let line = |id, value| {
            serde_json::to_string(&(request(id, value), Kind::Txn)).expect("a request line")
        };
        let torn = line(8, b"zqeight");
        let text = format!(
            "{}\n[\"zqsecret\"\n{}\n{}",
            line(6, b"zqsix"),
            line(7, b"zqseven"),
            &torn[..torn.len() / 2]
        );
        std::fs::write(&path, text).expect("write F");
        let mut later = Sent {
            file: Some(path.clone()),
            ..Sent::default()
        };
        let warnings = later
            .adopt(&["7"])
            .expect("a bad line does not block a retry");
        assert_eq!(warnings.len(), 2, "{warnings:?}");
        assert!(
            warnings[0].contains(" line 2: not a saved request"),
            "{warnings:?}"
        );
        assert!(warnings[0].ends_with("; skipped"), "{warnings:?}");
        assert!(warnings[1].contains(" line 4: cut short"), "{warnings:?}");
        assert!(warnings.iter().all(|w| !w.contains("zq")), "{warnings:?}");
        let (adopted, _) = later.pick(&["7"]).expect("request 7 adopted past line 2");
        assert_eq!(
            adopted.request_digest(),
            request(7, b"zqseven").request_digest()
        );
        // Tester w360c: each retry re-read F and printed the same warnings again. Once per run.
        assert_eq!(
            later.adopt(&["6"]),
            Ok(Vec::new()),
            "6 too, warned once per run"
        );
        assert!(later.pick(&["6"]).is_ok());
        assert_eq!(exit_code(false, &later), ExitCode::SUCCESS);

        // F ends in a torn line: this run's next save starts a line of its own, so a later run
        // still retries it (an append glued onto the torn tail would lose it).
        later.record(Some(request(9, b"zqnine")), Kind::Txn);
        let mut after = Sent {
            file: Some(path.clone()),
            ..Sent::default()
        };
        after.adopt(&["9"]).expect("F reads");
        assert!(
            after.pick(&["9"]).is_ok(),
            "request 9 saved after a torn line"
        );

        // F is a folder: the append fails, and the run exits 1 though every line was fine.
        let mut unwritable = Sent {
            file: Some(root.path().to_path_buf()),
            ..Sent::default()
        };
        unwritable.record(Some(request(9, b"nine")), Kind::Txn);
        assert_eq!(exit_code(false, &unwritable), ExitCode::from(1));
        assert_eq!(exit_code(true, &later), ExitCode::from(1));
    }
    /// Tester S1-9 paper cut (k151): on a reopen whose heal failed, `wait ready 30` sat out
    /// all 30 s and printed a bare timeout, though the open could never become ready. `wait
    /// ready` and `wait recovered` end as soon as the heal has failed, and say so with the heal's
    /// error: node 1 recovers only from the plan a heal hands it. A heal still running is
    /// waited on. A stopped wait is an error, so the run exits 1 (A-R191). Unit (~150 ms).
    #[test]
    fn a_wait_ends_at_once_with_the_heal_error_when_the_heal_failed() {
        use rdb_api::db::{HealState, ReadyError};
        let progress = Progress::default();
        let started = Instant::now();
        let recovered = wait_recovered(&progress, Duration::from_secs(2), || {
            HealState::Failed(admin::HealError::NodeStopped { node: NodeId(1) })
        })
        .expect_err("a failed heal is a failed wait: exit 1 (A-R191)");
        assert!(
            started.elapsed() < Duration::from_millis(500),
            "waited {:?}: {recovered}",
            started.elapsed()
        );
        // `wait ready` asks Db::wait_ready, which ends at once on a failed heal itself.
        let ready = wait_ready_line(
            &progress,
            Duration::from_secs(2),
            WAIT_PROGRESS_EVERY,
            |_| {
                Err(ReadyError::Heal(admin::HealError::NodeStopped {
                    node: NodeId(1),
                }))
            },
            |_| (),
        )
        .expect_err("a failed heal is a failed wait: exit 1 (A-R191)");
        for (what, line) in [("recovered", recovered), ("ready", ready)] {
            assert_eq!(
                line,
                format!(
                    "stopped waiting for {what}: the reopen's heal failed: node 1 stopped \
                     before the heal reached it; this open will not become ready"
                )
            );
        }
        let line = wait_recovered(&progress, Duration::from_millis(100), || HealState::Running)
            .expect("a timeout is said, as before");
        assert_eq!(line, "timeout waiting for recovered after 0s");
    }

    /// G4 follow-up (stress run at edd664e, `g4/n2.out`): the poller printed `ready` before
    /// `wait ready`'s own `reached ready`, when it saw writes admitted before the wait returned.
    /// While the wait runs the poller holds back a bare `ready`; after it, the wait's line is
    /// what was printed. A wait that times out leaves `ready` to the poller. Unit.
    #[test]
    fn the_poller_never_says_ready_before_wait_ready_does() {
        use rdb_api::db::ReadyError;
        let progress = Progress::default();
        let mut polled = Vec::new();
        let line = wait_ready_line(
            &progress,
            Duration::from_secs(1),
            WAIT_PROGRESS_EVERY,
            |_| {
                // The poller, mid-wait, sees writes admitted.
                polled.push(step_line(&mut progress.inner.lock().unwrap(), true, None));
                Ok(())
            },
            |_| (),
        )
        .expect("ready");
        assert_eq!(polled, vec![None], "the poller held back its `ready`");
        assert!(line.starts_with("reached ready in "), "{line}");
        let mut seen = progress.inner.lock().unwrap();
        assert!(!seen.awaiting_ready);
        assert_eq!(
            step_line(&mut seen, true, None),
            None,
            "said once, by the wait"
        );
        assert_eq!(
            step_line(&mut seen, true, Some("why".to_owned())).as_deref(),
            Some("ready for now; why"),
            "a reason is still the poller's to say"
        );
        drop(seen);

        let progress = Progress::default();
        let line = wait_ready_line(
            &progress,
            Duration::from_millis(10),
            WAIT_PROGRESS_EVERY,
            |_| {
                Err(ReadyError::TimedOut {
                    within_ms: 10,
                    owner: NodeId(1),
                    phase: "Discovering".to_owned(),
                })
            },
            |_| (),
        )
        .expect("a timeout is said");
        assert!(line.starts_with("timeout waiting for ready"), "{line}");
        assert_eq!(
            step_line(&mut progress.inner.lock().unwrap(), true, None).as_deref(),
            Some("ready"),
            "after a timeout, ready is the poller's to say"
        );
    }

    /// Tester D8 (aa3b82e): from a folder's second open on, the request floor `(n-1)<<40` puts
    /// every write the app sends above `DAMAGE_REQUEST_BASE`, and the waits-on line called the
    /// app's own put "an admin damage write" and hid its id. The label now goes by origin: only
    /// an id `admin damage` or `damage-chunk` issued is a damage write. Unit.
    #[test]
    fn a_waits_on_line_names_a_second_opens_put_by_its_id_and_only_a_damage_id_as_damage() {
        let waiting = |request: RequestId| {
            let mut node = owner(None, false);
            node.in_flight = Some(request);
            node.waits_on = Some(rdb_core::contracts::ids::Seq(6));
            node
        };
        let second_open = RequestId((1 << 40) + 1);
        let line = waits_on_line(&waiting(second_open), &HELD, &[]).expect("a waits-on line");
        assert!(
            line.starts_with("partition 1 waits on request 1099511627777's outcome (seq 6),"),
            "{line}"
        );
        let damage = damage_request();
        let line = waits_on_line(&waiting(damage), &HELD, &[]).expect("a waits-on line");
        assert!(
            line.starts_with("partition 1 waits on an admin damage write's outcome (seq 6),"),
            "{line}"
        );
    }

    /// Tester d8b/d8c (A-R191 2): every run issued damage ids from the same `1<<32`, so a
    /// later run's first `admin damage` reused an id the dedup index still held under the
    /// damage client, and was refused `GENERATION_CHANGED` with the earlier run's generation.
    /// Runs started a millisecond apart now issue from ranges that never meet. Unit.
    #[test]
    fn damage_ids_of_two_runs_a_millisecond_apart_never_meet() {
        let at = 1_761_000_000_000;
        let (first, next) = (damage_start(at), damage_start(at + 1));
        assert!(
            next >= first + DAMAGE_IDS_PER_MILLI,
            "run 2 starts at {next}, inside run 1's ids from {first}"
        );
        assert!(first > DAMAGE_REQUEST_BASE, "{first}");
        let issued = damage_request();
        assert!(is_damage_request(issued), "{issued:?}");
        assert!(!is_damage_request(RequestId(issued.0 + (1 << 20))));
    }

    /// Lead, on the G walk at 315ec20: a put on node 2 printed `err UNAVAILABLE ...` and the run
    /// exited 0. A data command answered with an error now makes the run exit 1, and the run
    /// still goes on to the next line. Four runs: a refused put, a refused `put&` that answers
    /// after the last line (read once the scope has joined it), a `get` of a map (a read
    /// error), and a clean put and get, which exits 0. Cut: drop `bad |= !app_put_line(..)`
    /// back to a bare call and the first run exits 0; drop the `bg_failed` check in `run` and
    /// the second does; drop `get`'s `bad |= answer.is_err()` and the third does. Integration
    /// (~8 s): three real rEtcd voters per run.
    #[config_log::retcd_test]
    fn a_data_command_answered_with_an_error_makes_the_run_exit_1() {
        let _env = ENV
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let root = config_testkit::fs::temp_dir();
        for (name, script, want) in [
            (
                "put",
                "wait ready 60\nput zqe1 v --if-version 9\nput zqe2 v\n",
                ExitCode::from(1),
            ),
            (
                "bg",
                "wait ready 60\nput& zqe3 v --if-version 9\n",
                ExitCode::from(1),
            ),
            (
                "get",
                "wait ready 60\nmap zqe5 put \"k\" \"v\"\nget zqe5\n",
                ExitCode::from(1),
            ),
            (
                "clean",
                "wait ready 60\nput zqe4 v\nget zqe4\n",
                ExitCode::SUCCESS,
            ),
        ] {
            let path = root.path().join(format!("{name}.txt"));
            std::fs::write(&path, script).expect("write the script");
            let args = Args {
                dir: root.path().join(name),
                log_dir: root.path().join(format!("{name}-logs")),
                script: Some(path),
                ..parse(std::iter::empty()).expect("defaults")
            };
            assert_eq!(run(&args, Db::open), want, "{name}: {script}");
        }
    }

    /// A-R268: one rule for the whole tool. Any command answered with an `err` line makes the
    /// run exit 1, and the run goes on. Four runs: `admin damage` of an object never written,
    /// `control lifecycle` of a partition that has no record, `admin status` while the store's
    /// lists fail, and the same reads answered cleanly, which exits 0. `node restart`, the
    /// other `control` verbs and `admin clear-grant` say their answer through the same
    /// [`answer`]. Cut: drop `admin status`'s `bad |=` and the third run exits 0. Integration
    /// (~8 s): three real rEtcd voters per run.
    #[config_log::retcd_test]
    fn any_command_answered_with_an_error_makes_the_run_exit_1() {
        let _env = ENV
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let root = config_testkit::fs::temp_dir();
        for (name, script, want) in [
            (
                "damage",
                "wait ready 60\nadmin damage zqn1\nput zqn2 v\n",
                ExitCode::from(1),
            ),
            (
                "control",
                "wait ready 60\ncontrol lifecycle 9 fencing\ncontrol voters\n",
                ExitCode::from(1),
            ),
            (
                "status",
                "wait ready 60\ncontrol fail list unavailable\nadmin status\n",
                ExitCode::from(1),
            ),
            (
                "clean",
                "wait ready 60\ncontrol\ncontrol voters\nadmin status\n",
                ExitCode::SUCCESS,
            ),
        ] {
            let path = root.path().join(format!("{name}.txt"));
            std::fs::write(&path, script).expect("write the script");
            let args = Args {
                dir: root.path().join(name),
                log_dir: root.path().join(format!("{name}-logs")),
                script: Some(path),
                ..parse(std::iter::empty()).expect("defaults")
            };
            assert_eq!(run(&args, Db::open), want, "{name}: {script}");
        }
    }

    /// #177: `admin ack-possible-loss` reaches `Db::ack_possible_loss`. With no record
    /// standing the ack is `Ok`, the run exits 0, and the node's answer is logged
    /// (`db_possible_loss_acked`, saying nothing was there to clear). A partition other than 1,
    /// or no `--generation`, is a usage error and the run exits 1, with no ack sent. The
    /// record's own life is `db::tests`'s
    /// `i177_a_possible_loss_record_stands_through_a_reopen_until_its_own_generation_is_acked`.
    /// Cut: the `ack-possible-loss` arm falls through to `admin ..`'s usage, the clean run
    /// exits 1, red. Integration (~16 s): three real rEtcd voters per run.
    #[config_log::retcd_test]
    fn i177_admin_ack_possible_loss_runs_the_ack_and_a_malformed_one_exits_1() {
        const METHOD: &str =
            "i177_admin_ack_possible_loss_runs_the_ack_and_a_malformed_one_exits_1";
        let _env = ENV
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let root = config_testkit::fs::temp_dir();
        for (name, script, want, acks) in [
            (
                "clean",
                "wait ready 60\nadmin ack-possible-loss --partition 1 --generation 2\nnodes\n",
                ExitCode::SUCCESS,
                1,
            ),
            (
                "bad",
                "wait ready 60\nadmin ack-possible-loss --partition 2 --generation 2\n\
                 admin ack-possible-loss --partition 1\n",
                ExitCode::from(1),
                1,
            ),
        ] {
            let path = root.path().join(format!("{name}.txt"));
            std::fs::write(&path, script).expect("write the script");
            let args = Args {
                dir: root.path().join(name),
                log_dir: root.path().join(format!("{name}-logs")),
                script: Some(path),
                ..parse(std::iter::empty()).expect("defaults")
            };
            assert_eq!(run(&args, Db::open), want, "{name}: {script}");
            let acked: Vec<_> =
                config_testkit::logs::lines_for_current_test(module_path!(), METHOD)
                    .into_iter()
                    .filter(|line| line["@m"] == "db_possible_loss_acked")
                    .collect();
            assert_eq!(acked.len(), acks, "{name}: {acked:#?}");
            assert_eq!(acked[0]["generation"], 2, "{acked:#?}");
            assert!(
                acked[0]["line"]
                    .as_str()
                    .is_some_and(|line| line.contains("no possible-loss record")),
                "{acked:#?}"
            );
        }
    }

    /// Tester w3a03 (A-R191, k227): `wait ready` read rdb_dev's own latch, so after `node
    /// restart 1` it said "reached ready in 0ms" and exited 0, while node 1 will not admit a
    /// write again in this open. It now asks `Db::wait_ready`, which answers the present:
    /// `Stopped`, with the next step, and the run exits 1. Integration (~10 s): three real
    /// rEtcd voters, an open, and a real restart of node 1.
    #[config_log::retcd_test]
    fn wait_ready_after_node_1_restarts_says_the_next_step_and_exits_1() {
        const METHOD: &str = "wait_ready_after_node_1_restarts_says_the_next_step_and_exits_1";
        let _env = ENV
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let root = config_testkit::fs::temp_dir();
        let dir = root.path().join("run");
        let script = root.path().join("script.txt");
        std::fs::write(&script, "wait ready 60\nnode restart 1\nwait ready 10\n")
            .expect("write the script");
        let args = Args {
            dir,
            log_dir: root.path().join("logs"),
            script: Some(script),
            keep: false,
            hold: Vec::new(),
            put_timeout: None,
            dedup_cap: None,
            dedup_retention: None,
            history_keep: None,
            history_reclaim_max_sst_bytes: None,
            control: None,
            control_tls: None,
            requests: None,
            abort_after_commit: false,
            pause_before_sync: Vec::new(),
            nodes: std::collections::BTreeMap::new(),
            cert_dir: None,
            app: "admin".to_owned(),
            partitions: None,
            help: false,
        };
        let code = run(&args, Db::open);
        let waits: Vec<_> = config_testkit::logs::lines_for_current_test(module_path!(), METHOD)
            .into_iter()
            .filter(|line| line["@m"] == "repl_wait")
            .collect();
        assert_eq!(waits.len(), 2, "{waits:#?}");
        assert_eq!(waits[0]["outcome"], "reached", "{waits:#?}");
        assert_eq!(waits[1]["outcome"], "stopped", "{waits:#?}");
        let said = waits[1]["error"].as_str().unwrap_or_default();
        assert!(
            said.contains("node 1, restarted") && said.ends_with("open the folder again"),
            "{said}"
        );
        assert_eq!(code, ExitCode::from(1), "a stopped wait exits 1");
    }

    /// M10 S2 day 1 (W7): each slice-2 verb this build does not run answers `not built yet` by
    /// its name, so the tester's walk goes red by name, not as `unknown command`; the verbs it
    /// sits beside still run. `--client-id`, the slice-2 flag not built yet, is refused by name
    /// before anything starts.
    /// Cut: drop a line of `not_built` and its verb reads as a usage error. Unit.
    #[test]
    fn slice_2_verbs_and_flags_answer_not_built_yet_by_name() {
        for (line, verb) in [
            ("admin damage-copy 2 --seq 4", "admin damage-copy N --seq S"),
            ("node restart 1 --wipe", "node restart N --wipe"),
            ("node stop 3", "node stop N"),
            ("control cut 1", "control cut N"),
        ] {
            let words: Vec<&str> = line.split_whitespace().collect();
            assert_eq!(not_built(&words), Some(verb), "{line}");
        }
        for line in [
            "node restart 1",
            "admin promote 2 --drop 3",
            "admin rebuild 3 --wipe",
            "admin clear x",
            "control",
            "link drop 1-2",
        ] {
            let words: Vec<&str> = line.split_whitespace().collect();
            assert_eq!(not_built(&words), None, "{line} still runs");
        }
        let args = |words: &[&str]| parse(words.iter().map(|w| (*w).to_owned()));
        // `--nodes` is built (A-R245): `app_only_flags_parse_and_refuse_what_they_cannot_use`.
        assert_eq!(
            args(&["--client-id", "2"]).expect_err("refused").as_str(),
            "not built yet: --client-id N; nothing was started"
        );
        assert!(usage().contains("not built yet: <verb>; nothing was done"));
    }

    /// M10 S2 triage, `repair_element` (A-R137 Q1): `admin repair-element map|set <o> <K>` is
    /// one write, `need K present` then `del K`. Walk W7 (repair.txt): with the `del` alone, a K
    /// that is not stored still answered `repair ok` and wrote the root, repairing nothing; the
    /// `need` makes it `CONDITION_FAILED`, nothing written. A byte key reads as `map` reads it.
    /// Cut: drop the `need` and the first assert is red. Unit.
    #[test]
    fn repair_element_needs_k_present_then_deletes_it() {
        let key = Value::Text("b".into());
        assert_eq!(
            parse_repair(r#"admin repair-element map m "b""#).expect("parses"),
            (
                "m".to_owned(),
                Change::Map(vec![ElemOp::NeedPresent(key.clone()), ElemOp::Remove(key)])
            )
        );
        let bytes = Value::Bytes(vec![0, 0xff]);
        assert_eq!(
            parse_repair(r#"admin repair-element set s {"$bytes":"00ff"}"#).expect("parses"),
            (
                "s".to_owned(),
                Change::Set(vec![
                    ElemOp::NeedPresent(bytes.clone()),
                    ElemOp::Remove(bytes)
                ])
            )
        );
        for (line, said) in [
            (
                r#"admin repair-element list m "a""#,
                r#""list" is not map or set"#,
            ),
            ("admin repair-element map m", "missing K (a JSON value)"),
            (
                r#"admin repair-element map m "a" "b""#,
                r#"unexpected "\"b\"" after K"#,
            ),
        ] {
            assert_eq!(parse_repair(line).expect_err(line), said, "{line}");
        }
    }

    /// M10 S2 triage, "`control` prints the root": a layout-3 `partitions/` body carries a
    /// `PartitionRoot` (base, owner boot, instance, run), and `control` printed the record's
    /// Debug only, so a walk could not see which instance or base a heal wrote. It now ends
    /// `root={..}`, or `root=-` for a layout-2 body. Cut: drop the root and the first assert is
    /// red. Unit. #80 S3 moved the line's end on purpose: ` members=..` now follows the root
    /// (`s80s3_a_partition_line_ends_with_the_members_it_pins`), `-` for these bodies.
    #[test]
    fn control_prints_the_partition_root() {
        use rdb_core::contracts::digest::Digest;
        use rdb_core::contracts::ids::{Revision, Seq};
        let record = PartitionRecord {
            partition: PartitionId(1),
            owner: NodeId(2),
            generation: Generation(3),
            ..PartitionRecord::default()
        };
        let root = rdb_core::authority::partition::PartitionRoot {
            mode: rdb_core::authority::partition::RecordMode::Committed,
            owner_boot: BootId(5),
            base_seq: Seq(7),
            base_digest: Digest([0xab; 32]),
            predecessor_generation: Generation(2),
            predecessor_cutoff: Seq(6),
            instance: [0x11; 16],
            run: Revision(42),
        };
        let rooted = partition_body(&record.encode_with(&root)).expect("decodes");
        assert!(
            rooted.ends_with(&format!(
                "root={{mode=Committed owner_boot=5 base=7 base_digest={} predecessor=6@2 \
                 instance={} run=42}} members=-",
                "ab".repeat(32),
                "11".repeat(16)
            )),
            "{rooted}"
        );
        assert!(rooted.starts_with("PartitionRecord {"), "{rooted}");
        let plain = partition_body(&record.encode()).expect("decodes");
        assert!(plain.ends_with(" root=- members=-"), "{plain}");
        assert_eq!(partition_body(b"\x09junk"), None);
    }

    /// #80 S3 P1: a `partitions/` line, as `admin status` and `control` print it, ends
    /// ` members=[node:role,..]`, the members the record pins in slot order, so the Docker
    /// script can see RF3 restored on every partition; `members=-` for a body that names none.
    /// Cut: `members_suffix` answers `-` always, and the first assert is red, observed
    /// 2026-11-19. Unit.
    #[test]
    fn s80s3_a_partition_line_ends_with_the_members_it_pins() {
        use rdb_core::authority::partition::{PartitionRoot, RecordMember, RecordMode};
        use rdb_core::contracts::digest::Digest;
        use rdb_core::contracts::ids::{Revision, Seq};
        use rdb_core::contracts::membership::CopyId;
        let record = PartitionRecord {
            partition: PartitionId(4),
            owner: NodeId(5),
            generation: Generation(2),
            ..PartitionRecord::default()
        };
        let root = PartitionRoot {
            mode: RecordMode::Committed,
            owner_boot: BootId(5),
            base_seq: Seq(7),
            base_digest: Digest([0; 32]),
            predecessor_generation: Generation(1),
            predecessor_cutoff: Seq(6),
            instance: [0x11; 16],
            run: Revision(42),
        };
        let member = |copy: u8, node: u32, role: ReplicaRole| RecordMember {
            copy: CopyId(copy),
            node: NodeId(node),
            role,
        };
        let members = [
            member(1, 5, ReplicaRole::Primary),
            member(2, 1, ReplicaRole::RegularSecondary),
            member(3, 2, ReplicaRole::RegularSecondary),
            member(4, 6, ReplicaRole::Shadow),
        ];
        let line = partition_body(&record.encode_with_members(&root, &members, None, None))
            .expect("decodes");
        assert!(
            line.ends_with(" members=[5:owner,1:regular,2:regular,6:shadow]"),
            "{line}"
        );
        let plain = partition_body(&record.encode()).expect("decodes");
        assert!(plain.ends_with(" members=-"), "{plain}");
    }

    /// #80 S3 P1, the scenario: on a database of 4 partitions, `probe-all 1500 100 pr` puts to
    /// every partition from its own thread, and each partition's `repl_probe` line counts acks
    /// and no refusal, with `last_ok_i` at its ack count; then a `get` of the object in each
    /// probe group answers (a refused one exits 1), and the run exits 0. Cut: `probe_all` skips
    /// partition 1 (`.skip(1)` on its partitions), and three lines come back, not four: red,
    /// observed 2026-11-19. Integration (~10 s): three real rEtcd voters and an open.
    #[config_log::retcd_test]
    fn s80s3_probe_all_writes_every_partition() {
        const METHOD: &str = "s80s3_probe_all_writes_every_partition";
        let _env = ENV
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let root = config_testkit::fs::temp_dir();
        let mut script = String::from("wait ready 60\nprobe-all 1500 100 pr\n");
        for p in 1..=4 {
            let group = probe_group(PartitionId(p), 4).expect("a group");
            script.push_str(&format!("get --group {} pr\n", group.0));
        }
        let path = root.path().join("script.txt");
        std::fs::write(&path, &script).expect("write the script");
        let args = Args {
            dir: root.path().join("run"),
            log_dir: root.path().join("logs"),
            script: Some(path),
            partitions: Some(4),
            ..parse(std::iter::empty()).expect("defaults")
        };
        let code = run(&args, Db::open);
        let lines = config_testkit::logs::lines_for_current_test(module_path!(), METHOD);
        let probes: Vec<_> = lines
            .iter()
            .filter(|line| line["@m"] == "repl_probe")
            .collect();
        assert_eq!(probes.len(), 4, "{probes:#?}");
        let mut partitions: Vec<u64> = probes
            .iter()
            .map(|line| line["partition"].as_u64().expect("partition"))
            .collect();
        partitions.sort_unstable();
        assert_eq!(partitions, [1, 2, 3, 4]);
        for line in &probes {
            let ok = line["ok"].as_u64().expect("ok");
            assert!(ok > 0, "{line}");
            assert_eq!(line["err"].as_u64(), Some(0), "{line}");
            assert_eq!(line["last_ok_i"].as_u64(), Some(ok), "{line}");
        }
        assert_eq!(code, ExitCode::SUCCESS, "{script}");
    }

    /// #80 S3 P1: `probe-all <for-ms> <gap-ms> <object>` reads its three words, and refuses
    /// a missing or extra word, a time that is not whole milliseconds, and a run of 0 ms, each
    /// with its usage. Cut: drop the `> 0` filter and the `0` row is red, observed 2026-11-19.
    /// Unit.
    #[test]
    fn s80s3_probe_all_reads_its_words_and_refuses_the_rest() {
        assert_eq!(
            parse_probe_all(&["45000", "200", "s3-run"]),
            Ok((
                Duration::from_millis(45_000),
                Duration::from_millis(200),
                "s3-run"
            ))
        );
        assert_eq!(
            parse_probe_all(&["10", "0", "o"]),
            Ok((Duration::from_millis(10), Duration::ZERO, "o"))
        );
        let usage = PROBE_ALL_USAGE.to_owned();
        let for_ms = format!("{PROBE_ALL_USAGE}: for-ms is whole milliseconds above 0");
        let gap_ms = format!("{PROBE_ALL_USAGE}: gap-ms is whole milliseconds");
        for (words, said) in [
            (&[][..], &usage),
            (&["1000", "200"][..], &usage),
            (&["1000", "200", "o", "x"][..], &usage),
            (&["0", "200", "o"][..], &for_ms),
            (&["1s", "200", "o"][..], &for_ms),
            (&["-5", "200", "o"][..], &for_ms),
            (&["1000", "0.5", "o"][..], &gap_ms),
        ] {
            assert_eq!(parse_probe_all(words).as_ref(), Err(said), "{words:?}");
        }
        assert_eq!(
            command_fields("probe-all 1000 200 o"),
            ("probe-all", Some("o".to_owned()))
        );
    }

    /// #80 S3 P1, the probe's own contract: a refused value is sent again under the **same**
    /// app request number until it is acknowledged, so a resend after `UNKNOWN_OUTCOME` is
    /// deduplicated, never applied as a second write; an ack takes a new number for the next
    /// value; a spent id (`REQUEST_ID_REUSE` not resolved) moves on to a new number. The tally
    /// counts each kind, the first refusal and the first ack after it, and `last_ok_i`.
    /// Cut: in `probe_partition`, set `id = None` after a refusal too, so every send takes a fresh
    /// number, and the retries' numbers differ: red, observed 2026-11-19. Unit.
    #[test]
    fn s80s3_probe_all_keeps_one_request_id_across_a_values_retries() {
        let issued = std::cell::Cell::new(100_u64);
        let next_id = || {
            let n = issued.get();
            issued.set(n + 1);
            n
        };
        let answers = [
            ProbeAnswer::Acked,
            ProbeAnswer::Refused("UNKNOWN_OUTCOME".to_owned()),
            ProbeAnswer::Refused("UNAVAILABLE".to_owned()),
            ProbeAnswer::Acked,
            ProbeAnswer::Spent("REQUEST_ID_REUSE".to_owned()),
            ProbeAnswer::Acked,
        ];
        let mut sends: Vec<(u64, u64)> = Vec::new();
        let mut left = answers.len();
        let tally = probe_partition(
            Duration::ZERO,
            unix_ms(),
            &mut || {
                let go = left > 0;
                left = left.saturating_sub(1);
                go
            },
            &next_id,
            &mut |n, i| {
                sends.push((n, i));
                answers[sends.len() - 1].clone()
            },
        );
        assert_eq!(
            sends,
            [(100, 1), (101, 2), (101, 2), (101, 2), (102, 3), (103, 4)],
            "a value keeps its number across retries; an ack or a spent id takes the next"
        );
        assert_eq!((tally.ok, tally.err, tally.last_ok_i), (3, 3, 4));
        assert_eq!(
            tally
                .errs
                .iter()
                .map(|(k, n)| (k.as_str(), *n))
                .collect::<Vec<_>>(),
            [
                ("REQUEST_ID_REUSE", 1),
                ("UNAVAILABLE", 1),
                ("UNKNOWN_OUTCOME", 1)
            ]
        );
        assert!(tally.first_err_at_ms.is_some() && tally.first_ok_after_err_at_ms.is_some());
        assert!(tally.last_ok, "the last answer was an ack");
    }

    /// #80 S3 P1: the probe's numbers. A gap is the longest time with no ack: from the start,
    /// between acks, and to the end, so a partition that stops answering near the end still
    /// shows its gap. The first refusal and the first ack after it are kept, and a later
    /// refusal moves neither. Cut: `finish` leaves out the time to the end, and the second
    /// `max_gap_ms` is red, observed 2026-11-19. Unit.
    #[test]
    fn s80s3_probe_tally_measures_gaps_and_the_first_recovery() {
        let mut tally = ProbeTally::started(1_000);
        tally.ok(1, 1_200);
        tally.err("UNAVAILABLE", 1_400);
        tally.err("UNAVAILABLE", 1_600);
        tally.ok(2, 4_200);
        tally.err("NOT_PRIMARY", 4_400);
        tally.ok(3, 4_600);
        tally.finish(4_700);
        assert_eq!(tally.max_gap_ms, 3_000, "1_200 to 4_200");
        assert_eq!(
            tally.line(PartitionId(3), rdb_api::AffinityId(7), "owner=2 token=1.1"),
            "probe partition=3 group=7 ok=3 err=3 max_gap_ms=3000 first_err_at_ms=1400 \
             first_ok_after_err_at_ms=4200 last_ok_i=3 owner=2 token=1.1 \
             errs=NOT_PRIMARY:1,UNAVAILABLE:2"
        );
        let mut silent = ProbeTally::started(1_000);
        silent.ok(1, 1_100);
        silent.finish(9_100);
        assert_eq!(
            silent.max_gap_ms, 8_000,
            "the time after the last ack is a gap"
        );
        assert_eq!(
            silent.line(PartitionId(1), rdb_api::AffinityId(1), "owner=- token=-"),
            "probe partition=1 group=1 ok=1 err=0 max_gap_ms=8000 first_err_at_ms=- \
             first_ok_after_err_at_ms=- last_ok_i=1 owner=- token=- errs=-"
        );
        for partitions in [1, 3, 16] {
            for p in 1..=partitions {
                let group = probe_group(PartitionId(p), partitions).expect("a group");
                assert_eq!(
                    rdb_api::partition_of(
                        rdb_api::affinity_hash(rdb_api::TENANT, group),
                        partitions
                    ),
                    PartitionId(p)
                );
            }
        }
    }

    /// Lead ruling on dev-a item 3 (`promote_hint` named a node with no copy): with the owner
    /// lost, `admin status` said only `members: unknown`, so `lr` had nothing to pick a promote
    /// target from. The members line now comes from `partitions/1`'s members, says it does,
    /// and names each known node not pinned. A layout-3 body names none and gives `None`.
    /// Cut: `record_members_line` answers `None` always, and the first assert goes red. Unit.
    #[test]
    fn the_members_line_comes_from_the_record_when_the_owner_does_not_answer() {
        use rdb_core::authority::partition::{PartitionRoot, RecordMember, RecordMode};
        use rdb_core::contracts::digest::Digest;
        use rdb_core::contracts::ids::{Revision, Seq};
        use rdb_core::contracts::membership::CopyId;
        let record = PartitionRecord {
            partition: PartitionId(1),
            owner: NodeId(1),
            generation: Generation(4),
            ..PartitionRecord::default()
        };
        let root = PartitionRoot {
            mode: RecordMode::Committed,
            owner_boot: BootId(5),
            base_seq: Seq(7),
            base_digest: Digest([0; 32]),
            predecessor_generation: Generation(3),
            predecessor_cutoff: Seq(6),
            instance: [0x11; 16],
            run: Revision(42),
        };
        let member = |copy: u8, node: u32, role: ReplicaRole| RecordMember {
            copy: CopyId(copy),
            node: NodeId(node),
            role,
        };
        let members = [
            member(1, 1, ReplicaRole::Primary),
            member(3, 3, ReplicaRole::RegularSecondary),
            member(4, 4, ReplicaRole::RegularSecondary),
        ];
        let known = [1, 2, 3, 4].map(NodeId);
        let why = "node 1 (the owner) did not answer its status look";
        assert_eq!(
            record_members_line(
                &record.encode_with_members(&root, &members, None, None),
                &known,
                true,
                why
            )
            .as_deref(),
            Some(
                "members 1=owner 3=regular 4=regular; not pinned 2 (as partitions/1 names them; \
                 node 1 (the owner) did not answer its status look)"
            )
        );
        assert_eq!(
            record_members_line(&record.encode_with(&root), &known, true, why),
            None
        );
    }

    /// tester-s2 paper cut 1: a bare `status` said `usage: unknown command "status"`. It
    /// answers `status`'s own usage, as a bad request id or extra word does. Unit.
    /// Cut: `parse_status` answers "unknown command" when bare, and this row fails.
    #[test]
    fn a_bare_status_answers_its_usage() {
        assert_eq!(parse_status(&[]), Err(STATUS_USAGE.to_owned()));
        assert_eq!(parse_status(&["x"]), Err(STATUS_USAGE.to_owned()));
        assert_eq!(parse_status(&["1", "2", "3"]), Err(STATUS_USAGE.to_owned()));
        assert_eq!(parse_status(&["7"]), Ok((7, None)));
        assert_eq!(parse_status(&["7", "2"]), Ok((7, Some(Generation(2)))));
    }

    /// tester-s2 paper cut 2: arming `client drop-reply` twice dropped one reply and said
    /// nothing. The second arm says it was already armed and still drops one. Unit.
    #[test]
    fn a_second_drop_reply_says_it_was_already_armed() {
        assert!(!drop_reply_line(false).contains("already"));
        assert!(
            drop_reply_line(true).starts_with("client drop-reply: already armed; still only "),
            "{}",
            drop_reply_line(true)
        );
    }

    /// k325 P1: `--help` and `-h` ask for the usage, which is this file's `//!` header without
    /// its comment markers or code fences. Before, both were an unknown argument (exit 2) and the
    /// help lived only in the source. `main` prints it to stdout and exits 0. Unit.
    #[test]
    fn help_asks_for_the_header_s_usage() {
        let args = |words: &[&str]| parse(words.iter().map(|w| (*w).to_owned()));
        for flag in ["--help", "-h"] {
            assert!(args(&[flag]).expect(flag).help, "{flag}");
            assert!(
                args(&["--keep", flag, "--not-a-flag"]).expect(flag).help,
                "{flag}: what follows it is not read"
            );
        }
        assert!(!args(&[]).expect("defaults").help, "off unless asked");
        let text = usage();
        assert!(
            text.starts_with("`rdb_dev`: three rDB nodes and three rEtcd voters"),
            "{text}"
        );
        for says in [
            "[--abort-after-commit] [--pause-before-sync N=MS]",
            "put <object> <value> [--if-version N]",
            "The JSONL log goes to `<log-dir>/rdb_dev.jsonl`",
            // PR #244 review: the #80 S4 admin verbs, and where their usage is.
            "`admin add-node`, `admin remove-node`, `admin rebalance`,",
            "`admin drain` and `admin placement`",
            "A bare `admin` line in a session prints every admin",
        ] {
            assert!(text.contains(says), "{says}");
        }
        assert!(!text.contains("//!") && !text.contains("```"), "{text}");
    }

    /// A-R198: `--pause-before-sync N=MS` parses, refuses bad input naming the flag, and arms
    /// the host hook, so node N's barrier sync sleeps. The flag proves itself here: a run with
    /// it says it is armed, and node 1's sync then logs the sleep. Why a slow sync must not fail
    /// the barrier is `m10_a_reopen_whose_owner_syncs_slowly_still_completes_its_barrier`'s
    /// proof, not this row's. Integration (~3 s): three real rEtcd voters and one open.
    #[config_log::retcd_test]
    fn pause_before_sync_parses_and_arms_the_node_s_barrier_sync() {
        const METHOD: &str = "pause_before_sync_parses_and_arms_the_node_s_barrier_sync";
        let args = |words: &[&str]| parse(words.iter().map(|w| (*w).to_owned()));
        let two = args(&["--pause-before-sync", "1=50", "--pause-before-sync", "3=7"])
            .expect("two good pauses");
        assert_eq!(
            two.pause_before_sync,
            [
                (NodeId(1), Duration::from_millis(50)),
                (NodeId(3), Duration::from_millis(7))
            ]
        );
        assert!(
            args(&[]).expect("defaults").pause_before_sync.is_empty(),
            "off unless given"
        );
        for (bad, says) in [
            ("4=10", "a node is 1, 2 or 3"),
            ("1=x", "is not a number of ms"),
            ("1=", "is not a number of ms"),
            ("1", "takes <node>=<ms>"),
        ] {
            let refused = args(&["--pause-before-sync", bad]).expect_err(bad);
            assert!(
                refused.starts_with("--pause-before-sync") && refused.contains(says),
                "{bad}: {refused}"
            );
        }
        let refused = args(&["--pause-before-sync"]).expect_err("no value");
        assert_eq!(refused, "--pause-before-sync needs a value");

        let _env = ENV
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        // RETCD_TEST_DATA_DIR is left as it is: each row that points it into its own `--dir`
        // nests the next row's folders one level deeper, and a sixth level passed Windows'
        // MAX_PATH inside RocksDB.
        let root = config_testkit::fs::temp_dir();
        let dir = root.path().join("run");
        let script = root.path().join("script.txt");
        std::fs::write(&script, "wait ready 60\n").expect("write the script");
        let run_args = Args {
            dir,
            log_dir: root.path().join("logs"),
            script: Some(script),
            ..args(&["--pause-before-sync", "1=50"]).expect("one pause")
        };
        assert_eq!(run(&run_args, Db::open), ExitCode::SUCCESS, "the run");
        let lines = config_testkit::logs::lines_for_current_test(module_path!(), METHOD);
        let armed: Vec<_> = lines
            .iter()
            .filter(|line| line["@m"] == "pause_before_sync_armed")
            .collect();
        assert_eq!(armed.len(), 1, "{armed:#?}");
        assert_eq!(
            (&armed[0]["@l"], &armed[0]["node"], &armed[0]["ms"]),
            (&"Warning".into(), &1.into(), &50.into()),
            "{armed:#?}"
        );
        // The node threads carry no test span here, so their lines go to the run's untagged
        // file. Only this row arms a pause in this binary, and the ENV lock keeps the other
        // opens out while it runs.
        config_log::layer::flush_test_logs();
        let untagged = config_log::testing::test_log_dir()
            .join(format!("_untagged-{}.jsonl", std::process::id()));
        let text = std::fs::read_to_string(&untagged)
            .unwrap_or_else(|e| panic!("read {}: {e}", untagged.display()));
        let paused: Vec<_> = text
            .lines()
            .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
            .filter(|line| line["@m"] == "test_sync_paused")
            .map(|line| (line["node"].clone(), line["millis"].clone()))
            .collect();
        assert_eq!(paused, [(1.into(), 50.into())], "node 1's sync slept once");
    }

    /// Tester (lead, 2026-10-23): `wait ready` printed nothing for ~40 s while rEtcd had no
    /// quorum; only the final timeout named the state. It now says node 1's phase after each
    /// `every` it waits, and its timeout names the whole bound, not the last slice. Unit.
    #[test]
    fn wait_ready_says_the_phase_every_slice_while_it_waits() {
        use rdb_api::db::ReadyError;
        let timed_out = |slice: Duration| ReadyError::TimedOut {
            within_ms: slice.as_millis(),
            owner: NodeId(1),
            phase: "ProposalUnresolved".to_owned(),
        };
        let progress = Progress::default();
        let (mut asked, mut said) = (Vec::new(), Vec::new());
        let line = wait_ready_line(
            &progress,
            Duration::from_secs(25),
            Duration::from_secs(10),
            |slice| {
                asked.push(slice.as_secs());
                Err(timed_out(slice))
            },
            |line| said.push(line.to_owned()),
        )
        .expect("a timeout is said, not an error");
        assert_eq!(asked, [10, 10, 5], "slices of at most `every`, 25 s in all");
        assert_eq!(
            said,
            ["still waiting for ready: recovery phase ProposalUnresolved"; 2]
        );
        assert_eq!(
            line,
            "timeout waiting for ready after 25s: node 1 did not admit writes within 25000 ms; \
             node 1's recovery phase is ProposalUnresolved; next: wait again for longer, or \
             close the database and open its folder again, once; if that times out too, stop \
             and report it with this message"
        );

        // Ready in the second slice: one line said, then the reached line.
        let (mut slices, mut said) = (0, Vec::new());
        let line = wait_ready_line(
            &progress,
            Duration::from_secs(25),
            Duration::from_secs(10),
            |slice| {
                slices += 1;
                if slices == 1 {
                    Err(timed_out(slice))
                } else {
                    Ok(())
                }
            },
            |line| said.push(line.to_owned()),
        )
        .expect("ready");
        assert!(line.starts_with("reached ready in "), "{line}");
        assert_eq!(said.len(), 1, "{said:?}");
    }

    /// A-R245: a slice in which node 1 gave no status answer said `recovery phase unknown`,
    /// which read as a fault. Each slice now says what the owner answered: nothing, no
    /// recovery, or its phase. A-R256: the owner is named, node 2 here as after a promote.
    /// Cut: print `recovery phase {phase}` for every phase, or name node 1 always, and the
    /// first two lines go red. Unit.
    #[test]
    fn still_waiting_says_what_the_owner_answered() {
        use rdb_api::db::ReadyError;
        let phases = ["unknown", "none", "ProposalUnresolved"];
        let (mut slices, mut said) = (0, Vec::new());
        wait_ready_line(
            &Progress::default(),
            Duration::from_secs(40),
            Duration::from_secs(10),
            |slice| {
                slices += 1;
                match phases.get(slices - 1) {
                    Some(phase) => Err(ReadyError::TimedOut {
                        within_ms: slice.as_millis(),
                        owner: NodeId(2),
                        phase: (*phase).to_owned(),
                    }),
                    None => Ok(()),
                }
            },
            |line| said.push(line.to_owned()),
        )
        .expect("ready in the fourth slice");
        assert_eq!(
            said,
            [
                "still waiting for ready: node 2 answered no status look in that time (it may be \
                 busy, for example syncing its copies, or down)",
                "still waiting for ready: node 2 runs no recovery",
                "still waiting for ready: recovery phase ProposalUnresolved",
            ]
        );
    }

    /// Tester paper cut (W1 `--control`): `--control notanendpoint` was taken, and the run
    /// said only `unavailable` later. Each endpoint must be host:port now, and the refusal
    /// names the one that is not. Cut: make `is_host_port` answer true and the bad lines go
    /// red. Unit.
    #[test]
    fn control_refuses_an_endpoint_that_is_not_host_port() {
        let with = |words: &[&str]| parse(words.iter().map(|w| (*w).to_owned()));
        let args = with(&["--control", "127.0.0.1:2379, localhost:2380"]).expect("parses");
        assert_eq!(
            args.control,
            Some(vec![
                "127.0.0.1:2379".to_owned(),
                "localhost:2380".to_owned()
            ])
        );
        for (value, bad) in [
            ("notanendpoint", "notanendpoint"),
            ("127.0.0.1:2379,host", "host"),
            (":2379", ":2379"),
            ("h:0", "h:0"),
            ("h:70000", "h:70000"),
            ("h:x", "h:x"),
        ] {
            let Err(refused) = with(&["--control", value]) else {
                panic!("--control {value} parsed");
            };
            assert_eq!(
                refused,
                format!(
                    "--control: {bad:?} is not host:port; --control takes \
                     host:port[,host:port...]"
                ),
                "{value}"
            );
        }
    }

    /// A-R245: `--nodes` is app-only mode. It parses `N=host:port` pairs and defaults `--app`
    /// to `admin`; it needs `--cert-dir` and `--control`; and each flag that sets up a node this
    /// process runs is refused by name, as is `--cert-dir` or `--app` without `--nodes`. Cut:
    /// skip `app_only_check` and every refusal below goes green-to-red. Unit.
    #[test]
    fn app_only_flags_parse_and_refuse_what_they_cannot_use() {
        let with = |words: &[&str]| parse(words.iter().map(|w| (*w).to_owned()));
        let base = [
            "--nodes",
            "1=127.0.0.1:41, 2=127.0.0.1:42,3=127.0.0.1:43",
            "--cert-dir",
            "C",
            "--control",
            "127.0.0.1:9",
        ];
        let args = with(&base).expect("parses");
        assert_eq!(
            args.nodes
                .iter()
                .map(|(n, e)| (n.0, e.as_str()))
                .collect::<Vec<_>>(),
            [
                (1, "127.0.0.1:41"),
                (2, "127.0.0.1:42"),
                (3, "127.0.0.1:43")
            ]
        );
        assert_eq!(args.cert_dir, Some(PathBuf::from("C")));
        assert_eq!(args.app, "admin");
        let ops = with(&[&base[..], &["--app", "ops"]].concat()).expect("parses");
        assert_eq!(ops.app, "ops");
        for (words, said) in [
            (
                vec!["--nodes", "1=a:1", "--control", "c:1"],
                "--nodes needs --cert-dir: the run's certificates",
            ),
            (
                vec!["--nodes", "1=a:1", "--cert-dir", "C"],
                "--nodes needs --control: the rEtcd the nodes use",
            ),
            (
                vec!["--cert-dir", "C"],
                "--cert-dir is read only with --nodes",
            ),
            (vec!["--app", "ops"], "--app is read only with --nodes"),
            // M11 WS A: a run with spares links nodes 1 to 8.
            (vec!["--nodes", "9=a:1"], "--nodes: \"9\": a node is 1 to 8"),
            (
                vec!["--nodes", "1:a"],
                "--nodes: \"1:a\" is not N=host:port",
            ),
        ] {
            assert_eq!(with(&words).expect_err("refused"), said, "{words:?}");
        }
        for (flag, value) in [
            ("--hold", Some("1-2")),
            ("--dedup-cap", Some("8")),
            ("--dedup-retention-ms", Some("8")),
            ("--history-keep-ms", Some("8")),
            ("--abort-after-commit", None),
            ("--pause-before-sync", Some("1=5")),
        ] {
            let words = [&base[..], &[flag], value.as_slice()].concat();
            assert_eq!(
                with(&words).expect_err("refused"),
                format!("{flag} sets up a node this process runs; with --nodes it runs none"),
            );
        }
    }

    /// Issue #61 PR-B: `--history-keep-ms N` reaches the run's `history_keep` as N ms, unset is
    /// the 30-minute default, and a word that is not a number is refused by name. `run` hands
    /// `history_keep` to `DbConfig` as it is. Cut: the arm sets `history_keep` to `None`, red at
    /// "N ms". Unit (~1 ms).
    #[test]
    fn t61_history_keep_ms_sets_the_run_s_history_keep() {
        let args = |words: &[&str]| parse(words.iter().map(|w| (*w).to_owned()));
        assert_eq!(
            args(&["--history-keep-ms", "250"])
                .expect("parses")
                .history_keep,
            Some(Duration::from_millis(250)),
            "N ms"
        );
        assert_eq!(args(&[]).expect("parses").history_keep, None, "unset");
        assert_eq!(
            args(&["--history-keep-ms", "soon"]).map(|_| ()),
            Err("--history-keep-ms takes a number, not \"soon\"".to_owned())
        );
    }

    /// A-R245: each `--nodes` link is said as up, down with its last dial error, or refused,
    /// so `lr kill 1` then an admin run reads `link node=1 down: ..`, not a failure. Unit.
    #[test]
    fn link_lines_say_each_node_up_down_or_refused() {
        let states = std::collections::BTreeMap::from([
            (
                NodeId(1),
                LinkState::Waiting(Some("connection refused".to_owned())),
            ),
            (NodeId(2), LinkState::Up(BootId(7))),
            (NodeId(3), LinkState::Refused("unknown label".to_owned())),
        ]);
        assert_eq!(
            link_lines(&states),
            [
                "link node=1 down: connection refused",
                "link node=2 up boot=7",
                "link node=3 refused: unknown label",
            ]
        );
        let never = std::collections::BTreeMap::from([(NodeId(1), LinkState::Waiting(None))]);
        assert_eq!(link_lines(&never), ["link node=1 down: not reached yet"]);
    }

    /// A-R245 (lead, on 22dd78d): under `--nodes`, the verbs that act on a node this process
    /// runs are refused by name; the verbs beside them are not. Cut: drop the `link drop` arm
    /// and its line goes red. Unit.
    #[test]
    fn app_only_refuses_the_verbs_that_act_on_a_local_node() {
        for (line, verb) in [
            ("node restart 1", "node restart"),
            ("node restart 2 --wipe", "node restart"),
            ("link hold 1-2", "link hold"),
            ("link drop 2-3", "link drop"),
        ] {
            let words: Vec<&str> = line.split_whitespace().collect();
            assert_eq!(app_only_refusal(&words), Some(verb), "{line}");
        }
        for line in [
            "link heal 1-2",
            "links",
            "admin status",
            "nodes",
            "wait ready 5",
        ] {
            let words: Vec<&str> = line.split_whitespace().collect();
            assert_eq!(app_only_refusal(&words), None, "{line} still runs");
        }
    }

    /// `--partition P` comes out wherever it stands and the rest stays `parse_promote`'s.
    /// Cut: stop filtering 0 and `--partition 0` is accepted. Unit.
    #[test]
    fn admin_promote_takes_a_partition() {
        fn words(line: &str) -> Vec<&str> {
            line.split_whitespace().collect()
        }
        assert_eq!(take_partition(&words("3")), Ok((None, words("3"))));
        assert_eq!(
            take_partition(&words("3 --partition 7")),
            Ok((Some(PartitionId(7)), words("3")))
        );
        assert_eq!(
            take_partition(&words("--partition 7 3 --drop 2")),
            Ok((Some(PartitionId(7)), words("3 --drop 2")))
        );
        for bad in ["3 --partition", "3 --partition 0", "3 --partition x"] {
            assert_eq!(
                take_partition(&words(bad)),
                Err(PROMOTE_USAGE.to_owned()),
                "{bad:?}"
            );
        }
    }

    /// A-R245: `admin promote N [--drop M]` reads the node to promote and the one to drop,
    /// `None` leaving `Db::promote` to drop the prior owner; one node cannot be both, and the
    /// success line names the new owner, generation, prior owner and dropped node (A-R256).
    /// Cut: drop the `drop == to` check and the `2 --drop 2` line goes red. Unit.
    #[test]
    fn admin_promote_reads_its_nodes_and_says_one_line() {
        fn words(line: &str) -> Vec<&str> {
            line.split_whitespace().collect()
        }
        assert_eq!(parse_promote(&words("2")), Ok((NodeId(2), None)));
        assert_eq!(
            parse_promote(&words("2 --drop 3")),
            Ok((NodeId(2), Some(NodeId(3))))
        );
        assert_eq!(
            parse_promote(&words("2 --drop 2")),
            Err(format!(
                "node 2 cannot be promoted and dropped at once; {PROMOTE_USAGE}"
            ))
        );
        // M11 T5 (tester walk): after a move a member can be node 4 to 8; a promote of one was
        // refused "a node is 1, 2 or 3", so losing the owner left no way to serve.
        assert_eq!(
            parse_promote(&words("5 --drop 1")),
            Ok((NodeId(5), Some(NodeId(1))))
        );
        for bad in ["", "9", "2 --drop 9", "2 --drop", "2 3", "2 --drop 3 x"] {
            assert!(parse_promote(&words(bad)).is_err(), "{bad:?}");
        }
        let promoted = admin::Promoted {
            partition: PartitionId(1),
            owner: NodeId(2),
            prior_owner: NodeId(1),
            dropped: NodeId(3),
            generation: Generation(3),
            frozen_grant: rdb_core::contracts::ids::GrantId(1),
            control_revision: rdb_core::contracts::ids::Revision(40),
        };
        assert_eq!(
            promoted_line(&promoted),
            "promoted: node 2 owns partition 1 at generation 3 (was node 1); node 3 dropped"
        );
    }

    /// bb #65: `admin rebuild N [--wipe]` runs in process; `lr rebuild N --wipe` adds `--fence`
    /// once it has stopped N, and only after `--wipe` is it the fence check (A-R441 F2).
    /// M11 T2: `parse_rebuild` takes any configured node 1 to 8 (`MAX_NODES`), a spare or a
    /// node past 3; before T2 it took 1 to 3, so `lr start 4 --wipe` was refused as usage and
    /// this row rejected `4`. The lead accepted the wider contract. 0 and 9 are still refused.
    /// Cut: accept `--fence` without `--wipe` and the `3 --fence` line goes red. Cut: parse
    /// with `parse_node` (1 to 3) and the `4 --wipe` line goes red. Unit.
    #[test]
    fn admin_rebuild_reads_its_node_and_the_fence_flag() {
        fn words(line: &str) -> Vec<&str> {
            line.split_whitespace().collect()
        }
        assert_eq!(
            parse_rebuild(&words("3")),
            Ok((NodeId(3), RebuildAsk::Here { wipe: false }))
        );
        assert_eq!(
            parse_rebuild(&words("3 --wipe")),
            Ok((NodeId(3), RebuildAsk::Here { wipe: true }))
        );
        assert_eq!(
            parse_rebuild(&words("3 --wipe --fence")),
            Ok((NodeId(3), RebuildAsk::Fence))
        );
        assert_eq!(
            parse_rebuild(&words("4 --wipe")),
            Ok((NodeId(4), RebuildAsk::Here { wipe: true }))
        );
        for bad in ["", "0", "9", "3 --fence", "3 --fence --wipe", "3 --wipe x"] {
            assert!(parse_rebuild(&words(bad)).is_err(), "{bad:?}");
        }
    }

    /// #80 S4 T12 R1: the membership verbs read their words, in any flag order, and refuse a
    /// missing or repeated `--addr`, a flag with no value, a node outside 1 to 8 and an extra
    /// word, each ending with its verb's usage. remove-node's usage names `--unreachable-ok`
    /// for a node whose host is down. Cut: drop add-node's `addr.is_none()` guard and the
    /// repeated `--addr` line is accepted: red, observed 2026-11-21 at load 15.07. Unit.
    #[test]
    fn s80s4_membership_verbs_read_their_words_and_refuse_the_rest() {
        fn words(line: &str) -> Vec<&str> {
            line.split_whitespace().collect()
        }
        assert_eq!(
            parse_add_node(&words("--addr 10.0.0.16:7100")),
            Ok(AddNodeAsk {
                addr: "10.0.0.16:7100".to_owned(),
                machine: None,
                unreachable_ok: Vec::new(),
            })
        );
        assert_eq!(
            parse_add_node(&words(
                "--unreachable-ok 2 --machine d6 --addr 10.0.0.16:7100 --unreachable-ok 3"
            )),
            Ok(AddNodeAsk {
                addr: "10.0.0.16:7100".to_owned(),
                machine: Some("d6".to_owned()),
                unreachable_ok: vec![NodeId(2), NodeId(3)],
            })
        );
        for bad in [
            "",
            "--machine d6",
            "--addr",
            "--addr --machine d6",
            "--addr a:1 --addr b:1",
            "--addr a:1 --machine d6 --machine d7",
            "--addr a:1 --unreachable-ok",
            "--addr a:1 --unreachable-ok 9",
            "--addr a:1 x",
        ] {
            let why = parse_add_node(&words(bad)).expect_err(bad);
            assert!(why.ends_with(ADD_NODE_USAGE), "{bad:?}: {why}");
        }
        assert_eq!(parse_remove_node(&words("2")), Ok((NodeId(2), Vec::new())));
        assert_eq!(
            parse_remove_node(&words("2 --unreachable-ok 2 --unreachable-ok 5")),
            Ok((NodeId(2), vec![NodeId(2), NodeId(5)]))
        );
        for bad in [
            "",
            "9",
            "2 3",
            "2 --unreachable-ok",
            "2 --unreachable-ok 0",
            "--unreachable-ok 2",
        ] {
            let why = parse_remove_node(&words(bad)).expect_err(bad);
            assert!(why.ends_with(REMOVE_NODE_USAGE), "{bad:?}: {why}");
        }
        // The rdb_node path (#226) is named, and before the drain path.
        let rdb_node = REMOVE_NODE_USAGE
            .find("for a node run as rdb_node, stop it, then remove-node <n> --unreachable-ok <n>")
            .expect(REMOVE_NODE_USAGE);
        let drain = REMOVE_NODE_USAGE
            .find("for an in-process Db, run admin drain <n> first")
            .expect(REMOVE_NODE_USAGE);
        assert!(rdb_node < drain, "{REMOVE_NODE_USAGE}");
        // PR #244 review: and the prerequisites both paths share.
        for says in [
            "n must own no partition",
            "no partitions/ record may pin a copy on it",
            "after a stop, wait until its copies are dropped",
        ] {
            assert!(
                REMOVE_NODE_USAGE.contains(says),
                "{says}: {REMOVE_NODE_USAGE}"
            );
        }
        assert_eq!(parse_rebalance(&words("")), Ok(None));
        assert_eq!(parse_rebalance(&words("--max-moves 0")), Ok(Some(0)));
        assert_eq!(parse_rebalance(&words("--max-moves 12")), Ok(Some(12)));
        for bad in [
            "--max-moves",
            "--max-moves x",
            "--max-moves -1",
            "x",
            "--max-moves 1 2",
        ] {
            let why = parse_rebalance(&words(bad)).expect_err(bad);
            assert!(why.ends_with(REBALANCE_USAGE), "{bad:?}: {why}");
        }
        assert_eq!(parse_drain(&words("2")), Ok(NodeId(2)));
        assert_eq!(parse_drain(&words("8")), Ok(NodeId(8)));
        for bad in ["", "0", "9", "2 3"] {
            let why = parse_drain(&words(bad)).expect_err(bad);
            assert!(why.ends_with(DRAIN_USAGE), "{bad:?}: {why}");
        }
    }

    /// #80 S4 T12 R2: the lines the S3 script reads, pinned exactly. `added` and `removed` say
    /// the record; `rebalance` says a head line, then `moved`, `refilled` and `residual:`
    /// lines (`residual: none` when there are none), then one summary line that counts all
    /// three; `drain` adds `drained` with both promote lists; `placement` says one line per
    /// node, counting what each partition names even on a draining node, with the state words
    /// `ok`, `draining`, `full` and `unhealthy`. Cut: drop the `residual: none` line and the
    /// empty-report assert goes red, observed 2026-11-21 at load 15.07. Unit.
    #[test]
    fn s80s4_rebalance_drain_and_placement_say_their_pinned_lines() {
        use rdb_core::placement::{Inventory, Node, NodeState, Partition, Step, Why};
        let record = rdb_core::authority::node::NodeRecord {
            node: NodeId(6),
            addr: "10.0.0.16:7100".to_owned(),
            machine: "d6".to_owned(),
        };
        assert_eq!(
            added_line(&record),
            "added node=6 addr=10.0.0.16:7100 machine=d6"
        );
        assert_eq!(
            removed_line(&record),
            "removed node=6 addr=10.0.0.16:7100 machine=d6"
        );
        assert_eq!(
            rebalance_head(None),
            "rebalance: max moves none, draining -"
        );
        assert_eq!(
            rebalance_head(Some(0)),
            "rebalance: max moves 0, draining -"
        );
        let report = admin::RebalanceReport {
            moved: vec![Step {
                partition: 3,
                from: 2,
                to: 6,
                primary: false,
                why: Why::CopySkew,
            }],
            refilled: vec![(5, 4)],
            residuals: vec!["no_live_handoff: x".to_owned()],
            copy_skew: 1,
            primary_skew: 2,
        };
        assert_eq!(
            rebalance_lines(&report),
            [
                "moved partition=3 from=2 to=6 # balance copy counts",
                "refilled partition=5 to=4",
                "residual: no_live_handoff: x",
                "rebalance: moves=1 refills=1 residuals=1 copy_skew=1 primary_skew=2",
            ]
        );
        let empty = admin::RebalanceReport {
            moved: Vec::new(),
            refilled: Vec::new(),
            residuals: Vec::new(),
            copy_skew: 0,
            primary_skew: 0,
        };
        assert_eq!(
            rebalance_lines(&empty),
            [
                "residual: none",
                "rebalance: moves=0 refills=0 residuals=0 copy_skew=0 primary_skew=0",
            ]
        );
        assert_eq!(
            drain_head(NodeId(2)),
            "drain: node 2; moving its copies off, then promoting what it owns, then refilling"
        );
        let drained = admin::DrainReport {
            rebalance: empty,
            promoted_by_drain: vec![2, 7],
            promoted_elsewhere: Vec::new(),
        };
        assert_eq!(
            drained_lines(NodeId(2), &drained),
            [
                "residual: none",
                "rebalance: moves=0 refills=0 residuals=0 copy_skew=0 primary_skew=0",
                "drained node=2 promoted_by_drain=[2,7] promoted_elsewhere=[]",
            ]
        );
        let node = |id: u32, state: NodeState| Node {
            id,
            machine: format!("m{id}"),
            domain: format!("m{id}"),
            state,
            primary_eligible: true,
        };
        let inventory = Inventory {
            nodes: vec![
                node(1, NodeState::Ok),
                node(2, NodeState::Draining),
                node(6, NodeState::Ok),
            ],
            partitions: vec![
                Partition {
                    id: 1,
                    copies: vec![1, 2, 6],
                    primary: 1,
                },
                Partition {
                    id: 2,
                    copies: vec![1, 2, 6],
                    primary: 6,
                },
            ],
        };
        assert_eq!(
            placement_lines(&inventory),
            [
                "placement: nodes=3 partitions=2",
                "placement node=1 machine=m1 state=ok copies=2 primaries=1",
                "placement node=2 machine=m2 state=draining copies=2 primaries=0",
                "placement node=6 machine=m6 state=ok copies=2 primaries=1",
                "placement: copy_skew=0 primary_skew=0",
            ]
        );
        let words: Vec<&str> = [
            NodeState::Ok,
            NodeState::Draining,
            NodeState::Full,
            NodeState::Unhealthy,
        ]
        .iter()
        .map(|state| state.name())
        .collect();
        assert_eq!(words, ["ok", "draining", "full", "unhealthy"]);
    }

    /// #80 S4 T12 R3: in a session on rdb_dev's own voters, which declare no database, so hold
    /// no `nodes/` record, `admin placement` and `admin rebalance` refuse "the inventory has no
    /// nodes" (never `nodes=0`, whose `copy_skew=0` would pass a skew check on no database) and
    /// `admin remove-node 2` refuses "no database is declared", writing nothing; each refusal is
    /// one `repl_*_refused` event, and the run exits 1. The voters stop when `run` returns, so
    /// no store is left to list: "nothing written" rests on the refusal's text and on no
    /// `remove_node_written` event. The lines say `err admin <verb>: ` and the event's `error`.
    /// Cut: `admin placement` answers an inventory read that fails with an empty inventory
    /// (`nodes=0`) instead of refusing, and the placement assert goes red, observed 2026-11-21
    /// at load 14.22. Integration (~10 s): three real rEtcd voters and an open.
    #[config_log::retcd_test]
    fn s80s4_membership_verbs_in_a_session_refuse_on_an_undeclared_store_and_exit_one() {
        const METHOD: &str =
            "s80s4_membership_verbs_in_a_session_refuse_on_an_undeclared_store_and_exit_one";
        let _env = ENV
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let root = config_testkit::fs::temp_dir();
        let path = root.path().join("script.txt");
        std::fs::write(
            &path,
            "wait ready 60\nadmin placement\nadmin rebalance --max-moves 0\nadmin remove-node 2\n",
        )
        .expect("write the script");
        let args = Args {
            dir: root.path().join("run"),
            log_dir: root.path().join("logs"),
            script: Some(path),
            partitions: Some(4),
            ..parse(std::iter::empty()).expect("defaults")
        };
        let code = run(&args, Db::open);
        let lines = config_testkit::logs::lines_for_current_test(module_path!(), METHOD);
        let refused = |event: &str| -> Vec<String> {
            lines
                .iter()
                .filter(|line| line["@m"] == event)
                .map(|line| line["error"].as_str().expect("error").to_owned())
                .collect()
        };
        assert_eq!(
            refused("repl_placement_refused"),
            ["inventory: the inventory has no nodes"]
        );
        assert_eq!(
            refused("repl_rebalance_refused"),
            ["inventory: the inventory has no nodes"]
        );
        assert_eq!(
            refused("repl_remove_node_refused"),
            ["no database is declared on this control store; nothing was written"]
        );
        for written in [
            "remove_node_written",
            "repl_placement",
            "repl_rebalance",
            "repl_remove_node",
        ] {
            assert!(
                !lines.iter().any(|line| line["@m"] == written),
                "{written} was logged"
            );
        }
        assert_eq!(code, ExitCode::from(1));
    }

    /// A-R245: `admin status` lists both prefixes through the store it is given, the Db's own,
    /// with the revision, and says `<undecodable>` for a body it cannot read. Cut: list only
    /// `partitions/` and the grants line goes red. Unit.
    /// #80 S1b: and `nodes/`, a node record decoded as its address and machine; a failed store
    /// gives one error line per prefix, now three.
    /// #80 S4 (PR #244 review): a removed record (layout 3) prints `removed node=..`, and bytes
    /// nothing decodes still print `<undecodable>`. Cut: no `decode_removed` arm; node 5's line
    /// is `<undecodable>`, red.
    #[test]
    fn admin_status_lists_partitions_and_grants_through_the_given_store() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("runtime");
        let store = config_testkit::memstore::MemStore::new();
        let node = rdb_core::authority::node::NodeRecord {
            node: NodeId(4),
            addr: "127.0.0.4:7100".to_owned(),
            machine: "m4".to_owned(),
        };
        for (key, value) in [
            ("partitions/1", Bytes::from_static(b"x")),
            ("grants/2", Bytes::from_static(b"x")),
            ("other/3", Bytes::from_static(b"x")),
            ("nodes/4", node.encode()),
            (
                "nodes/5",
                rdb_core::authority::node::NodeRecord {
                    node: NodeId(5),
                    addr: "127.0.0.5:7100".to_owned(),
                    machine: "m5".to_owned(),
                }
                .encode_removed(Some("127.0.0.5:7200")),
            ),
            ("nodes/6", Bytes::from_static(b"x")),
        ] {
            rt.block_on(store.put(PutRequest {
                key: Bytes::from(key),
                value,
                expected_mod_revision: None,
                dedup: None,
            }))
            .expect("put");
        }
        assert_eq!(
            record_lines(&rt, &store, "admin status"),
            [
                "partitions/1 rev=1 <undecodable>",
                "grants/2 rev=2 <undecodable>",
                "nodes/4 rev=4 node=4 addr=127.0.0.4:7100 machine=m4",
                "nodes/5 rev=5 removed node=5 addr=127.0.0.5:7100 machine=m5",
                "nodes/6 rev=6 <undecodable>"
            ]
        );
        store.failing_with(config_core::ConfigError::Unavailable {
            reason: "down".to_owned(),
        });
        let failed = record_lines(&rt, &store, "admin status");
        assert_eq!(failed.len(), 3, "{failed:?}");
        assert!(
            failed[0].starts_with("err admin status list partitions/: "),
            "{failed:?}"
        );
    }

    /// Tester paper cut (W1 `--control`): under `--control` the read-only `control` verb was
    /// refused with the verbs that change rdb_dev's own voters, though the records are one
    /// list away. A bare `control` now lists them through the external store; the rest are
    /// still refused and say so. Cut: refuse the bare `control` too and the first assert goes
    /// red. Unit.
    #[test]
    fn a_bare_control_under_control_lists_the_external_records() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("runtime");
        let store = config_testkit::memstore::MemStore::new();
        for key in ["partitions/1", "grants/2"] {
            rt.block_on(store.put(PutRequest {
                key: Bytes::from(key),
                value: Bytes::from_static(b"x"),
                expected_mod_revision: None,
                dedup: None,
            }))
            .expect("put");
        }
        assert_eq!(
            external_control_lines(&["control"], "control", &rt, &store),
            [
                "partitions/1 rev=1 <undecodable>",
                "grants/2 rev=2 <undecodable>"
            ]
        );
        assert_eq!(
            external_control_lines(
                &["control", "freeze-grant", "1"],
                "control freeze-grant 1",
                &rt,
                &store
            ),
            [format!(
                "err control freeze-grant 1: {CONTROL_EXTERNAL}; a bare `control` still lists \
                 its records"
            )]
        );
        // A-R268: the refusal is an error answer, so the run exits 1; the listing is not.
        assert!(!answer_all(&external_control_lines(
            &["control", "stop", "1"],
            "control stop 1",
            &rt,
            &store
        )));
        assert!(answer_all(&external_control_lines(
            &["control"],
            "control",
            &rt,
            &store
        )));
    }

    /// Lead, on 5eeca8a: only `TimedOut` asks for another slice. An answer no wait changes
    /// (a failed heal, node 1 restarted, `Blocked`, `Quarantined`) ends the wait on the slice
    /// that gave it, with nothing said in between, and the run exits 1. Unit.
    #[test]
    fn wait_ready_ends_on_the_first_final_answer_without_another_slice() {
        use rdb_api::db::ReadyError;
        let finals = [
            ReadyError::Heal(admin::HealError::NodeStopped { node: NodeId(1) }),
            ReadyError::Stopped {
                note: "node 1 restarted".to_owned(),
            },
            ReadyError::Blocked {
                owner: NodeId(1),
                reason: "BarrierIncomplete".to_owned(),
            },
            ReadyError::Quarantined { owner: NodeId(1) },
            ReadyError::Faulted {
                owner: NodeId(1),
                fault: "after-commit hook".to_owned(),
            },
        ];
        let progress = Progress::default();
        for answer in finals {
            let (mut slices, mut said) = (0, Vec::<String>::new());
            let line = wait_ready_line(
                &progress,
                Duration::from_secs(60),
                Duration::from_secs(10),
                |_| {
                    slices += 1;
                    Err(answer.clone())
                },
                |line| said.push(line.to_owned()),
            )
            .expect_err("a final answer exits 1");
            assert_eq!((slices, said.len()), (1, 0), "{answer:?}: {line}");
            assert!(line.contains(&answer.to_string()), "{answer:?}: {line}");
        }
    }

    /// Tester, embed.md walk at 6ed41b8: `get m1` on a map answered only `a Map does not take
    /// this op`. It now names the verb that reads that kind; any other error is left as it is.
    /// Unit.
    #[test]
    fn get_on_another_kind_names_the_verb_that_reads_it() {
        use rdb_core::contracts::errors::ErrorKind;
        let refused = |detail: &str| ApiError::new(ErrorKind::InvalidArgument, detail);
        for (kind, verb) in [
            ("Map", "members"),
            ("Set", "members"),
            ("List", "items"),
            ("Blob", "read"),
        ] {
            let said = get_hint(refused(&format!("a {kind} does not take this op"))).detail;
            assert_eq!(
                said,
                format!(
                    "a {kind} does not take this op; `get` reads a document, read this one with \
                     `{verb} <object>`"
                )
            );
        }
        let other = refused("object id 2000 bytes, over the 1024-byte limit");
        assert_eq!(get_hint(other.clone()), other, "left as it is");
    }

    /// Tester k237 (e3b1e30): `wait ready` printed "reached ready", and the poller printed a
    /// second bare `ready` line inside the next command's output. One transition is said once:
    /// a wait that reached ready records it as printed, so the poller says nothing more until
    /// the state changes again. Unit.
    #[test]
    fn a_reached_wait_ready_is_not_said_again_by_the_poller() {
        let progress = Progress::default();
        let line = wait_ready_line(
            &progress,
            Duration::from_secs(1),
            WAIT_PROGRESS_EVERY,
            |_| Ok(()),
            |_| (),
        )
        .expect("ready is not an error");
        assert!(line.starts_with("reached ready in "), "{line}");
        let mut seen = progress.seen();
        assert_eq!(step_line(&mut seen, true, None), None, "said once");
        assert_eq!(
            step_line(&mut seen, false, None).as_deref(),
            Some("not ready: writes not admitted"),
            "a later change is still said"
        );
    }

    /// The child of [`a_background_txn_with_no_group_is_refused_above_one_partition`]: one
    /// rdb_dev run of the parent's script, whose answers the parent reads from stdout. Passes at
    /// once unless the parent started it.
    #[test]
    fn zz_script_child() {
        let (Ok(dir), Ok(script), Ok(partitions)) = (
            std::env::var(SCRIPT_CHILD_DIR),
            std::env::var(SCRIPT_CHILD_SCRIPT),
            std::env::var(SCRIPT_CHILD_PARTITIONS),
        ) else {
            return;
        };
        let dir = PathBuf::from(dir);
        let args = Args {
            log_dir: dir.with_extension("child-logs"),
            script: Some(PathBuf::from(script)),
            partitions: Some(partitions.parse().expect("a partition count")),
            ..parse(std::iter::empty()).expect("defaults")
        };
        let args = Args { dir, ..args };
        let code = run(&args, Db::open);
        // Passed on stdout: a libtest child cannot exit with `run`'s code.
        let code = if code == ExitCode::SUCCESS { 0 } else { 1 };
        say(&format!("SCRIPT_CHILD_EXIT={code}"));
    }

    const SCRIPT_CHILD_DIR: &str = "RDB_DEV_SCRIPT_CHILD_DIR";
    const SCRIPT_CHILD_SCRIPT: &str = "RDB_DEV_SCRIPT_CHILD_SCRIPT";
    const SCRIPT_CHILD_PARTITIONS: &str = "RDB_DEV_SCRIPT_CHILD_PARTITIONS";

    /// One rdb_dev run of `script` at `partitions` partitions in a child process, and what it
    /// said on stdout. The answers of a run are stdout's alone, so a child is how a row reads them.
    fn script_output(root: &std::path::Path, name: &str, partitions: u32, script: &str) -> String {
        let path = root.join(format!("{name}.txt"));
        std::fs::write(&path, script).expect("write the script");
        let child = std::process::Command::new(std::env::current_exe().expect("this binary"))
            .args(["tests::zz_script_child", "--exact", "--test-threads=1"])
            .env(SCRIPT_CHILD_DIR, root.join(name))
            .env(SCRIPT_CHILD_SCRIPT, &path)
            .env(SCRIPT_CHILD_PARTITIONS, partitions.to_string())
            .output()
            .expect("spawn the run");
        String::from_utf8_lossy(&child.stdout).into_owned()
    }

    /// #177 (PR #238 review): `admin ack-possible-loss` with a negative generation, and with
    /// one past `u64::MAX`, is each a usage error: the run exits 1 and no ack is sent (no
    /// `cleared`, no refused ack). Cut: parse the generation as `i128` and saturate, red.
    /// Integration (~3 s): two child runs with three real rEtcd voters each.
    #[test]
    fn pr238_an_ack_with_a_negative_or_overflowing_generation_exits_1_and_sends_nothing() {
        let root = config_testkit::fs::temp_dir();
        for (name, generation) in [("negative", "-1"), ("overflow", "18446744073709551616")] {
            let said = script_output(
                root.path(),
                name,
                1,
                &format!(
                    "admin ack-possible-loss --partition 1 --generation {generation}
quit
"
                ),
            );
            assert!(
                said.contains(&format!("--generation {generation} is not a number")),
                "{said}"
            );
            assert!(!said.contains("cleared"), "{said}");
            assert!(!said.contains("err admin ack-possible-loss"), "{said}");
            assert!(said.contains("SCRIPT_CHILD_EXIT=1"), "{said}");
        }
    }

    /// PR #102 review: a groupless `txn&` was queued at two partitions, where it is sent to
    /// partition 2 and its answer arrives later. It is now refused before it is queued, as the
    /// foreground `txn` is: with and without `--deadline-ms`, and the object is absent. A named
    /// group still writes, and one partition still takes the groupless form. Cut: the groupless
    /// check off the `txn&` arm, and `zqa` is queued. Integration (~3 s): two child runs with
    /// three real rEtcd voters each.
    #[test]
    fn a_background_txn_with_no_group_is_refused_above_one_partition() {
        let root = config_testkit::fs::temp_dir();
        let said = script_output(
            root.path(),
            "two",
            2,
            "wait ready 60\ntxn& zqa=v\ntxn& --deadline-ms 1000 zqb=v\ntxn& 1:zqc=v\nsleep 1500\n\
             get --group 1 zqa\nget --group 1 zqb\nquit\n",
        );
        assert_eq!(said.matches("names no group").count(), 2, "{said}");
        assert_eq!(said.matches("bg txn: queued").count(), 1, "{said}");
        assert_eq!(said.matches("bg txn: ok p=2").count(), 1, "{said}");
        let absent = said.lines().filter(|l| l.starts_with("absent ")).count();
        assert_eq!(absent, 2, "{said}");
        assert!(
            said.contains("SCRIPT_CHILD_EXIT=1"),
            "refused lines exit 1: {said}"
        );

        let said = script_output(root.path(), "one", 1, "wait ready 60\ntxn& zqd=v\nquit\n");
        assert_eq!(said.matches("bg txn: ok p=1").count(), 1, "{said}");
        assert!(said.contains("SCRIPT_CHILD_EXIT=0"), "{said}");
    }

    /// PR #102 review: the `repl_needs_group` warning logged the whole rejected line, and a line
    /// can carry a value. A `put`, a `put&` and a `put --as` with a marker value are each refused
    /// at two partitions, and no record of the test's log holds the marker. The warning itself
    /// is there, so the log was read. Cut: put `line` back on the warning. Integration (~2 s):
    /// three real rEtcd voters.
    #[config_log::retcd_test]
    fn a_line_refused_for_its_group_logs_no_value() {
        const METHOD: &str = "a_line_refused_for_its_group_logs_no_value";
        let _env = ENV
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let root = config_testkit::fs::temp_dir();
        let script = root.path().join("script.txt");
        std::fs::write(
            &script,
            "wait ready 60\nput zqobj1 mkv7secret\nput& zqobj2 mkv7secret\n\
             put --as 7 zqobj3 mkv7secret\nquit\n",
        )
        .expect("write the script");
        let args = Args {
            dir: root.path().join("run"),
            log_dir: root.path().join("logs"),
            script: Some(script),
            partitions: Some(2),
            ..parse(std::iter::empty()).expect("defaults")
        };
        assert_eq!(
            run(&args, Db::open),
            ExitCode::from(1),
            "refused lines exit 1"
        );
        let lines = config_testkit::logs::lines_for_current_test(module_path!(), METHOD);
        let warned = lines
            .iter()
            .filter(|line| line["@m"] == "repl_needs_group")
            .count();
        assert_eq!(warned, 3, "one warning per refused line");
        let leaked: Vec<String> = lines
            .iter()
            .map(ToString::to_string)
            .filter(|text| text.contains("mkv7secret"))
            .collect();
        assert!(leaked.is_empty(), "the value was logged: {leaked:#?}");
    }

    /// The child of [`abort_after_commit_aborts_and_the_next_open_rolls_forward`]: one rdb_dev
    /// run with `--abort-after-commit`, against the parent's voters. Passes at once unless the
    /// parent started it.
    #[test]
    fn zz_abort_after_commit_child() {
        let (Ok(dir), Ok(control)) = (
            std::env::var(ABORT_CHILD_DIR),
            std::env::var(ABORT_CHILD_CONTROL),
        ) else {
            return;
        };
        let dir = PathBuf::from(dir);
        let script = dir.with_extension("child-script.txt");
        std::fs::write(&script, "wait ready 60\n").expect("write the child's script");
        let args = Args {
            log_dir: dir.with_extension("child-logs"),
            script: Some(script),
            control: Some(control.split(',').map(str::to_owned).collect()),
            abort_after_commit: true,
            partitions: std::env::var(ABORT_CHILD_PARTITIONS)
                .ok()
                .map(|count| count.parse().expect("a partition count")),
            ..parse(std::iter::empty()).expect("defaults")
        };
        let args = Args { dir, ..args };
        // The run is meant to abort; the parent reads this process's status, not this code.
        let _ = run(&args, Db::open);
    }

    const ABORT_CHILD_DIR: &str = "RDB_DEV_ABORT_CHILD_DIR";
    const ABORT_CHILD_CONTROL: &str = "RDB_DEV_ABORT_CHILD_CONTROL";
    const ABORT_CHILD_PARTITIONS: &str = "RDB_DEV_ABORT_CHILD_PARTITIONS";

    /// A-R184: `--abort-after-commit` is how the tester reaches a commit that no copy links.
    /// Run 1 writes and quits; run 2 reopens with the flag and dies by abort once its recovery
    /// commits; open 3 rolls that commit forward, becomes ready, and reads run 1's write back.
    /// Integration (~10 s): three real rEtcd voters this test hosts, so all three opens meet
    /// the same control store, and a child process for the run that aborts.
    #[test]
    fn abort_after_commit_aborts_and_the_next_open_rolls_forward() {
        let _env = ENV
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let root = config_testkit::fs::temp_dir();
        let rt = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .expect("a runtime");
        let cluster = rt.block_on(
            Cluster::builder()
                .nodes(3)
                .storage(StorageKind::ROCKS)
                .timers(CONTROL_TIMERS)
                .start(),
        );
        rt.block_on(cluster.leader());
        let control = cluster.client_endpoints();
        let dir = root.path().join("run");

        let script = root.path().join("run1.txt");
        std::fs::write(&script, "wait ready 60\nput zqk zqv1\n").expect("write run 1's script");
        let run1 = Args {
            log_dir: root.path().join("run1-logs"),
            script: Some(script),
            control: Some(control.clone()),
            ..parse(std::iter::empty()).expect("defaults")
        };
        let run1 = Args {
            dir: dir.clone(),
            ..run1
        };
        assert_eq!(run(&run1, Db::open), ExitCode::SUCCESS, "run 1 writes");

        let child = std::process::Command::new(std::env::current_exe().expect("this binary"))
            .args([
                "tests::zz_abort_after_commit_child",
                "--exact",
                "--test-threads=1",
            ])
            .env(ABORT_CHILD_DIR, &dir)
            .env(ABORT_CHILD_CONTROL, control.join(","))
            .output()
            .expect("spawn run 2");
        assert!(
            !child.status.success()
                && !String::from_utf8_lossy(&child.stdout).contains("test result"),
            "run 2 must die by abort, not end or panic; got {:?}: {}",
            child.status,
            String::from_utf8_lossy(&child.stdout)
        );

        let store: Arc<dyn ConfigStore> = Arc::new(
            config_client::GrpcClient::connect(
                control,
                config_client::GrpcClientOptions::default(),
            )
            .expect("a control client"),
        );
        let config = DbConfig {
            failover: None,
            partitions: None,
            ack_floor: true,
            dir,
            hold: Vec::new(),
            timeouts: Timeouts::default(),
            dedup_cap: None,
            dedup_retention: None,
            history_keep: None,
            history_budget_bytes: None,
            local: rdb_api::db::ALL_NODES.to_vec(),
            links: None,
            client: rdb_api::db::DEFAULT_CLIENT,
            boot: None,
            storage: rdb_api::StorageOptions::default(),
            addresses: None,
        };
        let mut db = rt
            .block_on(Db::open(config, store, rt.handle().clone()))
            .expect("open 3 rolls the commit forward");
        db.wait_ready(Duration::from_secs(60))
            .expect("open 3 becomes ready");
        let got = db.get(b"zqk").expect("read back");
        assert_eq!(
            got.value.map(|(_, bytes)| bytes.to_vec()),
            Some(b"zqv1".to_vec()),
            "run 1's write"
        );
        db.shutdown();
        rt.block_on(cluster.shutdown());
    }

    /// Issue #79, design 7.2 row 4: a formation of 8 partitions dies by abort at its first
    /// commit, which leaves a root that no copy linked. Running it again on the same directory
    /// and control store finishes it, and every partition then takes a write. Cut: the empty
    /// base condition in `holds_base`. Integration (~15 s): three real rEtcd voters and a child
    /// process, as `abort_after_commit_aborts_and_the_next_open_rolls_forward`.
    #[test]
    fn a_formation_aborted_at_its_first_commit_finishes_when_run_again() {
        let _env = ENV
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let root = config_testkit::fs::temp_dir();
        let rt = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .expect("a runtime");
        let cluster = rt.block_on(
            Cluster::builder()
                .nodes(3)
                .storage(StorageKind::ROCKS)
                .timers(CONTROL_TIMERS)
                .start(),
        );
        rt.block_on(cluster.leader());
        let control = cluster.client_endpoints();
        let dir = root.path().join("run");
        let child = std::process::Command::new(std::env::current_exe().expect("this binary"))
            .args([
                "tests::zz_abort_after_commit_child",
                "--exact",
                "--test-threads=1",
            ])
            .env(ABORT_CHILD_DIR, &dir)
            .env(ABORT_CHILD_CONTROL, control.join(","))
            .env(ABORT_CHILD_PARTITIONS, "8")
            .output()
            .expect("spawn the formation");
        assert!(
            !child.status.success()
                && !String::from_utf8_lossy(&child.stdout).contains("test result"),
            "the formation must die by abort; got {:?}: {}",
            child.status,
            String::from_utf8_lossy(&child.stdout)
        );

        let store: Arc<dyn ConfigStore> = Arc::new(
            config_client::GrpcClient::connect(
                control,
                config_client::GrpcClientOptions::default(),
            )
            .expect("a control client"),
        );
        let config = DbConfig {
            failover: None,
            partitions: Some(8),
            ack_floor: true,
            dir,
            hold: Vec::new(),
            timeouts: Timeouts::default(),
            dedup_cap: None,
            dedup_retention: None,
            history_keep: None,
            history_budget_bytes: None,
            local: rdb_api::db::ALL_NODES.to_vec(),
            links: None,
            client: rdb_api::db::DEFAULT_CLIENT,
            boot: None,
            storage: rdb_api::StorageOptions::default(),
            addresses: None,
        };
        let mut db = rt
            .block_on(Db::open(config, store, rt.handle().clone()))
            .expect("running it again finishes the formation");
        db.wait_ready(Duration::from_secs(60))
            .expect("every partition becomes ready");
        let mut written = std::collections::BTreeSet::new();
        for group in 1..200 {
            let group = rdb_core::contracts::ids::AffinityId(group);
            let put = db.put_in(group, b"zqk", b"zqv", None).expect("a put");
            written.insert(put.partition.0);
        }
        assert_eq!(
            written.len(),
            8,
            "every partition took a write: {written:?}"
        );
        db.shutdown();
        rt.block_on(cluster.shutdown());
    }

    /// Three real rEtcd voters, and one `Db` on them at `<dir>/run`, ready. The caller holds the
    /// `ENV` lock and shuts down the Db, then the cluster, on the runtime returned.
    fn ready_on_voters(dir: &std::path::Path) -> (tokio::runtime::Runtime, Cluster, Db) {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .expect("a runtime");
        let cluster = rt.block_on(
            Cluster::builder()
                .nodes(3)
                .storage(StorageKind::ROCKS)
                .timers(CONTROL_TIMERS)
                .start(),
        );
        rt.block_on(cluster.leader());
        let store: Arc<dyn ConfigStore> = Arc::new(
            config_client::GrpcClient::connect(
                cluster.client_endpoints(),
                config_client::GrpcClientOptions::default(),
            )
            .expect("a control client"),
        );
        let config = DbConfig {
            failover: None,
            partitions: None,
            ack_floor: true,
            dir: dir.join("run"),
            hold: Vec::new(),
            timeouts: Timeouts::default(),
            dedup_cap: None,
            dedup_retention: None,
            history_keep: None,
            history_budget_bytes: None,
            local: rdb_api::db::ALL_NODES.to_vec(),
            links: None,
            client: rdb_api::db::DEFAULT_CLIENT,
            boot: None,
            storage: rdb_api::StorageOptions::default(),
            addresses: None,
        };
        let db = rt
            .block_on(Db::open(config, store, rt.handle().clone()))
            .expect("opens");
        db.wait_ready(Duration::from_secs(60)).expect("ready");
        (rt, cluster, db)
    }

    /// #83 B2 (PR #159 review r2): `console_safe` shows each Unicode line separator and bidi
    /// format control as a visible `\u{..}` escape, exactly, beside the control-character and
    /// backslash escapes, and leaves other text, non-ASCII included, as it is. Cut: the
    /// `console_reorders` arm removed, red at U+2028 (passed through raw). Unit (<1 ms).
    #[test]
    fn console_safe_escapes_line_separators_and_bidi_controls() {
        for (c, shown) in [
            ('\u{2028}', r"\u{2028}"),
            ('\u{2029}', r"\u{2029}"),
            ('\u{061c}', r"\u{61c}"),
            ('\u{200e}', r"\u{200e}"),
            ('\u{200f}', r"\u{200f}"),
            ('\u{202a}', r"\u{202a}"),
            ('\u{202b}', r"\u{202b}"),
            ('\u{202c}', r"\u{202c}"),
            ('\u{202d}', r"\u{202d}"),
            ('\u{202e}', r"\u{202e}"),
            ('\u{2066}', r"\u{2066}"),
            ('\u{2067}', r"\u{2067}"),
            ('\u{2068}', r"\u{2068}"),
            ('\u{2069}', r"\u{2069}"),
            ('\r', r"\r"),
            ('\u{1b}', r"\u{1b}"),
            ('\\', r"\\"),
        ] {
            assert_eq!(
                console_safe(&format!("a{c}b")),
                format!("a{shown}b"),
                "{c:?}"
            );
        }
        assert_eq!(
            console_safe("gw-é.例:8443/ü?x=1"),
            "gw-é.例:8443/ü?x=1",
            "other text as it is"
        );
    }

    /// #83 B2 (PR #159 review): `admin route G` ends `addr none` while the owner's record is
    /// layout 1, and names the owner's app address once its record holds one (layout 2). The
    /// address is stored with CR, LF, ESC, a backslash, U+2028 and two bidi controls: the line
    /// stays one physical line, with each shown as its escape, while `RouteInfo::app_address`
    /// still returns the stored bytes exactly. The records are written before the first lookup, and the second after the
    /// one-second address cache, so no cached answer masks either. Cut: `route_line` prints
    /// the raw address, red at "one line". Integration (~5 s): three real rEtcd voters and one
    /// open.
    #[test]
    fn route_line_names_the_owners_app_address_on_one_line() {
        let _env = ENV
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let root = config_testkit::fs::temp_dir();
        let (rt, cluster, mut db) = ready_on_voters(root.path());
        let group = rdb_core::contracts::ids::AffinityId(7);
        let write = |node: u32, app: Option<&str>| {
            let record = rdb_core::authority::node::NodeRecord {
                node: rdb_api::NodeId(node),
                addr: format!("127.0.0.{node}:7100"),
                machine: format!("m{node}"),
            };
            let value = app.map_or_else(|| record.encode(), |app| record.encode_with_app(app));
            let leader = cluster.leader_now().expect("a control leader");
            rt.block_on(cluster.client(leader).put(PutRequest {
                key: Bytes::from(ControlKey::Node(rdb_api::NodeId(node)).encode()),
                value,
                expected_mod_revision: None,
                dedup: None,
            }))
            .expect("the node record is written");
        };
        for node in 1..=3 {
            write(node, None);
        }
        let line = route_line(&db, group);
        assert!(line.ends_with(" addr none"), "{line}");
        let owner = db.route(group).expect("a route").owner.0;

        let stored =
            "gw-1:8443\r\nroute group 7 partition 1 owner node 9 \u{1b}[31mx\\y\u{2028}\u{202e}z\u{2066}";
        write(owner, Some(stored));
        std::thread::sleep(Duration::from_millis(1_100));
        let line = route_line(&db, group);
        assert!(
            !line.contains(['\r', '\n', '\u{1b}', '\u{2028}', '\u{202e}', '\u{2066}']),
            "one line: {line:?}"
        );
        assert!(
            line.ends_with(
                r" addr gw-1:8443\r\nroute group 7 partition 1 owner node 9 \u{1b}[31mx\\y\u{2028}\u{202e}z\u{2066}"
            ),
            "{line}"
        );
        assert_eq!(
            db.route(group).expect("a route").app_address(),
            Some(stored),
            "the accessor returns the stored bytes"
        );
        db.shutdown();
        rt.block_on(cluster.shutdown());
    }

    /// Review F-004 (A-R219): `control lifecycle` rewrote `partitions/1` with
    /// `PartitionRecord::encode`, layout 2, so a fencing then serving round trip dropped the
    /// `PartitionRoot` the open wrote. The rewrite keeps the root: after the round trip it reads
    /// back unchanged, and the next open on the same folder becomes ready. Integration (~5 s):
    /// three real rEtcd voters and two opens.
    #[test]
    fn a_lifecycle_round_trip_keeps_the_partition_root_and_the_next_open_succeeds() {
        let _env = ENV
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let root = config_testkit::fs::temp_dir();
        let (rt, cluster, mut db) = ready_on_voters(root.path());
        db.shutdown();
        let key = ControlKey::Partition(PartitionId(1)).encode();
        let partition_root = || {
            let leader = cluster.leader_now().expect("a control leader");
            let read = rt
                .block_on(cluster.client(leader).get(GetRequest {
                    key: Bytes::from(key.clone()),
                }))
                .expect("partitions/1 reads");
            PartitionRoot::decode(&read.record.expect("partitions/1 is present").value)
        };
        let before = partition_root();
        assert!(before.is_some(), "the open wrote a root");
        for (lifecycle, says) in [
            (PartitionLifecycle::Fencing, "Fencing"),
            (PartitionLifecycle::Serving, "Serving"),
        ] {
            let line = set_lifecycle(&rt, &cluster, PartitionId(1), lifecycle);
            assert!(line.ends_with(says), "{line}");
        }
        assert_eq!(partition_root(), before, "the round trip keeps the root");

        let store: Arc<dyn ConfigStore> = Arc::new(
            config_client::GrpcClient::connect(
                cluster.client_endpoints(),
                config_client::GrpcClientOptions::default(),
            )
            .expect("a control client"),
        );
        let config = DbConfig {
            failover: None,
            partitions: None,
            ack_floor: true,
            dir: root.path().join("run"),
            hold: Vec::new(),
            timeouts: Timeouts::default(),
            dedup_cap: None,
            dedup_retention: None,
            history_keep: None,
            history_budget_bytes: None,
            local: rdb_api::db::ALL_NODES.to_vec(),
            links: None,
            client: rdb_api::db::DEFAULT_CLIENT,
            boot: None,
            storage: rdb_api::StorageOptions::default(),
            addresses: None,
        };
        let mut db = rt
            .block_on(Db::open(config, store, rt.handle().clone()))
            .expect("the next open succeeds");
        db.wait_ready(Duration::from_secs(60))
            .expect("the next open becomes ready");
        db.shutdown();
        rt.block_on(cluster.shutdown());
    }

    /// A-R211: `admin damage <set> --element K` with `--as newer` or `--as kind0` is refused
    /// before anything is written. A set member has no envelope, so the sealed record the flag
    /// names would only be bytes in it, which reads as damage (CORRUPT_HISTORY), never as a newer
    /// build's record: the echo `as=newer` over member-bytes damage misled the tester. The REPL
    /// prints the refusal as `usage: ...` and the run exits 1, as for any refused line. `--as
    /// digest` still damages the member. The help says both. Integration (~3 s): three real
    /// rEtcd voters and one open.
    #[test]
    fn damage_a_set_member_as_newer_or_kind0_is_refused_and_writes_nothing() {
        let _env = ENV
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let help = usage();
        for says in [
            "or any one entry being damaged is enough",
            "on a set --element takes",
            "`digest` only; `kind0` and `newer` are refused, and",
        ] {
            assert!(help.contains(says), "help lacks {says:?}");
        }
        assert!(
            !help.contains("clear is for a"),
            "the stricter wording is gone"
        );

        let root = config_testkit::fs::temp_dir();
        let (rt, cluster, mut db) = ready_on_voters(root.path());
        let x = || Value::Text("x".to_owned());
        db.write(
            b"s",
            Change::Set(vec![
                ElemOp::Add(x()),
                ElemOp::Add(Value::Text("y".to_owned())),
            ]),
            Some(Expected::Absent),
        )
        .expect("the set is written");
        let members = || Look::Members {
            after: None,
            limit: 10,
        };
        let version = |db: &Db| match db.read(b"s", members()) {
            Ok(ReadOk {
                seen: rdb_api::Seen::Members(page),
                ..
            }) => (page.collection.version, page.members.len()),
            other => panic!("the set reads: {other:?}"),
        };
        let before = version(&db);
        for how in ["newer", "kind0"] {
            let refused =
                damage_record(&db, &format!(r#"admin damage s --element "x" --as {how}"#))
                    .expect_err(how);
            assert_eq!(
                refused,
                format!(
                    "admin damage: a set member holds no envelope, so any bytes in it are \
                     damage; damage a set member with --as digest, or a newer build's set with \
                     the root and --as newer; not a member with --as {how}"
                )
            );
            assert_eq!(version(&db), before, "{how}: nothing was written");
        }
        damage_record(&db, r#"admin damage s --element "x""#).expect("digest is the default");
        let damaged = db.read(b"s", members()).expect_err("x holds bytes");
        assert!(
            damaged.detail.contains("set member record holds"),
            "{damaged:?}"
        );
        db.shutdown();
        rt.block_on(cluster.shutdown());
    }

    /// k325 P2 (k326): a put and an `admin clear` refused for a newer build's record say the
    /// next step, `open the folder with the newer build`, as embed.md does. Before, the put said
    /// only what it met and the clear only `not cleared`. Kind, retry and `no_mutation` are
    /// unchanged (A-R200). Integration (~3 s): three real rEtcd voters and one open.
    #[test]
    fn a_newer_build_s_refusal_names_the_next_step() {
        use rdb_core::contracts::errors::ErrorKind;
        const STEP: &str = "; open the folder with the newer build";
        let _env = ENV
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let root = config_testkit::fs::temp_dir();
        let (rt, cluster, mut db) = ready_on_voters(root.path());
        db.put(b"x", b"1", None).expect("x is written");
        damage_record(&db, "admin damage x --as newer").expect("the line parses");

        let put = db
            .put(b"x", b"2", None)
            .expect_err("a newer build's record");
        let clear = db
            .write(b"x", Change::Clear, None)
            .expect_err("a newer build's record");
        for (what, error, ends) in [
            ("put", &put.error, STEP.to_owned()),
            ("clear", &clear.error, format!("{STEP}; not cleared")),
        ] {
            assert_eq!(
                (error.kind, error.retry, error.no_mutation),
                (ErrorKind::IncompatibleVersion, RetryRule::Quarantine, true),
                "{what}: {error:?}"
            );
            assert!(
                error.detail.contains("written by a newer build: ")
                    && error.detail.ends_with(&ends),
                "{what}: {error:?}"
            );
        }
        db.shutdown();
        rt.block_on(cluster.shutdown());
    }

    /// Lead, on the 8e083a9 walk: `admin damage m --element K` (`--as digest`, the default)
    /// wrote the entry at a version above its root's, so a read answered `element version 3 is
    /// above its root's version 2`, not the digest fault the mode names, and a `map put` over
    /// the entry was refused. The tool now writes the root's own bytes in the same write, so
    /// both carry its version: a read meets the digest fault, and a put over the entry repairs
    /// it (ADR-rdb-0013 §10). Integration (~3 s): three real rEtcd voters and one open.
    #[test]
    fn damage_element_as_digest_reads_as_a_digest_fault_and_a_put_repairs_it() {
        let _env = ENV
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let root = config_testkit::fs::temp_dir();
        let (rt, cluster, mut db) = ready_on_voters(root.path());
        let int = |n: u64| Value::Integer(Int::from(n));
        let text = |t: &str| Value::Text(t.to_owned());
        let entries = (1..=3).map(|n| ElemOp::Put(int(n), text(&n.to_string())));
        db.write(b"m", Change::Map(entries.collect()), None)
            .expect("the map is written");

        damage_record(&db, "admin damage m --element 2").expect("the line parses");
        let members = Look::Members {
            after: None,
            limit: 10,
        };
        let fault = db
            .read(b"m", members.clone())
            .expect_err("entry 2 is damaged");
        assert!(
            fault.detail.contains("do not hash to the stored digest")
                && !fault.detail.contains("above its root"),
            "a digest fault: {fault:?}"
        );

        db.write(
            b"m",
            Change::Map(vec![ElemOp::Put(int(2), text("again"))]),
            None,
        )
        .expect("a put over a bad digest repairs the entry");
        let Ok(ReadOk {
            seen: rdb_api::Seen::Members(page),
            ..
        }) = db.read(b"m", members)
        else {
            panic!("the map reads again after the repair");
        };
        let read: Vec<_> = page
            .members
            .into_iter()
            .map(|member| (member.key, member.value))
            .collect();
        assert_eq!(
            read,
            [
                (int(1), Some(text("1"))),
                (int(2), Some(text("again"))),
                (int(3), Some(text("3")))
            ]
        );
        db.shutdown();
        rt.block_on(cluster.shutdown());
    }

    /// Issue #79 manual walk: `txn 1:b=2` landed in partition 2 and the line printed `p=1`.
    #[test]
    fn a_write_line_names_the_partition_it_landed_in() {
        use rdb_core::contracts::ids::{ClientId, RequestIdentity, TenantId};
        let ok = rdb_api::PutOk {
            request: RequestId(2),
            partition: rdb_api::PartitionId(2),
            generation: Generation(1),
            owner_epoch: rdb_core::contracts::ids::OwnerEpoch(1),
            seq: rdb_core::contracts::ids::Seq(2),
            outcome: rdb_core::contracts::txn::Outcome::Published,
            durability: rdb_core::contracts::txn::Durability::BufferedOnTwo,
            sent: Box::new(TxnRequest {
                api_version: rdb_core::contracts::version::API_VERSION,
                identity: RequestIdentity {
                    tenant: TenantId(1),
                    client: ClientId(1),
                    request: RequestId(2),
                },
                affinity: AffinityId(1),
                expected_generation: Some(Generation(1)),
                remaining_millis: 0,
                conditions: Vec::new(),
                mutations: Vec::new(),
                acked_below: None,
                pinned: Vec::new(),
            }),
        };
        let line = put_text(&Ok(ok));
        assert!(line.starts_with("ok p=2 "), "{line}");
    }

    /// #87 slice 2 (lr walk on a four-node run): `changes --at 4` was refused "a node is 1, 2
    /// or 3" before any call, so a copy that a move put on node 4 could not be tailed, nor a
    /// spare asked. `--at` takes any node to `MAX_NODES`; the other flags keep their defaults.
    /// Cut: `--at` parsed with `parse_node`, red at `--at 4`. Unit.
    #[test]
    fn f87_2_changes_at_takes_any_node() {
        let (from, source, max) = changes_args(&["--at", "4"]).expect("--at 4");
        assert_eq!(source, rdb_api::Source::Node(NodeId(4)));
        assert_eq!(from, rdb_api::FeedCursor::START);
        assert_eq!(max, rdb_api::feed::FEED_PAGE_RECORDS);
        let max_node = rdb_api::db::MAX_NODES;
        let at = max_node.to_string();
        let (_, source, max) = changes_args(&["--max", "2", "--at", &at]).expect("--at max");
        assert_eq!(source, rdb_api::Source::Node(NodeId(max_node)));
        assert_eq!(max, 2);
        let past = (max_node + 1).to_string();
        for bad in [vec!["--at", "0"], vec!["--at", past.as_str()], vec!["--at"]] {
            assert!(changes_args(&bad).is_err(), "{bad:?}");
        }
        assert_eq!(
            changes_args(&[]).expect("no flags").1,
            rdb_api::Source::Owner
        );
    }

    /// #87 review r1: what `changes` prints as `next=` is usable as `--from`. `START` and a full
    /// cursor round-trip through `cursor_text` and `parse_cursor`; a digest of the wrong hex
    /// length and a fourth component are refused.
    /// Cut: `parse_cursor` without its fourth-component check (`None`), red (`1:2:<hex>:9`
    /// accepted). Unit.
    #[test]
    fn f87_2_a_printed_cursor_parses_back() {
        let full = rdb_api::FeedCursor {
            generation: rdb_api::Generation(7),
            seq: rdb_api::Seq(42),
            digest: rdb_core::contracts::digest::Digest([0xA5; 32]),
        };
        for cursor in [rdb_api::FeedCursor::START, full] {
            let text = cursor_text(&cursor);
            assert_eq!(parse_cursor(&text), Ok(cursor), "{text}");
        }
        let hex = "a5".repeat(32);
        for bad in [
            format!("7:42:{}", &hex[..62]),
            format!("7:42:{hex}00"),
            format!("7:42:{hex}:9"),
        ] {
            assert!(parse_cursor(&bad).is_err(), "{bad}");
        }
    }

    /// A 3-voter mutual-TLS rEtcd of cluster `cluster` granting only the `rdb` client, a
    /// `--control-tls` folder of its fixture's client certificate, and its client endpoints
    /// followers first, so a client that cannot follow a leader hint fails (#80 S2 review r1).
    fn tls_control(
        rt: &tokio::runtime::Runtime,
        cluster: config_core::ClusterId,
        seed: u64,
    ) -> (
        config_testkit::Cluster,
        Vec<String>,
        std::path::PathBuf,
        Box<dyn std::any::Any>,
    ) {
        let voters = rt.block_on(
            config_testkit::Cluster::builder()
                .nodes(3)
                .cluster_id(cluster)
                .storage(config_testkit::cluster::StorageKind::Ephemeral)
                .mutual_tls(seed)
                .authz(config_testkit::cluster::AuthzKind::Static(
                    "[[grant]]\nprincipal = \"rdb\"\nprefix = \"\"\naccess = [\"read\", \"write\"]\n"
                        .to_owned(),
                ))
                .start(),
        );
        let leader = rt.block_on(voters.leader());
        let dir = config_testkit::fs::temp_dir();
        let pair = voters
            .fixture()
            .issue(config_testkit::CertProfile::client("rdb"));
        for (name, text) in [
            ("ca.pem", &pair.ca_pem),
            ("client.pem", &pair.cert_pem),
            ("client.key", &pair.key_pem),
        ] {
            std::fs::write(dir.path().join(name), text).expect("a control file");
        }
        let mut endpoints: Vec<String> = voters
            .followers()
            .into_iter()
            .map(|id| voters.client_endpoint(id))
            .collect();
        endpoints.push(voters.client_endpoint(leader));
        let path = dir.path().to_path_buf();
        (voters, endpoints, path, Box::new(dir))
    }

    /// A create-only put of `key` through `store`, and its exact read back (#80 S2 review r1).
    fn sentinel(
        rt: &tokio::runtime::Runtime,
        store: &dyn config_core::ConfigStore,
        key: &'static [u8],
    ) {
        let key = bytes::Bytes::from_static(key);
        let value = bytes::Bytes::from_static(b"over tls from a follower");
        rt.block_on(store.put(config_core::PutRequest {
            key: key.clone(),
            value: value.clone(),
            expected_mod_revision: Some(0),
            ..config_core::PutRequest::default()
        }))
        .expect("a create-only put over TLS");
        let read = rt
            .block_on(store.get(config_core::GetRequest { key: key.clone() }))
            .expect("the read back");
        assert_eq!(
            read.record.map(|record| (record.key, record.value)),
            Some((key, value))
        );
    }

    /// #80 S2 review r1: `connect_control` under `--control-tls` reaches a mutual-TLS rEtcd
    /// whose cluster is not the default, starting at a follower: a create-only put and its
    /// exact read back succeed. Cluster row (~3 s): a 3-voter TLS rEtcd, the only way to prove
    /// the constructor's TLS and cluster wiring.
    /// Cut 1: `connect_control` builds a plaintext client under a TLS folder: it reports
    /// `Insecure`, red at the transport-security assertion. Cut 2: it drops
    /// `.with_cluster_id`: the put fails `NotLeader` with the hint unfollowed, red (both
    /// observed 2026-11-19).
    #[config_log::retcd_test]
    fn s2_connect_control_puts_and_reads_back_over_tls_from_a_follower() {
        use config_core::ConfigStore as _;
        let rt = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .expect("runtime");
        let cluster = config_core::ClusterId::from_bytes([0x82; 16]);
        let (voters, endpoints, path, _dir) = tls_control(&rt, cluster, 812);
        let client = {
            let _entered = rt.enter();
            super::connect_control(&endpoints, Some(&path)).expect("the control client")
        };
        assert_eq!(
            client.capabilities().transport_security,
            config_core::TransportSecurity::MutualTls
        );
        sentinel(&rt, &client, b"s2-sentinel/rdb_dev-connect_control");
        drop(client);
        rt.block_on(voters.shutdown());
    }

    /// #80 S2 review r1: `--control-tls` without `--control` is refused (the run would start
    /// its own plaintext voters and read the folder never); with `--control` it parses, and
    /// `--control` alone still parses plaintext. Unit.
    #[test]
    fn s2_control_tls_needs_control() {
        let with = |words: &[&str]| super::parse(words.iter().map(|w| (*w).to_owned()));
        assert_eq!(
            with(&["--control-tls", "t"]).map(|_| ()),
            Err("--control-tls needs --control: the rEtcd it dials over TLS".to_owned())
        );
        let paired = with(&["--control", "10.0.0.2:7002", "--control-tls", "t"]).expect("parses");
        assert_eq!(paired.control_tls, Some(std::path::PathBuf::from("t")));
        let plain = with(&["--control", "127.0.0.1:2379"]).expect("parses");
        assert_eq!(plain.control_tls, None);
    }
}
