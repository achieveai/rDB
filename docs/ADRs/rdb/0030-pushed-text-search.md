# ADR-rdb-0030: Pushed-text search — the app stores text in rDB, a throwaway index beside it answers with ids

**Status:** Proposed
**Date:** 2026-12-28
**Spec:** `docs/rdb/design-specification.md` §3.1 (only the owner serves), §4.3.3 (object namespace),
§5.1–§5.3 (transactions, visibility), §8.1 and §8.4 (generations, read-only recovery). It amends none.

## Summary

- The app writes text under a document id. Search returns ids. The app looks up its own rows.
- The text is a normal rDB object, in the same workspace and the same transaction as the row.
- The word index (Tantivy, a Rust search library) lives in **memory** on the owner node. It is a copy.
- Writes never touch the index. **Each search first catches the index up with the stored text.**
- So there is no order between a write and the index to get wrong. Crash, unknown outcome, direct
  delete and rebuild are all the same step.
- An acknowledged add, edit or remove is seen by every search that starts after it, unless the answer
  says `recovery_mode` is true.
- One index per workspace. No search can reach another tenant's words.
- One new rDB call: a transaction that can also delete.
- Cost: a search after a write lists the workspace's ids. So v1 caps a workspace at 10,000 documents.
- **Slice 1 is built. At that cap it misses two of the five proposed targets, both speed.** See "Verification".

## Slice 1 contract

Built on main at `a3a7d60f`. This section says what the code does.

### Files

| File | Change |
|---|---|
| `Cargo.toml`, `Cargo.lock` | member `crates/rdb-search`; pin `tantivy` (below) |
| `rdb-search/src/lib.rs` | new: key helpers, `Search`, `Answer`, `Hit`, `SearchError`, the catch-up |
| `rdb-search/src/index.rs` | new: `WorkspaceIndex`, the only file that names Tantivy types |
| `rdb-search/examples/search_demo.rs` | new: the hands-on entry point |
| `rdb-api/src/db.rs` | `TxnDelete`, `Db::txn_with_deletes` |
| `rdb-api/src/db/scoped.rs` | `ScopedDelete`, `ScopedDb::txn_with_deletes`, `ScopedDb::is_of` (same database?) |
| `rdb-api/src/lib.rs` | exports the two new types |
| `rdb-storage/src/snapshot.rs` | `RocksSnapshot::cursor` |
| `rdb-api/src/host.rs` | one line: `list_answer` lists through that cursor |

**The cursor changes every list of objects in rDB, not only search.** The answers are the same. Before, each
id started new RocksDB iterators in every older generation. Now one page keeps one iterator per generation open.

```toml
# workspace: exact pin, no default features (no mmap, no zstd, no stemmer)
tantivy = { version = "=0.27.0", default-features = false }
```

No crate depends on `rdb-search`.

### Stored layout

```text
text of document D in workspace W  =  the byte object  TEXT_PREFIX || D  in W
TEXT_PREFIX = FF 66 74 73 31        ("\xFFfts1", 5 bytes; "1" is the layout number)
value       = the text's UTF-8 bytes, nothing else
probe id    = FF 66 74 73 30        ("\xFFfts0"), read by search, never written
```

- Ids starting `\xFFfts` are reserved. That is a rule for the app; nothing checks it. `0xFF` never occurs in UTF-8, so a text id cannot collide.
- A document id is at most **880 bytes**: `MAX_SCOPED_ID` (885) less 5. Over it: `TOO_LARGE`.

### New rDB call: a transaction that can delete

```rust
// db.rs
pub struct TxnDelete<'a> { pub group: AffinityId, pub object: &'a [u8], pub if_version: Option<u64> }
pub fn txn_with_deletes(&self, puts: &[TxnPut<'_>], deletes: &[TxnDelete<'_>], deadline: Duration)
    -> Result<Option<PutOk>, PutError>;
// scoped.rs
pub struct ScopedDelete { pub id: Bytes, pub if_version: Option<u64> }
pub async fn txn_with_deletes(&self, group: u64, puts: Vec<ScopedWrite>, deletes: Vec<ScopedDelete>,
    deadline: Duration) -> Result<Option<ScopedOk>, ScopedPutError>;
```

It compiles, checks the request, then sends. In order:

1. Refuse before the compile, nothing sent:
   - both lists empty, or one object named twice: `INVALID_ARGUMENT`;
   - two groups: `CROSS_AFFINITY`;
   - puts + deletes over `MAX_OPS` (255), or over the size sum: `TOO_LARGE`. A delete counts as a put of
     an empty value.
2. Compile puts and deletes (`compile_confirmed`). On a busy partition the owner cannot confirm "nothing to
   delete", and answers `UNKNOWN_OUTCOME`. Then:
   - **read each object to delete** (`is_stored`). The read waits only for the writes before it;
   - leave out the ones that are gone, and compile again;
   - all of it ends by `deadline`. A read that cannot confirm in time: `UNAVAILABLE`, `no_mutation`,
     "nothing was sent, call again".
3. Check each delete against the compiled request (`checked_deletes`):

| Found | Do |
|---|---|
| exactly one: the root's delete | keep it |
| none, `if_version: Some` | refuse `CONDITION_FAILED`, nothing sent, even if the whole compile is empty |
| none, `if_version: None` | already gone: the request **needs it to stay absent** (`Condition::Absent`), so a racing create is refused |
| anything else (map, blob, many records) | refuse `INVALID_ARGUMENT`, nothing sent |

4. Send.

- `Ok(None)`: no puts, no versions, and nothing was there to delete. Removing twice is safe.
- **Unpublished upload chunks.** An object can hold only the chunks of an upload that was never published.
  It reads as gone. So a delete of it is refused on a quiet partition, but may count as already gone on a
  busy one. The chunks stay either way.

### `rdb-search` signatures

```rust
pub const TEXT_PREFIX: &[u8] = b"\xFFfts1";
pub const MAX_DOCUMENTS: usize = 10_000;           // per workspace
pub const MAX_TEXT_BYTES: usize = 64 * 1024 * 1024; // per workspace
pub const MAX_OPEN_BYTES: usize = 256 * 1024 * 1024; // all open indexes; see "Memory"
pub const MAX_QUERY_BYTES: usize = 1_024;
pub const MAX_HITS: usize = 100;

pub fn text_key(document: &[u8]) -> Bytes;
pub fn text_put(document: &[u8], text: &str, if_version: Option<u64>) -> ScopedWrite;
pub fn text_delete(document: &[u8], if_version: Option<u64>) -> ScopedDelete;

pub struct Search { /* AsyncDb, open indexes, one permit */ }
impl Search {
    pub fn new(db: AsyncDb) -> Self;
    /// A `tenant` from another `AsyncDb` is refused: `Rdb`, `INVALID_ARGUMENT`.
    pub async fn query(&self, tenant: &ScopedDb, workspace: u64, words: &str, limit: usize,
        deadline: Duration) -> Result<Answer, SearchError>;
}
pub struct Hit { pub id: Bytes, pub version: u64, pub score: f32 }
pub struct Answer {
    pub hits: Vec<Hit>,        // best score first, at most `limit`
    pub matched: usize,        // every document that matches; more than `hits` means hits were cut
    pub documents: usize,      // in the index now, unreadable ones not counted
    pub fetched: usize,        // texts read by this call
    pub removed: usize,        // documents dropped by this call
    pub rebuilt: bool,         // this call started from an empty index
    pub unreadable: usize,     // stored under the prefix but not UTF-8 text
    pub recovery_mode: bool,   // as `ReadOk::recovery_mode`
}
```

There is no push call. The app puts `text_put(..)` or `text_delete(..)` in its own transaction:

```rust
tenant.txn(ws, vec![row, text_put(b"doc-1", "red bicycle", None)], deadline).await?;             // add, edit
tenant.txn_with_deletes(ws, vec![], vec![row_delete, text_delete(b"doc-1", None)], deadline).await?; // remove
```

| `SearchError` | When | Caller does |
|---|---|---|
| `NotOwner { partition }` | no node in this process leads the partition, or it stopped leading during the call | ask `AsyncDb::route(tenant.affinity(ws))`, send the search there |
| `Behind { documents }` | `deadline` passed first. `documents` is what the index holds, or 0 if the call never got the workspace's turn | call again; finished batches are kept |
| `WorkspaceTooLarge { documents, text_bytes }` | over a cap above. Both numbers are "at least": the walk stops there | split the workspace |
| `Query(&'static str)` | no words, over `MAX_QUERY_BYTES`, `limit` 0 or over 100 | fix the call |
| `Rdb(ApiError)` | an rDB read was refused | follow `ApiError::retry` |
| `Index(String)` | Tantivy failed or its task panicked (`JoinError`); that index is dropped | call again; it rebuilds |

**A search covers every document or it is an error.** `matched` shows when `limit` cut the hits.

### Index (`index.rs`)

- `Index::create_in_ram`. Nothing is written to disk.
- Field `id`: bytes, `INDEXED | STORED`. Field `text`: indexed with frequencies, not stored.
- Analyzer, the same for text and query: `SimpleTokenizer` then `LowerCaser`. Split at anything not a
  letter or digit; lower case. No stemming: `bikes` does not find `bike`.
- Query: `BooleanQuery::intersection` of one `TermQuery` per word. **All words must match.** No query syntax.
- Beside it, `known`: a `BTreeMap` from id to version, text length and an unreadable mark.
- `apply(removed, changed)`: one writer (1 thread, 15 MB), one commit, wait for merges, reload, update `known`.
- **Merge policy** (`merge_policy`). Tantivy keeps documents in segments and rewrites (merges) them.
  - Segments under 100 documents count as one size, and eight of one size merge. So an edit does not
    rewrite a large segment. Tantivy's default is 10,000, a whole workspace.
  - A segment with over 30% of its documents deleted is rewritten without them.
- `apply` and the search run in `spawn_blocking`. The index lock **and the permit** move in with the work,
  so a dropped caller cannot free them early. After an error or a panic the index is dropped.
- **Memory.** An index counts for 64 KiB, plus for each document its text, its id twice and 256 bytes.
  Over `MAX_OPEN_BYTES` the least recently used are dropped. An index with no documents is not kept.
- **What that limit does not bound.** It is an estimate, not a hard cap:
  - texts of 4 KB whose words are all different held 1.6 times their count; short texts at most 1.1 times;
  - the up to 15 MB of the one running writer is not counted;
  - an index in use counts but is never dropped, so many calls at once can go over;
  - **the process grew by about twice the count**: 45 to 47 MiB for an index that counts as 22 (one run, and
    allocator waste is in it). So plan for about 500 MiB of process memory when 256 MiB is in use.

### The ordering rule: catch up, then answer

`query` does this, holding the workspace's lock:

1. `token = Db::ownership(partition)?.token`. `None`: `NotOwner`. If the index was built under
   another token, throw it away and start empty.
2. Read the probe id with `ScopedDb::read`. Keep its `(generation, at)` and `recovery_mode`.
   Same pair as the last finished catch-up: nothing changed in the partition, go to 5.
3. Walk `ScopedDb::list(ws, TEXT_PREFIX, ..)`, 1,000 ids a page. A page's **range** runs from after the
   previous page's last id through this page's last id. With no `next`, it runs to the end of the prefix.
   - An id whose version is not in `known`: `get` it, and index the version the `get` returned.
   - A `known` id in the range but not on the page, or whose `get` finds nothing: remove it.
   - Not a byte string (`get` refuses `INVALID_ARGUMENT`), or not UTF-8: delete its old words, keep its
     version in `known` marked unreadable, and go on.
4. Every page done: store the pair from step 2, read **before** the walk. A write during the walk
   moves `at`, so the next search looks again.
5. Search. Then `Db::still_owner(partition, token)`. False: drop the index, answer `NotOwner`.

One permit per `Search` covers one page of ids, or one batch of texts and its `apply` (at most 1,000 texts or
8 MiB). So tenants take turns. The probe in step 2 takes no permit, so an unchanged search does not wait
behind another tenant's batch.

**A call can overrun its deadline.** Past it, a call still lists ids and reads up to 100 texts (`MIN_FETCHED`),
then answers `Behind` if any are left. Else a short deadline would index one document a call.

### Hands-on entry point

```bash
scripts/local-cluster.sh up --dir /tmp/fts/retcd --base-port 28400
cargo run -p rdb-search --example search_demo -- --dir /tmp/fts/data \
  --control 127.0.0.1:28402,127.0.0.1:28412,127.0.0.1:28422
```

It opens three data nodes in this process on real RocksDB. Tenant `demo`, workspace 1, 4 partitions
(`--partitions 1` for `promote`), search deadline 120 s (`--deadline-ms N`). Without `--control` the control
store is in memory: `reopen` works, a second run on the folder does not.

- The commands are in the header of `search_demo.rs`: `push`, `edit`, `remove`, `search`, `list`, `fill`,
  `wipe`, `reopen`, `promote` and more.
- Every command ends with a line that starts `ok` or `err`. The log is `<dir>/logs/search_demo.jsonl`. It
  holds no text and no query.
- A search prints `ok hits=[a@7 row=yes] matched=1 documents=1 fetched=1 removed=0 rebuilt=true unreadable=0 recovery=false ms=12`.

**First scenario, pass or fail:**

| Step | Must print |
|---|---|
| `push a red bicycle`, `search red` | hit `a` |
| `search red` again | hit `a`, `fetched=0 removed=0` |
| `edit a V green bicycle`, `search red`, `search green` | no hit, then hit `a` |
| `edit a V blue` with the old `V` | `CONDITION_FAILED`; `search blue` has no hit |
| `remove a`, `search green` | no hit, `removed=1` |
| `edit a V late`, then `remove a V`, after the remove | `CONDITION_FAILED` twice; still absent |
| `push a again`, `reopen`, `search again` | hit `a`, `rebuilt=true` |
| `ws 2`, `search again`; then `tenant other`, `ws 1`, `search again` | no hit, `documents=0`, both times |
| `tenant demo`, `ws 1`, `wipe`, `search again` | no hit, `documents=0` |
| `ws 3`, `fill 1500`, `search filler` | `matched=1500 documents=1500` |
| remove the last, 1,001st, 1,000th, then first id, in that order so each is at its page edge (`doc-01499`, `-01000`, `-00999`, `-00000`), `search filler` after each | `removed=1` each time; `documents` 1499, 1498, 1497, 1496 |

### Left out of slice 1

`txn_as` with deletes, a push wrapper, an "only if absent" put, phrases, prefixes, snippets, paging, a
`forget` call, search on a node that is not the owner, gateway, C#.

## Context

- Documents are often **changed and removed**, so those rules must be exact.
- One workspace is one affinity group, so one partition (`scope_affinity`). Row and text can share a
  transaction, and a search needs one node only.
- `ScopedDb::txn` takes byte puts only. Deletes in a multi-op request exist inside (`Db::delete_pack`).
- An object's version is the `seq` (position) of the write. `ScopedDb::list` gives it without the value.

## Decision

### 1. Add, edit, remove

| Case | Rule |
|---|---|
| Add or edit, no condition | Writes over what is there. It also **brings back** a removed id. |
| Edit with `if_version: Some(v)` | Lands only on version `v`. Use this for every edit. |
| What the condition covers | Only its own object. One failed condition refuses the whole transaction. |
| Row and text together | Both get the same version. Put the condition on the row; the text may go without. |
| Two edits at once | Never mixed. With versions: one lands, the other is `CONDITION_FAILED`. Without: the later one wins, or is refused `CONDITION_FAILED` too (rDB guards every put with the version it compiled against). |
| Late edit after a remove | With a version: refused. Without one: the document comes back. |
| Re-add a removed id | A normal add. It gets a new version. |
| `UNKNOWN_OUTCOME` | Settle it as any rDB write: `status_of` or `resend_within`. Search shows what is stored. |
| Row too big to delete in one transaction | Refused, nothing written. Delete the text first (search stops finding it), then call `ScopedDb::write(Change::Delete)` on the row until `Ok(None)`. |

### 2. `list` and `delete_prefix`

- `delete_prefix(ws, "")` (offboarding) destroys the texts too. That is why they live in the workspace.
- `list(ws, "")` shows the texts, after every UTF-8 id. The app skips ids that start `\xFFfts`.
- `delete_prefix(ws, "docs/")` deletes rows only. Also call it with `text_key(b"docs/")`.
- Search needs no notice of any of these. Its next catch-up sees the ids are gone.

### 3. What a search promises

- Every add, edit and remove acknowledged before the search started counts, unless `recovery_mode` is true.
- A write made **during** the search may or may not show, even half of one transaction. So a hit can name
  a row removed a moment ago. The app must accept "row not found".
- A write with no outcome yet is never shown. It holds reads back too, so the search may answer `Rdb`.

### 4. Failover, restart, equal versions

- **Verified: a `seq` can be reused.** A new generation starts at the recovery cutoff plus one
  (`TxnKernel::at_recovery`: `next_seq` is `cutoff_seq.next()`). A write above the cutoff is lost, and
  the next one takes its number (ADR-rdb-0010, the row "B ... holds seq 11 above cutoff 10").
- **Same id, same version:** under one owner token, the same text. Under two tokens, it proves nothing.
  So an index belongs to one `OwnerToken` (generation, owner epoch). New token: rebuild it all.
- Stale old owner: `still_owner` is false once its permission to write ends, so it answers `NotOwner`.
  A process paused after that check can still answer late, like any read.
- Read-only recovery: search works, with `recovery_mode: true`. The copy may lack recent writes.
- After a forced promotion that lost writes, read again before a conditional edit. A saved version can
  name a different write. This is true of every rDB object today.

### 5. Rebuild, tenants, placement

- Rebuild trigger: the first search of a workspace after a restart, a new token or an eviction. Nothing
  runs at start-up, because rDB keeps no list of workspaces. Until it is done: `Behind`.
- One index per (scope, workspace), and `query` takes a `ScopedDb`. So there is no tenant filter to forget.
- Tantivy's 15 MB minimum is per **open writer**, not per index. One permit means one writer per `Search`.
- Pushes work from any process: they are normal writes. Over a link, a node refuses deletes from an app
  not on its admin apps, until #154. Search works only in the process that runs the owner node.

### 6. Limits

- Text and row share one transaction: 255 ops and about 1 MiB in all. One value is at most 1,044,480
  bytes. Over: `TOO_LARGE`, nothing sent.
- Text in the row's own transaction adds no write. The 0.76 writes/s figure does **not** bind normal
  writes: `DbConfig::ack_floor` is on by default and lifts it. It binds `txn_as` and `write_as`.
- Words need separators. Chinese or Japanese text without spaces is one long word, so v1 does not serve it.
- An accent typed as one letter and as letter plus mark are different words: the two `café` do not match.

### 7. Erasure: remove is not erase

Removed text stops matching at once: no search that starts after the remove finds it. Its bytes can stay:

| Where removed text can stay | How long |
|---|---|
| Search memory | until a later search rewrites its segment, at the latest once over 30% of it is deleted; or until the index is dropped (eviction, restart, the first search after an owner change). **No time limit.** |
| `History` on each copy | at least 30 min by default (`history_keep`); longer while a copy needs it |
| RocksDB files | until compaction; trimmed `History` space is not reclaimed by default |
| **An older generation on disk** | after a restart or failover, a delete hides the old value but leaves its bytes. ADR-rdb-0010 O4 (reclaim) is open, and no code for it was found. **No time limit.** |
| Disk backups | their own life |

## Options rejected

| Option | Why not |
|---|---|
| Word lists stored inside rDB | One op per word: a document with over 255 different words does not fit one transaction. |
| Index fed by the change feed | Needs a cursor, a start point (issue 150) and loss handling. Catch-up needs none. |
| Push tells the index | A hook misses direct writes, `delete_prefix`, crashes and other processes. |
| Index on disk | Every new token rebuilds, so the files are never reused. They only add old text to erase. |
| One shared index per node | Needs a tenant filter in every query, and mixes scores. |

**Worst failure of the choice:** a big, busy workspace lists its ids on every search. See "Speed".

## Consequences

- `rdb-search` points at `rdb-api`, never back (ADR-rdb-0002).
- The text layout (`\xFFfts1`) is stored data. Changing it means moving data.
- Slice 1 is this contract. Next, 2: `forget` and an `embed.md` section. 3: forward a search to the owner,
  gateway, C# (own design).

## Verification

- By hand, on real rEtcd: 28 scenarios on a debug build; 16 after the fixes to deletes and to the memory count;
  6 on the final release build, one of them a kill -9 in the middle of writes. All passed.
- Only tests cover two cases: this node removed during a delete, and a damaged object on a busy partition.
- Tests: `rdb-search/src/tests.rs`, `src/index/tests.rs`; `rdb-api` `txn_deletes_tests`; `rdb-storage`
  `snapshot_cursor`.
- Speed: final release build, real disk, one partition, 10,000 documents of 2 KB, one run (2026-12-29).
  **The targets are proposals.**

| # | Measure | Proposed target | Measured | |
|---|---|---|---|---|
| 1 | first search (full rebuild) | 10 s | 2.2 s, slowest of 5 | met |
| 2 | search after one edit, p99 | 100 ms | **175 ms** new database, **190 ms** after reopens. Earlier runs: 173 to 213 | **missed** |
| 3 | search with nothing changed, p99 | 10 ms | 0.4 ms | met |
| 4 | another workspace's write on the same partition, p99, during edits | twice idle, 8.8 ms | **27 ms** | **missed** |
| 4 | the same, during a rebuild | twice idle, 8.8 ms | 6.5 ms | met |
| 5 | extra process memory for that workspace | 64 MiB | 45 to 47 MiB; the first index 77, of which about 30 is one-off | met after the first |

**Why two are missed.** To list an object, `list_objects` checks a SHA-256 hash over its **whole text**. That is
78 ms for 10,000 texts of 2 KB, on this machine. A page of 1,000 ids also holds the owner's thread, so other writes wait.
Smaller workspaces do better: gate 2 was 61 ms at 1,000 documents and 89 ms at 3,000 (one run each).

### Speed: the owner chose B (2026-12-29)

`list_objects` keeps the check for every caller. It is how a list notices damaged data. The choices were:

| Choice | Gate 2 / gate 4, p99 | Cost |
|---|---|---|
| A. Keep it, with looser targets | 173 to 213 / about 27 ms | none now |
| **B. Add a list only for search (chosen, not built yet)**: ids and versions, no hash | 93 / 6.7 ms in a throwaway build, one run each | about 190 lines plus tests (estimate), and a new protocol version unless it is refused between nodes. Such a list does not notice a damaged text; reading the text still does |

Later and larger: ask `Db::changes` for the changed ids, and list only to rebuild. It has no way yet to start
"from this read on". The caps in decision 3 below were proposed before these measurements.

## Decisions for the owner

1. **Index in memory only?** Recommend yes. A restart costs one slow search per workspace.
2. **Texts visible in `list(ws, "")`?** Recommend yes. The other choice hides them from offboarding.
3. **Caps of 10,000 documents and 64 MiB of text a workspace?** Recommend yes, until the gates are measured.
4. **All words must match, no stemming?** Recommend yes for v1.
5. **Is "remove is not erase" acceptable?** Recommend yes for v1, said plainly to users. A legal erase
   promise needs ADR-rdb-0010 O4 first.

## References

- ADR-rdb-0002, 0010, 0027, 0029. `docs/rdb/embed.md`, sections on scopes, size limits, the dedup window,
  fencing and `route`.
- Tantivy 0.27.0 source: `IndexWriterOptions`, `MEMORY_BUDGET_NUM_BYTES_MIN`, `ReloadPolicy`, `LogMergePolicy`.
