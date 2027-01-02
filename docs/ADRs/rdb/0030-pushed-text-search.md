# ADR-rdb-0030: Pushed-text search — the app stores text in rDB, a throwaway index beside it answers with ids

**Status:** Proposed. The plan was approved on 2026-12-29. Slices 1 to 5, the faster load, typing
mistakes and the unfinished last word are built. The saved copy of the index was dropped.
**Date:** 2026-12-28; rewritten 2026-12-29 for conversation memory; slices 2 and 3 added 2026-12-31, slices 4,
5, the faster load, typing mistakes and the unfinished last word 2027-01-01
**Spec:** `docs/rdb/design-specification.md` §3.1 (only the owner serves), §4.3.3 (object namespace),
§5.1–§5.3 (transactions, visibility), §8.1 and §8.4 (generations, read-only recovery). It amends none.

**How to read it:** **BUILT** is what the code does. **PLANNED** is agreed and does not exist yet.

## Summary

- The app pushes text into rDB, in groups such as conversations. Search answers with document ids.
- Two questions. **Recall:** a whole message, any word may match. **Typed:** a few words or a question, and most
  of them must match.
- The stored text is the truth. The word index (Tantivy, a Rust search library) is a copy in the owner's
  **memory**, one per user. It can be thrown away and rebuilt.
- One rule keeps group writes in order: read the group's facts, then write only if they have not changed.
- Every search looks at the store again before it answers. So nothing removed before that look is returned.
- Sized for about 1,000 active users on one machine.
- **The weak spot today:** a user with much text (30 MiB) who comes back after a quiet time waits 1 to 1.7 seconds
  for the first recall, and up to 3 while many others come back too. The app can warm the index first.

| | Content | State |
|---|---|---|
| Faster list | ids and versions without opening the values | BUILT |
| Slice 1 | final stored form, push, delete a group, recall with a hit check | BUILT |
| Slice 2 | catch-up by marker, recall that does not wait, idle unload, warm-up, 8 writers | BUILT |
| Slice 3 | recall: filters by tag and date, word endings, common words, pasted text, newer first | BUILT |
| Slice 4 | remove one document, move a group, restore a group | BUILT |
| Slice 5 | a typed search box that forgives a missing word, with the same filters | BUILT |
| Faster load | a returning user's texts are read in bulk, off the owner's thread | BUILT |
| Typing mistakes | a typed search guesses a word that is close, and says so | BUILT |
| Unfinished word | a call of its own for somebody who still types finds `bicycle` by `bicy` | BUILT |
| Real cluster | three rEtcd and three rDB processes, stopped while people search | TESTED |

## Context

- An assistant should remember what a user said before. The question is then a whole message, not keywords.
- Documents are edited and removed. A removed one must not come back, also not through a late retry.
- One workspace is one affinity group, so one partition (`scope_affinity`). A search needs one node only.
- An object's version is the `seq` (position) of the write that made it.
- The raw conversations live elsewhere: other workspaces, or outside rDB. One transaction cannot span two
  affinity groups. So the search text has its own transaction.

## Decision

### 1. One space per user, documents in groups (BUILT)

- A **space** is one workspace of the user's scope. It holds all search texts of that user.
- A **group** is one conversation, for example. Its id is 16 bytes, chosen by the app, never used again for
  something else.
- A **document** is one text in a group. Its id is the group, then a `rest` the app chooses. All `rest`s of
  an app have one form of fixed length.
- Tags sit on the group and on each document. A tag is not a permission: only the scope separates users.
- The app pushes the text it wants found, and keeps its own store. **If a push fails, the app must push
  again.** No shared transaction does it for the app.

### 2. Stored form (BUILT, final)

| Record | Object id | Value |
|---|---|---|
| Text | `FF 66 74 73 31` (`\xFFfts1`), group, rest | `FF 01`, head length (4 bytes, big-endian), head, the text in UTF-8 |
| Facts of a group | `FF 66 74 73 32` (`\xFFfts2`), group | `FF 01`, fields |
| Marker of a space | `FF 66 74 73 30` (`\xFFfts0`) | `FF 01`. Only its version counts |

`01` is the form number. Head and fields are one map of rDB's canonical CBOR (ADR-rdb-0012).

| Field | In | Rule |
|---|---|---|
| `tags` | text, facts | list of byte strings, in byte order, each once. At most 32, each 1 to 64 bytes. Always there, may be empty |
| `when` | text | milliseconds since 1970 UTC. Left out when undated |
| `deleted` | text, facts | the record is a **mark**: what was there is gone, whatever else the map holds |
| `life` | facts | a whole number: the version of the facts that the last delete or restore replaced. Every other write keeps it. Left out in a group that was never deleted, and in a mark over nothing |

| Example | Value in hex |
|---|---|
| Text "Hi", tag `kind:turn`, 2026-12-01 00:00 UTC | `FF 01  00 00 00 1F  A2  64 74 61 67 73  81  49 6B 69 6E 64 3A 74 75 72 6E  64 77 68 65 6E  1B 00 00 01 A2 2E E6 B0 00  48 69` |
| Text "Hi", no tag, no date | `FF 01  00 00 00 07  A1  64 74 61 67 73  80  48 69` |
| Mark in place of a text | `FF 01  00 00 00 0A  A1  67 64 65 6C 65 74 65 64  F5` |
| Facts, tag `ws:home` | `FF 01  A1  64 74 61 67 73  81  47 77 73 3A 68 6F 6D 65` |
| Facts of a deleted group | `FF 01  A1  67 64 65 6C 65 74 65 64  F5` |
| Facts, tag `ws:home`, life 500 | `FF 01  A2  64 6C 69 66 65  19 01 F4  64 74 61 67 73  81  47 77 73 3A 68 6F 6D 65` |
| Facts of a deleted group, life 500 | `FF 01  A2  64 6C 69 66 65  19 01 F4  67 64 65 6C 65 74 65 64  F5` |
| Marker | `FF 01` |

- **How it may grow.** A program keeps a field it does not know and ignores it. So a change that hides or
  limits a text needs a new form number, never a field.
- **What a reader does.** An unknown form, a broken record, or a text without readable facts is never a hit.
  It is counted in `unreadable`. A push refuses to write over an unknown or broken record.
- **Text without a head**, from the first build: not a hit, counted. A push may replace it.
- Ids that start `\xFFfts` are reserved. That is a rule for the app; nothing checks it. `0xFF` never occurs
  in UTF-8, so a text id cannot collide.
- A group plus `rest` is at most 880 bytes: `MAX_SCOPED_ID` less the 5 of the prefix.

### 3. One rule for every group write (BUILT)

**Read the group's facts first. Then write in one transaction that always rewrites the facts, only if they
are still at that version.**

So the writes to one group happen one after the other. Facts that did not change mean texts that did not.

- **`push`:** read the facts; create them alone if there are none; list the group's texts once, and
  read only the documents that may exist; then one transaction with the texts, the facts byte for byte as read,
  and the marker. All documents or none.
  - Tags for the group count only when the group is new. So an old retry cannot change them.
  - **At most 253 documents a call** (255 operations less facts and marker), and about 1 MiB in all.
  - A push that is wrong or too large is refused before the group is made. One that fails later can leave an
    empty group with its tags. It matches nothing.
- **`delete_group`:** write the mark over the facts, whatever is there. **From here no search returns the
  group**, and a late push is refused, also for a group that never existed. Then clear: delete the texts,
  254 a transaction, each one rewriting the mark only if it is unchanged.
  - A slow clear that goes on after a restore is so refused at its next batch.
- **`remove_documents`:** as `push`, but each document becomes a mark. So a later push of it is refused.
  - It asks no questions: an id that was never pushed is blocked too. **A mistyped id is so blocked for good,** until
    the group is deleted and restored.
  - It also creates a group that does not exist, with the tags given. A later push does not change those.
- **`set_group_tags`:** new tags in place of all old ones. It writes the facts and the marker, never a text. So it
  takes about as long for 5,000 texts as for one. Tags are compared byte for byte.
  - Two moves that overlap have no order: the last to end wins. So an app moves a group from one place at a time.
- **`restore_group`:** clear what is left, marks of single documents too, then write live facts over the mark. Until
  that last write the group is hidden. It comes back empty: the app pushes its texts again.
- **Each call is for one life of the group: the one it saw when it first looked.** Each delete and each restore begins
  another life, and `life` tells them apart. A call that tries again and finds another life writes nothing.
  - **So a restore that still runs cannot undo a delete that said `Cleared`.** The delete writes the mark again even
    when it finds one. If the restore lands first, the delete says `Restored`, and the group is alive.
  - Of two deletes at once, one clears and the other says `Unsure`. An app that calls again waits a random 50 ms or
    more first, longer each time. Without a pause, two callers took the clearing from each other for 12 s and more.
  - A call that first looks after the restore is taken, also an old one that the app sends late. **So an app ends its
    old calls before it restores.**
- **A lost race** starts again from the facts, 5 to 50 ms apart, until the deadline.
- **The deadline holds** for all five calls. No write starts with less than 100 ms left: a shorter deadline is
  always `Busy`, and hides nothing.
- **An unknown outcome** is sent again as the same request until the deadline, at most 250 ms apart, or until rDB
  no longer knows the write. It cannot land twice: it names the facts version, and the first landing changed that.
  A clearing batch is not sent again: the clearing reads the mark and lists what is left.
- **A version counts only in the generation it was read in** (section 9). Each write names that generation. When
  another one rules, rDB refuses it, and the call writes the marker alone and starts again from the facts. The marker
  first, because right after a recovery a read may still name the old generation.
- **No room in rDB** (`OVERLOADED`, nothing written) is asked again after 1 to 10 ms, until the deadline.

The app writes these records only through these functions.

### 4. What the app gets, and what it does (BUILT)

| A write answers | Means | The app |
|---|---|---|
| `Ok` | done; a search that starts now goes by it | nothing |
| `Cleared` | hidden, no text left | nothing |
| `Hidden` | hidden, but some texts are still stored | calls `delete_group` again. If it never ends, the log's `group_clear_stopped` says what kind of error is in the way |
| `Restored` | somebody restored the group meanwhile | calls again **only if** the group is deleted in its own store. Else that deletes the restored group |
| `Unsure` | it was hidden, and texts may still be stored: rDB did not say whether somebody restored it, or another delete took over | the same |
| `GroupDeleted` | nothing written: the group was deleted, perhaps also restored since | looks in its own store. Deleted there too: drops the call. Alive there: makes the call that fits now, a remove too |
| `DocumentDeleted` | nothing written: it names the documents that were removed | drops those, pushes the others again |
| `NoGroup` (move, restore) | nothing written: nobody ever pushed to it | nothing |
| `NotDeleted` (restore) | the group is open. After a restore without a clear answer: that one got through | nothing |
| `Changed` | not written: another writer changed the documents it names during the call | looks in its own store, pushes again if its text is the newer one |
| `Busy` | nothing written: the deadline is up; others were faster, rDB had no room, or it is recovering and can only read | calls again later. **After a delete: the group is not hidden yet.** After a restore: it is still hidden, and the call goes on where it stopped |
| `Unsettled` | perhaps written: rDB did not say | looks in its own store and makes the call that fits **now**, never the old one |
| `Unreadable` | nothing written: a newer program wrote a record, or it is broken | updates the program. The way out is `delete_group` |
| `Invalid` | the call is wrong: no document, one id twice, a bad tag | fixes the call |
| `Rdb` | rDB refused, for example `TOO_LARGE` | follows `ApiError::retry` |

**`Changed` is only about calls that overlap.** Of two pushes one after the other, the later one stays. So
push one document from one place at a time.

| `query` or `recall` answers | Means | The app |
|---|---|---|
| `NotOwner` | no node in this process leads the partition | asks `AsyncDb::route`, sends the search there |
| `Behind` | the deadline passed while the index was catching up | calls again; finished work is kept, and a recall's first load goes on by itself. It can come late, because a started batch is finished first: about 0.13 s after a deadline of 0.3 s, 0.4 s after one of 1 s |
| `WorkspaceTooLarge` | over a cap of section 8 | nothing helps yet but fewer texts |
| `Query` | nothing to look for (typed only: no word and no filter, or only signs such as `?!`), text too long, a wrong limit, an empty list of tags, or dates the wrong way round | fixes the call |
| `Rdb`, `Index` | a read was refused; the index failed | follows `ApiError::retry`; calls again |

### 5. Search

**How the index catches up (BUILT):**

1. Take the user's index. Made under another `OwnerToken` (generation, owner epoch): start empty.
2. Read the marker. Same version as at the last catch-up: nothing to do.
3. List the facts, then the texts of only those groups whose facts moved. Read what is new, and again each text
   whose group has other tags now. Drop what is gone.
4. Search. Then `Db::still_owner`; false gives `NotOwner`.

Up to 8 pages or index commits run at once, for all users together. **What a write past the helpers adds or
changes is seen only after the next push to its group, or when the index is next loaded,** because it moves neither
the marker nor the facts. The hit check drops a text deleted that way.

**Who waits for it (BUILT):**

| Call | Waits | Promise |
|---|---|---|
| `query`, and `recall` with `Fresh::Now` | yes | every write acknowledged before the call counts, unless `recovery_mode` |
| `recall` with `Fresh::Held` | only when nothing is loaded | may miss new text, and then says `behind`. A catch-up starts 10 s after that recall |

- `Fresh::Held` still checks its hits (below), so it never returns what was removed before that look.
- A text pushed again under the same id is found by neither its old nor its new words until the catch-up.
- The 10 s start at a recall, not at the push. Someone who asks for the first time later still misses once.

**Typed, `Search::query` (BUILT):**

- Words are cut as in recall: the same endings, accents and common words. No query syntax.
- **So `All` does not mean every word that was typed.** About 400 everyday words do not count, `work`, `new` and `help`
  among them: `work report` answers every text with `report` as `All`.
- Each hit has a `fit`, and hits come in this order, then by score, then the newest first:

| `fit` | The document holds |
|---|---|
| `All` | every word that counts, or another ending of it |
| `Guessed` | every word that counts, at least one of them only by a close word |
| `Most` | at least 60% of them, rounded up: 2 of 3, 3 of 4, 3 of 5. Some may be guesses |
| `Weak` | at least one, or a guess for a word of 6 letters or more. Only when nothing better passes the filter, or below a guess, see there |

- A question of only common words: every word counts, as typed, and there are no weak answers.
- **The filter comes first.** `fit`, `Weak` and the counts see only living documents that pass it.
- No words but a filter: what passes, the newest first, undated last. All are `All`.
- `limit` counts groups, one hit each, its best document. `matched` counts documents, `groups` all groups.
- **The order is the same after a reload,** in recall too. A score depends on the texts, never on how the index is cut
  into segments.
- It has the same hit check as recall (below). `matched` and `groups` are counted before it, once.
- `behind`: something was pushed, moved or removed **during** the call. A text may be missing, and the two numbers
  may be off. **A whole group can be missing**, also one with a text that nobody touched: when the group was moved,
  or when its better text went. Searching again shows it. There is no second try inside the call.
- Only whole words match: `bicy` does not find `bicycle`. For that there is the call below.
- **Typing mistakes.** Only when no document that passes the filter holds every word that counts:
  1. Words that none of them holds are taken for misspelled: at most 4, the longest first.
  2. If that does not help, the stored ones too, as a mistake may itself be stored somewhere. Only in a question of at
     most 4 words that count, and only for documents that then hold every word, unless another one held more of them
     before this step.
- **How close:** one letter too many, missing, wrong, or changed places with the next. From 8 letters on two such
  mistakes, when no stored word is closer. No guess under 4 letters, over 40 bytes, with a digit, or for and to an
  everyday word: `tommorow` does not find `tomorrow`.
- At most 20 close words, those in most documents first. `guesses_cut` says that a limit left some out.
- A stored word stands for one typed word only. Else `Lena Lina` shows a text about Luna as holding both.
- **A guess never removes a text that holds as many typed words as the best one shown.** That one stays below, as
  `Weak`. Else `Mark contract` shows what Mary signed, and no longer what Mark said.
- **A guess never uses a word that is held only by removed texts or outside the filter,** and the answer does not tell
  which word was guessed.
- **A correct word that nobody stored can bring up a similar one:** `goat` finds `boat`. So the app must show
  `Guessed` as a guess, and `Weak` as "nothing fits".

**While somebody types, `Search::query_while_typing` (BUILT):**

- As `query`, but the last word may be only the beginning of a stored one: `red bicy` finds the red bicycle. It is
  unfinished when the text ends in a letter or digit.
- **A call of its own, so that agents see no change.** They send `red bicycle` without a last space too.
- **From 3 letters.** In 10,000 pieces of English manuals a usual beginning of 2 letters is in 51% of them, one of 3 in
  19%.
- **It waits while it can still become an everyday word:** `receipt fro` keeps the list of `receipt`. But the only word
  typed does not wait, so `mon` shows Monday.
- **No new `fit`.** A text with the catalogue is `All` for `cat`. A beginning counts 0.25 in the score, another ending
  0.5, the word itself 1.
- It is never taken for a mistake. Finished words before it are. A stored word still stands for one typed word.
- No limit that cuts: it would drop right texts silently.
- **What the app does:**
  - It asks from the third letter on, about 150 ms after the last key, one call at a time for each search box. A call
    that is dropped runs to its end.
  - On Enter it calls `query`. If that finds nothing, or its first hit fits worse than the first one that
    `query_while_typing` gave for the same text, the list stays.

**Recall, `Search::recall` (BUILT):**

- Any telling word may match. The 12 rarest that some document holds count; the others do not. "Some document"
  means a living one that passes the filter. But how rare a word is, is counted over all living ones.
- A document needs 30% of the weight of those words, and at least two of them. One is enough when the message
  has at most three different telling words.
- **Common words do not count:** 394 English words, such as `the`, `please` and `thanks`. So most small talk recalls
  nothing. Two exceptions, because silence on a plain question is worse than one text too many:
  - Written as a name inside a sentence (`Will`, `Go`), a common word counts.
  - A message without a known telling word is judged by `back`, `go`, `may`, `will`, `work` and `write`, if it also
    has a word for the speaker or a question word. So "Where do I work?" finds "I work as a welder". The price:
    here one word is enough, so "Ok, I will" recalls every text with `will`, up to `Ask::limit`, and "I'm back" the
    back pain.
- **Endings:** `repairing` finds `repaired`. English only. The endings are cut from the message and from the words
  the index holds, at query time; nothing stored depends on it. Another ending than typed counts half, for the
  order only.
- **Pasted text** (`Ask::pasted`, at most 16 KiB, as the message) is judged by itself. A document that fits either
  is a hit.
- **Newer counts more:** a document that is old or has no date gets half the score of a new one; the lead halves in 30
  days. Equal scores: the newest first, undated last, then by id.
  This is weak on purpose: an older text whose words fit better still comes first. **So the app hands the dates to
  the agent together with the texts.**
- **`Filter`:** from a time, before a time, tags (one of each list), without tags, without groups such as the
  conversation that is going on. A document has its own tags and those of its group. One without a date does not
  pass a date.
- One hit a group, its best document. Nothing fits: no hit, no error.
- **The hit check.** One read, `versions_of`, asks for the versions of the hits' texts and facts. A text that
  changed or went is dropped, and so is a hit whose group is no longer live, or got or lost a tag that the filter
  names. The next best takes its place. A look asks for the best text of each group first, not for
  the next 100 texts: else 100 conversations of 50 texts that fit alike need 50 looks. Facts that only
  moved are read again, since every push moves them.
- So a moved group can be missing for a moment, even when its old and its new tags both pass. The answer then says
  `behind`.
- So a remove acknowledged before that look is never returned. One that lands during it can be.
- **It compares words, not meaning.** `car` does not find `automobile`. "When were we in the US?" finds nothing,
  because `us` in capitals is not taken for a name.

**Load, unload and close (BUILT).** The app calls all three. Nothing is unloaded for its age unless the app asks;
past the memory limit of section 8 the least recently used go by themselves.

- `Search::warm`: a hint that a user is likely to search soon, such as when they open the app. It loads the index
  in the background, two at a time. A search does not wait in that queue.
- `Search::unload_idle`, about every 30 s: drops an index 20 minutes after its last search, or one minute after
  a warm-up that no search followed. The minute starts when the load has ended.
- `Search::close`, **before the database is shut down**: no waiting warm-up or catch-up begins any more. One that
  has begun goes on, for about a minute at most, and shutdown is refused until it has ended. Without `close` the
  whole queue of warm-ups runs first.

- A recall whose deadline passes during the first load starts such a warm-up by itself. So asking again is enough.

### 6. The faster list, the check read and the bulk read (BUILT, owner's process only)

- `ScopedDb::list_versions`: ids and versions under a prefix. `ScopedDb::versions_of`: the versions of up to
  1,000 named ids, from one view.
- These two open no value. **So damage in a text that is already indexed is not noticed.** Reading the text still
  notices it.
- **`ScopedDb::list_values`** loads an index: ids, versions and values, a page at a time, in one walk.
  - The owner checks the read as always. Then it lends the page's view (`LentView`), and the caller walks, checks
    and decodes on its own thread. So a load hardly takes time from the owner.
  - A page ends at its `limit`, or once it holds more than 256 KiB.
  - A damaged value is an entry of its own. Search skips it when its group is deleted, and counts it as `unreadable`
    when its group has no facts. Else the load is refused, and the error names the object.
  - When a walk fails, the owner reads the same page itself. So it meets the fault too, and acts on it as always.
  - **A node ends only when every lent view is back.** That is a page, so milliseconds, but it has no time limit.
    After 1 s the log says so once: `node_waits_for_lent_views`.
- None of the three has a form on the wire. A process that does not run the owner gets `NOT_PRIMARY`, nothing read.
  So search runs only in the owner's process.
- `push` and `delete_group` use normal calls and work from any process. But over a link a node refuses
  deletes from an app that is not one of its admin apps, until #154. `delete_group` then hides and answers
  `Hidden`.
- `ScopedDb::list` keeps checking every value for all its callers.

### 7. A transaction that can delete (BUILT)

`Db::txn_with_deletes` and `ScopedDb::txn_with_deletes` take puts and deletes. Clearing a group needs it.

- Puts and deletes together: one group, at most 255, each object named once.
- A delete of something absent, without a version, counts as done, **and the request then needs it to stay
  absent**. With a version: `CONDITION_FAILED`, nothing sent.
- Only an object that is one record can be deleted this way. A map, set, list or blob: `INVALID_ARGUMENT`.
- `ScopedDb::txn_with_deletes` can name the generation its versions were read in, `read_in`. In another one:
  `GENERATION_CHANGED`, nothing sent. The compile that is sent is the one compared, and the kernel refuses it if yet
  another generation rules when it arrives.
- On a busy partition the owner cannot confirm "nothing to delete" at once. Then the call reads each object
  first, inside its deadline.
- An object that holds only the chunks of a never published upload reads as gone. A delete of it is refused
  on a quiet partition, and may count as already gone on a busy one. The chunks stay.

### 8. Index and limits

**BUILT:**

- Tantivy, pinned `=0.27.0`, no default features but `stemmer`, `Index::create_in_ram`. Nothing on disk. `index.rs` is the
  only file that names its types; `stored.rs` the only one that knows the bytes.
- `stemmer` adds one crate, `frostem` (BSD-3-Clause, no dependencies). A new version of it changes nothing stored.
- Words are split at anything not a letter or digit, in lower case. So Chinese or Japanese text without
  spaces is one long word and is not served.
- Accents are folded: `cafe` finds `café`. So a foreign word can become a common English one: `thé` counts as `the`.
  Only for Latin letters. An accent stored as a sign of its own after its letter, as in file names from a Mac, still
  cuts the word there, so that word is not found.
- Segments under 100 documents merge as one size, so an edit does not rewrite a whole index. A segment with
  over 30% deleted is rewritten.

| Limit | Value |
|---|---|
| Stored texts a space, marks too, but not those of a deleted group | 100,000 |
| Text a space, with the texts' own tags | 256 MiB |
| All open indexes, counted (`MAX_OPEN_BYTES`) | 8 GiB, then the least recently used go. The end of a warm-up counts as a use. A safety net |
| Pages of ids and index commits at once, all users | 8 |
| Warm-ups at once | 2 |

- Past a size cap the search is **refused**, not answered in part, while pushes go on. After enough deletes it
  answers again by itself; a deleted group counts for nothing from its hiding on. A partial
  answer that says so comes later.
- **A user near the cap needs a warm-up or a longer deadline.** With 100,000 short texts, nothing loaded
  and a deadline of 0.3 s, the first answer came after 28 to 30 tries, 11 to 12 s.
- **Loads of big texts once cost rDB its right to serve.** `Host::run` took up to 256 messages before it looked at its
  timers, and a read of 1 MB costs it about 14 ms. With four users of 250 such texts loading together, timers ran
  up to 3.5 s late. In 2 of 8 rounds the owner did not renew its grant of 6 s in time, and fenced itself. It came
  back after about 0.5 s, but under a new owner token, so every index was loaded again. `Host::run` now also ends
  a turn by time (`MAIL_TURN`): 0 of 8 rounds, at most 0.26 s late, and loads as fast as before.
- The count is an estimate. Texts with only different words held 1.6 times their count, and an index in use
  is never dropped.
- **Giving memory back is the program's job.** glibc keeps freed memory. The library does not touch the
  allocator, because that works on the whole process, also on memory that is not its own.

### 9. Failover, recovery, erasure

- **A `seq` can be used again** after a recovery that lost writes (`TxnKernel::at_recovery`, ADR-rdb-0010).
  Same id and version prove the same text only under one `OwnerToken`. So a new token rebuilds the index.
- **The same number in two generations.** Such a recovery gives the versions of the lost writes out again. Seen in a
  forced run: an old push read the facts at version 6, three writes were lost, a delete mark got version 6 again, and
  the push brought the deleted group back. Since slice 4 each write names the generation of its read (section 3),
  and the same run ends with `GroupDeleted`.
- **Known limit.** A call also compares versions between its own tries: the life of the group, and whether a document
  changed. After such a loss these can be equal. By chance mostly, but one order does it each time: a restore runs,
  the delete's mark is lost, the user deletes again, and the new mark gets the same life. The restore then opens the
  group. All this must happen within one call, and every copy that had the writes must be lost. Closing it would
  end harmless calls at every restart of a node, so it stays.
- Read-only recovery: both searches work and say `recovery_mode: true`. The copy may lack recent writes. **So the
  five writing calls conclude nothing from it.** They ask again until the deadline, then answer `Busy`. Else a push
  could be told that a living group is deleted, and the app would drop the text.
  - `Cleared` needs more: a list of the mark's own generation, not older than the mark, and the facts read once more
    after it. An empty list of a copy that missed the texts says nothing.
  - For some seconds after the links are back rDB refuses writes (`PROTECTION_PAUSED`, `LEASE_EXPIRED`). The calls
    pass that on at once.
- **A user leaves:** `delete_prefix(space, "")` destroys texts, facts and marks. The app must first stop every
  push for that user, because no mark is left to refuse a late one.

**Remove is not erase.** Removed text stops matching at once. Its bytes can stay:

| Where | How long |
|---|---|
| Index memory | until its segment is rewritten or the index is dropped. **No time limit** |
| `History` on each copy | at least 30 min by default (`history_keep`), longer while a copy needs it |
| RocksDB files | until compaction |
| **An older generation on disk** | reclaim is open (ADR-rdb-0010 O4). **No time limit** |
| Disk backups | their own life |

A mark holds no text. It stays for good, or until a restore.

### 10. The saved copy (NOT BUILT)

- **The idea:** the index could be saved as rows in the user's own space when it is unloaded. Then a returning
  user would not wait for it to be built again. It was the second step of the approved plan.
- **Why it was planned:** after a restart 300 users took 106 to 110 s, 2.8 loads a second. Each active user comes back
  within a minute, so that was enough for about 170 active users (arithmetic). Earlier texts said 700. The 40 to 62 s
  measured before came from folders that had just been filled.
- **What changed:** most of a load was reading texts one at a time. They are now read in bulk (section 6), and the
  same 300 users take 13 to 16 s. 17 users a second were tested, which is the rate of 1,000 active users, and the queue
  did not grow. What limits it now is the processor.
- **Decided on 2027-01-01: no copy.** It would add a stored form and rules for when it is stale, to save about a second
  for users with much text. It can still be added later.
- If it is ever built, two fences belong to it. A save lands only under the owner token the index was built with. And the
  copy names its partition, so a split makes it invalid.

## Options rejected

**The experiment.** Tantivy alone, without rDB, on one 6-core machine; updates used 4 threads. Made-up text,
5.7 MiB for the mean index. "Harsh" text has more different words than real text. 1,170 loaded indexes stand for
about 1,000 active users. Lines set before: recall p99 25 ms, 20 GiB at ten times the load.

| Measured | In memory (chosen) | Files mapped into memory | One shared index a partition |
|---|---|---|---|
| Harsh, 1,170 indexes: memory | 3.0 GiB, still rising | 2.9 GiB | 0.4 GiB for 1/8 of the load |
| the same: recall p99 | 25.7 ms | 25.4 ms | 31.7 ms |
| the same: updates a second | 156 | 140 | 3,086 |
| Realistic, 300 indexes: recall p99 | 16.3 ms | 20.6 ms | 10.3 ms (38 users) |
| the same: updates a second | 421 | 269 | 4,717 |
| Realistic, 1,170: memory | 1.9 GiB after 7 min, **still rising** | not run | not run |

The harsh text misses the recall line in every form, the chosen one by 0.7 ms. The realistic text passes.

| Projected, 11,700 indexes | In memory | Files | Shared, 1/8 of the load |
|---|---|---|---|
| Memory | 15 to 21 GiB, harsh 26 | 17 to 20, harsh 27 | 1.4 to 2.0 GiB |
| Updates a second (line: 330, twice the 167 expected) | about 230, **missed** | about 165, **missed** | far above |

| Option | Why not |
|---|---|
| Index files on disk | No less memory, fewer updates, and more files to clean and erase. New files were 0.53 MiB per 10 updates, over the line of 0.2. So a saved copy would be written only at unload |
| One shared index a partition | **The strongest rival**, far cheaper in memory and updates. But every query needs a user filter that nobody may forget, and a new owner must read all texts of the partition before anyone can search. The chosen form fits the design size. **It is where to go next if the size grows ten times**; stored texts would not change |
| No index, scan the texts | 19 to 32 cores at ten times the load (arithmetic) |
| Word keys in RocksDB | Up to 230,000 keys a second at ten times the load (arithmetic), and a search engine of our own |
| Word lists in rDB objects | One operation a word: a text with over 255 different words does not fit one transaction |
| Index fed by the change feed | Needs a cursor, a start point and loss handling. Catch-up needs none |
| Push tells the index | Misses crashes, other processes and `delete_prefix` |
| Text in the row's own transaction (the first version here) | Row and text would need one workspace. A user's memory spans all their conversations |
| Tags copied to every text | A move would rewrite a whole conversation, not two small records |

## Consequences

- `rdb-search` points at `rdb-api`, never back (ADR-rdb-0002). No crate depends on it.
- The bytes of section 2 are stored data. Changing them means a new form number or moving data.
- Raw conversations and the search text are two stores. The app must repeat a push that failed.
- **All pushes of one user meet at the marker**, and those of one group at its facts. Many writers of one user
  slow each other down.
- **Recall slows down with rDB's generation chain.** The numbers of slice 2 below hold for a short chain only.
- **Marks add up.** Each removed document leaves one, and it counts among the 100,000. They go with their group.
- Search needs the owner's process. Forwarding, the gateway and C# need their own design.
- **A program that forwards these calls gives each one an expiry time, and the receiver refuses it when that has
  passed.** Else an old push can replace a newer one. Seen on a real cluster: a push waited in the socket of a frozen
  node, the app gave up and pushed a newer text through another node, the first node woke up, and the old text won.
  With an expiry the newer one stayed. A deadline inside the call does not help: it starts when the call does.

**Changed since the first version of this ADR:** text had been pushed in the row's transaction with `text_put`
and `text_delete`. Both are gone, and so is the plain value without a head.

## Verification

- Tests: `rdb-search/src/tests.rs`, `src/index/tests.rs`, `src/stored/`; in `rdb-api` `txn_deletes_tests`,
  `list_values_tests`, `net/tests.rs` and `sbx_147_scopes`; in `rdb-storage` `snapshot_cursor`.
- By hand: `crates/rdb-search/examples/search_demo.rs`, three data nodes in one process on real RocksDB. Its
  header lists the commands. `delete G stop` halts a delete after the hiding and before the clearing.
- By hand, on the build before the last small corrections: six kills of the process on a real rEtcd. All 500
  acknowledged pushes were there; of 36 in doubt, 5 landed whole, 31 not at all, none half.
- On that build recall put the right text first for 21 of 21 questions. **It also answered 4 of 9 messages of
  small talk.** Slice 3 changed that.
- `Unsettled` and a resend were reached by hand, by cutting the owner's links during 24 pushes: 17 `Ok` after
  a wait, all stored; 5 `Unsettled`, of which 4 were stored whole and 1 not at all; 2 refused, not stored.
  `Restored` is covered by an automatic test only.
- 750 rounds of two or more writers on one document: the stored text was always one that had answered `Ok`.

**Hit check, 10 hits.** Measured on that same build, in a run apart from the Developer's: one
partition, control store in memory. Line: 3 ms p99.

| p99 in ms, by documents in the space | 300 | 3,000 | 10,000 |
|---|---|---|---|
| Quiet | 0.46 | 0.52 | 0.60 |
| One push, then one recall, in turn | 0.70 | 0.64 | 0.59 |
| Two other users push without a pause | **4.12** | 2.86 | **4.00** |
| The same user pushes without a pause (277 to 531 samples) | **10.28** | **6.24** | **6.44** |

- Met when quiet and with a calm user. **Missed in five of six cases with pushes that never pause.** Before
  `versions_of` it was 4.2 to 4.8 ms when quiet.
- 9, 16 and 32 users at once on one partition: 0 of 15,390 calls refused. With 16, recall p99 is 284 ms, because
  index commits took turns. With a deadline of 20 ms no recall of 16 users came through. Slice 2 changed that.

**The faster list,** measured before groups existed: three runs, 10,000 documents of 2 KB in one space.

| | Target (proposed) | Before | With the faster list |
|---|---|---|---|
| First search, full rebuild | 10 s | 2.2 s | 2.1 to 2.3 s |
| Search after one edit, p99 | 100 ms | 173 to 213 ms | 89 to 93 ms; after reopens 94 to 96 |
| Search, nothing changed, p99 | 10 ms | 0.4 ms | 0.3 ms |
| Another workspace's write meanwhile, p99 | 8.8 ms | 27 ms | 7.3 to 8.2 ms |
| Extra process memory | 64 MiB | 45 to 47, first index 77 | 61 to 95 MiB, **missed in two of three** |

**Slice 2 under load.** One partition, made-up text, a folder that was fresh (300 users) or started for the
third time (the higher rate), `Fresh::Held`; the owner thread is the one rDB
thread that does all its work. The second column is the push and recall rate of about 1,000 users.

| | 300 users | Rate of 1,000 users | Line |
|---|---|---|---|
| Recall, p99 | 4.3 ms | 5.5 ms | 50 ms |
| Search work on the owner thread, pushes too | 5.4% | 21.3% | 6% / 25% |
| Another user's write, p99, worse by | 1.3 ms | 4.5 ms | 5 ms |
| Hit check, p99 | 2.9 ms | 4.1 ms | 3 ms, at 300 users |

- **On a folder restarted about 15 times most lines were missed.** At 300 users recall p99 was 1,187 ms, because
  users whose index had been dropped had to load it again. That build dropped an idle index after 5 minutes, not
  20. At the higher rate recall p99 was 9.9 ms, within its line; the other lines were missed.
- The hit check is at its line, not clearly under it: an earlier build had 3.2 ms.
- One more run at the higher rate does not count for other users' writes: RocksDB compacted during its quiet part.
- One user who comes back, by hand: 94 ms with 0.8 MB of text, 1.9 s with 28 MB; under 1 ms when warmed 2 s before.
- By hand: 0 deleted texts in about 83,000 recalls made right after a change, beside pushes that never paused.
  With 32 such users and a deadline of 20 ms about 10% were refused (`OVERLOADED`); with 16 and 50 ms, 3 of 61,440.
- By hand: 104 indexes dropped at the very moment of another call; the answers were the same. Seven kills of the
  process on a real rEtcd, in loads and unloads: nothing lost.

- By hand, 40 warm-ups waiting and then a close: it was open again after 7.0 s, against 6.0 s with none waiting.
- By hand, a user with 400 MiB: refused 20 of 20 times after small pushes, with memory level at 575 MiB. After
  enough deletes answered again without a restart.

**Slice 3, how well recall answers.** Made-up texts and messages. The rules were tuned on other sets. This set was
written by someone who knew nothing of the rules. It was used once, on the final build but for one change to how
`İ` is read. "With chat" adds texts of ordinary small talk to the store. The lines were set before the run.

| | Alone | With chat | Line |
|---|---|---|---|
| 25 usual questions, right text first | 24 | 24 | 93% |
| 30 short or hasty ones, right text first | **21, missed** | 21 | 80%, alone |
| 50 messages of small talk that recall nothing | 44 | **32, missed** | 82% / 67% |

- Both misses were accepted as limits of this slice. Of the 9 short ones, 3 had the right text second.
- **What it misses:**
  - **A longer message of which one word is known.** Four telling words need two hits. "snack for Ines" finds
    the text about Ines; "buying a snack for Ines, what to avoid" finds nothing.
  - What needs meaning: "my head is pounding" does not find the migraines.
  - A typing mistake, and a common word that is not one of the six.
- With chat, small talk mostly brings back older chat that has the same word.

**Slice 3 under load,** 300 users as above, two runs on the final build, beside the final build of slice 2:

| | Slice 2 | Slice 3 | Line |
|---|---|---|---|
| Recall, p50 / p99 | - / 4.3 ms | 3.2 / 23.3 and 24.9 ms | 50 ms |
| Hit check, p99 | 2.9 ms | 2.1 and 2.6 ms; 14.2 and 10.5 in two other runs | 3 ms |
| Another user's write, p99, worse by | 1.3 ms | 0.8 and 1.2 ms | 5 ms |

- Slice 3 looks for more words in each recall, all endings of each. That is where its time goes.
- The two slow hit checks are not explained. No recall was refused in any run.
- At the rate of 1,000 users, on an earlier build of slice 3: recall p99 23.2 ms, at most 118 ms, 0 refused.
- By hand: 9,295 checks of filters, 8,700 of filters beside writers, and 102,400 recalls beside deletes: none wrong.

**Slice 4, remove, move and restore.** By hand and by scripts on the same three nodes. Steps 1 to 3 were each tested on
their own build, and the whole once more.

| What | Tries | Wrong |
|---|---|---|
| Recalls beside removes that never pause, with kills and late pushes | 55,800 | 0 |
| Recalls under the old tags beside moves, with kills and owner moves | 171,813 | 0 |
| Late calls of an old life, after a restore | 15,305 | 0 changed the group |
| Answers checked against the whole history of a group | 316,876 | 0, but see the first point |
| A later delete undone by a restore that still runs | 1,880 | 0. Before a delete wrote its mark again: 60 in 60. 4 deletes said `Restored`, which was true |
| Calls that wait while rDB recovers, and the links come and go | 5,040 | 0 untrue. None got through: all said that nothing was written |

- **The last test found a fault that the ones before had missed.** In a read-only recovery 11 of 16 calls answered from
  a copy that lacked acknowledged writes. Now they answer `Busy`.
- The crash of section 9 was forced in a run with three nodes, with an old push and an old move: `GroupDeleted` each
  time. Without the generation in the write: `Ok` each time, and the group was open again.
- A delete or a restore of 5,000 texts takes 0.25 to 0.35 s. The first recall after a move of 5,000 texts takes about
  0.6 s, because the index reads them again. With a deadline of 20 ms it took 2.5 to 4.1 s of tries.
- Load of 300 users as above: recall p99 22.6 to 27.2 ms in six runs, and once 38.0, not explained. Line: 50.

**Slice 5, the search box.** On the first build, before `behind` was in:

| What | Tries | Seen |
|---|---|---|
| Blind set: 61 made-up texts, answers written before the build existed | 40 searches | 40 right, `fit` too |
| Removed or outside the filter, and shown | 107,196 searches beside 118,192 writes | 0 |
| `matched` and `groups` against an own count, at rest | 24,355 searches | 0 wrong |
| The rules against an own model, with edits, moves and deletions that are not merged | 150,000 searches | 0 differ |
| Recall, old rule against new code | 25,200 recalls | 0 differ |

- **A change during the search can hide a group for that one answer.** In a test made of such changes, 589
  searches and 368 recalls missed it. All of them said `behind`, and the next one found it each time. 14,114
  answers with nothing going on beside them never said it.

| p99 in ms | Line | Seen |
|---|---|---|
| Typed, 300 users as above | 100 | 39.4 to 46.2 in three runs |
| Recall in the same runs | 50 | 22.7 to 28.3 |
| A sentence of 8 to 12 words, 10,000 texts of 2 KB | 10 | 8.1 |
| The same, all texts in one group | 10 | **13.5** |
| Right after an edit, 99,000 texts of 2 KB | 100 | **144** (100 samples) |

- **The last two are over the line, and accepted:** they are the far end of what one user can hold.
- The costliest question of 1,024 bytes took 336 ms on 99,000 texts in one group. The deadline does not stop that
  part. Beside 128 large searches at once a small recall still took 3.3 ms.

**Typing mistakes.** 89 made-up texts. The searches were written before the build, by someone who had not seen the code.

| What | Line | Slice 5 | Now |
|---|---|---|---|
| 57 searches with a mistake, right text on top | 52 | 33 | 55 |
| Removed words or words outside the filter that show, count or block a guess | 0 | - | 0 |
| A wrong text as `All` or `Most` in 26 searches where no guess fits | 0 | 0 | 0 |
| 14 correct words close to a stored one: a wrong text shows | 5 | 0 | **9, missed** |
| 40 plain questions whose answer nobody stored: an unfitting text shows | none | 9 | 9 |
| Recall against slice 5, raw scores | 0 differ | | 0 of 240,000 |

- The fourth line cannot be met without a dictionary, and is accepted: the answer says `Guessed`.
- **It grows with the memory.** Of 1,000 correct English words that are not stored, 155 bring up a guess among
  10,000 texts.
- The first rule allowed two mistakes from 6 letters on. On paper, 29% of 132 everyday words then got a guess, against
  9% from 8 letters on. The price: `bycicle` does not find `bicycle`.

| p99 in ms, 10,000 texts of 2 KB | Line | Slice 5 | Now |
|---|---|---|---|
| A sentence of 8 to 12 words, no mistake | 10 | 7.2 to 8.5 | 9.4 to 11.2 |
| One mistake | 20 | 5.9 to 8.1 | 7.8 to 9.2 |
| Four mistakes | 40 | 5.6 to 10.5 | 9.6 to 14.6 |
| Nothing found | 40 | 1.2 | 12.1 to 21.8 |
| Typed, 300 users as above | 100 | 37.5 | 37.1 to 41.5 |

- **The sentence is over its line in some runs, accepted:** 2 to 4 ms more than in slice 5.
- 99,000 texts of 2 KB: four mistakes 94 ms. The costliest question of 1,024 bytes that was found takes 836 ms at p99,
  about twice as long as in slice 5. The deadline does not stop it. Small recalls beside 12 of these still took 3.0 ms.
- **Below a guess there can be many weak texts,** when only one word was typed right: 9 conversations on average in a
  store made for it, 49 at most. The right text was among the first ten in 300 of 300 such searches, in slice 5 in 237.
  `matched` counts them too: with 10,000 texts its median went from 3 to 141. So an app should not show it as "141
  results" there. Such a search took 28 ms at p99 with 33 MB of text.
- **Memory:** to find close words, a table is built for each word, and it grows with the square of its bytes. A word of
  40 Chinese letters took 79 MB for a moment, so the limit is 40 bytes. The worst 32 questions at once now ask for
  135 MB, before 1.3 GB.
- **Known limit:** when two typed words are close to the same two stored ones, the first takes both. So `kettle wall fall
  lampp gardn` shows `lamp garden hall`, and `kettle hall tall` only below it, as `Weak`.

**The unfinished word.** The searches, and what a person should see at each letter, were written before the build was run.
300 random searches, typed letter by letter, in each of three stores of 113 and 413 texts, from the third letter on:

| What | Line | `query` at each letter | Now |
|---|---|---|---|
| A right text shows, then is not found any more | 0 | | 0 |
| The first text changes, times a search | none | 1.6 | 0.5 |
| The first text changes after the right one was first, share of letters | 5% | | 2.7%, 7.3%, 6.3%: **missed** |
| 48 chosen searches, the right text first at the end | | | 48 |
| Enter at any letter keeps the right text | | | 98.1% |
| `query` and recall against the build before | 0 differ | | 0 of 6,480 |

| p50 / p99 in ms, texts of 2 KB | 10,000 | 99,000 |
|---|---|---|
| `con`, which 45% of them hold | 5 / 8 to 12 | 66 / 70 |
| A sentence with an unfinished last word | 2 / 10 | 16 / 104 |
| `inv`, each text has an id that begins so | 10 / 13 to 14 | 120 / 139 |
| `inv`, 50 texts a group | 11 / 29 | |

- The line was 20 ms at p99 with 10,000 texts. **Ids that begin alike miss it in two cases, accepted:** 50 texts a group,
  and beside another user's recalls without a pause, 33 ms. Another user's small recall is not held up.
- **The hit check was the slow part** with many texts a group, in `query` and recall too. With 50 a group, p50:
  `inv` 54 to 11 ms, a word that all of 13,600 texts hold 72 to 12 ms. 0 of 10,332 answers changed.
- **After a long conversation is deleted or pushed again,** a recall that does not wait met each of its texts, 100 a look.
  Now it asks once whether the conversation is still there, and reads no id twice. p50 in ms, before and now: deleted,
  10,000 texts 93 and 10, 50,000 texts 453 and 49. All pushed again: 87 and 71, 391 and 290.
- The worst question found while typing, with 99,000 texts: p50 243 ms, 17 MB. 32 of them at once, without the limit on
  work at the same time: up to 2.9 s and 696 MB.
- Beside writers that edit, remove, move and restore: 23,670 searches, nothing removed shown. 138,432 groups that had to
  be there, none missing without `behind`. All in one process, no node failed.
- **Known limits:** a mistake in the unfinished word empties the list until a space or Enter. `runn` does not find `run`,
  `running` does. `poste` puts the scratching post above the poster, until the last letter. `when is the part` shows
  other texts until `party`. `cycle` does not find `bicycle`.

**The faster load.** 300 users, 889,000 made-up texts, a real restart before each run. "Old folder": restarted 14 times
without a flatten. Before: slice 5. "Before" is on the fresh folder. Two people ran it; the worse is shown.

| | Line | Before | Now | Now, old folder |
|---|---|---|---|---|
| 17 users a second come back: first recall, mean user, p95 | 2 s | 105 s | 0.47 s | 0.58 s |
| The same, user with 30 MiB, p95 | 3 s | 120 s, most `Behind` | 1.97 s | **2.89 s** |
| All 300 at once, the last one | 13 s | 106 to 110 s | 12.7 to 14.6 s | 15.6 to 16.2 s |
| Another user's write beside loads, p99 | +5 ms | 42.8 ms | 5.5 ms | 7.4 ms |
| Recall of loaded users beside arrivals, p99 | 50 ms | 40.9 ms | 30 ms | 34 ms |

- **A typed search beside arrivals can be slow:** 20 to 70 ms in the middle, at most 109 to 452 ms in runs of about 48.
  It was 4.6 s. Accepted. Without arrivals p99 is 36 to 38 ms.
- **Over the line in some runs, accepted:**
  - all 300 at once, which does not happen in daily use;
  - the user with 30 MiB on the old folder, 3.0 to 3.15 s in one order of arrival;
  - another user's write, 19 to 28 ms in one order, not explained.
- Nothing lost and nothing removed shown: 17,488 and 60,494 checks beside loads, 0 missed without `behind`.
- **Damage beside a restart or a removal: every call ends.** So does a reopen beside it. An earlier build hung for
  good when a page failed while its node was removed. By hand and in the tests the removal was forced, not done
  through a real rEtcd.
- **The order after a reload:** 0 of 847 answers differ, and 0 of 3,920 after edits, removes and moves. Before, 708 of
  the 847 did. Against slice 5, 74 of 1,895 answers have another order, none clearly worse.
- **Two recalls are over their line of 50 ms, accepted.** Both need 99,000 texts of one user:
  - None has a date, and the message is the most used word of them all: p50 37 ms, p99 56 ms, with texts of 250 bytes.
    Before the stable order 6.5 and 8 ms. Thousands of texts are equally good there, and each needs its id read. With
    dates p50 is 8.5 ms. So the app should push dates.
  - Texts of 2 KB, some of them removed, and 15 KB of pasted text: 56 ms in the middle, before 24. With 16 KB of the
    most used words 91 ms, before 42. To be right, the count of each word now leaves out the removed texts. A usual
    message takes 9 ms there. Measured in an optimised test build.

**A real cluster, servers stopped while people search.** Three rEtcd processes and three rDB processes on one
machine, `scripts/local-rdb.sh`, 4 partitions, `--failover`, `Search` inside each rDB process. 24 users, each with one
writer and one reader without a pause, and each reader checks its answers against what the writer knows. The node
program and the checker are throwaway and not in the repository.

- More than 60 failures: kills, clean stops, frozen processes, cut links, lost rEtcd servers, alone and two at a time.
  About 406,000 answered searches and 360,000 writes.
- **No wrong answer:** 190,000 times a text had to be there, and it was. Nothing removed, replaced or of another user
  was shown. 14,000 pushes to deleted groups were all refused. Each text was looked up again after each step: none lost.
- The checker was tried on a server that lies, by old answers or by a missing hit: found within 5 s.
- Three frozen owners were asked 39,000 times in the first seconds after they woke up: `NotOwner` each time.

| What stops | Longest time without an answer |
|---|---|
| Nothing: 500 searches and 430 writes a second | p50 9 ms, p99 22 ms |
| One rEtcd server, also the leader; or two of them for 2 s | none seen over 1 s |
| Two rEtcd servers for 30 s | 27 s: 5 s go on, back within 2 s |
| The owner, stopped or killed | 7 s; 7.4 s when each user has 5,000 texts to load |
| The owner, frozen | about 7 s for a caller that gives up on it soon. With 7 s of patience for each call, up to 21 s |
| All three rDB processes, started again after 2 s | 6.5 s; 7.7 s with 5,000 texts |
| The owner's way to rEtcd for 30 s | 25 s: nobody takes over, by rDB's rule (`planner.rs`) |
| The owner's way to the other nodes for 30 s | 14 s |

- **Two failures close together can close a partition until somebody restarts a node.** Seen twice. The owner froze
  while the third copy was not back yet, so nobody may take over. When it woke up, it was still the owner, but its
  grant was frozen for good at that boot, and `Db::restart_wanted` says nothing while a node still owns a partition.
  Once it stayed so for 5 minutes. A restart brought it back in 2 s, with every text. That is rDB's known limit ("The
  freeze is the whole node's" in `docs/rdb/embed.md`, issue 168), not the search's. Until it is closed: watch for a
  partition that has no ready owner, and restart the node that the record names.
- After some failovers one node owned all partitions. rDB does not spread them again, so all indexes are then there.
- `unreadable` was above 0 in four answers with `behind`: a group was new since the load began. The next catch-up had it
  right. `Answer::unreadable` says so now.

**Not measured:** the crash of section 9 with a remove, a delete or a restore, real conversations, languages other
than English, a power cut, a real removal of a node beside a load, owner moves between machines, and the
large loads above on a real rEtcd or with several partitions.

## Decisions

Approved on 2026-12-29 with the plan:

1. One index per user in process memory. The saved copy was to come second; dropped on 2027-01-01 (section 10).
2. Design size: about 1,000 active users on one machine.
3. Users never share a space.
4. Recall may miss the last few seconds. Typed search may not.

Still open:

1. **Is "remove is not erase" acceptable?** Recommended for now, said plainly to users. A legal erase promise
   needs ADR-rdb-0010 O4 first.
2. When a user passes the size cap: a refusal, or a partial answer that says so. To decide before real data.

## References

- ADR-rdb-0002, 0010, 0012, 0027, 0029. `docs/rdb/embed.md`: scopes, size limits, the dedup window, fencing
  and `route`.
- Tantivy 0.27.0 source: `IndexWriterOptions`, `LogMergePolicy`, `ReloadPolicy`.
