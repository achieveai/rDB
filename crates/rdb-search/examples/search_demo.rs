//! `search_demo`: push, recall, search and delete text by hand, on a real rDB (ADR-rdb-0030).
//!
//! ```text
//! scripts/local-cluster.sh up --dir /tmp/fts/retcd --base-port 28400
//! cargo run -p rdb-search --example search_demo -- --dir /tmp/fts/data \
//!   --control 127.0.0.1:28402,127.0.0.1:28412,127.0.0.1:28422
//! ```
//!
//! It opens three data nodes in this process on RocksDB under `--dir`, prints `ready`, and reads
//! one command a line from stdin. Every command ends with a line that starts `ok` or `err` and
//! ends with `ms=`, how long it took. **To try it, start it without arguments and type `help`.**
//!
//! - `--dir D`: where the data goes. When not given, a new folder that is deleted at the end.
//! - `--control E`: an external rEtcd. The same `--dir` and E open again in a later run. Without
//!   it the control store is in memory, so only `reopen` works, not a second run on the folder.
//! - `--partitions N`: 4 when not given. `promote` needs 1.
//! - `--deadline-ms N`: how long a search may take. 120,000 when not given.
//!
//! | Command | Does |
//! |---|---|
//! | `push G R [@DATE] [TAG ..] TEXT` | `rdb_search::push` of document `R` of group `G`. ` ++ R ..` adds another to the same call |
//! | `newtags [TAG ..]` | the tags a later push gives a group that does not exist yet |
//! | `forget G` | `delete G`, and an error when there is no `G` |
//! | `forget G R [++ R ..]` | `rdb_search::remove_documents`: a mark takes the place of each document, also of one that is not there |
//! | `forget G R [++ R ..] stop` | the same, stopped once the group is there and before a mark is written |
//! | `move G [TAG ..]` | `rdb_search::set_group_tags`: the tags `G` has from now on, in place of all it had |
//! | `move G [TAG ..] stop` | the same, stopped once the facts of `G` are read and before they are written |
//! | `delete G` | `rdb_search::delete_group`: hides the group, then deletes its texts |
//! | `delete G stop` | the same, stopped after it is hidden and before a text is deleted. The log has no lines of it |
//! | `restore G [TAG ..]` | `rdb_search::restore_group`: deletes what is left of the deleted `G`, then opens it, empty and with these tags |
//! | `restore G [TAG ..] stop` | the same, stopped after the deleting and before it is open |
//! | `write-ms N` | how long each later write of these functions may take. 10,000 at the start |
//! | `help` | how to try it, in plain words |
//! | `docs` | push 21 small made-up texts, `D1` to `D21` |
//! | `remember [@DATE] [TAG ..] TEXT` | push it as a group of its own, with the date of now when none is given |
//! | `texts on`, `texts off` | whether `recall` and `search` also print the start of each text it found. On when someone types |
//! | `filter [from=DATE] [before=DATE] [TAG\|TAG ..] [not=TAG] [notgroup=G]` | what later recalls and searches look through; TAGs with `\|` between: one of them. `filter` alone: everything again |
//! | `now DATE` | the time later recalls and `remember` take for now. `now` alone: the clock |
//! | `recall MESSAGE [++ PASTED]` | what the message, and the text pasted into it, reminds of; `check_ms` is the last look at the store. `behind=true`: something was pushed or deleted since the index last caught up. `recovery=true`: from a read-only recovery copy |
//! | `fresh now`, `fresh held` | whether a later recall waits for the newest texts, `now` at the start, or answers from what is loaded |
//! | `warm` | load the index of the workspace, without a wait |
//! | `open` | how many indexes are loaded, and the memory of this process in MiB |
//! | `idle` | `Search::unload_idle`, then hand the memory back. An index goes 20 minutes after its last search, or 1 minute after its load when it was only warmed |
//! | `search [WORDS]` | `Search::query`, what a person types into a search box: of each group the best document, as `ID@VERSION FIT score=`. FIT is `All`, `Guessed` (a word may be misspelled), `Most` or `Weak`. `matched` counts the documents that fit, `groups` their groups. `guesses_cut=true`: more than 4 words are in no text, or more than 20 stored words are close to one, and the rest was not tried. `behind=true`: something was pushed or removed during the search, so a text may be missing or counted wrong; search again. No WORDS, and a `filter`: every document that passes, newest first |
//! | `typing TEXT` | `Search::query_while_typing` after each letter of TEXT, as if somebody types it, a line each: the first 5 hits. Then what Enter shows: `Search::query`, or the list as it is when that finds nothing or fits worse. End TEXT with a space to finish its last word |
//! | `while TEXT` | one call of `Search::query_while_typing`, printed as by `search` |
//! | `limit N` | the most groups a later `search` answers, 1 to 100. 100 at the start |
//! | `list` | the groups and texts stored, read past `Search`, with their tags, dates and marks. `life=` is which life of the group this is: the version of the facts that its last delete or restore replaced. It shows the first 100 of each, and says so when there are more |
//! | `put ID VALUE` | one plain put, past the helpers. `\xFFfts1\g{G}R` is a text, `\xFFfts2\g{G}` the facts of `G` |
//! | `wipe [PREFIX]` | `ScopedDb::delete_prefix` |
//! | `ws N`, `tenant APP [SUB]` | go to another workspace or tenant; the same `Search` serves all |
//! | `par A; B \|\| C; D` | the branches at the same time, each one's commands in order |
//! | `bg A; B \|\| C; D` | as `par`, but it answers at once, and the lines of the branches come between those of later commands. `reopen` lets the running command of each branch end, and starts none after it |
//! | `load USERS SECONDS [RATE [RECALLS]]` | made-up users at once, and one table: another user's writes, the owner thread, recalls, typed searches: one for each message. RATE: messages a minute of each user, 1 when not given. RECALLS: for each message, 1 to 5, or 3 to 5 when not given. The first run in a folder stores 6 MiB a user. Recalls of a loaded index and of a dropped one are counted apart. It ends with 20 minutes of quiet, until every index is idle, and then users who come back, every second one warmed |
//! | `arrive RATE RUNS` | what the 300 users of `load 300` wait when nothing is loaded: three of them alone, all at once, and then RUNS times in random order, RATE new ones a second. `answers` is one number for what 1,500 recalls and as many searches find |
//! | `arrive churn ROUND` | each of them changes some texts. Between restarts, it gives each generation rows of its own |
//! | `reopen` | shut the database down and open the folder again. The `filter` stays; `newtags`, `fresh`, `limit`, `now`, `texts` and `write-ms` are as at the start |
//! | `promote N` | make node N the owner of partition 1, and wait until it serves |
//! | `restart N` | stop node N and start it again, as a supervisor would. The owner does not come back by itself: `promote` another |
//! | `damage G R` | debug builds, one partition: damage the stored text, in the owner's copy alone. The store sees it after the next write |
//! | `hold A-B`, `heal A-B` | cut and restore the link between two nodes |
//!
//! `\xNN` is a byte in a G, R, ID, VALUE or PREFIX, and `\g{G}` the 16 bytes of a group. A group
//! name is at most 16 bytes, filled up with zeros. A DATE is `2026-12-01`, `2026-12-01T09:30` (UTC)
//! or milliseconds. A TAG is one word with a `:` inside; the text starts at the first word that has
//! none.
//! The log is `<dir>/logs/search_demo.jsonl`; `RUST_LOG` sets its level. It holds no text and no
//! query. `search_page` and `search_batch` lines show each catch-up, `search_evicted` an index
//! dropped for space, `hits_checked` each read of the last look, `texts_pushed`,
//! `documents_removed`, `group_moved`, `group_cleared_batch` and `group_restored` each transaction
//! of a push, a removal, a move, a clearing and a restore, `group_clear_stopped` a delete that
//! could not go on, and `text_write_resent` a write whose outcome was not known.

#[path = "search_demo/load.rs"]
mod load;

use std::future::Future;
use std::io::{BufRead as _, IsTerminal as _, Write as _};
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

use bytes::Bytes;
use config_core::ConfigStore;
use load::{memory, unload_idle, Arrivals, Load};
use rdb_api::db::{ALL_NODES, DEFAULT_CLIENT};
use rdb_api::{
    ApiError, AsyncDb, Db, DbConfig, ErrorKind, NodeId, PartitionId, Scope, ScopedDb,
    StorageOptions, Timeouts, MAX_PAGE,
};
use rdb_search::{
    delete_group, push, remove_documents, restore_group, set_group_tags, Answer, Ask, Deleted,
    Document, Filter, Fresh, Group, PushError, Record, Search, SearchError, FACTS_PREFIX, MAX_HITS,
    TEXT_PREFIX,
};
use tokio::task::JoinHandle;
use tracing::field::Field;
use tracing::instrument::WithSubscriber as _;
use tracing_subscriber::layer::{Context, Layer, SubscriberExt as _};

/// The deadline of each write, until `write-ms` sets another for pushes and deletes.
const WRITE: Duration = Duration::from_secs(10);
/// How long an open may take to be ready: after a kill, the old grants run out first.
const READY: Duration = Duration::from_secs(90);
/// The most groups, and the most texts, `list` prints.
const LISTED: usize = 100;
/// The most groups `recall` answers.
const RECALLED: usize = 10;

/// What `help` prints.
const HELP: &str = "\
This is a memory for one person. You give it texts. Then you say something, as you would to an
assistant, and it shows which of the texts your words remind it of. It only compares words: it does
not know that a car is an automobile.

  1. Type:  docs
     It learns 21 small made-up texts, such as a receipt, a recipe and a lost cat.
  2. Type:  recall The router lost its password again after the power cut
     The best text comes first. The last line is for testers; you can ignore it.
  3. Type:  recall Thanks, that works!
     Small talk should remind it of nothing.
  4. Add your own:  remember Anna's birthday is on the 3rd of May, she likes tulips
     It answers with a name, such as m22.
  5. Ask in your own words:  recall When is Anna's birthday?
  6. Remove one:  forget m22
  7. Look for something, as in a search box:  search receipt kitchen
     A search takes a few words. A recall takes a whole message, and more often says nothing.
  8. See what shows while you type, letter by letter:  typing red bicycle
     The last word may be only the beginning of one: red bicy finds the red bicycle. A beginning of
     one or two letters waits, and one that can become an everyday word, such as fro of from.

What to look for: is the right text first? Does it stay quiet when nothing fits?

What search says of each text
  All                it has every word that counts, or another ending of it: sinks finds sink.
  Guessed            it has every word, if you made a typing mistake: recipt finds receipt.
  Most               it has more than half of them: 2 of 3, 3 of 4, 3 of 5.
  Weak               it has one or two of them, and nothing has more, or only by a guess. It may be
                     something else.
  About 400 everyday words, such as the, work and new, do not count, unless you type nothing else.
  It looks for whole words: bicy finds bicycle only while you type. Quotes, AND and the - of -word
  mean nothing. One wrong letter in a word is forgiven, and two in a word of 8 letters or more, when
  nothing has all the words as you typed them. Not in words under 4 letters, nor with a digit.
  Of each group, such as one conversation, it shows only the best text. The last line counts all
  texts that fit (matched), and their groups.

More, when you want it
  remember @2026-03-05 home:garden The fence needs paint
                     with a date and a tag. A tag is one word with a colon inside.
  recall My question ++ text I pasted
                     a pasted text, such as an error message, is judged by itself.
  filter home:garden only texts with this tag.      filter not=home:garden   none of them.
  filter from=2026-03-01 before=2026-04-01          only texts of March.
  filter             everything again. A filter stays on until then, for recall and for search.
  search             with a filter on, and no words: all texts that pass it, the newest first.
  list               what is stored, each text under the name of its group.

Groups: a group is some texts that belong together, such as one conversation
  push chat1 t1 home:garden The fence is painted
                     adds the text t1 to the group chat1. A group starts with its first text.
  forget chat1 t1    takes one text out of its group, for good. The others stay.
  move chat1 work:office
                     gives the whole group these tags in place of its old ones. Without a tag, it
                     has none after that. But a text that was pushed with a tag of its own keeps
                     it, and is still found under it.
  delete chat1       hides the whole group at once and deletes its texts. It takes no new ones.
  restore chat1 home:garden
                     opens a deleted group again, with these tags. It is empty: push its texts
                     again. If it did not finish, type the same again.

And
  now 2027-06-01     act as if it were that day: newer texts count a little more than old ones.
  tenant ben         be another person, with an empty memory. tenant demo is where you began.

Leave with Ctrl-D. Unless you started it with --dir, everything is deleted then.
Use made-up texts only.";

/// What `docs` pushes: the group, how many days ago it happened, and `[TAG ..] TEXT`.
const DOCS: [(&str, Option<i64>, &str); 21] = [
    (
        "D1",
        Some(300),
        "Red tandem bicycle with two leather saddles, needs new tyres.",
    ),
    (
        "D2",
        Some(40),
        "ws:home Receipt from John Smith for repairing the kitchen sink.",
    ),
    (
        "D3",
        Some(2_700),
        "Wedding photographs from the beach, June 2019.",
    ),
    (
        "D4",
        Some(90),
        "ws:home Recipe: grandmother's apple crumble with cinnamon.",
    ),
    (
        "D5",
        Some(20),
        "Café opening hours: Monday to Friday, closed on holidays.",
    ),
    (
        "D6",
        Some(60),
        "ws:work Invoice 4471 for office chairs and a standing desk.",
    ),
    (
        "D7",
        Some(200),
        "ws:work Meeting notes: the budget for the new warehouse was rejected.",
    ),
    (
        "D8",
        Some(10),
        "Lost cat, black with white paws, last seen near the station.",
    ),
    (
        "D9",
        Some(120),
        "ws:home How to reset the router password after a power cut.",
    ),
    (
        "D10",
        Some(270),
        "Blue bicycle, stolen from the station in March.",
    ),
    ("D11", Some(150), "Running shoes, size 42, worn twice."),
    ("D12", Some(30), "Automobile insurance renewal letter."),
    ("D13", Some(400), "ws:home Plumber: Joe Miller, 555 0199."),
    ("D14", None, "What was the name of the song from the film?"),
    (
        "D15",
        Some(15),
        "The letter from the bank, and what it was about.",
    ),
    ("D16", None, "Bus timetable for the city."),
    ("D17", Some(80), "ws:work Business plan, draft two."),
    (
        "D18",
        Some(500),
        "ws:home Apartment lease: information for tenants.",
    ),
    (
        "D19",
        Some(35),
        "ws:home Note: recipt for the garden fence is in the blue folder.",
    ),
    (
        "D20",
        None,
        "kind:memory User prefers short answers and metric units",
    ),
    (
        "D21",
        Some(3),
        "ws:work The warehouse budget was approved after the second meeting",
    ),
];

struct Args {
    /// `None`: a new folder.
    dir: Option<PathBuf>,
    control: Option<Vec<String>>,
    partitions: u32,
    deadline: Duration,
}

fn parse_args() -> Result<Args, String> {
    let (mut dir, mut control, mut partitions, mut deadline_ms) = (None, None, 4, 120_000);
    let mut args = std::env::args().skip(1);
    while let Some(flag) = args.next() {
        let mut value = || args.next().ok_or(format!("{flag} takes a value"));
        match flag.as_str() {
            "--dir" => dir = Some(PathBuf::from(value()?)),
            "--control" => control = Some(value()?.split(',').map(str::to_owned).collect()),
            "--partitions" => partitions = number(&value()?)?,
            "--deadline-ms" => deadline_ms = number(&value()?)?,
            other => return Err(format!("unknown argument {other}")),
        }
    }
    Ok(Args {
        dir,
        control,
        partitions,
        deadline: Duration::from_millis(deadline_ms),
    })
}

fn number<T: std::str::FromStr>(text: &str) -> Result<T, String> {
    text.parse()
        .map_err(|_| format!("{text:?} is not a number"))
}

/// `text` with each `\g{NAME}` as that group and each `\xNN` as that byte.
fn unescape(text: &str) -> Result<Bytes, String> {
    let mut out = Vec::new();
    let mut parts = text.split("\\g{");
    out.extend_from_slice(&unescape_bytes(parts.next().unwrap_or_default())?);
    for part in parts {
        let (name, rest) = part.split_once('}').ok_or("\\g{ takes a name and }")?;
        out.extend_from_slice(&group(name)?);
        out.extend_from_slice(&unescape_bytes(rest)?);
    }
    Ok(Bytes::from(out))
}

/// The group `name`: its bytes, filled up with zeros.
fn group(name: &str) -> Result<Group, String> {
    let name = unescape_bytes(name)?;
    let mut group = Group::default();
    if name.is_empty() || name.len() > group.len() {
        return Err("a group is 1 to 16 bytes".to_owned());
    }
    group[..name.len()].copy_from_slice(&name);
    Ok(group)
}

/// `document`, a group and a rest, as `G/R`.
fn shown_document(document: &[u8]) -> String {
    match document.split_first_chunk() {
        Some((group, rest)) => format!("{}/{}", shown_group(group), shown(rest)),
        None => shown(document),
    }
}

fn shown_group(group: &Group) -> String {
    let end = group.iter().rposition(|byte| *byte != 0);
    shown(&group[..end.map_or(0, |at| at + 1)])
}

/// Days from 1970-01-01 to the first of `month`, in the calendar of today.
fn days_to(year: i64, month: i64) -> i64 {
    // Years that start in March, so that a leap day is the last day of one.
    let (year, month) = if month > 2 {
        (year, month - 3)
    } else {
        (year - 1, month + 9)
    };
    let leap_days = year.div_euclid(4) - year.div_euclid(100) + year.div_euclid(400);
    year * 365 + leap_days + (month * 153 + 2) / 5 - 719_468
}

/// `text`, a DATE, in milliseconds since 1970 UTC.
fn instant(text: &str) -> Result<i64, String> {
    if let Ok(millis) = text.parse() {
        return Ok(millis);
    }
    let numbers = |text: &str, between| -> Vec<i64> {
        let parts = text.split(between);
        parts.map(|part| part.parse().unwrap_or(-1)).collect()
    };
    let (day, time) = text.split_once('T').unwrap_or((text, "00:00"));
    let (day, time) = (numbers(day, '-'), numbers(time, ':'));
    match (&day[..], &time[..]) {
        (&[year @ 0..=9_999, month @ 1..=12, day @ 1..=31], &[hour @ 0..=23, minute @ 0..=59])
            if days_to(year, month) + day <= days_to(year + month / 12, month % 12 + 1) =>
        {
            Ok(((days_to(year, month) + day - 1) * 1_440 + hour * 60 + minute) * 60_000)
        }
        _ => Err(format!("{text:?} is not a date like 2026-03-05")),
    }
}

/// The time now, in milliseconds since 1970.
fn clock() -> i64 {
    let since = SystemTime::UNIX_EPOCH.elapsed();
    let since = since.expect("the clock is past 1970");
    i64::try_from(since.as_millis()).expect("some time to go")
}

/// `when` as a DATE, with the time unless it is midnight.
fn date(when: i64) -> String {
    let days = when.div_euclid(86_400_000);
    // The year that has it, counted from one that is surely not later.
    let mut year = 1970 + days.div_euclid(366);
    while days_to(year + 1, 1) <= days {
        year += 1;
    }
    let month = (1..=12).rev().find(|month| days_to(year, *month) <= days);
    let month = month.expect("January at least");
    let day = days - days_to(year, month) + 1;
    let minutes = when.rem_euclid(86_400_000) / 60_000;
    let time = format!("T{:02}:{:02}", minutes / 60, minutes % 60);
    let time = if minutes == 0 { "" } else { &time };
    format!("{year}-{month:02}-{day:02}{time}")
}

/// `[from=DATE] [before=DATE] [TAG|TAG ..] [not=TAG] [notgroup=G]`.
fn filter(text: &str) -> Result<Filter, String> {
    let mut filter = Filter::default();
    for part in text.split_whitespace() {
        let one = |text| tag(text)?.ok_or(format!("{text:?} is not a tag, A:B"));
        if let Some(date) = part.strip_prefix("from=") {
            filter.from = Some(instant(date)?);
        } else if let Some(date) = part.strip_prefix("before=") {
            filter.before = Some(instant(date)?);
        } else if let Some(tag) = part.strip_prefix("not=") {
            filter.not_tags.push(one(tag)?);
        } else if let Some(name) = part.strip_prefix("notgroup=") {
            filter.not_groups.push(group(name)?);
        } else {
            filter
                .tags
                .push(part.split('|').map(one).collect::<Result<_, _>>()?);
        }
    }
    let ends = filter.from.zip(filter.before);
    if ends.is_some_and(|(from, before)| from >= before) {
        return Err("`from` is not before `before`".to_owned());
    }
    Ok(filter)
}

/// `R [@DATE] [TAG ..] TEXT`.
fn document(text: &str) -> Result<Document, String> {
    let (rest, text) = word(text);
    dated(unescape(rest)?, text)
}

/// `[@DATE] [TAG ..] TEXT`, as document `rest`.
fn dated(rest: Bytes, mut text: &str) -> Result<Document, String> {
    let mut when = None;
    if let (Some(date), after) = (word(text).0.strip_prefix('@'), word(text).1) {
        when = Some(instant(date)?);
        text = after;
    }
    let mut tags = Vec::new();
    while let (Some(tag), after) = (tag(word(text).0)?, word(text).1) {
        tags.push(tag);
        text = after;
    }
    Ok(Document {
        rest,
        when,
        tags,
        text: text.to_owned(),
    })
}

/// `text` as a tag, when it is one: `A:B`.
fn tag(text: &str) -> Result<Option<Bytes>, String> {
    let parts = text.split_once(':');
    if parts.is_none_or(|(kind, name)| kind.is_empty() || name.is_empty()) {
        return Ok(None);
    }
    if text.ends_with(',') {
        return Err(format!(
            "{text:?} is a tag with a comma at its end; write two as ws:home ws:work, and in a \
             filter ws:home|ws:work for one of them"
        ));
    }
    Ok(Some(Bytes::copy_from_slice(text.as_bytes())))
}

/// What stands in `text` before a last word `stop`, and whether there is one.
fn before_stop(text: &str) -> (&str, bool) {
    match text.strip_suffix("stop") {
        Some(before) if before.is_empty() || before.ends_with(' ') => (before.trim_end(), true),
        _ => (text, false),
    }
}

/// The tags of `text`, which has nothing else.
fn tags(text: &str) -> Result<Vec<Bytes>, String> {
    let tags = text.split_whitespace().map(tag);
    let tags = tags.collect::<Result<Option<_>, _>>()?;
    tags.ok_or("a tag is A:B".to_owned())
}

/// `text` with each `\xNN` as that byte.
fn unescape_bytes(text: &str) -> Result<Bytes, String> {
    let mut out = Vec::with_capacity(text.len());
    let mut parts = text.split("\\x");
    out.extend_from_slice(parts.next().unwrap_or_default().as_bytes());
    for part in parts {
        let byte = part
            .get(..2)
            .and_then(|hex| u8::from_str_radix(hex, 16).ok())
            .ok_or("\\x takes two hex digits")?;
        out.push(byte);
        out.extend_from_slice(&part.as_bytes()[2..]);
    }
    Ok(Bytes::from(out))
}

/// `id` as [`unescape`] reads it back.
fn shown(id: &[u8]) -> String {
    let mut out = String::new();
    for chunk in id.utf8_chunks() {
        for c in chunk.valid().chars() {
            if c.is_ascii_control() {
                out.push_str(&format!("\\x{:02X}", u32::from(c)));
            } else {
                out.push(c);
            }
        }
        for byte in chunk.invalid() {
            out.push_str(&format!("\\x{byte:02X}"));
        }
    }
    out
}

/// The first word of `text`, and the rest after one space.
fn word(text: &str) -> (&str, &str) {
    text.split_once(' ').unwrap_or((text, ""))
}

/// The nodes of `A-B`.
fn link(text: &str) -> Result<(NodeId, NodeId), String> {
    let (a, b) = text.split_once('-').ok_or("a link is A-B")?;
    Ok((NodeId(number(a)?), NodeId(number(b)?)))
}

fn api_error(error: &ApiError) -> String {
    format!("{} {}", error.name(), error.detail)
}

fn push_error(error: PushError) -> String {
    let named = |name, rests: &[Bytes]| {
        let rests: Vec<_> = rests.iter().map(|rest| shown(rest)).collect();
        format!("{name} [{}]", rests.join(" "))
    };
    let name = match error {
        PushError::Rdb(refused) => return api_error(&refused.error),
        PushError::GroupDeleted => "GroupDeleted",
        PushError::NotDeleted => "NotDeleted",
        PushError::NoGroup => "NoGroup",
        PushError::DocumentDeleted(rests) => return named("DocumentDeleted", &rests),
        PushError::Unreadable => "Unreadable",
        PushError::Busy => "Busy",
        PushError::Changed(rests) => return named("Changed", &rests),
        PushError::Unsettled => "Unsettled",
        PushError::Invalid(why) => return format!("Invalid {why}"),
    };
    name.to_owned()
}

/// Ends the call under it when it logs this message, by unwinding, so before its next step.
struct StopAt(&'static str);

/// What [`StopAt`] unwinds with.
struct Stopped;

impl<S: tracing::Subscriber> Layer<S> for StopAt {
    fn on_event(&self, event: &tracing::Event<'_>, _: Context<'_, S>) {
        let mut here = false;
        event.record(&mut |field: &Field, value: &dyn std::fmt::Debug| {
            here |= field.name() == "message" && format!("{value:?}") == self.0;
        });
        if here {
            std::panic::resume_unwind(Box::new(Stopped));
        }
    }
}

/// `call`, ended when it logs `message`, as if the app had stopped there. `None`: it was. Without a
/// `message`, all of it.
async fn stopped<T: Send + 'static>(
    message: Option<&'static str>,
    call: impl Future<Output = T> + Send + 'static,
) -> Option<T> {
    let Some(message) = message else {
        return Some(call.await);
    };
    let stopping = tracing_subscriber::registry().with(StopAt(message));
    match tokio::spawn(call.with_subscriber(stopping)).await {
        Ok(answer) => Some(answer),
        Err(ended) => match ended.into_panic().downcast::<Stopped>() {
            Ok(_) => None,
            Err(panic) => std::panic::resume_unwind(panic),
        },
    }
}

/// What `list` prints of a stored record, a text or a group's facts.
fn record(record: Record, texts: bool) -> String {
    let since = |life: Option<u64>| life.map_or(String::new(), |life| format!(" life={life}"));
    match record {
        Record::Deleted { life } => format!("DELETED{}", since(life)),
        Record::Plain => "PLAIN".to_owned(),
        Record::Unreadable => "UNREADABLE".to_owned(),
        Record::Live {
            when,
            tags,
            text,
            life,
        } => {
            let tags: Vec<_> = tags.iter().map(|tag| shown(tag)).collect();
            let mut line = format!("tags=[{}]", tags.join(" "));
            if texts {
                let start: String = text.chars().take(40).collect();
                let when = when.map_or("none".to_owned(), date);
                line += &format!(" when={when} text={start:?}");
            }
            line + &since(life)
        }
    }
}

fn search_error(error: SearchError) -> String {
    match error {
        SearchError::NotOwner { partition } => format!("NotOwner partition={}", partition.0),
        SearchError::Behind { documents } => format!("Behind documents={documents}"),
        SearchError::WorkspaceTooLarge {
            documents,
            text_bytes,
        } => format!("WorkspaceTooLarge documents={documents} text_bytes={text_bytes}"),
        SearchError::Query(why) => format!("Query {why}"),
        SearchError::Rdb(error) => api_error(&error),
        SearchError::Index(why) => format!("Index {why}"),
    }
}

/// An open database, and the tenant and workspace the commands act on. `par` gives each branch
/// its own copy, so a branch's `ws` and `tenant` end with it.
#[derive(Clone)]
struct Session {
    db: AsyncDb,
    search: Arc<Search>,
    tenant: ScopedDb,
    ws: u64,
    /// The tags a push gives a new group.
    new_tags: Vec<Bytes>,
    deadline: Duration,
    fresh: Fresh,
    /// The most groups `search` answers.
    limit: usize,
    /// What a recall and a search look through.
    filter: Filter,
    /// The time a recall takes for now. `None`: the clock.
    now: Option<i64>,
    /// Whether `recall` and `search` print texts.
    texts: bool,
    /// How long a push or a delete may take.
    write: Duration,
    /// How long the last command's query took.
    queried: Option<Duration>,
    /// Set before the database closes: a branch then runs no further command.
    closing: Arc<AtomicBool>,
}

impl Session {
    fn new(db: AsyncDb, scope: Scope, ws: u64, deadline: Duration) -> Self {
        Self {
            search: Arc::new(Search::new(db.clone())),
            tenant: db.scoped(scope),
            db,
            ws,
            new_tags: Vec::new(),
            deadline,
            fresh: Fresh::Now,
            limit: MAX_HITS,
            filter: Filter::default(),
            now: None,
            texts: std::io::stdin().is_terminal(),
            write: WRITE,
            queried: None,
            closing: Arc::default(),
        }
    }

    /// Run `command` and print what it answers, each line after `prefix`.
    async fn run(&mut self, command: &str, prefix: &str) {
        let mut lines = Vec::new();
        let started = Instant::now();
        let last = match self.command(command, &mut lines).await {
            Ok(answer) if answer.is_empty() => "ok".to_owned(),
            Ok(answer) => format!("ok {answer}"),
            Err(why) => format!("err {}", why.replace('\n', " ")),
        };
        let took = self.queried.take().unwrap_or_else(|| started.elapsed());
        lines.push(format!("{last} {}", ms(took)));
        let mut out = std::io::stdout().lock();
        for line in lines {
            writeln!(out, "{prefix}{line}").expect("stdout");
        }
        out.flush().expect("stdout");
    }

    async fn command(&mut self, command: &str, out: &mut Vec<String>) -> Result<String, String> {
        let (name, rest) = word(command);
        let (first, second) = word(rest);
        match name {
            "push" => {
                let documents = second.split(" ++ ").map(document);
                let documents = documents.collect::<Result<Vec<_>, _>>()?;
                self.push(group(first)?, &documents).await?;
                Ok(String::new())
            }
            "newtags" => {
                self.new_tags = tags(rest)?;
                Ok(String::new())
            }
            "help" => {
                out.extend(HELP.lines().map(str::to_owned));
                Ok(String::new())
            }
            "docs" => {
                for (group_name, days, text) in DOCS {
                    let when = days.map(|days| self.now() - days * 86_400_000);
                    let mut document = dated(Bytes::from_static(b"1"), text)?;
                    document.when = when;
                    self.push(group(group_name)?, &[document]).await?;
                }
                Ok(format!("texts={}", DOCS.len()))
            }
            "remember" => {
                let mut document = dated(Bytes::from_static(b"1"), rest)?;
                if document.text.trim().is_empty() {
                    return Err("write the text after `remember`".to_owned());
                }
                document.when = document.when.or(Some(self.now()));
                // One more than there are, deleted ones too: their marks stay.
                let name = format!(
                    "m{}",
                    self.records(FACTS_PREFIX, &mut Vec::new()).await? + 1
                );
                self.push(group(&name)?, &[document]).await?;
                Ok(name)
            }
            "texts" => {
                self.texts = match rest {
                    "on" => true,
                    "off" => false,
                    other => return Err(format!("{other:?} is not `on` or `off`")),
                };
                Ok(String::new())
            }
            "filter" => {
                let kept = |e| format!("{e}; the filter from before still holds");
                self.filter = filter(rest).map_err(kept)?;
                Ok(String::new())
            }
            "now" => {
                self.now = (!rest.is_empty()).then(|| instant(rest)).transpose()?;
                Ok(date(self.now()))
            }
            "forget" if !second.is_empty() => self.remove(group(first)?, second).await,
            // As `delete`, for one who types: a name that is not there is an error.
            "forget" => {
                let facts = Bytes::from([FACTS_PREFIX, &group(first)?].concat());
                let got = self.tenant.get(self.ws, facts).await;
                match got.map_err(|e| api_error(&e))?.value {
                    None => return Err(format!("nothing is stored as {first:?}")),
                    Some((_, facts)) => {
                        if let Record::Deleted { .. } = Record::of_facts(&facts) {
                            return Err(format!("nothing is stored as {first:?}"));
                        }
                    }
                }
                let deleted = delete_group(&self.tenant, self.ws, group(first)?, self.write);
                deleted.await.map_err(push_error)?;
                Ok("forgotten".to_owned())
            }
            "delete" => {
                let (rest, stop) = before_stop(second);
                if !rest.is_empty() {
                    return Err(format!("{rest:?} is not `stop`"));
                }
                let (tenant, ws, group) = (self.tenant.clone(), self.ws, group(first)?);
                let write = self.write;
                let delete = async move { delete_group(&tenant, ws, group, write).await };
                let deleted = stopped(stop.then_some("group_hidden"), delete).await;
                deleted
                    .unwrap_or(Ok(Deleted::Hidden))
                    .map(|deleted| format!("{deleted:?}"))
                    .map_err(push_error)
            }
            "move" | "restore" => {
                let (to, stop) = before_stop(second);
                let (tenant, ws, group) = (self.tenant.clone(), self.ws, group(first)?);
                let (tags, write) = (tags(to)?, self.write);
                let (done, not_done) = if name == "move" {
                    let set = async move { set_group_tags(&tenant, ws, group, &tags, write).await };
                    let set = stopped(stop.then_some("group_facts_read"), set).await;
                    (set.map(|set| set.map(|()| "moved")), "not moved")
                } else {
                    let open = async move { restore_group(&tenant, ws, group, &tags, write).await };
                    let open = stopped(stop.then_some("group_cleared"), open).await;
                    (open.map(|open| open.map(|()| "restored")), "still hidden")
                };
                match done {
                    Some(done) => done.map(str::to_owned).map_err(push_error),
                    None => Ok(format!("stopped, {not_done}")),
                }
            }
            "write-ms" => {
                self.write = Duration::from_millis(number(first)?);
                Ok(String::new())
            }
            "recall" => self.recall(rest, out).await,
            "fresh" => {
                self.fresh = match rest {
                    "now" => Fresh::Now,
                    "held" => Fresh::Held,
                    other => return Err(format!("{other:?} is not `now` or `held`")),
                };
                Ok(String::new())
            }
            "warm" => {
                self.search.warm(&self.tenant, self.ws);
                Ok(String::new())
            }
            "open" => Ok(self.loaded()),
            "idle" => {
                let unloaded = unload_idle(&self.search).await?;
                Ok(format!("unloaded={unloaded} {}", self.loaded()))
            }
            "search" => {
                let answer = self.answer(rest, false).await?;
                self.answered(&answer, out).await
            }
            "while" => {
                let answer = self.answer(rest, true).await?;
                self.answered(&answer, out).await
            }
            "typing" => self.typing(rest, out).await,
            "limit" => {
                self.limit = number(first)?;
                Ok(String::new())
            }
            "list" => self.list(out).await,
            "put" => {
                let (id, value) = (unescape(first)?, unescape(second)?);
                let ok = self.tenant.put(self.ws, id, value, None).await;
                ok.map(|ok| format!("version={}", ok.ok.seq.0))
                    .map_err(|e| api_error(&e.error))
            }
            "wipe" => {
                let prefix = unescape(rest)?;
                let deleted = self.tenant.delete_prefix(self.ws, prefix, WRITE).await;
                deleted
                    .map(|deleted| format!("deleted={deleted}"))
                    .map_err(|e| format!("{} deleted={}", api_error(&e.error.error), e.deleted))
            }
            "ws" => {
                self.ws = number(first)?;
                let route = self.db.route(self.tenant.affinity(self.ws)).await;
                route
                    .map(|to| format!("partition={} owner={}", to.partition.0, to.owner.0))
                    .map_err(|e| api_error(&e))
            }
            "tenant" => {
                let (app, sub) = (unescape(first)?, unescape(second)?);
                let sub = (!sub.is_empty()).then_some(&sub[..]);
                let scope = Scope::new(&app, sub).map_err(|e| e.to_string())?;
                self.tenant = self.db.scoped(scope);
                Ok(String::new())
            }
            "promote" => {
                let (db, to) = (self.db.clone(), NodeId(number(first)?));
                let done = tokio::task::spawn_blocking(move || {
                    db.db().promote_partition(PartitionId(1), to, None)
                })
                .await
                .map_err(|e| e.to_string())?
                .map_err(|e| e.to_string())?;
                // The promote ends before the new owner serves.
                let ready = self.db.wait_ready(READY).await;
                ready.map_err(|e| format!("not ready: {e}"))?;
                Ok(format!("partition=1 owner={}", done.owner.0))
            }
            "restart" => {
                let (db, node) = (self.db.clone(), NodeId(number(first)?));
                let boot = tokio::task::spawn_blocking(move || db.db().restart_node(node))
                    .await
                    .map_err(|e| e.to_string())?
                    .map_err(|e| api_error(&e))?;
                Ok(format!("node={} boot={}", node.0, boot.0))
            }
            #[cfg(debug_assertions)]
            "damage" => self.damage(&group(first)?, &unescape(second)?).await,
            "hold" => {
                let (a, b) = link(first)?;
                self.db.db().links().hold(a, b);
                Ok(String::new())
            }
            "heal" => {
                let (a, b) = link(first)?;
                let delivered = self.db.db().links().heal(a, b);
                Ok(format!("delivered={delivered}"))
            }
            other => Err(format!("unknown command {other:?}; type help")),
        }
    }

    #[cfg(debug_assertions)]
    async fn damage(&self, group: &Group, rest: &[u8]) -> Result<String, String> {
        let affinity = self.tenant.affinity(self.ws);
        let scope = self.tenant.scope().prefix(self.ws);
        let object = [&scope, TEXT_PREFIX, group, rest].concat();
        let key = rdb_value::keys::root_key(rdb_api::TENANT, affinity, &object);
        let route = self.db.route(affinity).await.map_err(|e| api_error(&e))?;
        let db = self.db.clone();
        tokio::task::spawn_blocking(move || {
            let mut nodes = db.db().node_status().into_iter();
            let owner = nodes.find(|status| status.node == route.owner);
            let held = owner.and_then(|status| status.holds);
            let held = held.ok_or("the owner's node does not run here")?;
            let space = rdb_core::contracts::storage::Namespace::User;
            db.db()
                .damage_record(route.owner, held.generation, space, key.as_bytes())
        })
        .await
        .map_err(|e| e.to_string())??;
        Ok("damaged".to_owned())
    }

    fn now(&self) -> i64 {
        self.now.unwrap_or_else(clock)
    }

    async fn push(&self, group: Group, documents: &[Document]) -> Result<(), String> {
        let tags = &self.new_tags;
        push(&self.tenant, self.ws, group, tags, documents, self.write)
            .await
            .map_err(push_error)
    }

    /// `forget G R [++ R ..] [stop]`, from the first `R` on.
    async fn remove(&self, group: Group, documents: &str) -> Result<String, String> {
        let (documents, stop) = before_stop(documents);
        if documents.is_empty() {
            return Err("name a document before `stop`, or use `delete G stop`".to_owned());
        }
        let rests = documents.split(" ++ ").map(unescape);
        let rests = rests.collect::<Result<Vec<_>, _>>()?;
        if rests.iter().any(|rest| rest.contains(&b' ')) {
            return Err("write ` ++ ` between two documents".to_owned());
        }
        let (tenant, ws, tags) = (self.tenant.clone(), self.ws, self.new_tags.clone());
        let write = self.write;
        let remove =
            async move { remove_documents(&tenant, ws, group, &tags, &rests, write).await };
        match stopped(stop.then_some("group_live"), remove).await {
            Some(removed) => removed.map(|()| "forgotten".to_owned()).map_err(push_error),
            None => Ok("stopped, nothing is forgotten yet".to_owned()),
        }
    }

    fn loaded(&self) -> String {
        format!("open={} memory={}", self.search.open_indexes(), memory())
    }

    async fn recall(&mut self, message: &str, out: &mut Vec<String>) -> Result<String, String> {
        let started = Instant::now();
        let (said, pasted) = message.split_once(" ++ ").unwrap_or((message, ""));
        let ask = Ask {
            said,
            pasted,
            filter: &self.filter,
            now: self.now(),
            limit: RECALLED,
            fresh: self.fresh,
        };
        let recalled = self
            .search
            .recall(&self.tenant, self.ws, &ask, self.deadline)
            .await;
        self.queried = Some(started.elapsed());
        let recalled = recalled.map_err(search_error)?;
        if self.texts {
            let hits = recalled.hits.iter();
            let hits = hits.map(|hit| (&hit.id, format!("score {:.2}", hit.score)));
            out.extend(self.shown(hits.collect(), "Nothing comes to mind.").await?);
        }
        let hits: Vec<_> = recalled
            .hits
            .iter()
            .map(|hit| {
                let id = shown_document(&hit.id);
                format!("{id}@{} score={:.2}", hit.version, hit.score)
            })
            .collect();
        Ok(format!(
            "hits=[{}] documents={} fetched={} unreadable={}{}{} check_{}",
            hits.join(", "),
            recalled.documents,
            recalled.fetched,
            recalled.unreadable,
            if recalled.behind { " behind=true" } else { "" },
            if recalled.recovery_mode {
                " recovery=true"
            } else {
                ""
            },
            ms(recalled.check),
        ))
    }

    /// Documents, and what to say of each, with the start of their texts. `none`: there are none.
    async fn shown(&self, hits: Vec<(&Bytes, String)>, none: &str) -> Result<Vec<String>, String> {
        let mut lines = Vec::new();
        for (n, (id, fit)) in (1..).zip(hits) {
            let key = Bytes::from([TEXT_PREFIX, id].concat());
            let got = self.tenant.get(self.ws, key).await;
            let got = got.map_err(|e| api_error(&e))?.value;
            let Some(Record::Live { when, text, .. }) = got.map(|(_, v)| Record::of_text(&v))
            else {
                continue;
            };
            let when = when.map_or("no date".to_owned(), date);
            let start: String = text.chars().take(100).collect();
            let id = shown_document(id);
            lines.push(format!("  {n}. {id} ({when}, {fit}) {start}"));
        }
        if lines.is_empty() {
            lines.push(format!("  {none}"));
        }
        if self.filter != Filter::default() {
            lines.push("  (A filter is on. Type filter to see everything again.)".to_owned());
        }
        Ok(lines)
    }

    async fn answer(&mut self, words: &str, typing: bool) -> Result<Answer, String> {
        let started = Instant::now();
        let (user, ws, filter) = (&self.tenant, self.ws, &self.filter);
        let (search, limit, deadline) = (&self.search, self.limit, self.deadline);
        let answer = if typing {
            let query = search.query_while_typing(user, ws, words, filter, limit, deadline);
            query.await
        } else {
            search.query(user, ws, words, filter, limit, deadline).await
        };
        self.queried = Some(started.elapsed());
        answer.map_err(search_error)
    }

    /// What shows after each letter of `text`, and then after Enter.
    async fn typing(&mut self, text: &str, out: &mut Vec<String>) -> Result<String, String> {
        let first = |answer: &Answer| {
            let hits = answer.hits.iter().take(5);
            let hits = hits.map(|hit| format!("{} {:?}", shown_document(&hit.id), hit.fit));
            let hits: Vec<_> = hits.collect();
            match answer.matched {
                0 => "nothing".to_owned(),
                matched => format!("{} matched={matched}", hits.join(", ")),
            }
        };
        let mut on_screen = None;
        for (at, letter) in text.char_indices() {
            let so_far = &text[..at + letter.len_utf8()];
            let shows = match self.answer(so_far, true).await {
                Ok(answer) => {
                    let shows = first(&answer);
                    on_screen = answer.hits.first().map(|hit| hit.fit);
                    shows
                }
                Err(why) => why,
            };
            let took = self.queried.take().unwrap_or_default();
            out.push(format!("  [{so_far}] {shows} {}", ms(took)));
        }
        let entered = self.answer(text, false).await?;
        let fit = entered.hits.first().map(|hit| hit.fit);
        // `None`, nothing, is worse than any.
        let keep = on_screen.is_some_and(|shown| fit.is_none_or(|fit| fit > shown));
        let shows = if keep { ", so the list stays" } else { "" };
        Ok(format!("Enter: {}{shows}", first(&entered)))
    }

    async fn answered(&self, answer: &Answer, out: &mut Vec<String>) -> Result<String, String> {
        if self.texts {
            let hits = answer.hits.iter();
            let hits = hits.map(|hit| (&hit.id, format!("{:?}, score {:.2}", hit.fit, hit.score)));
            out.extend(self.shown(hits.collect(), "Nothing fits.").await?);
        }
        let hits: Vec<_> = answer
            .hits
            .iter()
            .map(|hit| {
                let id = shown_document(&hit.id);
                let (version, fit, score) = (hit.version, hit.fit, hit.score);
                format!("{id}@{version} {fit:?} score={score:.2}")
            })
            .collect();
        Ok(format!(
            "hits=[{}] matched={} groups={}{}{} documents={} fetched={} removed={} rebuilt={} \
             unreadable={} recovery={}",
            hits.join(", "),
            answer.matched,
            answer.groups,
            if answer.guesses_cut {
                " guesses_cut=true"
            } else {
                ""
            },
            if answer.behind { " behind=true" } else { "" },
            answer.documents,
            answer.fetched,
            answer.removed,
            answer.rebuilt,
            answer.unreadable,
            answer.recovery_mode,
        ))
    }

    /// What is stored, read past `Search`.
    async fn list(&self, out: &mut Vec<String>) -> Result<String, String> {
        let groups = self.records(FACTS_PREFIX, out).await?;
        let texts = self.records(TEXT_PREFIX, out).await?;
        Ok(format!("groups={groups} texts={texts}"))
    }

    /// The records under `prefix`: how many, and what the first ones hold.
    async fn records(&self, prefix: &'static [u8], out: &mut Vec<String>) -> Result<usize, String> {
        let (mut stored, mut after) = (0, None);
        loop {
            let page = self
                .tenant
                .list(self.ws, Bytes::from_static(prefix), after, MAX_PAGE)
                .await
                .map_err(|e| api_error(&e))?;
            for entry in &page.entries {
                stored += 1;
                if stored > LISTED {
                    continue;
                }
                let texts = prefix == TEXT_PREFIX;
                let is = match self.tenant.get(self.ws, entry.id.clone()).await {
                    Ok(got) => got.value.map_or(Record::Unreadable, |(_, value)| {
                        if texts {
                            Record::of_text(&value)
                        } else {
                            Record::of_facts(&value)
                        }
                    }),
                    Err(e) if e.kind == ErrorKind::InvalidArgument => Record::Unreadable,
                    Err(e) => return Err(api_error(&e)),
                };
                let id = &entry.id[prefix.len()..];
                let id = match Group::try_from(id) {
                    Ok(group) if !texts => format!("group {}", shown_group(&group)),
                    _ => format!("text {}", shown_document(id)),
                };
                out.push(format!("{id}@{} {}", entry.version, record(is, texts)));
            }
            after = page.next;
            if after.is_none() {
                if stored > LISTED {
                    out.push(format!("only the first {LISTED} of {stored} are shown"));
                }
                return Ok(stored);
            }
        }
    }

    /// `USERS SECONDS [RATE]`.
    async fn load(&self, rest: &str) {
        let started = Instant::now();
        let run = async {
            let (users, rest) = word(rest);
            let (seconds, rest) = word(rest);
            let (rate, recalls) = word(rest);
            let rate = if rate.is_empty() { 1.0 } else { number(rate)? };
            let recalls = (!recalls.is_empty()).then(|| number(recalls)).transpose()?;
            let scoped = |scope| self.db.scoped(scope);
            let load = Load::new(
                Arc::clone(&self.search),
                number(users)?,
                rate,
                recalls,
                scoped,
            )?;
            load.run(number(seconds)?).await
        };
        let end = match run.await {
            Ok(()) => "ok load".to_owned(),
            Err(why) => format!("err {why}"),
        };
        say(&format!("{end} {}", ms(started.elapsed())));
    }

    /// `RATE RUNS`, or `churn ROUND`, for the 300 users that `load 300` stored.
    async fn arrive(&self, rest: &str) {
        let started = Instant::now();
        // Nothing is loaded in a new one.
        let load = || {
            let search = Arc::new(Search::new(self.db.clone()));
            Load::new(search, 300, 1.0, None, |scope| self.db.scoped(scope))
        };
        let run = async {
            let (rate, runs) = word(rest);
            if rate == "churn" {
                return load()?.churn(number(runs)?).await;
            }
            for _ in 0..3 {
                load()?.alone().await;
            }
            load()?.all().await?;
            let sums = Arrivals::default();
            for seed in 1..=number(runs)? {
                load()?.arrive(number(rate)?, seed, &sums).await?;
            }
            say(&sums.to_string());
            Ok(())
        };
        let end = match run.await {
            Ok(()) => "ok arrive".to_owned(),
            Err(why) => format!("err {why}"),
        };
        say(&format!("{end} {}", ms(started.elapsed())));
    }

    /// `A; B || C; D`: each branch on its own task, its commands in order.
    fn start(&self, branches: &str) -> Vec<JoinHandle<()>> {
        let mut running = Vec::new();
        for (n, branch) in branches.split("||").enumerate() {
            let (mut session, branch) = (self.clone(), branch.to_owned());
            running.push(tokio::spawn(async move {
                for command in branch.split(';') {
                    if session.closing.load(Ordering::Relaxed) {
                        break;
                    }
                    session.run(command.trim(), &format!("[{}] ", n + 1)).await;
                }
            }));
        }
        running
    }

    async fn par(&self, branches: &str) {
        let started = Instant::now();
        let mut failed = false;
        for branch in self.start(branches) {
            failed |= branch.await.is_err();
        }
        let end = if failed {
            "err par: a branch panicked"
        } else {
            "ok par"
        };
        say(&format!("{end} {}", ms(started.elapsed())));
    }
}

fn ms(took: Duration) -> String {
    format!("ms={:.1}", took.as_secs_f64() * 1_000.0)
}

fn say(line: &str) {
    println!("{line}");
    std::io::stdout().flush().expect("stdout");
}

async fn open(args: &Args, dir: &Path, store: &Arc<dyn ConfigStore>) -> Result<AsyncDb, String> {
    let config = DbConfig {
        failover: None,
        partitions: Some(args.partitions),
        ack_floor: true,
        dir: dir.to_owned(),
        hold: Vec::new(),
        timeouts: Timeouts::default(),
        dedup_cap: None,
        dedup_retention: None,
        local: ALL_NODES.to_vec(),
        links: None,
        client: DEFAULT_CLIENT,
        boot: None,
        storage: StorageOptions::default(),
        addresses: None,
        history_budget_bytes: None,
        history_keep: None,
    };
    let rt = tokio::runtime::Handle::current();
    let db = Db::open(config, Arc::clone(store), rt)
        .await
        .map_err(|e| format!("open: {e}"))?;
    let db = AsyncDb::new(Arc::new(db));
    db.wait_ready(READY)
        .await
        .map_err(|e| format!("not ready: {e}"))?;
    Ok(db)
}

/// Shut `session`'s database down. Its `Search` and its tenant handle hold the `Db`, so they go
/// first.
async fn close(session: Session) -> Result<(), String> {
    let Session {
        mut db,
        search,
        tenant,
        closing,
        ..
    } = session;
    closing.store(true, Ordering::Relaxed);
    search.close();
    drop((search, tenant));
    // A catch-up that a recall or `warm` started may still run, or a command of `bg`.
    let started = Instant::now();
    loop {
        db = match db.shutdown().await {
            Ok(()) => return Ok(()),
            Err(db) if started.elapsed() < WRITE * 7 => db,
            Err(_) => return Err("shutdown: a load still runs, or a clone is alive".to_owned()),
        };
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn serve(args: &Args, dir: &Path) -> Result<(), String> {
    let store: Arc<dyn ConfigStore> = match &args.control {
        Some(endpoints) => Arc::new(
            config_client::GrpcClient::connect(
                endpoints.clone(),
                config_client::GrpcClientOptions::default(),
            )
            .map_err(|e| format!("--control: {e}"))?,
        ),
        None => Arc::new(config_testkit::MemStore::new()),
    };
    let scope = Scope::new(b"demo", None).map_err(|e| e.to_string())?;
    let mut session = Session::new(open(args, dir, &store).await?, scope, 1, args.deadline);
    say("ready");
    let typed = std::io::stdin().is_terminal();
    if typed {
        say("Type help and press Enter to see how to try it.");
    }
    let mut line = Vec::new();
    loop {
        line.clear();
        if typed {
            print!("> ");
            std::io::stdout().flush().expect("stdout");
        }
        // On the main thread, where nothing else runs, so this may block.
        let read = std::io::stdin().lock().read_until(b'\n', &mut line);
        if read.map_err(|e| format!("stdin: {e}"))? == 0 {
            return close(session).await;
        }
        let Ok(command) = std::str::from_utf8(&line) else {
            say("err the command is not UTF-8");
            continue;
        };
        let command = command.trim_end_matches(['\n', '\r']);
        match word(command) {
            ("", "") => {}
            ("par", branches) => session.par(branches).await,
            ("bg", branches) => {
                session.start(branches);
                say("ok bg ms=0.0");
            }
            ("load", rest) => session.load(rest).await,
            ("arrive", rest) => session.arrive(rest).await,
            ("reopen", _) => {
                let started = Instant::now();
                let (scope, ws) = (session.tenant.scope().clone(), session.ws);
                let filter = session.filter.clone();
                close(session).await?;
                session = Session::new(open(args, dir, &store).await?, scope, ws, args.deadline);
                session.filter = filter;
                say(&format!("ok reopened {}", ms(started.elapsed())));
            }
            _ => session.run(command, "").await,
        }
    }
}

fn main() -> ExitCode {
    let args = match parse_args() {
        Ok(args) => args,
        Err(why) => {
            eprintln!("search_demo: {why}");
            return ExitCode::from(2);
        }
    };
    // Deleted when it is dropped, at the end.
    let new = args.dir.is_none().then(config_testkit::fs::temp_dir);
    let given = args.dir.as_deref();
    let dir = given.or(new.as_ref().map(|new| new.path()));
    let dir = dir.expect("one of the two").to_owned();
    let mut log = config_log::LogConfig::for_application("search_demo");
    log.dir = dir.join("logs");
    log.file_name = "search_demo.jsonl".to_owned();
    if std::env::var_os("RUST_LOG").is_none() {
        log.filter = "info,rdb_search=debug,rdb_api::txn_deletes=debug".to_owned();
    }
    let _log = match config_log::init(log) {
        Ok(guard) => guard,
        Err(e) => {
            eprintln!("search_demo: log: {e}");
            return ExitCode::from(2);
        }
    };
    let rt = match tokio::runtime::Runtime::new() {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("search_demo: runtime: {e}");
            return ExitCode::from(1);
        }
    };
    match rt.block_on(serve(&args, &dir)) {
        Ok(()) => ExitCode::SUCCESS,
        Err(why) => {
            say(&format!("err {why}"));
            ExitCode::from(1)
        }
    }
}
