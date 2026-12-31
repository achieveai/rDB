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
//! ends with `ms=`, how long it took.
//!
//! - `--control E`: an external rEtcd. The same `--dir` and E open again in a later run. Without
//!   it the control store is in memory, so only `reopen` works, not a second run on the folder.
//! - `--partitions N`: 4 when not given. `promote` needs 1.
//! - `--deadline-ms N`: how long a search may take. 120,000 when not given.
//!
//! | Command | Does |
//! |---|---|
//! | `push G R [@DATE] [TAG ..] TEXT` | `rdb_search::push` of document `R` of group `G`. ` ++ R ..` adds another to the same call |
//! | `newtags [TAG ..]` | the tags a later push gives a group that does not exist yet |
//! | `delete G` | `rdb_search::delete_group`: hides the group, then deletes its texts |
//! | `delete G stop` | the same, stopped after it is hidden and before a text is deleted. The log has no lines of it |
//! | `write-ms N` | how long each later push and delete may take. 10,000 at the start |
//! | `recall MESSAGE` | what the message reminds of; `check_ms` is the last look at the store. `behind=true`: something was pushed or deleted since the index last caught up. `recovery=true`: from a read-only recovery copy |
//! | `fresh now`, `fresh held` | whether a later recall waits for the newest texts, `now` at the start, or answers from what is loaded |
//! | `warm` | load the index of the workspace, without a wait |
//! | `open` | how many indexes are loaded, and the memory of this process in MiB |
//! | `idle` | `Search::unload_idle`, then hand the memory back. An index goes 20 minutes after its last search, or 1 minute after its load when it was only warmed |
//! | `search WORDS` | the documents that hold every word |
//! | `list` | the groups and texts stored, read past `Search`, with their tags, dates and marks |
//! | `put ID VALUE` | one plain put, past the helpers. `\xFFfts1\g{G}R` is a text, `\xFFfts2\g{G}` the facts of `G` |
//! | `wipe [PREFIX]` | `ScopedDb::delete_prefix` |
//! | `ws N`, `tenant APP [SUB]` | go to another workspace or tenant; the same `Search` serves all |
//! | `par A; B \|\| C; D` | the branches at the same time, each one's commands in order |
//! | `load USERS SECONDS [RATE [RECALLS]]` | made-up users at once, and one table: another user's writes, the owner thread, recalls. RATE: messages a minute of each user, 1 when not given. RECALLS: for each message, 1 to 5, or 3 to 5 when not given. The first run in a folder stores 6 MiB a user. Recalls of a loaded index and of a dropped one are counted apart. It ends with 20 minutes of quiet, until every index is idle, and then users who come back, every second one warmed |
//! | `reopen` | shut the database down and open the folder again |
//! | `promote N` | make node N the owner of partition 1, and wait until it serves |
//! | `hold A-B`, `heal A-B` | cut and restore the link between two nodes |
//!
//! `\xNN` is a byte in a G, R, ID, VALUE or PREFIX, and `\g{G}` the 16 bytes of a group. A group
//! name is at most 16 bytes, filled up with zeros. A DATE is `2026-12-01`, `2026-12-01T09:30` (UTC)
//! or milliseconds. A TAG is one word with a `:` inside; the text starts at the first word that has
//! none.
//! The log is `<dir>/logs/search_demo.jsonl`; `RUST_LOG` sets its level. It holds no text and no
//! query. `search_page` and `search_batch` lines show each catch-up, `search_evicted` an index
//! dropped for space, `recall_checked` each read of a recall's last look, `texts_pushed` and
//! `group_cleared_batch` each transaction of a push and of a delete, `group_clear_stopped` a delete
//! that could not go on, and `text_write_resent` a write whose outcome was not known.

#[path = "search_demo/load.rs"]
mod load;

use std::future::Future;
use std::io::{BufRead as _, Write as _};
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use config_core::ConfigStore;
use load::{memory, unload_idle, Load};
use rdb_api::db::{ALL_NODES, DEFAULT_CLIENT};
use rdb_api::{
    ApiError, AsyncDb, Db, DbConfig, ErrorKind, NodeId, PartitionId, Scope, ScopedDb,
    StorageOptions, Timeouts, MAX_PAGE,
};
use rdb_search::{
    delete_group, push, Ask, Deleted, Document, Fresh, Group, PushError, Record, Search,
    SearchError, FACTS_PREFIX, MAX_HITS, TEXT_PREFIX,
};
use tokio::sync::Notify;
use tracing::field::Field;
use tracing::instrument::WithSubscriber as _;
use tracing_subscriber::layer::{Context, Layer, SubscriberExt as _};

/// The deadline of each write, until `write-ms` sets another for pushes and deletes.
const WRITE: Duration = Duration::from_secs(10);
/// How long an open may take to be ready: after a kill, the old grants run out first.
const READY: Duration = Duration::from_secs(90);
/// The most groups, and the most texts, `list` prints.
const LISTED: usize = 20;
/// The most groups `recall` answers.
const RECALLED: usize = 10;

struct Args {
    dir: PathBuf,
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
        dir: dir.ok_or("--dir is needed")?,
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
    let (day, time) = text.split_once('T').unwrap_or((text, "00:00"));
    let day: Vec<i64> = day.split('-').map(number).collect::<Result<_, _>>()?;
    let time: Vec<i64> = time.split(':').map(number).collect::<Result<_, _>>()?;
    match (&day[..], &time[..]) {
        (&[year, month @ 1..=12, day @ 1..=31], &[hour @ 0..=23, minute @ 0..=59]) => {
            Ok(((days_to(year, month) + day - 1) * 1_440 + hour * 60 + minute) * 60_000)
        }
        _ => Err(format!("{text:?} is not a date")),
    }
}

/// `R [@DATE] [TAG ..] TEXT`.
fn document(text: &str) -> Result<Document, String> {
    let (rest, mut text) = word(text);
    let mut when = None;
    if let (Some(date), after) = (word(text).0.strip_prefix('@'), word(text).1) {
        when = Some(instant(date)?);
        text = after;
    }
    let mut tags = Vec::new();
    while let (Some(tag), after) = (tag(word(text).0), word(text).1) {
        tags.push(tag);
        text = after;
    }
    Ok(Document {
        rest: unescape(rest)?,
        when,
        tags,
        text: text.to_owned(),
    })
}

/// `text` as a tag, when it is one: `A:B`.
fn tag(text: &str) -> Option<Bytes> {
    let (kind, name) = text.split_once(':')?;
    (!kind.is_empty() && !name.is_empty()).then(|| Bytes::copy_from_slice(text.as_bytes()))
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
    let name = match error {
        PushError::Rdb(refused) => return api_error(&refused.error),
        PushError::GroupDeleted => "GroupDeleted",
        PushError::DocumentDeleted => "DocumentDeleted",
        PushError::Unreadable => "Unreadable",
        PushError::Busy => "Busy",
        PushError::Changed => "Changed",
        PushError::Unsettled => "Unsettled",
        PushError::Invalid(why) => return format!("Invalid {why}"),
    };
    name.to_owned()
}

/// Tells when the call under it logs `group_hidden`.
struct Hidden(Arc<Notify>);

impl<S: tracing::Subscriber> Layer<S> for Hidden {
    fn on_event(&self, event: &tracing::Event<'_>, _: Context<'_, S>) {
        let mut hidden = false;
        event.record(&mut |field: &Field, value: &dyn std::fmt::Debug| {
            hidden |= field.name() == "message" && format!("{value:?}") == "group_hidden";
        });
        if hidden {
            self.0.notify_one();
        }
    }
}

/// `delete`, dropped once the group is hidden, as if the app had stopped there.
async fn stopped(
    delete: impl Future<Output = Result<Deleted, PushError>>,
) -> Result<Deleted, PushError> {
    let hidden = Arc::new(Notify::new());
    let telling = tracing_subscriber::registry().with(Hidden(Arc::clone(&hidden)));
    tokio::select! {
        biased;
        () = hidden.notified() => Ok(Deleted::Hidden),
        deleted = delete.with_subscriber(telling) => deleted,
    }
}

/// What `list` prints of a stored record, a text or a group's facts.
fn record(record: Record, texts: bool) -> String {
    match record {
        Record::Deleted => "DELETED".to_owned(),
        Record::Plain => "PLAIN".to_owned(),
        Record::Unreadable => "UNREADABLE".to_owned(),
        Record::Live { when, tags, text } => {
            let tags: Vec<_> = tags.iter().map(|tag| shown(tag)).collect();
            let mut line = format!("tags=[{}]", tags.join(" "));
            if texts {
                let start: String = text.chars().take(40).collect();
                let when = when.map_or("none".to_owned(), |when| when.to_string());
                line += &format!(" when={when} text={start:?}");
            }
            line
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
    /// How long a push or a delete may take.
    write: Duration,
    /// How long the last command's query took.
    queried: Option<Duration>,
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
            write: WRITE,
            queried: None,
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
                let (group, tags) = (group(first)?, &self.new_tags);
                push(&self.tenant, self.ws, group, tags, &documents, self.write)
                    .await
                    .map(|()| String::new())
                    .map_err(push_error)
            }
            "newtags" => {
                let tags = rest.split_whitespace().map(tag).collect::<Option<_>>();
                self.new_tags = tags.ok_or("a tag is A:B")?;
                Ok(String::new())
            }
            "delete" => {
                let delete = delete_group(&self.tenant, self.ws, group(first)?, self.write);
                let deleted = match second {
                    "" => delete.await,
                    "stop" => stopped(delete).await,
                    other => return Err(format!("{other:?} is not `stop`")),
                };
                deleted
                    .map(|deleted| format!("{deleted:?}"))
                    .map_err(push_error)
            }
            "write-ms" => {
                self.write = Duration::from_millis(number(first)?);
                Ok(String::new())
            }
            "recall" => self.recall(rest).await,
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
            "search" => self.search(rest).await,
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
            other => Err(format!("unknown command {other:?}")),
        }
    }

    fn loaded(&self) -> String {
        format!("open={} memory={}", self.search.open_indexes(), memory())
    }

    async fn recall(&mut self, said: &str) -> Result<String, String> {
        let started = Instant::now();
        let ask = Ask {
            said,
            limit: RECALLED,
            fresh: self.fresh,
        };
        let recalled = self
            .search
            .recall(&self.tenant, self.ws, &ask, self.deadline)
            .await;
        self.queried = Some(started.elapsed());
        let recalled = recalled.map_err(search_error)?;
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

    async fn search(&mut self, words: &str) -> Result<String, String> {
        let started = Instant::now();
        let answer = self
            .search
            .query(&self.tenant, self.ws, words, MAX_HITS, self.deadline)
            .await;
        self.queried = Some(started.elapsed());
        let answer = answer.map_err(search_error)?;
        let hits: Vec<_> = answer
            .hits
            .iter()
            .map(|hit| format!("{}@{}", shown_document(&hit.id), hit.version))
            .collect();
        Ok(format!(
            "hits=[{}] matched={} documents={} fetched={} removed={} rebuilt={} unreadable={} \
             recovery={}",
            hits.join(", "),
            answer.matched,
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

    /// `A; B || C; D`: each branch on its own task, its commands in order.
    async fn par(&self, branches: &str) {
        let started = Instant::now();
        let mut running = Vec::new();
        for (n, branch) in branches.split("||").enumerate() {
            let (mut session, branch) = (self.clone(), branch.to_owned());
            running.push(tokio::spawn(async move {
                for command in branch.split(';') {
                    session.run(command.trim(), &format!("[{}] ", n + 1)).await;
                }
            }));
        }
        let mut failed = false;
        for branch in running {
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

async fn open(args: &Args, store: &Arc<dyn ConfigStore>) -> Result<AsyncDb, String> {
    let config = DbConfig {
        failover: None,
        partitions: Some(args.partitions),
        ack_floor: true,
        dir: args.dir.clone(),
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
        ..
    } = session;
    search.close();
    drop((search, tenant));
    // A catch-up that a recall or `warm` started may still run.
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

async fn serve(args: &Args) -> Result<(), String> {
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
    let mut session = Session::new(open(args, &store).await?, scope, 1, args.deadline);
    say("ready");
    let mut line = Vec::new();
    loop {
        line.clear();
        // Nothing else runs between two commands, so this may block its thread.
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
            ("load", rest) => session.load(rest).await,
            ("reopen", _) => {
                let started = Instant::now();
                let (scope, ws) = (session.tenant.scope().clone(), session.ws);
                close(session).await?;
                session = Session::new(open(args, &store).await?, scope, ws, args.deadline);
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
    let mut log = config_log::LogConfig::for_application("search_demo");
    log.dir = args.dir.join("logs");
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
    match rt.block_on(serve(&args)) {
        Ok(()) => ExitCode::SUCCESS,
        Err(why) => {
            say(&format!("err {why}"));
            ExitCode::from(1)
        }
    }
}
