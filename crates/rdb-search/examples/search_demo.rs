//! `search_demo`: push, edit, remove and search text by hand, on a real rDB (ADR-rdb-0030).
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
//! | `push ID TEXT` | the row `ID` and its text in one transaction, no condition |
//! | `edit ID VERSION TEXT` | the same, both only at `VERSION` |
//! | `remove ID [VERSION]` | deletes the row and its text in one transaction |
//! | `search WORDS` | the documents that hold every word, and whether each one's row exists |
//! | `list` | the rows and texts stored, and how many ids lack one or differ in version |
//! | `put ID VALUE` | one plain put; `\xFFfts1ID` is the text of `ID` |
//! | `map ID N` | a map row of `N` entries |
//! | `fill N` | documents `doc-00000`.. with text `filler n0`.., 100 to a transaction |
//! | `wipe [PREFIX]` | `ScopedDb::delete_prefix` |
//! | `ws N`, `tenant APP [SUB]` | go to another workspace or tenant; the same `Search` serves all |
//! | `par A; B \|\| C; D` | the branches at the same time, each one's commands in order |
//! | `reopen` | shut the database down and open the folder again |
//! | `promote N` | make node N the owner of partition 1, and wait until it serves |
//! | `hold A-B`, `heal A-B` | cut and restore the link between two nodes |
//!
//! `\xNN` is a byte in an ID, a VALUE or a PREFIX. The row holds the first 32 bytes of the text.
//! The log is `<dir>/logs/search_demo.jsonl`; `RUST_LOG` sets its level. It holds no text and no
//! query. `search_page` and `search_batch` lines show each catch-up, `search_evicted` an index
//! dropped for space, and `txn_deletes_compiled_again` a remove that waited for another write.

use std::collections::BTreeMap;
use std::io::{BufRead as _, Write as _};
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use config_core::ConfigStore;
use rdb_api::db::{ALL_NODES, DEFAULT_CLIENT};
use rdb_api::{
    ApiError, AsyncDb, Change, Db, DbConfig, ElemOp, NodeId, PartitionId, Scope, ScopedDb,
    ScopedDelete, ScopedOk, ScopedPutError, ScopedWrite, StorageOptions, Timeouts, Value, MAX_PAGE,
};
use rdb_search::{text_delete, text_put, Search, SearchError, MAX_HITS, TEXT_PREFIX};

/// The deadline of each write.
const WRITE: Duration = Duration::from_secs(10);
/// How long an open may take to be ready: after a kill, the old grants run out first.
const READY: Duration = Duration::from_secs(90);
/// The most rows, and the most texts, `list` prints.
const LISTED: usize = 20;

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

/// `text` with each `\xNN` as that byte.
fn unescape(text: &str) -> Result<Bytes, String> {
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

fn put_error(error: ScopedPutError) -> String {
    api_error(&error.error)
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

fn written(ok: &ScopedOk) -> String {
    format!("version={}", ok.ok.seq.0)
}

/// The row of a document, and its text: one transaction's puts.
fn document(id: &Bytes, text: &str, if_version: Option<u64>) -> Vec<ScopedWrite> {
    let row = ScopedWrite {
        id: id.clone(),
        value: Bytes::copy_from_slice(&text.as_bytes()[..text.len().min(32)]),
        if_version,
    };
    vec![row, text_put(id, text, if_version)]
}

/// An open database, and the tenant and workspace the commands act on. `par` gives each branch
/// its own copy, so a branch's `ws` and `tenant` end with it.
#[derive(Clone)]
struct Session {
    db: AsyncDb,
    search: Arc<Search>,
    tenant: ScopedDb,
    ws: u64,
    deadline: Duration,
    /// How long the last command's query took, without the row checks after it.
    queried: Option<Duration>,
}

impl Session {
    fn new(db: AsyncDb, scope: Scope, ws: u64, deadline: Duration) -> Self {
        Self {
            search: Arc::new(Search::new(db.clone())),
            tenant: db.scoped(scope),
            db,
            ws,
            deadline,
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
                let puts = document(&unescape(first)?, second, None);
                self.write(puts).await
            }
            "edit" => {
                let (version, text) = word(second);
                let puts = document(&unescape(first)?, text, Some(number(version)?));
                self.write(puts).await
            }
            "remove" => self.remove(unescape(first)?, second).await,
            "search" => self.search(rest).await,
            "list" => self.list(out).await,
            "put" => {
                let (id, value) = (unescape(first)?, unescape(second)?);
                let ok = self.tenant.put(self.ws, id, value, None).await;
                ok.map(|ok| written(&ok)).map_err(put_error)
            }
            "map" => self.map(unescape(first)?, number(second)?).await,
            "fill" => self.fill(number(first)?).await,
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

    async fn write(&self, puts: Vec<ScopedWrite>) -> Result<String, String> {
        let ok = self.tenant.txn(self.ws, puts, WRITE).await;
        ok.map(|ok| written(&ok)).map_err(put_error)
    }

    async fn remove(&self, id: Bytes, version: &str) -> Result<String, String> {
        let if_version = match version {
            "" => None,
            version => Some(number(version)?),
        };
        let text = text_delete(&id, if_version);
        let deletes = vec![ScopedDelete { id, if_version }, text];
        let ok = self
            .tenant
            .txn_with_deletes(self.ws, Vec::new(), deletes, WRITE)
            .await;
        ok.map(|ok| ok.map_or("nothing".to_owned(), |ok| written(&ok)))
            .map_err(put_error)
    }

    async fn search(&mut self, words: &str) -> Result<String, String> {
        let started = Instant::now();
        let answer = self
            .search
            .query(&self.tenant, self.ws, words, MAX_HITS, self.deadline)
            .await;
        self.queried = Some(started.elapsed());
        let answer = answer.map_err(search_error)?;
        let mut hits = Vec::new();
        for hit in &answer.hits {
            let row = self
                .tenant
                .list(self.ws, hit.id.clone(), None, 1)
                .await
                .map_err(|e| api_error(&e))?;
            let row = row.entries.first().is_some_and(|entry| entry.id == hit.id);
            hits.push(format!(
                "{}@{} row={}",
                shown(&hit.id),
                hit.version,
                if row { "yes" } else { "no" }
            ));
        }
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
        let (mut rows, mut texts) = (BTreeMap::new(), BTreeMap::new());
        let mut after = None;
        loop {
            let page = self
                .tenant
                .list(self.ws, Bytes::new(), after, MAX_PAGE)
                .await
                .map_err(|e| api_error(&e))?;
            for entry in page.entries {
                let (kind, id, version) = (entry.kind, entry.id, entry.version);
                match id.strip_prefix(TEXT_PREFIX) {
                    Some(document) => texts.insert(id.slice_ref(document), (version, kind)),
                    None => rows.insert(id, (version, kind)),
                };
            }
            after = page.next;
            if after.is_none() {
                break;
            }
        }
        for (what, stored) in [("row", &rows), ("text", &texts)] {
            for (id, (version, kind)) in stored.iter().take(LISTED) {
                out.push(format!("{what} {}@{version} {kind:?}", shown(id)));
            }
        }
        let version = |(version, _): &(u64, _)| *version;
        let paired = rows
            .iter()
            .filter(|(id, row)| texts.get(*id).map(version) == Some(version(row)))
            .count();
        let lone = texts.keys().filter(|id| !rows.contains_key(*id)).count();
        Ok(format!(
            "rows={} texts={} unpaired={}",
            rows.len(),
            texts.len(),
            rows.len() - paired + lone
        ))
    }

    async fn map(&self, id: Bytes, entries: usize) -> Result<String, String> {
        let keys: Vec<_> = (0..entries).map(|n| format!("k{n}")).collect();
        let mut last = "nothing".to_owned();
        for some in keys.chunks(200) {
            let puts = some
                .iter()
                .map(|key| ElemOp::Put(Value::Text(key.clone()), Value::Text("v".into())))
                .collect();
            let ok = self
                .tenant
                .write(self.ws, id.clone(), Change::Map(puts), None)
                .await
                .map_err(put_error)?;
            last = ok.map_or(last, |ok| written(&ok));
        }
        Ok(last)
    }

    async fn fill(&self, documents: usize) -> Result<String, String> {
        for start in (0..documents).step_by(100) {
            let puts = (start..documents.min(start + 100))
                .flat_map(|n| {
                    let id = Bytes::from(format!("doc-{n:05}"));
                    document(&id, &format!("filler n{n}"), None)
                })
                .collect();
            self.write(puts)
                .await
                .map_err(|e| format!("{e} filled={start}"))?;
        }
        Ok(format!("filled={documents}"))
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
        db, search, tenant, ..
    } = session;
    drop((search, tenant));
    db.shutdown()
        .await
        .map_err(|_| "shutdown: another clone was alive".to_owned())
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
