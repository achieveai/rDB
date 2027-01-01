//! `load`: many made-up users at once, and what they cost the others.
//!
//! Each user is a sub-tenant of the app `load`, with the conversations of one person: 85 turns,
//! 3 MiB; one in ten is heavy, 850 turns, 30 MiB; user 1 is the mean of all, 5.7 MiB. A turn is a
//! text of about 7 KB and 15 tool calls of about 2 KB. They are stored once a folder. A message is
//! 3 to 5 recalls and a typed search at once, then a push of one more turn. As an app does, it
//! unloads idle indexes every 30 seconds and hands the memory back.

use std::collections::BTreeMap;
use std::future::Future;
use std::hash::{DefaultHasher, Hash as _, Hasher as _};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};

use bytes::Bytes;
use rdb_api::{Scope, ScopedDb};
use rdb_search::{push, remove_documents, Answer, Ask, Document, Filter, Fresh, Group, Search};
use tokio::task::JoinSet;
use tracing::field::Field;
use tracing::instrument::WithSubscriber as _;
use tracing_subscriber::layer::{Context, Layer, SubscriberExt as _};

use crate::{api_error, push_error, say, search_error, RECALLED, WRITE};

/// The tool calls of one turn.
const CALLS: u32 = 15;
/// The turns of one conversation, which is one group.
const TURNS: u32 = 5;
/// The space of each user.
const SPACE: u64 = 1;
/// How long a recall may take.
const RECALL: Duration = Duration::from_secs(5);
/// The other user writes this often.
const WRITES: Duration = Duration::from_millis(20);

/// How often idle indexes are unloaded.
const UNLOADS: Duration = Duration::from_secs(30);
/// After this long without a search an index is idle, as `rdb_search` has it.
const KEPT: Duration = Duration::from_secs(20 * 60);
/// When all users have gone, one of them comes back this often.
const RETURNS: Duration = Duration::from_secs(2);
/// How long before the message an app that warms knows of it.
const WARMED: Duration = Duration::from_secs(2);

/// A small random number generator, the same numbers for the same seed.
struct Rng(u64);

fn mix(mut z: u64) -> u64 {
    z = z.wrapping_add(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        mix(self.0)
    }

    /// 0 to 1.
    fn part(&mut self) -> f64 {
        (self.next() >> 11) as f64 / (1_u64 << 53) as f64
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

/// The word of `rank`, 0 the most common. No two ranks have one word.
fn spell(rank: u64, out: &mut String) {
    const C: &[u8; 20] = b"bcdfghjklmnpqrstvwxz";
    const V: &[u8; 5] = b"aeiou";
    let (base, size, pairs) = match rank {
        0..=99 => (0, 100, 1),
        100..=9_999 => (100, 9_900, 2),
        _ => (10_000, 990_000, 3),
    };
    let mut v = base + ((rank - base) * 7_919) % size;
    for _ in 0..pairs {
        let pair = (v % 100) as usize;
        out.push(char::from(C[pair / 5]));
        out.push(char::from(V[pair % 5]));
        v /= 100;
    }
    if pairs > 1 {
        out.push(char::from(C[(mix(rank) % 20) as usize]));
    }
}

/// Made-up words. How many different ones a text of some length holds, and how often each comes, is
/// chosen.
struct Words {
    /// The sum of the weights up to each of the common ranks.
    common: Vec<f64>,
}

impl Words {
    fn new() -> Self {
        let mut sum = 0.0;
        let weights = (1..=8_192).map(|rank| 1.0 / (f64::from(rank) + 2.7));
        let common = weights.map(|weight| {
            sum += weight;
            sum
        });
        Self {
            common: common.collect(),
        }
    }

    fn rank(&self, rng: &mut Rng) -> u64 {
        let all = self.common[self.common.len() - 1];
        if rng.part() < all / (all + 0.022) {
            let at = rng.part() * all;
            self.common.partition_point(|sum| *sum < at) as u64
        } else {
            (8_192.0 * (1.0 - rng.part()).powf(-1.0 / 0.9)).min(900_000.0) as u64
        }
    }

    /// About `bytes` of text of `user` about `topic`. Two words in three were said before in it.
    fn text(&self, rng: &mut Rng, user: u64, topic: u64, bytes: usize, call: bool) -> String {
        let mut out = String::with_capacity(bytes + 64);
        let mut said: Vec<(usize, usize)> = Vec::new();
        while out.len() < bytes {
            let from = out.len();
            if !said.is_empty() && rng.part() < 0.65 {
                let (from, to) = said[rng.below(said.len() as u64) as usize];
                out.extend_from_within(from..to);
            } else if call && rng.part() < 0.07 {
                out += &rng.below(1_000).to_string();
            } else if call && rng.part() < 0.05 {
                // A path of the user's project.
                let mut path = Rng(mix(user << 20 | rng.below(400)));
                for _ in 0..3 {
                    out.push('/');
                    spell(200 + path.below(6_000), &mut out);
                }
                out += ".rs";
            } else {
                let mut rank = self.rank(rng);
                if rng.part() < 0.15 {
                    // A conversation comes back to its own words.
                    let mut own = Rng(mix(topic ^ rng.below(40)));
                    rank = 500 + (self.rank(&mut own) + own.below(2_400)) % 60_000;
                }
                if rank > 8_192 && mix(rank) & 1 == 0 {
                    // Half of the rare words are the user's own.
                    rank = 10_000 + mix(rank ^ (user << 32)) % 900_000;
                }
                spell(rank, &mut out);
            }
            said.push((from, out.len()));
            out.push(' ');
        }
        out
    }
}

struct User {
    db: ScopedDb,
    seed: u64,
    /// The turns stored before `load`.
    stored: u32,
    /// The number of the next turn.
    next: AtomicU32,
    /// When the last search of it began.
    searched: Mutex<Option<Instant>>,
    /// Its index was unloaded, and nothing has loaded it since.
    dropped: AtomicBool,
}

impl User {
    fn searches(&self) {
        *self.searched.lock().expect("no panic") = Some(Instant::now());
    }

    /// Whether unloading idle indexes now drops this one.
    fn drops(&self) -> bool {
        let searched = *self.searched.lock().expect("no panic");
        let idle = searched.is_some_and(|searched| searched.elapsed() >= KEPT);
        idle && !self.dropped.swap(true, Ordering::Relaxed)
    }

    fn topic(&self, turn: u32) -> u64 {
        mix(self.seed << 24 | u64::from(turn / TURNS))
    }

    fn group(&self, turn: u32) -> Group {
        let topic = self.topic(turn);
        let mut group = Group::default();
        group[..8].copy_from_slice(&topic.to_be_bytes());
        group[8..].copy_from_slice(&mix(topic).to_be_bytes());
        group
    }

    /// The documents of `turn`: what the person sees, then the tool calls.
    fn turn(&self, words: &Words, turn: u32) -> Vec<Document> {
        let mut rng = Rng(mix(self.seed << 32 | u64::from(turn)));
        let topic = self.topic(turn);
        let part = |part| {
            let (kind, mean) = match part {
                0 => ("kind:turn", 7_000.0),
                _ => ("kind:call", 2_000.0),
            };
            let bytes = (mean * (0.2 + 1.6 * rng.part())) as usize;
            Document {
                rest: [turn.to_be_bytes(), u32::to_be_bytes(part)].concat().into(),
                when: Some(1_796_083_200_000 + i64::from(turn) * 60_000),
                tags: vec![Bytes::from(kind)],
                text: words.text(&mut rng, self.seed, topic, bytes, part > 0),
            }
        };
        (0..=CALLS).map(part).collect()
    }

    /// A message about one of the stored conversations.
    fn message(&self, words: &Words, rng: &mut Rng) -> String {
        let topic = self.topic(rng.below(u64::from(self.stored)) as u32);
        let bytes = match rng.below(100) {
            0 => 15_500,
            1..=9 => 2_000,
            _ => 60 + rng.below(440) as usize,
        };
        words.text(rng, self.seed, topic, bytes, false)
    }

    /// What the person types into the search box: two to four words, and now and then a sentence.
    fn typed(&self, words: &Words, rng: &mut Rng) -> String {
        let said = self.message(words, rng);
        let count = match rng.below(4) {
            0 => 8 + rng.below(5),
            _ => 2 + rng.below(3),
        };
        let typed: Vec<_> = said.split(' ').take(count as usize).collect();
        typed.join(" ")
    }
}

/// How long each of some calls took, in ms, and the errors of the others.
#[derive(Default)]
pub struct Times(Mutex<(Vec<f64>, BTreeMap<String, usize>)>);

impl Times {
    fn add(&self, took: Duration, error: Option<String>) {
        let (times, errors) = &mut *self.0.lock().expect("no panic");
        match error {
            None => times.push(took.as_secs_f64() * 1_000.0),
            Some(error) => *errors.entry(error).or_default() += 1,
        }
    }

    async fn of<T>(&self, call: impl Future<Output = Result<T, String>>) -> Option<T> {
        self.time(call).await.ok()
    }

    async fn time<T>(&self, call: impl Future<Output = Result<T, String>>) -> Result<T, String> {
        let started = Instant::now();
        let answer = call.await;
        // Its first word: the rest can name a partition or a number.
        let error = answer.as_ref().err();
        let error = error.map(|error| error.split(' ').next().unwrap_or_default().to_owned());
        self.add(started.elapsed(), error);
        answer
    }
}

impl std::fmt::Display for Times {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let (times, errors) = &mut *self.0.lock().expect("no panic");
        times.sort_by(f64::total_cmp);
        let at = |part: f64| times.get((times.len() as f64 * part) as usize);
        let at = |part| at(part).or(times.last()).copied().unwrap_or(f64::NAN);
        let (p50, p95, p99, most) = (at(0.5), at(0.95), at(0.99), at(1.0));
        write!(
            f,
            "p50={p50:.1} p95={p95:.1} p99={p99:.1} max={most:.1} n={}",
            times.len()
        )?;
        if !errors.is_empty() {
            write!(f, " errors={errors:?}")?;
        }
        Ok(())
    }
}

/// The times of one phase.
#[derive(Default)]
struct Phase {
    other: Times,
    recall: Times,
    /// Typed searches: each catches the index up first.
    typed: Times,
    found: AtomicU32,
    /// Those of `recall` whose index was loaded, and those of a user whose index had been dropped.
    loaded: Times,
    came_back: Times,
    check: Times,
    push: Times,
    hits: AtomicU32,
    behind: AtomicU32,
}

/// What users do in one phase.
#[derive(Clone, Copy, PartialEq)]
enum Do {
    Nothing,
    Push,
    PushAndRecall,
}

/// The processor time, in seconds, of each `rdb-node-N` thread and, last, of the whole process.
/// Empty where there is no `/proc`.
fn processor() -> Vec<(String, f64)> {
    let of = |stat: &std::path::Path| {
        let stat = std::fs::read_to_string(stat).ok()?;
        let (name, fields) = stat.split_once('(')?.1.rsplit_once(')')?;
        let mut fields = fields.split_whitespace().skip(11).map(str::parse::<f64>);
        let ticks = fields.next()?.ok()? + fields.next()?.ok()?;
        Some((name.to_owned(), ticks / 100.0))
    };
    let tasks = std::fs::read_dir("/proc/self/task").into_iter().flatten();
    let tasks = tasks
        .flatten()
        .filter_map(|task| of(&task.path().join("stat")));
    let mut used: Vec<_> = tasks
        .filter(|(name, _)| name.starts_with("rdb-node"))
        .collect();
    used.sort_by(|(a, _), (b, _)| a.cmp(b));
    used.extend(of("/proc/self/stat".as_ref()).map(|(_, all)| ("process".to_owned(), all)));
    used
}

/// The memory of this process, in MiB.
pub fn memory() -> u64 {
    let status = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
    let line = status.lines().find_map(|line| line.strip_prefix("VmRSS:"));
    let kib = line.and_then(|line| line.split_whitespace().next()?.parse::<u64>().ok());
    kib.unwrap_or(0) / 1024
}

/// Unload the idle indexes and hand their memory back. How many there were.
pub async fn unload_idle(search: &Arc<Search>) -> Result<usize, String> {
    let search = Arc::clone(search);
    // Off the async threads: both walk a lot of memory.
    let unload = tokio::task::spawn_blocking(move || {
        let unloaded = search.unload_idle();
        if unloaded > 0 {
            #[cfg(all(target_os = "linux", target_env = "gnu"))]
            // SAFETY: it takes no pointer, and glibc allows it on any thread at any time.
            unsafe {
                libc::malloc_trim(0);
            }
        }
        unloaded
    });
    unload.await.map_err(|e| e.to_string())
}

/// Adds up what the search under it logs of each batch: reading, and indexing.
struct Split(Arc<Mutex<(f64, f64)>>);

impl<S: tracing::Subscriber> Layer<S> for Split {
    fn on_event(&self, event: &tracing::Event<'_>, _: Context<'_, S>) {
        let (read, commit) = &mut *self.0.lock().expect("no panic");
        event.record(&mut |field: &Field, value: &dyn std::fmt::Debug| {
            let us = || format!("{value:?}").parse::<f64>().unwrap_or(0.0);
            match field.name() {
                "read_us" => *read += us() / 1_000.0,
                "commit_us" => *commit += us() / 1_000.0,
                _ => {}
            }
        });
    }
}

pub struct Load {
    search: Arc<Search>,
    users: Vec<User>,
    other: ScopedDb,
    words: Words,
    /// Between two messages of all users together.
    every: Duration,
    /// For each message. `None`: 3 to 5.
    recalls: Option<u64>,
}

impl Load {
    /// `rate`: the messages of one user a minute. `recalls`: for each of them, at most 5.
    pub fn new(
        search: Arc<Search>,
        users: u32,
        rate: f64,
        recalls: Option<u64>,
        scoped: impl Fn(Scope) -> ScopedDb,
    ) -> Result<Arc<Self>, String> {
        if users == 0 || rate <= 0.0 {
            return Err("load takes users, seconds and a rate, each over 0".to_owned());
        }
        let scope = |app: &str, sub: Option<&str>| {
            let scope = Scope::new(app.as_bytes(), sub.map(str::as_bytes));
            scope.map(&scoped).map_err(|e| e.to_string())
        };
        // A later run goes on with later turns.
        let now = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH);
        let now = now.map_err(|e| e.to_string())?.as_secs() - 1_796_000_000;
        let user = |n: u32| {
            let stored = match n {
                1 => 160,
                n if n % 10 == 0 => 850,
                _ => 85,
            };
            Ok(User {
                db: scope("load", Some(&format!("u{n}")))?,
                seed: u64::from(n),
                stored,
                next: AtomicU32::new(1_000 + u32::try_from(now).unwrap_or(0) / 5 * 5),
                searched: Mutex::default(),
                dropped: AtomicBool::default(),
            })
        };
        Ok(Arc::new(Self {
            search,
            users: (0..users).map(user).collect::<Result<_, String>>()?,
            other: scope("other", None)?,
            words: Words::new(),
            every: Duration::from_secs_f64(60.0 / (f64::from(users) * rate)),
            recalls,
        }))
    }

    /// Run `call` for every user, eight at a time.
    async fn each<F>(self: &Arc<Self>, call: impl Fn(Arc<Self>, usize) -> F) -> Result<(), String>
    where
        F: Future<Output = Result<(), String>> + Send + 'static,
    {
        let mut running = JoinSet::new();
        for user in 0..self.users.len() {
            if running.len() == 8 {
                if let Some(done) = running.join_next().await {
                    done.map_err(|e| e.to_string())??;
                }
            }
            running.spawn(call(Arc::clone(self), user));
        }
        while let Some(done) = running.join_next().await {
            done.map_err(|e| e.to_string())??;
        }
        Ok(())
    }

    /// Store the conversations of user `n`, unless an earlier run did.
    async fn store(self: Arc<Self>, n: usize) -> Result<(), String> {
        let user = &self.users[n];
        let done = Bytes::from_static(b"stored");
        let stored = user.db.get(SPACE, done.clone()).await;
        if stored.map_err(|e| api_error(&e))?.value.is_some() {
            return Ok(());
        }
        for first in (0..user.stored).step_by(TURNS as usize) {
            let turns = first..user.stored.min(first + TURNS);
            let documents: Vec<_> = turns
                .flat_map(|turn| user.turn(&self.words, turn))
                .collect();
            push(&user.db, SPACE, user.group(first), &[], &documents, WRITE)
                .await
                .map_err(push_error)?;
        }
        let put = user.db.put(SPACE, done.clone(), done, None).await;
        put.map(|_| ()).map_err(|e| api_error(&e.error))
    }

    /// How long the index of user `n` takes to load, with nobody else there.
    async fn load_alone(&self, what: &str, n: usize) {
        let Some(user) = self.users.get(n) else {
            return;
        };
        let split = Arc::new(Mutex::default());
        let adding = tracing_subscriber::registry().with(Split(Arc::clone(&split)));
        let started = Instant::now();
        let loading = self.nothing(user);
        let line = match loading.with_subscriber(adding).await {
            Ok(answer) => {
                let (read, commit) = *split.lock().expect("no panic");
                format!(
                    "documents={} ms={:.0} reading={read:.0} indexing={commit:.0}",
                    answer.documents,
                    started.elapsed().as_secs_f64() * 1_000.0,
                )
            }
            Err(e) => e,
        };
        say(&format!("load: a {what} user's index, alone: {line}"));
    }

    /// A typed search that loads the index and finds nothing.
    async fn nothing(&self, user: &User) -> Result<Answer, String> {
        let all = Filter::default();
        let query = self
            .search
            .query(&user.db, SPACE, "zzzz", &all, 1, WRITE * 6);
        query.await.map_err(search_error)
    }

    /// One typed search, half of them only in what the person saw.
    async fn typed(&self, user: &User, phase: &Phase, mut rng: Rng) {
        let words = user.typed(&self.words, &mut rng);
        let mut filter = Filter::default();
        if rng.below(2) == 0 {
            filter.tags = vec![vec![Bytes::from("kind:turn")]];
        }
        let query = self
            .search
            .query(&user.db, SPACE, &words, &filter, RECALLED, RECALL);
        let query = async { query.await.map_err(search_error) };
        if let Some(answer) = phase.typed.of(query).await {
            let hits = answer.hits.len() as u32;
            phase.found.fetch_add(hits, Ordering::Relaxed);
        }
    }

    /// One recall, unless `skip`.
    async fn recall(&self, user: &User, phase: &Phase, mut rng: Rng, skip: bool) {
        if skip {
            return;
        }
        let said = user.message(&self.words, &mut rng);
        let ask = Ask {
            said: &said,
            pasted: "",
            filter: &Filter::default(),
            now: crate::clock(),
            limit: RECALLED,
            fresh: Fresh::Held,
        };
        let recall = self.search.recall(&user.db, SPACE, &ask, RECALL);
        let recall = async { recall.await.map_err(search_error) };
        let group = match user.dropped.load(Ordering::Relaxed) {
            true => &phase.came_back,
            false => &phase.loaded,
        };
        if let Some(recalled) = phase.recall.of(group.time(recall)).await {
            phase.check.add(recalled.check, None);
            let hits = recalled.hits.len() as u32;
            phase.hits.fetch_add(hits, Ordering::Relaxed);
            let behind = u32::from(recalled.behind);
            phase.behind.fetch_add(behind, Ordering::Relaxed);
        }
    }

    async fn message(self: Arc<Self>, phase: Arc<Phase>, recalls: bool, seed: u64) {
        let mut rng = Rng(mix(seed));
        let user = &self.users[rng.below(self.users.len() as u64) as usize];
        self.turn(user, &phase, recalls, rng).await;
    }

    /// The recalls of one message, when it has any, and then the push of its turn.
    async fn turn(&self, user: &User, phase: &Phase, recalls: bool, mut rng: Rng) {
        if recalls {
            user.searches();
            // Its own numbers: the recalls are the same as before there were typed searches.
            let typed = self.typed(user, phase, Rng(mix(rng.0 ^ 0x7479_7065)));
            let count = 3 + rng.below(3);
            let count = self.recalls.unwrap_or(count);
            let mut one = |n| self.recall(user, phase, Rng(rng.next()), n > count);
            tokio::join!(one(1), one(2), one(3), one(4), one(5), typed);
            // Not before: another message of this user waits for the same load.
            user.dropped.store(false, Ordering::Relaxed);
        }
        let turn = user.next.fetch_add(1, Ordering::Relaxed);
        let documents = user.turn(&self.words, turn);
        let group = user.group(turn);
        let push = push(&user.db, SPACE, group, &[], &documents, WRITE);
        phase
            .push
            .of(async { push.await.map_err(push_error) })
            .await;
    }

    /// What all users do for `seconds`, the writes of one other user beside them, and idle indexes
    /// unloaded `every` so often.
    async fn phase(self: &Arc<Self>, name: &str, seconds: f64, users: Do, every: Duration) {
        let (pushes, recalls) = (users != Do::Nothing, users == Do::PushAndRecall);
        let phase = Arc::new(Phase::default());
        let (started, before) = (Instant::now(), processor());
        let seconds = Duration::from_secs_f64(seconds);
        let mut messages = JoinSet::new();
        let writes = async {
            let mut every = tokio::time::interval(WRITES);
            let mut n = 0_u64;
            while started.elapsed() < seconds {
                every.tick().await;
                // Spaces of every partition, so of every owner.
                n += 1;
                let (id, value) = (Bytes::from("row"), Bytes::from(vec![7; 200]));
                let put = self.other.put(n % 16, id, value, None);
                let put = async { put.await.map_err(|e| api_error(&e.error)) };
                phase.other.of(put).await;
            }
        };
        let sends = async {
            let mut every = tokio::time::interval(self.every);
            let mut seed = 0;
            while pushes && started.elapsed() < seconds {
                every.tick().await;
                seed += 1;
                let message = Arc::clone(self).message(Arc::clone(&phase), recalls, seed);
                messages.spawn(message);
            }
        };
        let (mut unloaded, unloading) = (0, Times::default());
        let unloads = async {
            while started.elapsed() + every < seconds {
                tokio::time::sleep(every).await;
                let dropped = self.users.iter().filter(|user| user.drops()).count();
                let unload = unloading.of(unload_idle(&self.search)).await;
                let unload = unload.unwrap_or(0);
                unloaded += unload;
                if unload != dropped {
                    say(&format!(
                        "load:   {unload} unloaded, but {dropped} expected"
                    ));
                }
            }
        };
        tokio::join!(writes, sends, unloads);
        let share = shares(&before, started);
        // Late calls end, and count.
        while messages.join_next().await.is_some() {}
        say(&format!("load: {name}"));
        say(&format!("load:   another user's write {}", phase.other));
        say(&format!("load:   threads              {share}"));
        if pushes {
            say(&format!("load:   push                 {}", phase.push));
        }
        if recalls {
            let hits = phase.hits.load(Ordering::Relaxed);
            let behind = phase.behind.load(Ordering::Relaxed);
            let recall = &phase.recall;
            say(&format!(
                "load:   recall               {recall} hits={hits} behind={behind}"
            ));
            say(&format!("load:     index loaded       {}", phase.loaded));
            say(&format!("load:     index was dropped  {}", phase.came_back));
            say(&format!("load:   its hit check        {}", phase.check));
            let found = phase.found.load(Ordering::Relaxed);
            let typed = &phase.typed;
            say(&format!(
                "load:   typed search         {typed} hits={found}"
            ));
        }
        if unloaded > 0 {
            say(&format!(
                "load:   unloads              {unloading} indexes={unloaded}"
            ));
        }
        say(&format!("load:   memory               {} MiB", memory()));
    }

    pub async fn run(self: Arc<Self>, seconds: f64) -> Result<(), String> {
        let started = Instant::now();
        say(&format!("load: memory at the start {} MiB", memory()));
        self.each(Self::store).await?;
        say(&format!(
            "load: stored in {:.0} s",
            started.elapsed().as_secs_f64()
        ));
        self.phase("nothing else", 60.0, Do::Nothing, UNLOADS).await;
        Arc::clone(&self).alone().await;
        let started = Instant::now();
        let refused = Arc::new(Times::default());
        self.each(|load, n| {
            let refused = Arc::clone(&refused);
            async move {
                let user = &load.users[n];
                user.searches();
                refused.of(load.nothing(user)).await;
                Ok(())
            }
        })
        .await?;
        say(&format!(
            "load: all indexes once, eight at a time, {:.1} s: each {refused}",
            started.elapsed().as_secs_f64()
        ));
        say(&format!("load: memory with them {} MiB", memory()));
        self.phase("pushes, no searches", seconds / 2.0, Do::Push, UNLOADS)
            .await;
        self.phase("pushes and recalls", seconds, Do::PushAndRecall, UNLOADS)
            .await;
        say("load: 20 minutes of quiet");
        tokio::time::sleep(KEPT + Duration::from_secs(1)).await;
        let every = Duration::from_secs(5);
        self.phase("every index unloaded at once", 10.0, Do::Nothing, every)
            .await;
        self.come_back(seconds).await;
        Ok(())
    }

    /// Every index is dropped. For `seconds` one user after the other comes back with a message,
    /// every second one warmed before. Heavy users too are warmed every second time.
    async fn come_back(self: &Arc<Self>, seconds: f64) {
        let (cold, warm) = (Arc::new(Phase::default()), Arc::new(Phase::default()));
        let mut every = tokio::time::interval(RETURNS);
        let mut messages = JoinSet::new();
        let returns = (seconds / RETURNS.as_secs_f64()) as usize;
        for n in 0..returns.min(self.users.len()) {
            every.tick().await;
            let warmed = (n + n / 10) % 2 == 1;
            let (load, phase) = (Arc::clone(self), if warmed { &warm } else { &cold });
            let phase = Arc::clone(phase);
            messages.spawn(async move {
                let user = &load.users[n];
                if warmed {
                    load.search.warm(&user.db, SPACE);
                    tokio::time::sleep(WARMED).await;
                }
                load.turn(user, &phase, true, Rng(mix(n as u64))).await;
            });
        }
        while messages.join_next().await.is_some() {}
        say("load: users come back, one every 2 s");
        say(&format!("load:   recall, not warmed   {}", cold.came_back));
        say(&format!("load:   recall, warmed 2 s   {}", warm.came_back));
    }

    /// One more level of rows, when `round` runs after each start of the database: every user
    /// pushes a new turn, pushes four old ones again with a changed text, and removes a text.
    pub async fn churn(self: Arc<Self>, round: u64) -> Result<(), String> {
        self.each(move |load, n| async move {
            let user = &load.users[n];
            let mut rng = Rng(mix(round << 20 | n as u64));
            let old = [(); 5].map(|()| rng.below(u64::from(user.stored)) as u32);
            let new = user.next.fetch_add(1, Ordering::Relaxed);
            for turn in old[1..].iter().copied().chain([new]) {
                let mut documents = user.turn(&load.words, turn);
                for document in &mut documents {
                    document.text += &format!(" {round}");
                }
                push(&user.db, SPACE, user.group(turn), &[], &documents, WRITE)
                    .await
                    .or_else(|error| match error {
                        rdb_search::PushError::DocumentDeleted(_) => Ok(()),
                        error => Err(push_error(error)),
                    })?;
            }
            let rest = user.turn(&load.words, old[0]).pop().expect("its last").rest;
            let group = user.group(old[0]);
            remove_documents(&user.db, SPACE, group, &[], &[rest], WRITE)
                .await
                .map_err(push_error)
        })
        .await
    }

    /// How long the indexes of three users take, each alone.
    pub async fn alone(self: Arc<Self>) {
        self.load_alone("3 MiB", 2).await;
        self.load_alone("mean", 1).await;
        self.load_alone("heavy", 0).await;
    }

    /// The indexes of all users, eight at a time, and then what they answer: one number, the same
    /// for the same answers.
    pub async fn all(self: Arc<Self>) -> Result<(), String> {
        let (started, before) = (Instant::now(), processor());
        let times = Arc::new(Times::default());
        self.each(|load, n| {
            let times = Arc::clone(&times);
            async move {
                times.of(load.nothing(&load.users[n])).await;
                Ok(())
            }
        })
        .await?;
        say(&format!(
            "load: all at once, eight at a time, {:.1} s: each {times}",
            started.elapsed().as_secs_f64()
        ));
        say(&format!(
            "load:   threads              {}",
            shares(&before, started)
        ));
        say(&format!("load:   memory               {} MiB", memory()));
        let (mut hash, mut hits) = (DefaultHasher::new(), 0);
        for (n, user) in self.users.iter().enumerate() {
            let mut rng = Rng(mix(n as u64));
            for _ in 0..5 {
                let said = user.message(&self.words, &mut rng);
                let ask = Ask {
                    said: &said,
                    pasted: "",
                    filter: &Filter::default(),
                    now: 1_798_000_000_000,
                    limit: RECALLED,
                    fresh: Fresh::Now,
                };
                let recalled = self.search.recall(&user.db, SPACE, &ask, WRITE * 6).await;
                let recalled = recalled.map_err(search_error)?;
                for hit in &recalled.hits {
                    (&hit.id[..], hit.version, hit.score.to_bits()).hash(&mut hash);
                }
                let words = user.typed(&self.words, &mut rng);
                let all = Filter::default();
                let query = self
                    .search
                    .query(&user.db, SPACE, &words, &all, RECALLED, WRITE * 6);
                let answer = query.await.map_err(search_error)?;
                for hit in &answer.hits {
                    (&hit.id[..], hit.version, hit.score.to_bits()).hash(&mut hash);
                }
                (answer.matched, answer.groups, answer.documents).hash(&mut hash);
                hits += recalled.hits.len() + answer.hits.len();
            }
        }
        say(&format!(
            "load:   answers              {:016x} of {hits} hits",
            hash.finish()
        ));
        Ok(())
    }

    /// Nothing is loaded. Users arrive at random moments, `rate` new ones a second, each with a
    /// message; those already there send one a minute. How long each waits for its first recall.
    pub async fn arrive(
        self: Arc<Self>,
        rate: f64,
        seed: u64,
        sums: &Arrivals,
    ) -> Result<(), String> {
        let mut rng = Rng(mix(seed));
        let mut order: Vec<_> = (0..self.users.len()).collect();
        for n in (1..order.len()).rev() {
            order.swap(n, rng.below(n as u64 + 1) as usize);
        }
        let waiting = Arc::new(AtomicUsize::new(0));
        let all: Arc<[AtomicBool]> = order.iter().map(|_| AtomicBool::new(false)).collect();
        // The messages of users who come, and of those already there.
        let (phase, there) = (Arc::new(Phase::default()), Arc::new(Phase::default()));
        let (light, mean, heavy) = (Times::default(), Times::default(), Times::default());
        let firsts = Arc::new([light, mean, heavy]);
        let done = AtomicBool::new(false);
        let (started, before) = (Instant::now(), processor());
        let mut queue = Vec::new();
        let writes = async {
            let mut every = tokio::time::interval(WRITES);
            let mut n = 0_u64;
            while !done.load(Ordering::Relaxed) {
                every.tick().await;
                n += 1;
                let (id, value) = (Bytes::from("row"), Bytes::from(vec![7; 200]));
                let put = self.other.put(n % 16, id, value, None);
                let put = async { put.await.map_err(|e| api_error(&e.error)) };
                let took = Instant::now();
                let error = phase.other.time(put).await.err();
                sums.beside.add(took.elapsed(), error);
            }
        };
        let messages = async {
            let (mut messages, mut seed) = (JoinSet::new(), seed << 32);
            let mut every = tokio::time::interval(self.every);
            while !done.load(Ordering::Relaxed) {
                every.tick().await;
                seed += 1;
                let mut rng = Rng(mix(seed));
                let n = rng.below(self.users.len() as u64) as usize;
                if all[n].load(Ordering::Relaxed) {
                    let (load, there) = (Arc::clone(&self), Arc::clone(&there));
                    messages
                        .spawn(async move { load.turn(&load.users[n], &there, true, rng).await });
                }
            }
            while messages.join_next().await.is_some() {}
        };
        let arrivals = async {
            let (mut coming, mut next) = (JoinSet::new(), tokio::time::Instant::now());
            for &n in &order {
                next += Duration::from_secs_f64(-(1.0 - rng.part()).ln() / rate);
                tokio::time::sleep_until(next).await;
                queue.push(waiting.fetch_add(1, Ordering::Relaxed));
                let (load, all) = (Arc::clone(&self), Arc::clone(&all));
                let (phase, waiting) = (Arc::clone(&phase), Arc::clone(&waiting));
                let (firsts, rng) = (Arc::clone(&firsts), Rng(rng.next()));
                coming.spawn(async move {
                    let user = &load.users[n];
                    let first = async {
                        let took = load.first(user, Rng(mix(rng.0 ^ 1))).await;
                        waiting.fetch_sub(1, Ordering::Relaxed);
                        all[n].store(true, Ordering::Relaxed);
                        let kind = match n {
                            1 => 1,
                            n if n % 10 == 0 => 2,
                            _ => 0,
                        };
                        (kind, took)
                    };
                    let message = load.turn(user, &phase, true, Rng(rng.0));
                    let ((kind, (took, error)), ()) = tokio::join!(first, message);
                    firsts[kind].add(took, error.clone());
                    (n, took, error)
                });
            }
            let last = started.elapsed();
            let mut all = Vec::new();
            while let Some(one) = coming.join_next().await {
                all.push(one.map_err(|e| e.to_string())?);
            }
            done.store(true, Ordering::Relaxed);
            Ok::<_, String>((last, started.elapsed(), all))
        };
        let ((), (), arrived) = tokio::join!(writes, messages, arrivals);
        let (last, end, arrived) = arrived?;
        for (n, took, error) in arrived {
            let sum = if n % 10 == 0 {
                &sums.heavy
            } else {
                &sums.others
            };
            sum.add(took, error.clone());
            sums.all.add(took, error.clone());
            if n == 1 {
                sums.mean.add(took, error);
            }
        }
        let quarter = queue.len().div_ceil(4);
        let quarters = queue.chunks(quarter).map(|part| {
            let sum: usize = part.iter().sum();
            format!("{:.1}", sum as f64 / part.len() as f64)
        });
        say(&format!(
            "load: {} users arrive in {:.1} s, seed {seed}; the last is served at {:.1} s",
            queue.len(),
            last.as_secs_f64(),
            end.as_secs_f64()
        ));
        say(&format!("load:   first recall, 3 MiB  {}", firsts[0]));
        say(&format!("load:   first recall, mean   {}", firsts[1]));
        say(&format!("load:   first recall, heavy  {}", firsts[2]));
        say(&format!(
            "load:   waiting, by quarter  {} most={}",
            quarters.collect::<Vec<_>>().join(" "),
            queue.iter().max().unwrap_or(&0)
        ));
        say(&format!("load:   another user's write {}", phase.other));
        say(&format!("load:   its other recalls    {}", phase.recall));
        say(&format!("load:   those there, recall  {}", there.recall));
        say(&format!("load:   those there, typed   {}", there.typed));
        say(&format!("load:   those there, push    {}", there.push));
        say(&format!("load:   push                 {}", phase.push));
        say(&format!(
            "load:   threads              {}",
            shares(&before, started)
        ));
        say(&format!("load:   memory               {} MiB", memory()));
        // The same users and writes, with everything loaded.
        self.phase("and then, all loaded", 20.0, Do::PushAndRecall, UNLOADS)
            .await;
        Ok(())
    }

    /// The first recall of a user, asked again until it is answered: how long that took.
    async fn first(&self, user: &User, mut rng: Rng) -> (Duration, Option<String>) {
        let said = user.message(&self.words, &mut rng);
        let ask = Ask {
            said: &said,
            pasted: "",
            filter: &Filter::default(),
            now: crate::clock(),
            limit: RECALLED,
            fresh: Fresh::Held,
        };
        let started = Instant::now();
        loop {
            let recall = self.search.recall(&user.db, SPACE, &ask, RECALL).await;
            let error = recall.map_err(search_error).err();
            if error.is_none() || started.elapsed() > Duration::from_secs(120) {
                return (started.elapsed(), error);
            }
        }
    }
}

/// What several runs of [`Load::arrive`] had together.
#[derive(Default)]
pub struct Arrivals {
    pub all: Times,
    pub others: Times,
    pub mean: Times,
    pub heavy: Times,
    /// Another user's writes beside them.
    pub beside: Times,
}

impl std::fmt::Display for Arrivals {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        writeln!(f, "load: all arrivals")?;
        writeln!(f, "load:   first recall, all    {}", self.all)?;
        writeln!(f, "load:   first recall, 3 MiB  {}", self.others)?;
        writeln!(f, "load:   first recall, mean   {}", self.mean)?;
        writeln!(f, "load:   first recall, heavy  {}", self.heavy)?;
        write!(f, "load:   another user's write {}", self.beside)
    }
}

/// The processor time since `before`, taken at `started`, as a share of one core.
fn shares(before: &[(String, f64)], started: Instant) -> String {
    let took = started.elapsed().as_secs_f64();
    let used = processor();
    let share = used
        .iter()
        .zip(before)
        .map(|((name, now), (_, then))| format!("{name}={:.1}%", (now - then) / took * 100.0));
    share.collect::<Vec<_>>().join(" ")
}
