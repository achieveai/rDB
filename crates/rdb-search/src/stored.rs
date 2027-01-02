//! The stored form of texts and groups, and the operations that write it. The only file that
//! knows the bytes.
//!
//! Three records, each a byte string that starts `0xFF` and a form number:
//!
//! | Record | Object id | After the form number |
//! |---|---|---|
//! | Text | [`TEXT_PREFIX`], group, rest | the head's length (4 bytes, big-endian), the head, the text |
//! | Facts of a group | [`FACTS_PREFIX`], group | the fields |
//! | Marker of a space | `\xFFfts0` | nothing: only its version counts |
//!
//! Head and fields are one map of rDB's canonical CBOR. `tags` is a list of byte strings in byte
//! order, each once. `when` is milliseconds since 1970 UTC. A record with `deleted` is a mark:
//! what was there is gone, whatever else the map holds. A field this program does not know is kept
//! and ignored, so a change that hides or limits a text needs a new form number, not a field.
//!
//! **One rule for every write that touches a group:** read its facts, then write in one
//! transaction that rewrites the facts, only if they are still at that version. So the writes to
//! one group happen one after the other, and facts that did not change mean texts that did not.
//! A version counts only in the generation it was read in: a recovery that loses acknowledged
//! writes gives their versions out again. So the write names both.

use std::collections::BTreeSet;
use std::future::Future;
use std::sync::OnceLock;
use std::time::Duration;

use bytes::Bytes;
use rdb_api::cbor;
use rdb_api::{
    ApiError, Change, Delta, ErrorKind, Expected, Generation, Limit, Look, Map, MapKey, Op, ReadOk,
    ScopedDb, ScopedDelete, ScopedOk, ScopedPutError, ScopedWrite, Seen, Seq, TooLarge, Value,
    MAX_OPS, MAX_SCOPED_ID, MAX_TXN_DEADLINE, MAX_VALUE, MAX_WRITE,
};

use crate::{random, Clock, Refused};

/// What every stored text's object id starts with: `0xFF`, `fts`, and the layout number. No UTF-8
/// id holds `0xFF`, so an app's own text ids never meet it. Ids that start `\xFFfts` are reserved.
pub const TEXT_PREFIX: &[u8] = b"\xFFfts1";
/// What the object id of a group's facts starts with; as [`TEXT_PREFIX`].
pub const FACTS_PREFIX: &[u8] = b"\xFFfts2";
/// The object every write of this file to a space writes too.
pub(crate) const MARKER_ID: &[u8] = b"\xFFfts0";
/// The most tags one document or one group has.
pub const MAX_TAGS: usize = 32;
/// The longest tag, in bytes.
pub const MAX_TAG_BYTES: usize = 64;

/// The first two bytes of every record: no UTF-8 text starts with `0xFF`. Then the form number.
const FORM: [u8; 2] = [0xFF, 0x01];
/// The longest wait between two resends of a write with an unknown outcome, in milliseconds. rDB may
/// pause writes for seconds.
const RESEND: u64 = 250;
/// What a write needs: none is started with less than this left of the caller's deadline. One
/// takes a few milliseconds, and 40 with 32 writers at once.
const LEAST_WRITE: Duration = Duration::from_millis(100);
/// The texts one clearing transaction deletes: all of rDB's operations but the mark.
const CLEARED_AT_ONCE: usize = MAX_OPS - 1;
/// The most documents one [`push`] or [`remove_documents`] takes: all of rDB's operations but the
/// facts and the marker.
pub const MAX_PUSHED: usize = MAX_OPS - 2;
/// The most a transaction takes of [`MAX_WRITE`] besides its puts, and a put besides its id and
/// value: "How big a transaction can be" in `docs/rdb/embed.md`.
const WRITE_COST: usize = 265;
const PUT_COST: usize = 71;

/// The id of a group of documents, such as one conversation. The app chooses it, and never uses
/// one again for something else.
pub type Group = [u8; 16];

/// One document to [`push`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Document {
    /// Its id inside its group. All ids of one app have one form of a fixed length, so that no id
    /// starts like another's.
    pub rest: Bytes,
    /// When it happened, in milliseconds since 1970 UTC. `None`: undated.
    pub when: Option<i64>,
    /// Its own tags, in any order.
    pub tags: Vec<Bytes>,
    /// Its text.
    pub text: String,
}

/// Why a write did not succeed.
#[derive(Debug, Clone, thiserror::Error)]
pub enum PushError {
    /// The group was deleted, and perhaps restored since. Nothing was written. Look at the app's
    /// own store: if the group is deleted there too, drop the call. If it is alive there, make the
    /// call that fits what the store says now.
    ///
    /// **Every delete and every restore begins another life of the group, and each call is for one
    /// life: the one it saw when it first looked.** When it tries again and finds another one, it
    /// writes nothing. [`push`], [`remove_documents`], [`set_group_tags`] and [`restore_group`]
    /// then answer this. So a delete ends every restore that still runs. Only a `restore_group`
    /// that finds the group alive answers `NotDeleted`. [`delete_group`] answers
    /// [`Deleted::Restored`] or [`Deleted::Unsure`].
    #[error("the group is deleted; nothing was written")]
    GroupDeleted,
    /// The group is alive, so there is nothing to restore. Nothing was written. After an earlier
    /// `restore_group` with no clear answer: that one got through.
    #[error("the group is not deleted; nothing was written")]
    NotDeleted,
    /// There is no such group. Nothing was written.
    #[error("there is no such group; nothing was written")]
    NoGroup,
    /// These documents of the call, by [`Document::rest`], were removed: all of them that were.
    /// Nothing was written: drop them, and push the others again. The message has only their
    /// number, because ids are the app's data; `Debug` prints them.
    #[error("{} of the documents were removed; nothing was written", .0.len())]
    DocumentDeleted(Vec<Bytes>),
    /// A newer program wrote a record this call needs, or it is broken. Nothing was written:
    /// update the program, never write over it. [`delete_group`] is the way out: it hides the group
    /// and deletes its texts whatever the records say.
    #[error("a record is broken or of a newer program; nothing was written")]
    Unreadable,
    /// The deadline passed: less than the 100 ms one more write needs is left. Until then other
    /// writers of the same space were faster, rDB had no room, or it is recovering and can only
    /// read: what it reads then may lack the newest writes, so no call goes by it. That can last,
    /// and then every call answers this at its deadline, while searches go on and say
    /// [`crate::Answer::recovery_mode`]. Nothing was written: call again later. After a delete,
    /// **the group is not hidden yet**. Only a [`restore_group`] may have deleted old texts of its
    /// hidden group, and the same call goes on where it stopped.
    #[error(
        "the deadline passed; nothing was written, but a restore may have deleted old texts of \
         its hidden group; call again later, and it goes on where it stopped"
    )]
    Busy,
    /// Another writer changed these documents of the call, by [`Document::rest`], while it ran, and
    /// nothing of this call was written. Look at the app's own store: push them again if they are
    /// the newer ones. The message and `Debug` as in [`Self::DocumentDeleted`].
    #[error("another writer changed {} of the documents; nothing was written", .0.len())]
    Changed(Vec<Bytes>),
    /// Perhaps written: rDB did not say. Look at the app's own store, and make the call that fits
    /// what it says now, never the old one again. A document is there: push it as it is now. It is
    /// gone: remove it. A group has moved: set the tags it has now. It is deleted, or alive again:
    /// delete it, or restore it.
    #[error("the outcome is not known; look in your own store and call again as things are now")]
    Unsettled,
    /// The call itself is refused. Nothing was written.
    #[error("{0}; nothing was written")]
    Invalid(&'static str),
    /// rDB refused: follow [`ApiError::retry`].
    #[error(transparent)]
    Rdb(ScopedPutError),
}

impl From<ScopedPutError> for PushError {
    fn from(refused: ScopedPutError) -> Self {
        let error = &refused.error;
        let no_room = error.kind == ErrorKind::Overloaded && error.no_mutation;
        // When rDB knows how long to wait, the caller needs to hear it.
        if no_room && error.retry_after.is_none() {
            return Self::Busy;
        }
        Self::Rdb(refused)
    }
}

/// What [`delete_group`] did. The group was hidden in every case, and no search returns it, unless
/// somebody restored it since.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Deleted {
    /// Hidden, and none of its texts is left.
    Cleared,
    /// Hidden, but not every text is deleted yet: the deadline passed, or something was in the way,
    /// which the log's `group_clear_stopped` names. Call again.
    Hidden,
    /// It was hidden, by this call or another one beside it, and somebody restored it before this
    /// call was done: it is alive. **Call again only if it is deleted in the app's own store,** for
    /// that deletes the restored group.
    Restored,
    /// It was hidden, but perhaps not every text is deleted yet, and somebody may have restored it
    /// since: rDB did not say, another delete has taken over, or the group's mark is gone. **Call
    /// again only if the group is still deleted in the app's own store.**
    Unsure,
}

/// What a stored value is.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Record {
    /// A text, or the facts of a live group.
    Live {
        /// When it happened. `None` in facts.
        when: Option<i64>,
        /// Its tags.
        tags: Vec<Bytes>,
        /// Its text. Empty in facts.
        text: String,
        /// Which life of the group this is: the version of the facts that its last delete or
        /// restore replaced. Every other write keeps it. `None` in a text, and in the facts of a
        /// group that was never deleted.
        life: Option<u64>,
    },
    /// A mark: the document was removed, or the group deleted.
    Deleted {
        /// As in [`Self::Live`]. `None` also when the delete found no group.
        life: Option<u64>,
    },
    /// A text without a head, as the build before this one wrote it. Nothing returns it, and a push
    /// may replace it.
    Plain,
    /// Of an unknown form, or broken. Nothing returns it, and no push writes over it.
    Unreadable,
}

impl Record {
    /// What `value`, stored under [`TEXT_PREFIX`], is.
    #[must_use]
    pub fn of_text(value: &[u8]) -> Self {
        let Some(body) = value.strip_prefix(&FORM) else {
            return if value.first() == Some(&FORM[0]) {
                Self::Unreadable
            } else {
                Self::Plain
            };
        };
        let parts = body.split_first_chunk().and_then(|(len, rest)| {
            let len = usize::try_from(u32::from_be_bytes(*len)).ok()?;
            rest.split_at_checked(len)
        });
        parts
            .and_then(|(head, text)| Self::read(head, text))
            .unwrap_or(Self::Unreadable)
    }

    /// What `value`, stored under [`FACTS_PREFIX`], is.
    #[must_use]
    pub fn of_facts(value: &[u8]) -> Self {
        let fields = value.strip_prefix(&FORM);
        fields
            .and_then(|fields| Self::read(fields, b""))
            .unwrap_or(Self::Unreadable)
    }

    fn read(fields: &[u8], text: &[u8]) -> Option<Self> {
        let Value::Map(fields) = cbor::decode(fields).ok()? else {
            return None;
        };
        if fields.get(&MapKey::new("deleted")).is_some() {
            let life = fields.get(&MapKey::new("life")).and_then(version);
            return Some(Self::Deleted { life });
        }
        let Value::Array(stored) = fields.get(&MapKey::new("tags"))? else {
            return None;
        };
        let mut tags = Vec::with_capacity(stored.len());
        for tag in stored {
            let Value::Bytes(tag) = tag else { return None };
            tags.push(Bytes::copy_from_slice(tag));
        }
        if checked(&tags).ok()? != tags {
            return None;
        }
        let when = match fields.get(&MapKey::new("when")) {
            None => None,
            Some(Value::Integer(when)) => Some(i64::try_from(when.get()).ok()?),
            Some(_) => return None,
        };
        let life = match fields.get(&MapKey::new("life")) {
            None => None,
            Some(life) => Some(version(life)?),
        };
        let text = String::from_utf8(text.to_vec()).ok()?;
        Some(Self::Live {
            when,
            tags,
            text,
            life,
        })
    }
}

/// The version that the field `value` names.
fn version(value: &Value) -> Option<u64> {
    let Value::Integer(version) = value else {
        return None;
    };
    u64::try_from(version.get()).ok()
}

/// `tags` in byte order, each once, or why they are refused.
fn checked(tags: &[Bytes]) -> Result<Vec<Bytes>, PushError> {
    if tags
        .iter()
        .any(|tag| !(1..=MAX_TAG_BYTES).contains(&tag.len()))
    {
        return Err(PushError::Invalid("a tag is not 1 to 64 bytes"));
    }
    let tags: BTreeSet<_> = tags.iter().cloned().collect();
    if tags.len() > MAX_TAGS {
        return Err(PushError::Invalid("more than 32 tags"));
    }
    Ok(tags.into_iter().collect())
}

fn encoded(fields: impl IntoIterator<Item = (&'static str, Value)>) -> Vec<u8> {
    let mut map = Map::new();
    for (name, value) in fields {
        map.insert(MapKey::new(name), value);
    }
    cbor::encode(&Value::Map(map)).expect("a few short fields")
}

fn tags_value(tags: &[Bytes]) -> Result<Value, PushError> {
    let tags = checked(tags)?.into_iter();
    Ok(Value::Array(
        tags.map(|tag| Value::Bytes(tag.into())).collect(),
    ))
}

fn text_value(document: &Document) -> Result<Bytes, PushError> {
    let mut fields = vec![("tags", tags_value(&document.tags)?)];
    if let Some(when) = document.when {
        fields.push(("when", Value::Integer(when.into())));
    }
    let head = encoded(fields);
    let len = u32::try_from(head.len()).expect("a few short fields");
    let text = document.text.as_bytes();
    Ok([&FORM[..], &len.to_be_bytes(), &head, text].concat().into())
}

fn facts_value(tags: &[Bytes]) -> Result<Bytes, PushError> {
    let fields = encoded([("tags", tags_value(tags)?)]);
    Ok([&FORM[..], &fields].concat().into())
}

/// The facts of a group that is restored with `tags`, in place of the mark at version `mark`.
fn restored_facts(tags: Value, mark: u64) -> Bytes {
    let fields = encoded([("life", Value::Integer(mark.into())), ("tags", tags)]);
    [&FORM[..], &fields].concat().into()
}

/// `facts`, of a live group, with `tags` in place of theirs. Every other field stays.
fn retagged(facts: &[u8], tags: Value) -> Result<Bytes, PushError> {
    let fields = facts.strip_prefix(&FORM).map(cbor::decode);
    let Some(Ok(Value::Map(mut fields))) = fields else {
        return Err(PushError::Unreadable);
    };
    fields.insert(MapKey::new("tags"), tags);
    let fields = cbor::encode(&Value::Map(fields)).map_err(|_| PushError::Unreadable)?;
    Ok([&FORM[..], &fields].concat().into())
}

/// The mark of a deleted group in its life `life`.
fn deleted_facts(life: Option<u64>) -> Bytes {
    let life = life.map(|life| ("life", Value::Integer(life.into())));
    let fields = [("deleted", Value::Bool(true))].into_iter().chain(life);
    [&FORM[..], &encoded(fields)].concat().into()
}

/// What stands in the place of a removed document's text: a head, and no text after it.
fn deleted_text() -> Bytes {
    let head = encoded([("deleted", Value::Bool(true))]);
    let len = u32::try_from(head.len()).expect("one short field");
    [&FORM[..], &len.to_be_bytes(), &head].concat().into()
}

/// The object id of the text of `document`, a group and a rest.
pub(crate) fn text_key(document: &[u8]) -> Bytes {
    Bytes::from([TEXT_PREFIX, document].concat())
}

/// The object id of the facts of `group`.
pub(crate) fn facts_key(group: &Group) -> Bytes {
    Bytes::from([FACTS_PREFIX, group].concat())
}

/// The group of `document`, a group and a rest. `None`: it is too short to have one.
pub(crate) fn group_of(document: &[u8]) -> Option<Group> {
    document.first_chunk().copied()
}

fn put(id: Bytes, value: Bytes, if_version: Option<u64>) -> ScopedWrite {
    ScopedWrite {
        id,
        value,
        if_version,
    }
}

fn marker() -> ScopedWrite {
    put(
        Bytes::from_static(MARKER_ID),
        Bytes::from_static(&FORM),
        None,
    )
}

/// A version, and the generation it was read or written in.
#[derive(Clone, Copy)]
struct At {
    version: u64,
    generation: Generation,
    /// The position it was read or written at, which only counts within `generation`.
    seen: Seq,
}

impl From<&ScopedOk> for At {
    fn from(sent: &ScopedOk) -> Self {
        Self {
            version: sent.ok.seq.0,
            generation: sent.ok.generation,
            seen: sent.ok.seq,
        }
    }
}

/// One stored object, as it was read.
struct Row {
    at: At,
    /// `None`: a document that is not a byte string.
    value: Option<Bytes>,
}

impl Row {
    fn is(&self, read: fn(&[u8]) -> Record) -> Record {
        self.value.as_deref().map_or(Record::Unreadable, read)
    }
}

/// What a write came to.
enum Sent {
    /// It landed there.
    Landed(At),
    /// Another writer was faster, or the generation changed. Nothing was written.
    Refused,
}

/// What one look of a call at its group saw.
enum State {
    /// No group yet.
    Absent,
    /// Its facts and their version.
    Live(Bytes, At),
    /// The version of its mark.
    Deleted(At),
    /// Facts that are broken or of a newer program, and their version.
    Unreadable(At),
    /// Not the group of the call any more: somebody deleted or restored it since the first look.
    NextLife {
        /// Whether it is deleted now.
        deleted: bool,
    },
}

impl State {
    /// The facts and their version, or why nothing may be written to the group.
    fn live(self) -> Result<(Bytes, At), PushError> {
        match self {
            Self::Live(facts, at) => Ok((facts, at)),
            Self::Deleted(_) | Self::NextLife { .. } => Err(PushError::GroupDeleted),
            Self::Unreadable(_) => Err(PushError::Unreadable),
            Self::Absent => Err(PushError::NoGroup),
        }
    }

    /// The version of the mark, or why there is nothing to clear and to restore.
    fn deleted(self) -> Result<At, PushError> {
        match self {
            Self::Deleted(mark) => Ok(mark),
            Self::Live(..) | Self::NextLife { deleted: false } => Err(PushError::NotDeleted),
            Self::NextLife { deleted: true } => Err(PushError::GroupDeleted),
            Self::Unreadable(_) => Err(PushError::Unreadable),
            Self::Absent => Err(PushError::NoGroup),
        }
    }
}

/// One space, as one operation writes it.
struct Space<'a> {
    /// The operation, as an error names it.
    call: &'static str,
    user: &'a ScopedDb,
    space: u64,
    /// When the operation answers, whatever it waits for.
    clock: Clock,
    /// Until when a write may start: [`LEAST_WRITE`] before `clock`.
    start: Clock,
    /// The life of the group that the call is for, `life` of its facts or its mark: the one that
    /// the first look saw, or the one that the call itself began. `None` inside also when there was
    /// no group yet.
    life: OnceLock<Option<u64>>,
    /// Set once a restore saw the group hidden: from then on it may have deleted texts.
    restoring: OnceLock<()>,
}

impl<'a> Space<'a> {
    fn new(call: &'static str, user: &'a ScopedDb, space: u64, deadline: Duration) -> Self {
        Self {
            call,
            user,
            space,
            clock: Clock::start(deadline),
            start: Clock::start(deadline.saturating_sub(LEAST_WRITE)),
            life: OnceLock::new(),
            restoring: OnceLock::new(),
        }
    }

    /// What `row`, read from the place of the group's facts, says of the group. The one place that
    /// holds the rule of all five calls: see [`PushError::GroupDeleted`].
    fn state(&self, row: Option<Row>) -> State {
        let Some(row) = row else {
            self.life.get_or_init(|| None);
            return State::Absent;
        };
        let (life, live) = match row.is(Record::of_facts) {
            Record::Live { life, .. } => (life, row.value),
            Record::Deleted { life } => (life, None),
            Record::Plain | Record::Unreadable => {
                self.life.get_or_init(|| None);
                return State::Unreadable(row.at);
            }
        };
        let deleted = live.is_none();
        if *self.life.get_or_init(|| life) != life {
            return State::NextLife { deleted };
        }
        live.map_or(State::Deleted(row.at), |facts| State::Live(facts, row.at))
    }

    /// Whether there is time for one more try, after `tried` ones. All but the first wait 5 to
    /// 50 ms, so that writers who met do not meet again.
    async fn again(&self, tried: u32) -> bool {
        if tried > 0 {
            tokio::time::sleep(random(5..=50)).await;
        }
        !self.start.passed()
    }

    /// What rDB answers to `call`. `None`: the deadline passed first. `Busy`, with nothing asked,
    /// when too little of it is left to start a write.
    async fn ask<T, E: Refused, F>(
        &self,
        call: impl Fn() -> F,
    ) -> Result<Option<Result<T, E>>, PushError>
    where
        F: Future<Output = Result<T, E>>,
    {
        if self.start.passed() {
            return Err(PushError::Busy);
        }
        Ok(self.clock.wait(self.start.admitted(call)).await)
    }

    /// What is stored at `id`. **Every read that a call goes by comes through here:** one of a
    /// read-only recovery may lack acknowledged writes, so nothing follows from it. It is asked
    /// again until the partition takes writes, or `Busy`. The lists do not say where they were
    /// read: what follows from one is checked by a write or another read.
    async fn row(&self, id: Bytes) -> Result<Option<Row>, PushError> {
        let mut tried = 0;
        while self.again(tried).await {
            tried += 1;
            let read = self.read(&id).await?;
            let recovering = match &read {
                Ok(read) => read.recovery_mode,
                // "No document" is a statement too. Only a read that succeeds says where it was.
                Err(refused) if refused.kind == ErrorKind::InvalidArgument => {
                    let marker = self.read(&Bytes::from_static(MARKER_ID)).await?;
                    marker.is_ok_and(|marker| marker.recovery_mode)
                }
                Err(_) => false,
            };
            if !recovering {
                return self.seen(read);
            }
            tracing::debug!(tried, "read_only_recovery");
        }
        Err(PushError::Busy)
    }

    async fn read(&self, id: &Bytes) -> Result<Result<ReadOk, ApiError>, PushError> {
        let read = || self.user.read(self.space, id.clone(), Look::Doc);
        self.ask(read).await?.ok_or(PushError::Busy)
    }

    /// The object that `read` saw.
    fn seen(&self, read: Result<ReadOk, ApiError>) -> Result<Option<Row>, PushError> {
        match read {
            Ok(read) => Ok(match read.seen {
                Seen::Doc(document) => Some(Row {
                    at: At {
                        version: document.version,
                        generation: read.generation,
                        seen: read.at,
                    },
                    value: match document.value {
                        Value::Bytes(bytes) => Some(bytes.into()),
                        _ => None,
                    },
                }),
                Seen::Absent => None,
                _ => return Err(PushError::Unreadable),
            }),
            // A map, set, list or blob: no write of this file may touch it. A `Db` whose node was
            // removed refuses every read the same way.
            Err(refused) if refused.kind == ErrorKind::InvalidArgument && !self.user.removed() => {
                Err(PushError::Unreadable)
            }
            Err(refused) => Err(self.wrote_nothing(refused)),
        }
    }

    /// Those of `ids`, of texts of `group`, that something may be stored at: one list, where a read
    /// of each would wake the owner's thread every time. Most pushes are of new texts.
    async fn maybe_stored(
        &self,
        group: &Group,
        ids: BTreeSet<&Bytes>,
    ) -> Result<BTreeSet<Bytes>, PushError> {
        let first = ids.first().expect("a push has a document");
        // A list begins after an id. This one is right before the first: no other id of its length
        // lies between.
        let mut after = first.to_vec();
        match after.pop() {
            None | Some(0) => {}
            Some(last) => after.push(last - 1),
        }
        let after = after
            .starts_with(&text_key(group))
            .then(|| Bytes::from(after));
        let list = || {
            let (texts, after) = (text_key(group), after.clone());
            self.user.list(self.space, texts, after, ids.len() + 1)
        };
        let page = self.ask(list).await?.ok_or(PushError::Busy)?;
        // A damaged neighbour refuses the list. The reads then say what is wrong with these.
        let Ok(page) = page else {
            return Ok(ids.into_iter().cloned().collect());
        };
        let listed: BTreeSet<_> = page.entries.into_iter().map(|entry| entry.id).collect();
        // When there is more, the list says nothing of what comes after its last id.
        let more = page.next;
        let unknown = |id: &Bytes| more.as_ref().is_some_and(|last| id > last);
        let texts = ids.len();
        let ids = ids.into_iter();
        let ids = ids.filter(|id| listed.contains(*id) || unknown(id));
        let to_read: BTreeSet<_> = ids.cloned().collect();
        tracing::debug!(texts, to_read = to_read.len(), "group_texts_listed");
        Ok(to_read)
    }

    /// The stored facts of `group`.
    async fn facts(&self, group: &Group) -> Result<State, PushError> {
        let facts = self.row(facts_key(group)).await?;
        tracing::debug!(found = facts.is_some(), "group_facts_read");
        Ok(self.state(facts))
    }

    /// The facts of `group`, which must be alive, and their version. When it does not exist yet it
    /// is created with `new_facts`. `None`: another writer created it first, so look again.
    async fn live_facts(
        &self,
        group: &Group,
        new_facts: &Bytes,
    ) -> Result<Option<(Bytes, At)>, PushError> {
        let live = match self.facts(group).await? {
            // Alone, so that two first writes do not both create the group.
            State::Absent => match self.create(facts_key(group), new_facts.clone()).await? {
                Sent::Landed(at) => (new_facts.clone(), at),
                Sent::Refused => return Ok(None),
            },
            state => state.live()?,
        };
        tracing::debug!("group_live");
        Ok(Some(live))
    }

    /// rDB refused a read or a write, and the operation has written nothing. The error names the
    /// operation, and says so in place of rDB's words for a read. A restore may have deleted texts
    /// by then, so it says how the group stands instead.
    fn wrote_nothing(&self, mut error: ApiError) -> PushError {
        let call = self.call;
        let why = match error.detail.strip_prefix("the read was refused") {
            Some(why) => why.to_owned(),
            None => format!(": {}", error.detail),
        };
        error.detail = if self.restoring.get().is_some() {
            format!(
                "{call} is not done, and the group is still hidden; call {call} again, and it \
                 goes on where it stopped{why}"
            )
        } else if why.is_empty() {
            format!("{call} wrote nothing; call {call} again")
        } else {
            format!("{call} wrote nothing{why}")
        };
        // The first is the outcome of the write before the read, which has an answer of its own.
        // The second tells how a write stands, and only a read is answered with it here. Both pass.
        if matches!(
            error.kind,
            ErrorKind::UnknownOutcome | ErrorKind::GenerationChanged
        ) {
            error = ApiError::new(ErrorKind::Unavailable, error.detail);
        }
        error.no_mutation = true;
        ScopedPutError { error, sent: None }.into()
    }

    /// How long rDB may work on the next write: half of what is left, so that one whose answer
    /// is lost can be sent again.
    fn share(&self) -> Duration {
        (self.clock.left() / 2).min(MAX_TXN_DEADLINE)
    }

    /// Write `puts`, whose facts were read in `read_in`, in that generation only.
    async fn write(&self, read_in: Generation, puts: Vec<ScopedWrite>) -> Result<Sent, PushError> {
        let write = || {
            let (puts, share) = (puts.clone(), self.share());
            self.user
                .txn_with_deletes(self.space, Some(read_in), puts, Vec::new(), share)
        };
        let sent = self.ask(write).await?.ok_or(PushError::Unsettled)?;
        self.settle(sent.map(|sent| sent.expect("it has puts")))
            .await
    }

    /// Another generation rules than the one a look named. The caller looks again, and that look
    /// names the new one only once something was written in it: so write the marker, alone.
    async fn write_marker(&self) -> Result<(), PushError> {
        tracing::debug!("generation_changed");
        let write = || self.user.txn(self.space, vec![marker()], self.share());
        match self.ask(write).await? {
            // Somebody else wrote it, or the generation changed once more.
            Some(Err(refused))
                if refused.error.no_mutation
                    && !matches!(
                        refused.error.kind,
                        ErrorKind::ConditionFailed | ErrorKind::GenerationChanged
                    ) =>
            {
                Err(self.wrote_nothing(refused.error))
            }
            // Also when nobody knows: if it did not land, the next write is refused again.
            _ => Ok(()),
        }
    }

    /// Write `value` at `id`, which must hold nothing.
    async fn create(&self, id: Bytes, value: Bytes) -> Result<Sent, PushError> {
        let whole = Change::Doc(Delta(vec![Op::Replace(Value::Bytes(value.into()))]));
        let write = || {
            let (id, whole) = (id.clone(), whole.clone());
            let absent = Some(Expected::Absent);
            self.user.write(self.space, id, whole, absent)
        };
        match self.ask(write).await?.ok_or(PushError::Unsettled)? {
            Ok(Some(ok)) => self.settle(Ok(ok)).await,
            Ok(None) => Ok(Sent::Refused),
            Err(refused) => self.settle(Err(refused)).await,
        }
    }

    /// What a write came to. One with an unknown outcome is sent again until the deadline, less and
    /// less often: the same request, which rDB does not apply twice.
    async fn settle(&self, sent: Result<ScopedOk, ScopedPutError>) -> Result<Sent, PushError> {
        let refused = match sent {
            Ok(ok) => return Ok(Sent::Landed(At::from(&ok))),
            Err(refused) => refused,
        };
        match refused.error.kind {
            ErrorKind::ConditionFailed if refused.error.no_mutation => return Ok(Sent::Refused),
            ErrorKind::GenerationChanged if refused.error.no_mutation => {
                self.write_marker().await?;
                return Ok(Sent::Refused);
            }
            _ => {}
        }
        let request = match refused.sent {
            Some(request) if !refused.error.no_mutation => request,
            _ => return Err(self.wrote_nothing(refused.error)),
        };
        let (mut resend, mut most) = (0, 50);
        while !self.start.passed() {
            tracing::debug!(resend, "text_write_resent");
            resend += 1;
            let again = self.user.resend_within(request.clone(), self.share());
            match self.clock.wait(again).await {
                Some(Ok(ok)) => return Ok(Sent::Landed(At::from(&ok))),
                // rDB no longer knows what became of it, and never will.
                Some(Err(refused))
                    if matches!(
                        refused.error.kind,
                        ErrorKind::ConditionFailed | ErrorKind::StatusExpired
                    ) =>
                {
                    break;
                }
                _ => {}
            }
            let wait = random(most / 2..=most).min(self.start.left());
            tokio::time::sleep(wait).await;
            most = (most * 2).min(RESEND);
        }
        Err(PushError::Unsettled)
    }

    /// Delete every text of `group`, whose mark is at `mark`, and say how far it came.
    async fn clear(&self, group: &Group, mark: At) -> Deleted {
        let cleared = match self.cleared(group, mark).await {
            // The list does not say whether the mark is still there: a recovery may have lost it.
            Ok(_) => self.facts(group).await.and_then(State::deleted),
            Err(stopped) => Err(stopped),
        };
        let stopped = match cleared {
            Ok(_) => return Deleted::Cleared,
            Err(PushError::NotDeleted) => return Deleted::Restored,
            // Another delete has taken over.
            Err(PushError::GroupDeleted) => return Deleted::Unsure,
            Err(stopped) => stopped,
        };
        if !matches!(stopped, PushError::Busy) {
            let kind = match &stopped {
                PushError::Rdb(refused) => Some(refused.error.kind),
                _ => None,
            };
            tracing::warn!(?kind, "group_clear_stopped");
        }
        // The caller calls again when the group is still hidden, and must not when somebody
        // restored it. So look once more, in the time that is too short for a write.
        let read = || self.user.read(self.space, facts_key(group), Look::Doc);
        let looked = self.clock.wait(self.clock.admitted(read)).await;
        // As in [`Self::row`], but there is no time to ask again.
        let counts = looked.filter(|read| !read.as_ref().is_ok_and(|read| read.recovery_mode));
        match counts.map(|read| self.seen(read)) {
            Some(Ok(row)) => match self.state(row) {
                State::Deleted(_) => Deleted::Hidden,
                State::Live(..) | State::NextLife { deleted: false } => Deleted::Restored,
                State::NextLife { deleted: true } | State::Unreadable(_) | State::Absent => {
                    Deleted::Unsure
                }
            },
            Some(Err(_)) | None => Deleted::Unsure,
        }
    }

    /// Delete every text of `group`, whose mark is at `mark`: the mark's version after that.
    /// `NotDeleted`: somebody restored it. `GroupDeleted`: somebody deleted it again. Each batch
    /// rewrites the mark, only if still at that version, so a clearing that is late never deletes a
    /// text pushed after a restore. Another error leaves the group hidden, unless somebody restored
    /// it.
    async fn cleared(&self, group: &Group, mut mark: At) -> Result<At, PushError> {
        let mut lost = 0;
        while self.again(lost).await {
            let list = || {
                let texts = text_key(group);
                self.user.list(self.space, texts, None, CLEARED_AT_ONCE)
            };
            let page = self.ask(list).await?.ok_or(PushError::Busy)?;
            let page = page.map_err(|refused| self.wrote_nothing(refused))?;
            // A list of a recovery may miss the mark, and texts that other nodes still have. Only
            // one of the mark's own generation that is not older has both.
            if page.generation != mark.generation || page.at < mark.seen {
                tracing::debug!("list_without_the_mark");
                lost = 1;
                mark = self.facts(group).await?.deleted()?;
                continue;
            }
            if page.entries.is_empty() {
                tracing::debug!("group_cleared");
                return Ok(mark);
            }
            let deletes: Vec<_> = page
                .entries
                .into_iter()
                .map(|entry| ScopedDelete {
                    id: entry.id,
                    if_version: None,
                })
                .collect();
            let texts = deletes.len();
            tracing::debug!(texts, "group_batch_listed");
            let same_life = deleted_facts(self.life.get().copied().flatten());
            let puts = vec![put(facts_key(group), same_life, Some(mark.version))];
            let clear = || {
                let (puts, deletes, share) = (puts.clone(), deletes.clone(), self.share());
                self.user
                    .txn_with_deletes(self.space, Some(mark.generation), puts, deletes, share)
            };
            let sent = self.ask(clear).await?.ok_or(PushError::Busy)?;
            tracing::debug!(texts, cleared = sent.is_ok(), "group_cleared_batch");
            lost = 1;
            match sent {
                Ok(Some(ok)) => {
                    mark = At::from(&ok);
                    lost = 0;
                    continue;
                }
                Ok(None) => {}
                Err(refused)
                    if refused.error.kind == ErrorKind::GenerationChanged
                        && refused.error.no_mutation =>
                {
                    self.write_marker().await?;
                }
                // Refused because the mark moved, or sent with an unknown outcome.
                Err(refused)
                    if refused.error.kind == ErrorKind::ConditionFailed
                        || (refused.sent.is_some() && !refused.error.no_mutation) => {}
                Err(refused) => return Err(self.wrote_nothing(refused.error)),
            }
            // No facts: the user left, and took the mark along. Texts without facts are not found.
            mark = self.facts(group).await?.deleted()?;
        }
        Err(PushError::Busy)
    }
}

/// `TOO_LARGE` when `puts`, one push to `space` of `user`, are over a limit of rDB. rDB refuses
/// them too, but only after the group was created.
fn too_large(user: &ScopedDb, space: u64, puts: &[ScopedWrite]) -> Option<ApiError> {
    let over = |limit, size, max, what: &str| {
        let detail = format!("{size} {what}, over the limit of {max}");
        (size > max).then(|| ApiError::too_large_refusal(TooLarge { limit, size, max }, detail))
    };
    let scope = user.scope().prefix(space);
    // rDB stores a zero byte of an id as two.
    let stored = |id: &[u8]| id.len() + id.iter().filter(|byte| **byte == 0).count();
    let cost = |put: &ScopedWrite| stored(&scope) + stored(&put.id) + put.value.len() + PUT_COST;
    let id = puts.iter().map(|put| put.id.len()).max().unwrap_or(0);
    let value = puts.iter().map(|put| put.value.len()).max().unwrap_or(0);
    let whole = WRITE_COST + puts.iter().map(cost).sum::<usize>();
    over(Limit::Ops, puts.len() - 2, MAX_PUSHED, "documents")
        .or_else(|| over(Limit::ObjectId, id, MAX_SCOPED_ID, "bytes in one id"))
        .or_else(|| over(Limit::Value, value, MAX_VALUE, "bytes in one document"))
        .or_else(|| over(Limit::Write, whole, MAX_WRITE, "bytes in all"))
}

/// The rests of those of `documents` whose turn in `which` is true.
fn named(documents: &[Document], which: impl Iterator<Item = bool>) -> Vec<Bytes> {
    let named = documents.iter().zip(which).filter(|(_, which)| *which);
    named.map(|(document, _)| document.rest.clone()).collect()
}

/// Store `documents` in `group` of the user's `space`, all of them or none. A document that is
/// there is replaced. `new_group_tags` count only when the group does not exist yet: they never
/// change the tags of one that does, which is what [`set_group_tags`] is for.
///
/// Once it answers `Ok`, the next [`crate::Search::query`] finds the documents. The app writes
/// these records only through this file's functions.
///
/// It answers by `deadline`. A lost race is tried again until then. No write is started with less
/// than 100 ms left, so a shorter `deadline` is always `Busy`.
///
/// # Errors
///
/// [`PushError`], which says what to do. `Rdb` with `TOO_LARGE` for documents that together do not
/// fit one rDB transaction (1 MiB, [`MAX_PUSHED`] documents). A call that is wrong or too large is
/// refused before anything is written. After any other error a new group may exist, empty and with
/// `new_group_tags`; it matches nothing. A restore ends this call: [`PushError::GroupDeleted`].
pub async fn push(
    user: &ScopedDb,
    space: u64,
    group: Group,
    new_group_tags: &[Bytes],
    documents: &[Document],
    deadline: Duration,
) -> Result<(), PushError> {
    let rests: BTreeSet<_> = documents.iter().map(|document| &document.rest).collect();
    if documents.is_empty() || rests.len() < documents.len() {
        return Err(PushError::Invalid("no document, or one id twice"));
    }
    let new_facts = facts_value(new_group_tags)?;
    let mut new = Vec::with_capacity(documents.len() + 2);
    for document in documents {
        let id = text_key(&[&group[..], &document.rest].concat());
        new.push(put(id, text_value(document)?, None));
    }
    new.push(put(facts_key(&group), new_facts.clone(), None));
    new.push(marker());
    let too_large = too_large(user, space, &new);
    let space = Space::new("push", user, space, deadline);
    if let Some(refused) = too_large {
        return Err(space.wrote_nothing(refused));
    }
    let texts = &new[..documents.len()];
    let mut seen: Option<Vec<Option<u64>>> = None;
    let mut tried = 0;
    while space.again(tried).await {
        tried += 1;
        let Some((facts, at)) = space.live_facts(&group, &new_facts).await? else {
            // There was no group, so none of its documents either.
            seen.get_or_insert_with(|| vec![None; texts.len()]);
            continue;
        };
        let ids = texts.iter().map(|text| &text.id).collect();
        let stored = space.maybe_stored(&group, ids).await?;
        let mut versions = Vec::with_capacity(texts.len());
        let (mut removed, mut unreadable) = (Vec::new(), false);
        for (text, document) in texts.iter().zip(documents) {
            if !stored.contains(&text.id) {
                versions.push(None);
                continue;
            }
            let row = space.row(text.id.clone()).await?;
            match row.as_ref().map(|row| row.is(Record::of_text)) {
                Some(Record::Deleted { .. }) => removed.push(document.rest.clone()),
                Some(Record::Unreadable) => unreadable = true,
                Some(Record::Live { .. } | Record::Plain) | None => {}
            }
            versions.push(row.map(|row| row.at.version));
        }
        if !removed.is_empty() {
            return Err(PushError::DocumentDeleted(removed));
        }
        if unreadable {
            return Err(PushError::Unreadable);
        }
        // Another writer changed a document of this call: which text is the newer one, only the
        // app knows. Every write of this call so far was refused: a lost answer ends the call.
        if let Some(seen) = &seen {
            let pairs = seen.iter().zip(&versions);
            let changed = named(documents, pairs.map(|(seen, now)| seen != now));
            if !changed.is_empty() {
                return Err(PushError::Changed(changed));
            }
        }
        let mut puts = new.clone();
        puts[texts.len()] = put(facts_key(&group), facts, Some(at.version));
        let sent = space.write(at.generation, puts).await?;
        let landed = matches!(sent, Sent::Landed(_));
        tracing::debug!(tried, documents = texts.len(), landed, "texts_pushed");
        if landed {
            return Ok(());
        }
        // A push writes its texts with the facts. So a text newer than the facts, both as read
        // above, and facts that moved since: a push of that document came between the two reads.
        let newer = versions.iter().map(|text| *text > Some(at.version));
        let changed = named(documents, newer);
        if !changed.is_empty() {
            return Err(PushError::Changed(changed));
        }
        seen = Some(versions);
    }
    Err(PushError::Busy)
}

/// Remove the documents `rests` of `group` from the user's `space`, all of them or none, for good:
/// a push of one of them that comes later is refused with [`PushError::DocumentDeleted`], also
/// when it was never pushed before. So an app that changes a document pushes it again under its
/// id, and does not remove it.
///
/// The text is gone from the store, and a small mark stays in its place until the whole group is
/// deleted. When the group does not exist yet, this creates it with `new_group_tags`, as [`push`]
/// does, and a later push does not change them: [`set_group_tags`] does.
///
/// Once it answers `Ok`, no search that starts later returns them, nor does a recall that has not
/// yet looked at the store again. A document that is already removed, or whose bytes cannot be
/// read, gets the mark too, so a call can be repeated. It answers by `deadline`, as [`push`].
///
/// # Errors
///
/// [`PushError`], as [`push`], but never `DocumentDeleted` or `Changed`. After
/// [`PushError::GroupDeleted`] nothing is left of what the group held when the call began. But if
/// the group was restored since, the document may be in it again: look at the app's own store, and
/// remove it again if it is gone there. `Rdb` with `INVALID_ARGUMENT`: none is removed, for at one
/// id stands a map, set, list or blob, from a write past this file.
pub async fn remove_documents(
    user: &ScopedDb,
    space: u64,
    group: Group,
    new_group_tags: &[Bytes],
    rests: &[Bytes],
    deadline: Duration,
) -> Result<(), PushError> {
    if rests.is_empty() {
        return Err(PushError::Invalid("no document"));
    }
    let new_facts = facts_value(new_group_tags)?;
    let rests: BTreeSet<_> = rests.iter().collect();
    let ids = rests
        .iter()
        .map(|rest| text_key(&[&group[..], rest].concat()));
    let mut puts: Vec<_> = ids.map(|id| put(id, deleted_text(), None)).collect();
    puts.push(put(facts_key(&group), new_facts.clone(), None));
    puts.push(marker());
    let too_large = too_large(user, space, &puts);
    let space = Space::new("remove_documents", user, space, deadline);
    if let Some(refused) = too_large {
        return Err(space.wrote_nothing(refused));
    }
    let mut tried = 0;
    while space.again(tried).await {
        tried += 1;
        let Some((facts, at)) = space.live_facts(&group, &new_facts).await? else {
            continue;
        };
        puts[rests.len()] = put(facts_key(&group), facts, Some(at.version));
        // What those texts say does not matter: a mark goes over every byte string.
        let sent = space.write(at.generation, puts.clone()).await?;
        let landed = matches!(sent, Sent::Landed(_));
        tracing::debug!(tried, documents = rests.len(), landed, "documents_removed");
        if landed {
            return Ok(());
        }
    }
    Err(PushError::Busy)
}

/// Give `group` of the user's `space` these `tags` in place of the ones it has, as when a
/// conversation moves to another workspace. A document that was pushed with tags of its own keeps
/// them, and is still found under them.
///
/// Its texts are not written again. Once it answers `Ok`, a [`crate::Search::recall`] that starts
/// later goes by the new tags, and one that has not yet looked at the store again returns nothing
/// that only fitted the old ones. A later [`push`] cannot bring the old tags back. It answers by
/// `deadline`, as [`push`].
///
/// - **Move a group from one place at a time.** Two moves that overlap have no order: the one that
///   ends last wins, and both answer `Ok`. So when two overlapped, and after
///   [`PushError::Unsettled`], set the tags again as they are now.
/// - No `tags` takes all of them away, and then the group passes no filter that asks for a tag of
///   the group.
/// - Tags are compared byte for byte: `WS:work` is not `ws:work`.
/// - A recall that runs beside the move may miss the group even when its old and its new tags both
///   pass the filter. It then says [`crate::Recalled::behind`], and asking again finds the group.
///
/// # Errors
///
/// [`PushError`]. `NoGroup` when there was never a push to it, and [`PushError::GroupDeleted`] when
/// it was deleted: so a move that comes late brings nothing back.
pub async fn set_group_tags(
    user: &ScopedDb,
    space: u64,
    group: Group,
    tags: &[Bytes],
    deadline: Duration,
) -> Result<(), PushError> {
    let tags = tags_value(tags)?;
    let space = Space::new("set_group_tags", user, space, deadline);
    let mut tried = 0;
    while space.again(tried).await {
        tried += 1;
        let (facts, at) = space.facts(&group).await?.live()?;
        let facts = retagged(&facts, tags.clone())?;
        let facts = put(facts_key(&group), facts, Some(at.version));
        let sent = space.write(at.generation, vec![facts, marker()]).await?;
        let landed = matches!(sent, Sent::Landed(_));
        tracing::debug!(tried, landed, "group_moved");
        if landed {
            return Ok(());
        }
    }
    Err(PushError::Busy)
}

/// Open the deleted `group` of the user's `space` again, empty and with `tags`. What was in it is
/// deleted first, also the marks of single documents. Then the app pushes the documents again from
/// its own store.
///
/// **It opens the group for everybody:** a late [`push`] of before the delete is taken again, and
/// so is one of a document that was removed. So stop the pushes to a group before you restore it.
/// A call that is still running from before the delete changes nothing: see
/// [`PushError::GroupDeleted`].
///
/// The group stays hidden until the last step, which is one write. A call that is repeated goes on
/// with the deleting. It answers by `deadline`, as [`push`]; for thousands of texts allow seconds.
///
/// # Errors
///
/// `NotDeleted` when the group is alive: of two calls at once one opens it, with its tags, and the
/// other answers this. `NoGroup` when there is none. `GroupDeleted` when somebody deleted it again
/// while this call ran: a delete wins over every restore that has not ended. After every other
/// [`PushError`] the group stands as before, and a deleted one is still hidden unless somebody else
/// restored it; only after `Unsettled` it may be open. Whatever it answers, old texts of a deleted
/// group may be gone by then, and the same call goes on where it stopped.
pub async fn restore_group(
    user: &ScopedDb,
    space: u64,
    group: Group,
    tags: &[Bytes],
    deadline: Duration,
) -> Result<(), PushError> {
    let tags = tags_value(tags)?;
    let space = Space::new("restore_group", user, space, deadline);
    let mut tried = 0;
    while space.again(tried).await {
        tried += 1;
        let mark = space.facts(&group).await?.deleted()?;
        space.restoring.get_or_init(|| ());
        let mark = space.cleared(&group, mark).await?;
        // Nobody has moved the mark since the group was seen empty, so it still is.
        let facts = restored_facts(tags.clone(), mark.version);
        let facts = put(facts_key(&group), facts, Some(mark.version));
        let sent = space.write(mark.generation, vec![facts, marker()]).await?;
        let landed = matches!(sent, Sent::Landed(_));
        tracing::debug!(tried, landed, "group_restored");
        if landed {
            return Ok(());
        }
    }
    Err(PushError::Busy)
}

/// Hide `group` of the user's `space` from every search, for good, and then delete its texts. A
/// push to it that comes later is refused, also when the group did not exist yet, until somebody
/// calls [`restore_group`].
///
/// The group is hidden in one step, before a text is deleted. A call on a hidden group hides it
/// again, which ends a restore that still runs, and goes on with the deleting. Of two calls at once
/// one may answer [`Deleted::Unsure`], and the other one does the deleting. It answers by
/// `deadline`: a lost race is tried again until then, and no write is started with less than 100 ms
/// left. So with a shorter `deadline` it is always `Busy`, and **nothing is hidden**.
///
/// # Errors
///
/// [`PushError`], and then the group is not hidden yet; only after `Unsettled` it may be. Once it
/// is hidden, trouble with the deleting is no error: that answers [`Deleted::Hidden`] or
/// [`Deleted::Unsure`]. Before you call again after one of these, wait a random 50 ms or more, and
/// longer each time: two callers that repeat at once keep taking the deleting from each other.
pub async fn delete_group(
    user: &ScopedDb,
    space: u64,
    group: Group,
    deadline: Duration,
) -> Result<Deleted, PushError> {
    let mut space = Space::new("delete_group", user, space, deadline);
    let mut tried = 0;
    while space.again(tried).await {
        tried += 1;
        let sent = match space.facts(&group).await? {
            // Also over facts that cannot be read, and over a mark: that ends a restore which still
            // runs.
            State::Live(_, at) | State::Unreadable(at) | State::Deleted(at) => {
                let mark = deleted_facts(Some(at.version));
                let mark = put(facts_key(&group), mark, Some(at.version));
                let sent = space.write(at.generation, vec![mark, marker()]).await?;
                if matches!(sent, Sent::Landed(_)) {
                    space.life = OnceLock::from(Some(at.version));
                }
                sent
            }
            State::Absent => space.create(facts_key(&group), deleted_facts(None)).await?,
            // Somebody else did what this call was for.
            State::NextLife { deleted } => {
                tracing::debug!(tried, deleted, "group_deleted_or_restored_since");
                return Ok(if deleted {
                    Deleted::Unsure
                } else {
                    Deleted::Restored
                });
            }
        };
        if let Sent::Landed(mark) = sent {
            tracing::debug!(tried, "group_hidden");
            let deleted = space.clear(&group, mark).await;
            tracing::debug!(tried, ?deleted, "group_deleted");
            return Ok(deleted);
        }
    }
    Err(PushError::Busy)
}

#[cfg(test)]
pub(crate) mod tests;
