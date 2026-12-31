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

use std::collections::BTreeSet;
use std::future::Future;
use std::time::Duration;

use bytes::Bytes;
use rdb_api::cbor;
use rdb_api::{
    ApiError, Change, Delta, ErrorKind, Expected, Limit, Look, Map, MapKey, Op, ScopedDb,
    ScopedDelete, ScopedOk, ScopedPutError, ScopedWrite, Seen, TooLarge, Value, MAX_OPS,
    MAX_SCOPED_ID, MAX_TXN_DEADLINE, MAX_VALUE, MAX_WRITE,
};

use crate::{random, Clock, Refused};

/// What every stored text's object id starts with: `0xFF`, `fts`, and the layout number. No UTF-8
/// id holds `0xFF`, so an app's own text ids never meet it. Ids that start `\xFFfts` are reserved.
pub const TEXT_PREFIX: &[u8] = b"\xFFfts1";
/// What the object id of a group's facts starts with; as [`TEXT_PREFIX`].
pub const FACTS_PREFIX: &[u8] = b"\xFFfts2";
/// The object every push and delete of a space writes.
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
/// The most documents one [`push`] takes: all of rDB's operations but the facts and the marker.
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
    /// The group was deleted. Nothing was written: drop the document.
    #[error("the group is deleted; nothing was written")]
    GroupDeleted,
    /// One of the documents was removed. Nothing was written: drop it.
    #[error("a document of this call was removed; nothing was written")]
    DocumentDeleted,
    /// A newer program wrote a record this call needs, or it is broken. Nothing was written:
    /// update the program, never write over it.
    #[error("a record is broken or of a newer program; nothing was written")]
    Unreadable,
    /// The deadline passed: less than the 100 ms one more write needs is left. Until then other
    /// writers of the same space were faster, or rDB had no room. Nothing was written: call again
    /// later. After a delete, **the group is not hidden yet**.
    #[error("the deadline passed; nothing was written; call push or delete_group again later")]
    Busy,
    /// Another writer changed one of the documents during this call, and nothing of this call was
    /// written. Look at the app's own store: push the document again if it is the newer one.
    #[error("another writer changed this document; yours was not written")]
    Changed,
    /// Perhaps written: rDB did not say. Do it again with the document as it is now in the app's
    /// own store, never an old copy.
    #[error("the outcome is not known; push the document as it is now")]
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

/// What [`delete_group`] did. In every case but [`Self::Restored`] no search returns the group.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Deleted {
    /// Hidden, and none of its texts is left.
    Cleared,
    /// Hidden, but not every text is deleted yet: the deadline passed, or something was in the way,
    /// which the log's `group_clear_stopped` names. Call again.
    Hidden,
    /// It was hidden, and somebody restored it before this call had deleted every text. **Do not
    /// call again:** that would delete the restored group.
    Restored,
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
    },
    /// A mark: the document was removed, or the group deleted.
    Deleted,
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
            return Some(Self::Deleted);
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
        let text = String::from_utf8(text.to_vec()).ok()?;
        Some(Self::Live { when, tags, text })
    }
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

/// The facts of a deleted group.
fn deleted_facts() -> Bytes {
    [&FORM[..], &encoded([("deleted", Value::Bool(true))])]
        .concat()
        .into()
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

/// One stored object, as it was read.
struct Row {
    version: u64,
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
    /// It landed, at this version.
    Landed(u64),
    /// Another writer was faster. Nothing was written.
    Refused,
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
}

impl<'a> Space<'a> {
    fn new(call: &'static str, user: &'a ScopedDb, space: u64, deadline: Duration) -> Self {
        Self {
            call,
            user,
            space,
            clock: Clock::start(deadline),
            start: Clock::start(deadline.saturating_sub(LEAST_WRITE)),
        }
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

    async fn row(&self, id: Bytes) -> Result<Option<Row>, PushError> {
        let read = || self.user.read(self.space, id.clone(), Look::Doc);
        match self.ask(read).await?.ok_or(PushError::Busy)? {
            Ok(read) => Ok(match read.seen {
                Seen::Doc(document) => Some(Row {
                    version: document.version,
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
    async fn facts(&self, group: &Group) -> Result<Option<Row>, PushError> {
        let facts = self.row(facts_key(group)).await?;
        tracing::debug!(found = facts.is_some(), "group_facts_read");
        Ok(facts)
    }

    /// rDB refused a read or a write, and the operation has written nothing. The error names the
    /// operation, and says so in place of rDB's words for a read.
    fn wrote_nothing(&self, mut error: ApiError) -> PushError {
        let call = self.call;
        error.detail = match error.detail.strip_prefix("the read was refused") {
            Some("") => format!("{call} wrote nothing; call {call} again"),
            Some(why) => format!("{call} wrote nothing{why}"),
            None => format!("{call} wrote nothing: {}", error.detail),
        };
        error.no_mutation = true;
        ScopedPutError { error, sent: None }.into()
    }

    /// How long rDB may work on the next write: half of what is left, so that one whose answer
    /// is lost can be sent again.
    fn share(&self) -> Duration {
        (self.clock.left() / 2).min(MAX_TXN_DEADLINE)
    }

    async fn write(&self, puts: Vec<ScopedWrite>) -> Result<Sent, PushError> {
        let write = || self.user.txn(self.space, puts.clone(), self.share());
        let sent = self.ask(write).await?.ok_or(PushError::Unsettled)?;
        self.settle(sent).await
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
            Ok(ok) => return Ok(Sent::Landed(ok.ok.seq.0)),
            Err(refused) => refused,
        };
        if refused.error.kind == ErrorKind::ConditionFailed && refused.error.no_mutation {
            return Ok(Sent::Refused);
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
                Some(Ok(ok)) => return Ok(Sent::Landed(ok.ok.seq.0)),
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

    /// Delete every text of `group`, whose mark is at `mark`. Each batch rewrites the mark, only
    /// if it is still at that version, so a clearing that is late never deletes a text pushed
    /// after a restore.
    async fn clear(&self, group: &Group, mark: u64) -> Deleted {
        self.cleared(group, mark).await.unwrap_or_else(|error| {
            // The group is hidden, whatever stops the clearing.
            let kind = match &error {
                PushError::Busy => return Deleted::Hidden,
                PushError::Rdb(refused) => Some(refused.error.kind),
                _ => None,
            };
            tracing::warn!(?kind, "group_clear_stopped");
            Deleted::Hidden
        })
    }

    async fn cleared(&self, group: &Group, mut mark: u64) -> Result<Deleted, PushError> {
        let mut lost = 0;
        while self.again(lost).await {
            let list = || {
                let texts = text_key(group);
                self.user.list(self.space, texts, None, CLEARED_AT_ONCE)
            };
            let page = self.ask(list).await?.ok_or(PushError::Busy)?;
            let page = page.map_err(|refused| self.wrote_nothing(refused))?;
            if page.entries.is_empty() {
                return Ok(Deleted::Cleared);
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
            let puts = vec![put(facts_key(group), deleted_facts(), Some(mark))];
            let clear = || {
                let (puts, deletes, share) = (puts.clone(), deletes.clone(), self.share());
                self.user.txn_with_deletes(self.space, puts, deletes, share)
            };
            let sent = self.ask(clear).await?.ok_or(PushError::Busy)?;
            tracing::debug!(texts, cleared = sent.is_ok(), "group_cleared_batch");
            lost = 1;
            match sent {
                Ok(Some(ok)) => {
                    mark = ok.ok.seq.0;
                    lost = 0;
                    continue;
                }
                Ok(None) => {}
                // Refused because the mark moved, or sent with an unknown outcome.
                Err(refused)
                    if refused.error.kind == ErrorKind::ConditionFailed
                        || (refused.sent.is_some() && !refused.error.no_mutation) => {}
                Err(refused) => return Err(refused.into()),
            }
            match self.facts(group).await? {
                Some(row) if row.is(Record::of_facts) == Record::Deleted => mark = row.version,
                Some(_) => return Ok(Deleted::Restored),
                // The user left, and took the mark along. Texts without facts are never found.
                None => break,
            }
        }
        Ok(Deleted::Hidden)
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

/// Store `documents` in `group` of the user's `space`, all of them or none. A document that is
/// there is replaced. `new_group_tags` count only when the group does not exist yet: they never
/// change the tags of one that does.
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
/// `new_group_tags`; it matches nothing.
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
        let (facts, version) = match space.facts(&group).await? {
            Some(row) => match (row.is(Record::of_facts), row.value) {
                (Record::Live { .. }, Some(facts)) => (facts, row.version),
                (Record::Deleted, _) => return Err(PushError::GroupDeleted),
                _ => return Err(PushError::Unreadable),
            },
            // Alone, so that two first pushes do not both create the group.
            None => match space.create(facts_key(&group), new_facts.clone()).await? {
                Sent::Landed(version) => (new_facts.clone(), version),
                Sent::Refused => {
                    // There was no group, so none of its documents either.
                    seen.get_or_insert_with(|| vec![None; texts.len()]);
                    continue;
                }
            },
        };
        let ids = texts.iter().map(|text| &text.id).collect();
        let stored = space.maybe_stored(&group, ids).await?;
        let mut versions = Vec::with_capacity(texts.len());
        for text in texts {
            if !stored.contains(&text.id) {
                versions.push(None);
                continue;
            }
            let row = space.row(text.id.clone()).await?;
            match row.as_ref().map(|row| row.is(Record::of_text)) {
                Some(Record::Deleted) => return Err(PushError::DocumentDeleted),
                Some(Record::Unreadable) => return Err(PushError::Unreadable),
                Some(Record::Live { .. } | Record::Plain) | None => {}
            }
            versions.push(row.map(|row| row.version));
        }
        // Another writer changed a document of this call: which text is the newer one, only the
        // app knows. Every write of this call so far was refused: a lost answer ends the call.
        if seen.as_ref().is_some_and(|seen| *seen != versions) {
            return Err(PushError::Changed);
        }
        let mut puts = new.clone();
        puts[texts.len()] = put(facts_key(&group), facts, Some(version));
        let sent = space.write(puts).await?;
        let landed = matches!(sent, Sent::Landed(_));
        tracing::debug!(tried, documents = texts.len(), landed, "texts_pushed");
        if landed {
            return Ok(());
        }
        // A push writes its texts with the facts. So a text newer than the facts, both as read
        // above, and facts that moved since: a push of that document came between the two reads.
        if versions.iter().flatten().any(|text| *text > version) {
            return Err(PushError::Changed);
        }
        seen = Some(versions);
    }
    Err(PushError::Busy)
}

/// Hide `group` of the user's `space` from every search, for good, and then delete its texts. A
/// push to it that comes later is refused, also when the group did not exist yet.
///
/// The group is hidden in one step, before a text is deleted. A call on a hidden group goes on with
/// the deleting. It answers by `deadline`: a lost race is tried again until then, and no write is
/// started with less than 100 ms left. So with a shorter `deadline` it is always `Busy`, and
/// **nothing is hidden**.
///
/// # Errors
///
/// [`PushError`], and then the group is not hidden yet; only after `Unsettled` it may be. Once it
/// is hidden, trouble with the deleting is no error: that answers [`Deleted::Hidden`].
pub async fn delete_group(
    user: &ScopedDb,
    space: u64,
    group: Group,
    deadline: Duration,
) -> Result<Deleted, PushError> {
    let space = Space::new("delete_group", user, space, deadline);
    let mut tried = 0;
    while space.again(tried).await {
        tried += 1;
        let sent = match space.facts(&group).await? {
            Some(row) if row.is(Record::of_facts) == Record::Deleted => Sent::Landed(row.version),
            // Also over facts that cannot be read.
            Some(row) => {
                let mark = put(facts_key(&group), deleted_facts(), Some(row.version));
                space.write(vec![mark, marker()]).await?
            }
            None => space.create(facts_key(&group), deleted_facts()).await?,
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
