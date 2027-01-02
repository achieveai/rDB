//! [`ScopedDb`]: one tenant scope's view of a [`Db`], for request code that must reach nothing
//! else (#147).
//!
//! A scope is an app and an optional sub-tenant ([`Scope`]); a workspace is a `u64` group in it.
//! The handle writes every object id as `S || group BE || id`, places it by
//! [`scope_affinity`], and derives every request id it sends from the scope, so request code
//! names only its own ids, never a key, an affinity group or a raw request id. No two scopes'
//! `S || group` are prefixes of each other, so no call of one scope reaches a record of
//! another, whichever partition they share. The argument, path by path, is in
//! `docs/rdb/embed.md`, "Scopes, groups, list and delete".
//!
//! What the handle does not stop: a holder of the `Db` itself, or an app over a network link,
//! reaches every scope. rDB's client and peer ports must never be reachable from sandbox or app
//! networks (#154 owes a node-side check). Until it lands, a node refuses a delete and a list
//! from an app link that is not one of its admin apps; the other verbs still reach every scope.

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use rdb_core::contracts::ids::{AffinityId, Generation, RequestId};
use rdb_core::contracts::txn::{TxnRequest, TxnStatus};
use rdb_value::keys::{scope_affinity, scoped_request, Scope};
use rdb_value::Expected;

use super::async_db::{blocking, put_answer, read_answer, reused_answer};
use super::{
    app_request_id, ApiError, AsyncDb, Db, GetOk, Limit, ObjectEntry, ObjectPage,
    PrefixDeleteError, PutError, PutOk, ReadOk, TooLarge, TxnDelete, TxnPut, ValuePage,
    VersionPage, MAX_SCOPED_ID,
};
use crate::host::{Change, Look};

/// The request a [`ScopedDb`] sent, for [`ScopedDb::resend_within`] and [`ScopedDb::status_of`]
/// of the same scope. Only the handle makes one, and nothing in it can be read or changed, so a
/// request built by hand, or taken from another scope or from the `Db`, cannot be sent through
/// a scope.
///
/// A token resends (this compiles, and is the control for the two below):
///
/// ```no_run
/// async fn again(scope: &rdb_api::ScopedDb, sent: rdb_api::ScopedSent) {
///     let _ = scope.resend_within(sent, std::time::Duration::from_secs(1)).await;
/// }
/// ```
///
/// A raw request does not (#147 row k):
///
/// ```compile_fail,E0308
/// async fn again(scope: &rdb_api::ScopedDb, raw: rdb_api::TxnRequest) {
///     let _ = scope.resend_within(raw, std::time::Duration::from_secs(1)).await;
/// }
/// ```
///
/// Nor can a token be built from one:
///
/// ```compile_fail,E0451
/// fn forge(raw: rdb_api::TxnRequest, scope: rdb_api::Scope) -> rdb_api::ScopedSent {
///     rdb_api::ScopedSent { request: Box::new((raw, scope)), group: 0 }
/// }
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScopedSent {
    request: Box<(TxnRequest, Scope)>,
    group: u64,
}

/// A scoped write's answer: the [`PutOk`], whose `sent` is emptied of its keys and values, and
/// the token to resend it with.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScopedOk {
    /// The answer. Its `sent` keeps the identity, and has no conditions or mutations.
    pub ok: PutOk,
    /// The request, for [`ScopedDb::resend_within`] and [`ScopedDb::status_of`].
    pub sent: ScopedSent,
}

/// A refused scoped write, with the token to resend it when one was sent.
#[derive(Debug, Clone)]
pub struct ScopedPutError {
    /// Why.
    pub error: ApiError,
    /// The request, when one was sent, for [`ScopedDb::resend_within`].
    pub sent: Option<ScopedSent>,
}

impl std::fmt::Display for ScopedPutError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.error.fmt(f)
    }
}

impl std::error::Error for ScopedPutError {}

/// One put of [`ScopedDb::txn`]: an id in the transaction's workspace, and its bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScopedWrite {
    /// The object id, inside the scope and workspace.
    pub id: Bytes,
    /// The bytes.
    pub value: Bytes,
    /// Write only if the object is at this version.
    pub if_version: Option<u64>,
}

/// One delete of [`ScopedDb::txn_with_deletes`]: an id in the transaction's workspace.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScopedDelete {
    /// The object id, inside the scope and workspace.
    pub id: Bytes,
    /// Delete only if the object is at this version; as [`TxnDelete::if_version`].
    pub if_version: Option<u64>,
}

/// One tenant scope of a [`Db`], async (#147). Every call takes a workspace `group` and an
/// object `id` inside the scope, and none takes a scope, a key, an affinity group or a raw
/// request id. Made by [`AsyncDb::scoped`]. Cloning is cheap.
///
/// Every object id is at most [`MAX_SCOPED_ID`] bytes, in every scope; a longer one is
/// `TOO_LARGE` ([`Limit::ObjectId`]) with that maximum.
#[derive(Clone)]
pub struct ScopedDb {
    db: Arc<Db>,
    scope: Scope,
    /// Test only: every group of the handle placed on this affinity ([`Self::__with_affinity`]).
    pinned: Option<AffinityId>,
}

impl AsyncDb {
    /// The handle for `scope`. Give request code this, never the `AsyncDb` or the `Db`.
    #[must_use]
    pub fn scoped(&self, scope: Scope) -> ScopedDb {
        ScopedDb {
            db: Arc::clone(self.shared()),
            scope,
            pinned: None,
        }
    }
}

/// The app's own id of an object a scoped list answered; an id that does not start with the
/// scope's `head` is a fault, never an answer.
fn stripped(head: &[u8], id: Bytes) -> Result<Bytes, ApiError> {
    if id.starts_with(head) {
        Ok(id.slice(head.len()..))
    } else {
        Err(ApiError::host(&format!(
            "a scoped list answered id {id:02x?}, outside its scope"
        )))
    }
}

/// The scoped id `S || group || id`, or `TOO_LARGE` for an id over [`MAX_SCOPED_ID`].
fn scoped_id(scope: &Scope, group: u64, id: &[u8]) -> Result<Bytes, ApiError> {
    if id.len() > MAX_SCOPED_ID {
        return Err(ApiError::too_large_refusal(
            TooLarge {
                limit: Limit::ObjectId,
                size: id.len(),
                max: MAX_SCOPED_ID,
            },
            format!(
                "object id {} bytes, over the {MAX_SCOPED_ID}-byte limit of a scoped id; not sent",
                id.len()
            ),
        ));
    }
    let mut out = scope.prefix(group);
    out.extend_from_slice(id);
    Ok(Bytes::from(out))
}

fn refused(error: ApiError) -> ScopedPutError {
    ScopedPutError { error, sent: None }
}

impl ScopedDb {
    /// Test only: a handle of `scope` that places every group on affinity `affinity`, so several
    /// scopes can be forced into one `(tenant, affinity)` and the id prefix is all that tells
    /// them apart, as under a real collision. Misused, it costs placement, never isolation.
    #[doc(hidden)]
    #[must_use]
    pub fn __with_affinity(db: Arc<Db>, scope: Scope, affinity: AffinityId) -> Self {
        Self {
            db,
            scope,
            pinned: Some(affinity),
        }
    }

    /// The scope.
    #[must_use]
    pub const fn scope(&self) -> &Scope {
        &self.scope
    }

    /// Whether `db` made this handle, or shares the `Db` of the one that did. A version read
    /// through one database says nothing about another's.
    #[must_use]
    pub fn is_of(&self, db: &AsyncDb) -> bool {
        Arc::ptr_eq(&self.db, db.shared())
    }

    /// Whether this process's declared node was removed; as [`Db::removed`]. Every call is then
    /// refused `INVALID_ARGUMENT`.
    #[must_use]
    pub fn removed(&self) -> bool {
        self.db.removed()
    }

    /// The affinity group workspace `group` is placed on: [`scope_affinity`].
    #[must_use]
    pub fn affinity(&self, group: u64) -> AffinityId {
        self.pinned
            .unwrap_or_else(|| scope_affinity(&self.scope, group))
    }

    /// The request id the app's request number `n` is sent under in workspace `group`.
    fn request_id(&self, group: u64, n: u64) -> RequestId {
        app_request_id(scoped_request(&self.scope, group, n))
            .expect("a scoped request number has its top bit clear")
    }

    /// `answer` with its request held as a [`ScopedSent`] of this scope and `group`.
    fn sealed(
        &self,
        group: u64,
        answer: Result<PutOk, PutError>,
    ) -> Result<ScopedOk, ScopedPutError> {
        match answer {
            Ok(mut ok) => {
                let request = Box::new(((*ok.sent).clone(), self.scope.clone()));
                ok.sent.conditions.clear();
                ok.sent.mutations.clear();
                Ok(ScopedOk {
                    ok,
                    sent: ScopedSent { request, group },
                })
            }
            Err(PutError { error, request }) => Err(ScopedPutError {
                error,
                sent: request.map(|request| ScopedSent {
                    request: Box::new((*request, self.scope.clone())),
                    group,
                }),
            }),
        }
    }

    fn sealed_change(
        &self,
        group: u64,
        answer: Result<Option<PutOk>, PutError>,
    ) -> Result<Option<ScopedOk>, ScopedPutError> {
        match answer {
            Ok(None) => Ok(None),
            Ok(Some(ok)) => self.sealed(group, Ok(ok)).map(Some),
            Err(error) => self.sealed(group, Err(error)).map(Some),
        }
    }

    /// Put `value` at `id` in workspace `group`; as [`Db::put_in`].
    ///
    /// # Errors
    ///
    /// As [`Db::put_in`], and `TOO_LARGE` for an id over [`MAX_SCOPED_ID`].
    pub async fn put(
        &self,
        group: u64,
        id: Bytes,
        value: Bytes,
        if_version: Option<u64>,
    ) -> Result<ScopedOk, ScopedPutError> {
        let object = scoped_id(&self.scope, group, &id).map_err(refused)?;
        let (db, affinity) = (Arc::clone(&self.db), self.affinity(group));
        let answer =
            put_answer(blocking(move || db.put_in(affinity, &object, &value, if_version)).await);
        self.sealed(group, answer)
    }

    /// Read `id` in workspace `group` as bytes; as [`Db::get_in`].
    ///
    /// # Errors
    ///
    /// As [`Db::get_in`], and `TOO_LARGE` for an id over [`MAX_SCOPED_ID`].
    pub async fn get(&self, group: u64, id: Bytes) -> Result<GetOk, ApiError> {
        let object = scoped_id(&self.scope, group, &id)?;
        let (db, affinity) = (Arc::clone(&self.db), self.affinity(group));
        read_answer(blocking(move || db.get_in(affinity, &object)).await)
    }

    /// Read `look` of `id` in workspace `group`; as [`Db::read_in`]. A [`Look::List`] is
    /// refused: use [`Self::list`]. So are a [`Look::Versions`] and a [`Look::VersionsOf`]: use
    /// [`Self::list_versions`] and [`Self::versions_of`].
    ///
    /// # Errors
    ///
    /// As [`Db::read_in`], `TOO_LARGE` for an id over [`MAX_SCOPED_ID`], and `INVALID_ARGUMENT`
    /// for a list look.
    pub async fn read(&self, group: u64, id: Bytes, look: Look) -> Result<ReadOk, ApiError> {
        if matches!(
            look,
            Look::List { .. }
                | Look::Versions { .. }
                | Look::Values { .. }
                | Look::VersionsOf { .. }
        ) {
            return Err(ApiError::invalid(
                "a scoped read takes no list look; use list, list_versions, list_values or \
                 versions_of",
            ));
        }
        let object = scoped_id(&self.scope, group, &id)?;
        let (db, affinity) = (Arc::clone(&self.db), self.affinity(group));
        read_answer(blocking(move || db.read_in(affinity, &object, look)).await)
    }

    /// Apply `change` to `id` in workspace `group`; as [`Db::write_in`]. [`Change::Delete`]
    /// deletes any kind, one batch a call: call again until `Ok(None)`.
    ///
    /// # Errors
    ///
    /// As [`Db::write_in`], and `TOO_LARGE` for an id over [`MAX_SCOPED_ID`].
    pub async fn write(
        &self,
        group: u64,
        id: Bytes,
        change: Change,
        expect: Option<Expected>,
    ) -> Result<Option<ScopedOk>, ScopedPutError> {
        let object = scoped_id(&self.scope, group, &id).map_err(refused)?;
        let (db, affinity) = (Arc::clone(&self.db), self.affinity(group));
        let answer =
            put_answer(blocking(move || db.write_in(affinity, &object, change, expect)).await);
        self.sealed_change(group, answer)
    }

    /// [`Self::write`] under the app's request number `n`, as [`Db::write_as_in`]: a fresh
    /// compile, so once `n` applied, writing it again meets the dedup rules
    /// (`REQUEST_ID_REUSE`) and writes nothing. To replay the answer, resend its token with
    /// [`Self::resend_within`]; after a crash, ask [`Self::status`] for `n`. Numbers are the
    /// app's own per scope and workspace; two scopes using the same `n` never meet.
    ///
    /// # Errors
    ///
    /// As [`Db::write_as_in`].
    pub async fn write_as(
        &self,
        group: u64,
        n: u64,
        id: Bytes,
        change: Change,
        expect: Option<Expected>,
    ) -> Result<Option<ScopedOk>, ScopedPutError> {
        let object = scoped_id(&self.scope, group, &id).map_err(refused)?;
        let (db, affinity, request) = (
            Arc::clone(&self.db),
            self.affinity(group),
            self.request_id(group, n),
        );
        let answer = reused_answer(
            blocking(move || db.write_as_in(affinity, request, &object, change, expect)).await,
            None,
        );
        self.sealed_change(group, answer)
    }

    /// One transaction of `puts` in workspace `group`; as [`Db::txn`].
    ///
    /// # Errors
    ///
    /// As [`Db::txn`], and `TOO_LARGE` for an id over [`MAX_SCOPED_ID`].
    pub async fn txn(
        &self,
        group: u64,
        puts: Vec<ScopedWrite>,
        deadline: Duration,
    ) -> Result<ScopedOk, ScopedPutError> {
        let objects = self
            .objects(group, puts.iter().map(|put| &put.id))
            .map_err(refused)?;
        let (db, affinity) = (Arc::clone(&self.db), self.affinity(group));
        let answer = put_answer(
            blocking(move || db.txn(&txn_puts(affinity, &objects, &puts), deadline)).await,
        );
        self.sealed(group, answer)
    }

    /// One transaction of `puts` and `deletes` in workspace `group`; as
    /// [`Db::txn_with_deletes`]. `Ok(None)`: no puts, and nothing was there to delete.
    ///
    /// `read_in` is the generation its versions were read in, as the read or the write that gave
    /// them names it. A recovery that loses acknowledged writes gives their versions out again, so
    /// in a later generation the same number may stand for another write. `None`: it does not
    /// matter.
    ///
    /// # Errors
    ///
    /// As [`Db::txn_with_deletes`], and `TOO_LARGE` for an id over [`MAX_SCOPED_ID`].
    /// `GENERATION_CHANGED` with `no_mutation` when another generation than `read_in` rules: read
    /// again. Right after a recovery a read can still name the one before it, until something is
    /// written ([`ReadOk::generation`]): so write something without `read_in` first.
    pub async fn txn_with_deletes(
        &self,
        group: u64,
        read_in: Option<Generation>,
        puts: Vec<ScopedWrite>,
        deletes: Vec<ScopedDelete>,
        deadline: Duration,
    ) -> Result<Option<ScopedOk>, ScopedPutError> {
        let put_objects = self
            .objects(group, puts.iter().map(|put| &put.id))
            .map_err(refused)?;
        let delete_objects = self
            .objects(group, deletes.iter().map(|delete| &delete.id))
            .map_err(refused)?;
        let (db, affinity) = (Arc::clone(&self.db), self.affinity(group));
        let answer = blocking(move || {
            let deletes: Vec<_> = delete_objects
                .iter()
                .zip(&deletes)
                .map(|(object, delete)| TxnDelete {
                    group: affinity,
                    object,
                    if_version: delete.if_version,
                })
                .collect();
            let puts = txn_puts(affinity, &put_objects, &puts);
            db.txn_with_deletes_in(read_in, &puts, &deletes, deadline)
        })
        .await;
        self.sealed_change(group, put_answer(answer))
    }

    /// [`Self::txn`] under the app's request number `n`, as [`Db::txn_as`].
    ///
    /// # Errors
    ///
    /// As [`Db::txn_as`].
    pub async fn txn_as(
        &self,
        group: u64,
        n: u64,
        puts: Vec<ScopedWrite>,
        deadline: Duration,
    ) -> Result<ScopedOk, ScopedPutError> {
        let objects = self
            .objects(group, puts.iter().map(|put| &put.id))
            .map_err(refused)?;
        let (db, affinity, request) = (
            Arc::clone(&self.db),
            self.affinity(group),
            self.request_id(group, n),
        );
        let answer = reused_answer(
            blocking(move || db.txn_as(request, &txn_puts(affinity, &objects, &puts), deadline))
                .await,
            None,
        );
        self.sealed(group, answer)
    }

    fn objects<'a>(
        &self,
        group: u64,
        ids: impl Iterator<Item = &'a Bytes>,
    ) -> Result<Vec<Bytes>, ApiError> {
        ids.map(|id| scoped_id(&self.scope, group, id)).collect()
    }

    /// What became of the app's request `n` in workspace `group`; as [`Db::status_in`], asked
    /// with `generation`.
    ///
    /// # Errors
    ///
    /// As [`Db::status_in`].
    pub async fn status(
        &self,
        group: u64,
        n: u64,
        generation: Option<Generation>,
    ) -> Result<TxnStatus, ApiError> {
        let (db, affinity, request) = (
            Arc::clone(&self.db),
            self.affinity(group),
            self.request_id(group, n),
        );
        read_answer(blocking(move || db.status_in(affinity, request, generation)).await)
    }

    /// What became of a request this scope sent, asked with the generation it was fenced with.
    ///
    /// # Errors
    ///
    /// As [`Db::status_in`]. `INVALID_ARGUMENT`, with nothing asked, for another scope's token.
    pub async fn status_of(&self, sent: &ScopedSent) -> Result<TxnStatus, ApiError> {
        self.own(sent)?;
        let (db, affinity) = (Arc::clone(&self.db), self.affinity(sent.group));
        let (request, _) = sent.request.as_ref();
        let (request, generation) = (request.identity.request, request.expected_generation);
        read_answer(blocking(move || db.status_in(affinity, request, generation)).await)
    }

    fn own(&self, sent: &ScopedSent) -> Result<(), ApiError> {
        let (_, scope) = sent.request.as_ref();
        if scope == &self.scope {
            Ok(())
        } else {
            Err(ApiError::invalid(
                "the request was sent by another scope; a scope resends and asks only its own: \
                 nothing sent",
            ))
        }
    }

    /// Send a request this scope sent again, unchanged, with kernel deadline `deadline`; as
    /// [`Db::resend_within`].
    ///
    /// # Errors
    ///
    /// As [`Db::resend_within`]. `INVALID_ARGUMENT`, with nothing sent, for another scope's
    /// token.
    pub async fn resend_within(
        &self,
        sent: ScopedSent,
        deadline: Duration,
    ) -> Result<ScopedOk, ScopedPutError> {
        self.own(&sent).map_err(refused)?;
        let (db, group) = (Arc::clone(&self.db), sent.group);
        let (request, _) = *sent.request;
        let kept = request.clone();
        let answer = reused_answer(
            blocking(move || db.resend_within(request, deadline)).await,
            Some(kept),
        );
        self.sealed(group, answer)
    }

    /// Up to `limit` objects of workspace `group` whose id starts with `prefix`, after `after`
    /// when given; as [`Db::list_in`], with ids inside the scope. An empty prefix lists the
    /// whole workspace. A workspace is the widest list: rDB keeps no list of a scope's
    /// workspaces.
    ///
    /// # Errors
    ///
    /// As [`Db::list_in`], and `TOO_LARGE` for a `prefix` or `after` over [`MAX_SCOPED_ID`].
    pub async fn list(
        &self,
        group: u64,
        prefix: Bytes,
        after: Option<Bytes>,
        limit: usize,
    ) -> Result<ObjectPage, ApiError> {
        let head = self.scope.prefix(group);
        let prefix = scoped_id(&self.scope, group, &prefix)?;
        let after = after
            .map(|after| scoped_id(&self.scope, group, &after))
            .transpose()?;
        let (db, affinity) = (Arc::clone(&self.db), self.affinity(group));
        let page = read_answer(
            blocking(move || db.list_in(affinity, &prefix, after.as_deref(), limit)).await,
        )?;
        let strip = |id| stripped(&head, id);
        Ok(ObjectPage {
            entries: page
                .entries
                .into_iter()
                .map(|entry| {
                    Ok(ObjectEntry {
                        id: strip(entry.id)?,
                        ..entry
                    })
                })
                .collect::<Result<_, ApiError>>()?,
            next: page.next.map(strip).transpose()?,
            generation: page.generation,
            at: page.at,
        })
    }

    /// The id and version of each object [`Self::list`] lists; as [`Db::list_versions_in`]. The
    /// ids returned are the app's own. **It does not notice a damaged value**; reading that
    /// object still does.
    ///
    /// # Errors
    ///
    /// As [`Db::list_versions_in`], and `TOO_LARGE` for a `prefix` or `after` over
    /// [`MAX_SCOPED_ID`].
    pub async fn list_versions(
        &self,
        group: u64,
        prefix: Bytes,
        after: Option<Bytes>,
        limit: usize,
    ) -> Result<VersionPage, ApiError> {
        let head = self.scope.prefix(group);
        let prefix = scoped_id(&self.scope, group, &prefix)?;
        let after = after
            .map(|after| scoped_id(&self.scope, group, &after))
            .transpose()?;
        let (db, affinity) = (Arc::clone(&self.db), self.affinity(group));
        let page = read_answer(
            blocking(move || db.list_versions_in(affinity, &prefix, after.as_deref(), limit)).await,
        )?;
        Ok(VersionPage {
            entries: page
                .entries
                .into_iter()
                .map(|(id, version)| Ok((stripped(&head, id)?, version)))
                .collect::<Result<_, ApiError>>()?,
            next: page.next.map(|id| stripped(&head, id)).transpose()?,
            ..page
        })
    }

    /// The id, version and value of each object [`Self::list`] lists; as [`Db::list_values_in`].
    /// The ids returned are the app's own. It walks on the blocking pool.
    ///
    /// # Errors
    ///
    /// As [`Self::list_versions`].
    pub async fn list_values(
        &self,
        group: u64,
        prefix: Bytes,
        after: Option<Bytes>,
        limit: usize,
    ) -> Result<ValuePage, ApiError> {
        let head = self.scope.prefix(group);
        let prefix = scoped_id(&self.scope, group, &prefix)?;
        let after = after
            .map(|after| scoped_id(&self.scope, group, &after))
            .transpose()?;
        let (db, affinity) = (Arc::clone(&self.db), self.affinity(group));
        let page = read_answer(
            blocking(move || db.list_values_in(affinity, &prefix, after.as_deref(), limit)).await,
        )?;
        Ok(ValuePage {
            entries: page
                .entries
                .into_iter()
                .map(|(id, version, value)| Ok((stripped(&head, id)?, version, value)))
                .collect::<Result<_, ApiError>>()?,
            next: page.next.map(|id| stripped(&head, id)).transpose()?,
            ..page
        })
    }

    /// The version of each of `ids` in workspace `group`, from one view and in their order; as
    /// [`Db::versions_of_in`].
    ///
    /// # Errors
    ///
    /// As [`Db::versions_of_in`], and `TOO_LARGE` for an id over [`MAX_SCOPED_ID`].
    pub async fn versions_of(
        &self,
        group: u64,
        ids: &[Bytes],
    ) -> Result<Vec<Option<u64>>, ApiError> {
        let ids = self.objects(group, ids.iter())?;
        let (db, affinity) = (Arc::clone(&self.db), self.affinity(group));
        read_answer(blocking(move || db.versions_of_in(affinity, ids)).await)
    }

    /// Delete every object of workspace `group` whose id starts with `prefix`; as
    /// [`Db::delete_prefix_in`]. An empty prefix empties the workspace. Not atomic: run it again
    /// after an error.
    ///
    /// # Errors
    ///
    /// As [`Db::delete_prefix_in`], and `TOO_LARGE` for a `prefix` over [`MAX_SCOPED_ID`].
    pub async fn delete_prefix(
        &self,
        group: u64,
        prefix: Bytes,
        deadline: Duration,
    ) -> Result<u64, PrefixDeleteError> {
        let prefix = scoped_id(&self.scope, group, &prefix).map_err(|error| PrefixDeleteError {
            deleted: 0,
            error: PutError {
                error,
                request: None,
            },
        })?;
        let (db, affinity) = (Arc::clone(&self.db), self.affinity(group));
        blocking(move || db.delete_prefix_in(affinity, &prefix, deadline))
            .await
            .unwrap_or_else(|detail| {
                Err(PrefixDeleteError {
                    deleted: 0,
                    error: PutError {
                        error: ApiError::host(&detail),
                        request: None,
                    },
                })
            })
    }
}

/// `puts` as the [`TxnPut`]s [`Db::txn`] takes, under their scoped ids.
fn txn_puts<'a>(
    affinity: AffinityId,
    objects: &'a [Bytes],
    puts: &'a [ScopedWrite],
) -> Vec<TxnPut<'a>> {
    objects
        .iter()
        .zip(puts)
        .map(|(object, put)| TxnPut {
            group: affinity,
            object,
            value: &put.value,
            if_version: put.if_version,
        })
        .collect()
}
