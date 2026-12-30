//! [`WorkspaceIndex`]: one workspace's words, in memory. The only file that names Tantivy types.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;

use bytes::Bytes;
use rdb_api::OwnerToken;
use tantivy::collector::{Count, TopDocs};
use tantivy::indexer::LogMergePolicy;
use tantivy::postings::Postings as _;
use tantivy::query::{BooleanQuery, Query, TermQuery};
use tantivy::schema::{
    Field, IndexRecordOption, Schema, TextFieldIndexing, TextOptions, Value as _, INDEXED, STORED,
};
use tantivy::tokenizer::{LowerCaser, SimpleTokenizer, TextAnalyzer};
use tantivy::{
    doc, DocAddress, DocSet as _, Index, IndexReader, IndexWriter, ReloadPolicy, Searcher,
    TantivyDocument, Term, TERMINATED,
};

use crate::stored::{group_of, Group};
use crate::{Hit, SearchError};

/// The name [`analyzer`] is registered under.
const ANALYZER: &str = "words";
/// The memory one writer may use before it flushes: Tantivy's minimum.
const WRITER_BYTES: usize = 15_000_000;
/// Segments of at most this many documents count as one size. An edit leaves a segment of one
/// document, and eight of one size are merged, so most merges read at most 800 documents.
/// Tantivy's 10,000 is a whole workspace: every eighth edit would rewrite it.
const SMALL_SEGMENT: u32 = 100;
/// A segment with more of its documents than this deleted is rewritten without them. Until then
/// a deleted text matches nothing, and its words stay in memory.
const MAX_DELETED: f32 = 0.3;

/// What a document counts for besides its text and its id twice. 10,000 texts of 5 bytes under
/// 9-byte ids held 1.7 MB, and 2.1 MB while they were edited: up to 190 bytes each. Texts of six
/// words in a workspace of 300 needed 256.
const PER_DOCUMENT: usize = 256;

/// The words of a message a recall looks for: the rarest ones some document holds.
const RECALL_WORDS: usize = 12;
/// The part of those words' weight a recalled document holds at least.
const RECALL_FLOOR: f32 = 0.3;
/// A message of at most this many different words, known or not, may recall a document by one of
/// them. A longer one needs two.
const SHORT_MESSAGE: usize = 3;
/// BM25's usual constants: how soon more of one word stops counting, and how much a long text
/// counts against it.
const K1: f32 = 1.2;
const B: f32 = 0.75;

/// The position of the last finished catch-up: the view's generation and sequence.
pub(crate) type Position = (rdb_api::Generation, rdb_api::Seq);

/// Split at anything that is not a letter or a digit; lower case. The same for text and query.
fn analyzer() -> TextAnalyzer {
    TextAnalyzer::builder(SimpleTokenizer::default())
        .filter(LowerCaser)
        .build()
}

fn merge_policy() -> Box<LogMergePolicy> {
    let mut policy = LogMergePolicy::default();
    policy.set_min_layer_size(SMALL_SEGMENT);
    policy.set_del_docs_ratio_before_merge(MAX_DELETED);
    Box::new(policy)
}

/// The words of `query`, as the index holds them.
pub(crate) fn words(query: &str) -> Vec<String> {
    let mut words = Vec::new();
    analyzer()
        .token_stream(query)
        .process(&mut |token| words.push(token.text.clone()));
    words
}

impl From<tantivy::TantivyError> for SearchError {
    fn from(error: tantivy::TantivyError) -> Self {
        Self::Index(error.to_string())
    }
}

/// One stored text the index has read.
#[derive(Debug, Clone, Copy)]
struct Known {
    version: u64,
    /// With the text's length in bytes.
    found: Found<usize>,
}

/// What a stored text is to a search. `T`: the text itself, or its length.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Found<T> {
    /// A text of a live group.
    Text(T),
    /// A mark in a text's place.
    Mark,
    /// Read, and broken or of an unknown form.
    Unreadable,
    /// Not read, because its group is deleted.
    GroupDeleted,
    /// Not read, because its group has no facts, or none that can be read.
    NoFacts,
}

impl Found<String> {
    fn measured(&self) -> Found<usize> {
        match self {
            Self::Text(text) => Found::Text(text.len()),
            Self::Mark => Found::Mark,
            Self::Unreadable => Found::Unreadable,
            Self::GroupDeleted => Found::GroupDeleted,
            Self::NoFacts => Found::NoFacts,
        }
    }
}

impl Found<usize> {
    /// The text's length; 0 for what has no words here.
    fn len(self) -> usize {
        match self {
            Self::Text(len) => len,
            _ => 0,
        }
    }

    fn is_text(self) -> bool {
        matches!(self, Self::Text(_))
    }

    /// Whether it counts as unreadable: something is stored that a search cannot return, and
    /// nobody removed it.
    fn unreadable(self) -> bool {
        matches!(self, Self::Unreadable | Self::NoFacts)
    }
}

/// What the stored facts say of a group.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum GroupState {
    Live,
    Deleted,
    Unreadable,
}

impl Known {
    /// What the document `id` counts for: its text, its id twice (here and in the word index),
    /// and [`PER_DOCUMENT`].
    fn charge(&self, id: &[u8]) -> usize {
        self.found.len() + 2 * id.len() + PER_DOCUMENT
    }
}

/// One stored text to index.
pub(crate) struct Changed {
    /// The document id.
    pub id: Bytes,
    /// The version it was read at.
    pub version: u64,
    /// What it is.
    pub found: Found<String>,
}

/// The documents a message recalls, best first. Each id is read only when it is asked for.
pub(crate) struct Recall {
    searcher: Searcher,
    found: std::vec::IntoIter<(f32, DocAddress)>,
}

/// One workspace's index, and what it holds of each document.
pub(crate) struct WorkspaceIndex {
    /// The owner token it was built under. A version says which text it is only under one token.
    pub token: OwnerToken,
    /// Where the partition was when the last finished catch-up began.
    pub caught_up: Option<Position>,
    index: Index,
    reader: IndexReader,
    id: Field,
    text: Field,
    known: BTreeMap<Bytes, Known>,
    /// Each group with stored facts, at the version they were read.
    groups: BTreeMap<Group, (u64, GroupState)>,
    charge: usize,
    texts: usize,
    unreadable: usize,
}

impl WorkspaceIndex {
    /// An empty index for texts read under `token`.
    pub(crate) fn new(token: OwnerToken) -> Result<Self, SearchError> {
        let mut schema = Schema::builder();
        let id = schema.add_bytes_field("id", INDEXED | STORED);
        let text = schema.add_text_field(
            "text",
            TextOptions::default().set_indexing_options(
                TextFieldIndexing::default()
                    .set_tokenizer(ANALYZER)
                    .set_index_option(IndexRecordOption::WithFreqs),
            ),
        );
        let index = Index::create_in_ram(schema.build());
        index.tokenizers().register(ANALYZER, analyzer());
        let reader = index
            .reader_builder()
            .reload_policy(ReloadPolicy::Manual)
            .try_into()?;
        Ok(Self {
            token,
            caught_up: None,
            index,
            reader,
            id,
            text,
            known: BTreeMap::new(),
            groups: BTreeMap::new(),
            charge: 0,
            texts: 0,
            unreadable: 0,
        })
    }

    /// The documents a search can find.
    pub(crate) fn documents(&self) -> usize {
        self.texts
    }

    /// The stored texts that nobody removed and no search can return.
    pub(crate) fn unreadable(&self) -> usize {
        self.unreadable
    }

    /// Whether it knows nothing at all.
    pub(crate) fn is_empty(&self) -> bool {
        self.known.is_empty() && self.groups.is_empty()
    }

    /// What its documents count for in [`crate::MAX_OPEN_BYTES`].
    pub(crate) fn charge(&self) -> usize {
        self.charge
    }

    /// The text length of `id` when the index holds it at `version`, read or left unread as its
    /// group's facts now say.
    pub(crate) fn len_at(&self, id: &[u8], version: u64) -> Option<usize> {
        let unread = self.unread(id);
        self.known
            .get(id)
            .filter(|known| known.version == version)
            .filter(|known| match unread {
                Some(found) => known.found == found,
                None => !matches!(known.found, Found::GroupDeleted | Found::NoFacts),
            })
            .map(|known| known.found.len())
    }

    /// What the text of `id` is without reading it, when its group is not a live one.
    pub(crate) fn unread<T>(&self, id: &[u8]) -> Option<Found<T>> {
        let group = group_of(id).and_then(|group| self.groups.get(&group));
        match group.map(|(_, state)| state) {
            Some(GroupState::Live) => None,
            Some(GroupState::Deleted) => Some(Found::GroupDeleted),
            Some(GroupState::Unreadable) | None => Some(Found::NoFacts),
        }
    }

    /// Whether it holds the facts of `group` at `version`.
    pub(crate) fn has_facts(&self, group: &Group, version: u64) -> bool {
        self.groups.get(group).is_some_and(|(at, _)| *at == version)
    }

    /// Take what the stored facts of `group` say at `version`.
    pub(crate) fn set_facts(&mut self, group: Group, version: u64, state: GroupState) {
        self.groups.insert(group, (version, state));
    }

    /// Forget each group that is not in `stored`.
    pub(crate) fn keep_groups(&mut self, stored: &BTreeSet<Group>) {
        self.groups.retain(|group, _| stored.contains(group));
    }

    /// The ids it holds after `after`, through `last` when given, else to the end.
    pub(crate) fn ids_between<'a>(
        &'a self,
        after: Option<&'a Bytes>,
        last: Option<&'a Bytes>,
    ) -> impl Iterator<Item = &'a Bytes> {
        let range: (Bound<&Bytes>, Bound<&Bytes>) = (
            after.map_or(Bound::Unbounded, Bound::Excluded),
            last.map_or(Bound::Unbounded, Bound::Included),
        );
        self.known.range::<Bytes, _>(range).map(|(id, _)| id)
    }

    /// Drop `removed` and replace `changed`, in one commit. How many of `removed` it held.
    ///
    /// An error leaves the words and [`Self::documents`] apart: drop the index.
    pub(crate) fn apply(
        &mut self,
        removed: &[Bytes],
        changed: Vec<Changed>,
    ) -> Result<usize, SearchError> {
        let mut writer: IndexWriter = self.index.writer_with_num_threads(1, WRITER_BYTES)?;
        writer.set_merge_policy(merge_policy());
        for id in removed.iter().chain(changed.iter().map(|each| &each.id)) {
            writer.delete_term(Term::from_field_bytes(self.id, id));
        }
        for each in &changed {
            if let Found::Text(text) = &each.found {
                writer.add_document(doc!(self.id => &each.id[..], self.text => text.as_str()))?;
            }
        }
        writer.commit()?;
        writer.wait_merging_threads()?;
        self.reader.reload()?;
        let dropped = removed.iter().filter(|id| self.forget(id)).count();
        for each in changed {
            self.forget(&each.id);
            let known = Known {
                version: each.version,
                found: each.found.measured(),
            };
            self.texts += usize::from(known.found.is_text());
            self.unreadable += usize::from(known.found.unreadable());
            self.charge += known.charge(&each.id);
            self.known.insert(each.id, known);
        }
        Ok(dropped)
    }

    /// Take `id` out of what is known. Whether it was there.
    fn forget(&mut self, id: &Bytes) -> bool {
        let Some(known) = self.known.remove(id) else {
            return false;
        };
        self.charge -= known.charge(id);
        self.texts -= usize::from(known.found.is_text());
        self.unreadable -= usize::from(known.found.unreadable());
        true
    }

    /// The best `limit` documents that hold every one of `words`, best first, and how many hold
    /// them all.
    pub(crate) fn search(
        &self,
        words: &[String],
        limit: usize,
    ) -> Result<(Vec<Hit>, usize), SearchError> {
        let terms = words
            .iter()
            .map(|word| {
                let term = Term::from_field_text(self.text, word);
                Box::new(TermQuery::new(term, IndexRecordOption::WithFreqs)) as Box<dyn Query>
            })
            .collect();
        let searcher = self.reader.searcher();
        let (top, matched) = searcher.search(
            &BooleanQuery::intersection(terms),
            &(TopDocs::with_limit(limit).order_by_score(), Count),
        )?;
        let hits = top
            .into_iter()
            .map(|(score, address)| self.hit(&searcher, score, address))
            .collect::<Result<_, SearchError>>()?;
        Ok((hits, matched))
    }

    fn hit(
        &self,
        searcher: &Searcher,
        score: f32,
        address: DocAddress,
    ) -> Result<Hit, SearchError> {
        let found: TantivyDocument = searcher.doc(address)?;
        let id = found
            .get_first(self.id)
            .and_then(|value| value.as_bytes())
            .map(Bytes::copy_from_slice);
        let (id, known) = id
            .and_then(|id| self.known.get(&id).map(|known| (id, known)))
            .ok_or_else(|| {
                SearchError::Index("a hit names a document it does not know".to_owned())
            })?;
        Ok(Hit {
            id,
            version: known.version,
            score,
        })
    }

    /// The documents that `message`, the words of one message, recalls. Any of its words may
    /// match. A word no living document holds has no weight and takes no place; of the others the
    /// [`RECALL_WORDS`] rarest count. A document must hold [`RECALL_FLOOR`] of their weight, and
    /// two of them unless the message is a [`SHORT_MESSAGE`].
    pub(crate) fn recall(&self, message: Vec<String>) -> Result<Recall, SearchError> {
        let message: BTreeSet<_> = message.into_iter().collect();
        let least = if message.len() <= SHORT_MESSAGE { 1 } else { 2 };
        let searcher = self.reader.searcher();
        let segments = searcher.segment_readers();
        let inverted = segments
            .iter()
            .map(|segment| segment.inverted_index(self.text))
            .collect::<tantivy::Result<Vec<_>>>()?;

        // Rarest first. This count still has deleted documents in it, so it only orders them.
        let mut rarest = Vec::new();
        for word in message {
            let term = Term::from_field_text(self.text, &word);
            let documents = searcher.doc_freq(&term)?;
            if documents > 0 {
                rarest.push((documents, term));
            }
        }
        rarest.sort();

        let norms = segments
            .iter()
            .map(|segment| segment.get_fieldnorms_reader(self.text))
            .collect::<tantivy::Result<Vec<_>>>()?;
        let total = searcher.num_docs() as f32;
        // Per segment, per document: how many of the words it holds, their weight, its score.
        let mut held: Vec<Vec<(u8, f32, f32)>> = segments
            .iter()
            .map(|segment| vec![(0, 0.0, 0.0); segment.max_doc() as usize])
            .collect();
        let (mut words, mut all) = (0, 0.0);
        for (_, term) in rarest {
            if words == RECALL_WORDS {
                break;
            }
            let mut living = Vec::new();
            for (at, segment) in segments.iter().enumerate() {
                let postings = inverted[at].read_postings(&term, IndexRecordOption::WithFreqs);
                let Some(mut postings) = postings.map_err(tantivy::TantivyError::from)? else {
                    continue;
                };
                let alive = segment.alive_bitset();
                while postings.doc() != TERMINATED {
                    let doc = postings.doc();
                    if alive.is_none_or(|alive| alive.is_alive(doc)) {
                        living.push((at, doc, postings.term_freq() as f32));
                    }
                    postings.advance();
                }
            }
            if living.is_empty() {
                continue;
            }
            words += 1;
            let documents = living.len() as f32;
            let weight = (1.0 + (total - documents + 0.5) / (documents + 0.5)).ln();
            all += weight;
            for (at, doc, times) in living {
                let mean = inverted[at].total_num_tokens() as f32 / segments[at].max_doc() as f32;
                let length = norms[at].fieldnorm(doc) as f32;
                let (count, held, score) = &mut held[at][doc as usize];
                *count += 1;
                *held += weight;
                *score +=
                    weight * times * (K1 + 1.0) / (times + K1 * (1.0 - B + B * length / mean));
            }
        }

        let mut found = Vec::new();
        for (segment, documents) in (0..).zip(held) {
            for (doc, (count, held, score)) in (0..).zip(documents) {
                if count >= least && held >= RECALL_FLOOR * all {
                    found.push((score, DocAddress::new(segment, doc)));
                }
            }
        }
        found.sort_by(|(a, at_a), (b, at_b)| b.total_cmp(a).then(at_a.cmp(at_b)));
        Ok(Recall {
            searcher,
            found: found.into_iter(),
        })
    }

    /// The next best document of `recall`, which this index made and has not changed since.
    pub(crate) fn next_of(&self, recall: &mut Recall) -> Option<Result<Hit, SearchError>> {
        let (score, address) = recall.found.next()?;
        Some(self.hit(&recall.searcher, score, address))
    }
}

#[cfg(test)]
mod tests;
