//! [`WorkspaceIndex`]: one workspace's words, in memory. The only file that names Tantivy types.

use std::collections::BTreeMap;
use std::ops::Bound;

use bytes::Bytes;
use rdb_api::OwnerToken;
use tantivy::collector::{Count, TopDocs};
use tantivy::indexer::LogMergePolicy;
use tantivy::query::{BooleanQuery, Query, TermQuery};
use tantivy::schema::{
    Field, IndexRecordOption, Schema, TextFieldIndexing, TextOptions, Value as _, INDEXED, STORED,
};
use tantivy::tokenizer::{LowerCaser, SimpleTokenizer, TextAnalyzer};
use tantivy::{doc, Index, IndexReader, IndexWriter, ReloadPolicy, TantivyDocument, Term};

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
    /// The text's bytes, or `None` for a value that is not UTF-8 text, which has no words here.
    text_len: Option<usize>,
}

impl Known {
    /// What the document `id` counts for: its text, its id twice (here and in the word index),
    /// and [`PER_DOCUMENT`].
    fn charge(&self, id: &[u8]) -> usize {
        self.text_len.unwrap_or(0) + 2 * id.len() + PER_DOCUMENT
    }
}

/// One stored text to index.
pub(crate) struct Changed {
    /// The document id.
    pub id: Bytes,
    /// The version it was read at.
    pub version: u64,
    /// The text, or `None` when what is stored is not UTF-8 text.
    pub text: Option<String>,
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
    charge: usize,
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
            charge: 0,
            unreadable: 0,
        })
    }

    /// The documents a search can find.
    pub(crate) fn documents(&self) -> usize {
        self.known.len() - self.unreadable
    }

    /// The stored values that are not UTF-8 text.
    pub(crate) fn unreadable(&self) -> usize {
        self.unreadable
    }

    /// Whether it knows nothing at all.
    pub(crate) fn is_empty(&self) -> bool {
        self.known.is_empty()
    }

    /// What its documents count for in [`crate::MAX_OPEN_BYTES`].
    pub(crate) fn charge(&self) -> usize {
        self.charge
    }

    /// The text length of `id` when the index holds it at `version`.
    pub(crate) fn len_at(&self, id: &[u8], version: u64) -> Option<usize> {
        self.known
            .get(id)
            .filter(|known| known.version == version)
            .map(|known| known.text_len.unwrap_or(0))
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
            if let Some(text) = &each.text {
                writer.add_document(doc!(self.id => &each.id[..], self.text => text.as_str()))?;
            }
        }
        writer.commit()?;
        writer.wait_merging_threads()?;
        self.reader.reload()?;
        let dropped = removed.iter().filter(|id| self.forget(id)).count();
        for each in changed {
            self.forget(&each.id);
            let text_len = each.text.map(|text| text.len());
            self.unreadable += usize::from(text_len.is_none());
            let version = each.version;
            let known = Known { version, text_len };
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
        self.unreadable -= usize::from(known.text_len.is_none());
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
            .map(|(score, address)| {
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
            })
            .collect::<Result<_, SearchError>>()?;
        Ok((hits, matched))
    }
}

#[cfg(test)]
mod tests;
