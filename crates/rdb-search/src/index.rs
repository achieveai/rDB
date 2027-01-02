//! [`WorkspaceIndex`]: one workspace's words, in memory. The only file that names Tantivy types.

use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::ops::Bound;
use std::sync::Arc;

use bytes::Bytes;
use rdb_api::OwnerToken;
use tantivy::columnar::Column;
use tantivy::indexer::LogMergePolicy;
use tantivy::postings::{Postings as _, SegmentPostings, TermInfo};
use tantivy::query::FuzzyTermQuery;
use tantivy::schema::{
    Field, IndexRecordOption, Schema, TextFieldIndexing, TextOptions, Value as _, FAST, INDEXED,
    STORED,
};
use tantivy::tokenizer::{
    AsciiFoldingFilter, Language, LowerCaser, RawTokenizer, SimpleTokenizer, Stemmer, TextAnalyzer,
};
use tantivy::{
    doc, DocAddress, DocId, DocSet as _, Index, IndexReader, IndexWriter, InvertedIndexReader,
    ReloadPolicy, Searcher, SegmentReader, TantivyDocument, Term, TERMINATED,
};

use crate::common::{begins_common, is_common, is_in, ASKING, SUBJECTS};
use crate::stored::{group_of, Group};
use crate::{Filter, Fit, Hit, SearchError};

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

/// The words of a message a recall looks for: the rarest ones some document holds. Common words, such
/// as `please` and `the`, are none.
const RECALL_WORDS: usize = 12;
/// The part of those words' weight a recalled document holds at least.
const RECALL_FLOOR: f32 = 0.3;
/// A message of at most this many different words, known or not, may recall a document by one of
/// them. A longer one needs two. Common words do not count.
const SHORT_MESSAGE: usize = 3;
/// How long until a document has lost half of what it gets for being new, in milliseconds: 30 days.
const HALF_LIFE: f64 = 30.0 * 24.0 * 60.0 * 60.0 * 1_000.0;
/// BM25's usual constants: how soon more of one word stops counting, and how much a long text
/// counts against it.
const K1: f32 = 1.2;
const B: f32 = 0.75;
/// What a word counts that a text holds with another ending than the message. The word as typed is
/// the better evidence.
const OTHER_ENDING: f32 = 0.5;

/// What a stored word counts that the typed one may be a misspelling of, and so each of its forms.
const GUESSED: f32 = 0.5;
/// The most words of one question that are taken for misspelled, and the most stored words tried
/// for each. With more words that count, those that are stored are taken as typed.
const GUESSED_WORDS: usize = 4;
const CLOSE_WORDS: usize = 20;
/// How many letters a word has at least that is taken for misspelled: a shorter one is close to too
/// many others.
const MISSPELLED: usize = 4;
/// And how many bytes at most. The memory for one try grows with their square: 120 bytes of
/// Chinese, 40 letters, took 79 MB.
const MISSPELLED_BYTES: usize = 40;
/// From this many letters on, two mistakes are forgiven when no stored word is one away.
const TWO_MISTAKES: usize = 8;
/// What a stored word counts that the last typed word, not finished yet, is only the beginning of.
const ONLY_BEGINS: f32 = 0.25;
/// How many letters an unfinished word has at least that is looked for: every second text has a
/// word that begins with the usual two.
const UNFINISHED: usize = 3;
/// From this many letters on, a guess alone makes a document [`Fit::Weak`]: `boil` finds `oil`.
const WEAK_GUESS: usize = 6;

/// Split at anything that is not a letter or a digit; without accents, lower case. In this order, or
/// `İ` keeps a loose dot. The same for text and query.
fn analyzer() -> TextAnalyzer {
    TextAnalyzer::builder(SimpleTokenizer::default())
        .filter(AsciiFoldingFilter)
        .filter(LowerCaser)
        .build()
}

/// Cuts the ending off an English word, in lower case.
struct Endings(TextAnalyzer);

impl Endings {
    fn new() -> Self {
        let stemmer = Stemmer::new(Language::English);
        Self(
            TextAnalyzer::builder(RawTokenizer::default())
                .filter(stemmer)
                .build(),
        )
    }

    fn cut(&mut self, word: &str) -> String {
        let mut words = self.0.token_stream(word);
        words
            .next()
            .map_or_else(String::new, |word| word.text.clone())
    }
}

/// A word of a message or of a typed question.
pub(crate) struct Word {
    /// As the index holds it, in lower case and without accents.
    text: String,
    /// It is written as a name inside a sentence: a capital, then a small letter. So `Will` and `Go`
    /// can be one, and `I`, `OK` and the first word of a sentence are none.
    name: bool,
    /// Somebody still types it, so it may be only the beginning of the word they mean.
    unfinished: bool,
}

impl Word {
    /// Whether it tells what a message is about.
    fn tells(&self) -> bool {
        self.name || !is_common(&self.text)
    }

    /// Whether it, unfinished, says too little to look for: it is short, or can still become a
    /// common word, which would not count either.
    fn waits(&self) -> bool {
        self.text.chars().count() < UNFINISHED || (!self.name && begins_common(&self.text))
    }
}

/// After one of these a word is the first of a sentence, or of a text that is quoted.
const FIRST_AFTER: [char; 11] = ['.', '!', '?', ':', '\n', '…', '"', '“', '„', '(', '['];

/// The words of `message`, in order.
pub(crate) fn words_of(message: &str) -> Vec<Word> {
    let mut words = Vec::new();
    let mut end = 0;
    analyzer().token_stream(message).process(&mut |token| {
        let between = &message[end..token.offset_from];
        let first = words.is_empty() || between.contains(FIRST_AFTER);
        let mut letters = message[token.offset_from..token.offset_to].chars();
        let capital = letters.next().is_some_and(char::is_uppercase);
        let name = !first && capital && letters.next().is_some_and(char::is_lowercase);
        end = token.offset_to;
        words.push(Word {
            text: token.text.clone(),
            name,
            unfinished: false,
        });
    });
    words
}

/// As [`words_of`], of somebody who still types `words`. The last word is unfinished until
/// something follows it. But one or two letters alone are a word as typed, for nothing else is.
pub(crate) fn words_so_far(words: &str) -> Vec<Word> {
    let mut so_far = words_of(words);
    let alone = so_far.len() == 1;
    if let Some(last) = so_far.last_mut() {
        let open = words.ends_with(char::is_alphanumeric);
        last.unfinished = open && !(alone && last.text.chars().count() < UNFINISHED);
    }
    so_far
}

/// The words of a message that have one stem. An empty stem: one word that counts only as typed.
struct Telling {
    stem: String,
    words: BTreeSet<String>,
    /// The stored words it may be a misspelling of.
    close: Vec<Telling>,
    /// It is not finished yet.
    unfinished: Option<Unfinished>,
}

/// Which stored words an unfinished word may **not** become, though they begin so.
struct Unfinished {
    /// Those with the stem of another word of the query: a stored word stands for one typed word.
    others: Vec<String>,
    /// The common ones.
    no_common: bool,
}

impl Telling {
    /// `words`, each only once, whatever its ending.
    fn of<'a>(words: impl Iterator<Item = &'a Word>, endings: &mut Endings) -> Vec<Self> {
        let mut telling = BTreeMap::<_, BTreeSet<_>>::new();
        for word in words {
            let forms = telling.entry(endings.cut(&word.text)).or_default();
            forms.insert(word.text.clone());
        }
        let telling = telling.into_iter();
        let telling = telling.map(|(stem, words)| Self {
            stem,
            words,
            close: Vec::new(),
            unfinished: None,
        });
        telling.collect()
    }

    /// `words`, each only once, and only as typed.
    fn as_typed<'a>(words: impl Iterator<Item = &'a Word>) -> Vec<Self> {
        let words: BTreeSet<_> = words.map(|word| word.text.clone()).collect();
        let typed = words.into_iter().map(|word| Self {
            stem: String::new(),
            words: BTreeSet::from([word]),
            close: Vec::new(),
            unfinished: None,
        });
        typed.collect()
    }

    /// What every other form of the word begins with: the stem. Its last letter can differ when it
    /// is one of `eily`, as in `hope` and `hoping`, `tri` and `try`, `capabl` and `capability`,
    /// `sky` and `skies`; of 57,769 words of English manuals no other one did. None: only the words
    /// themselves count. So it is for a word with a digit, and for a stem of one letter: hardly a
    /// word has such a stem, and a user's ids would be read by the thousand.
    fn beginning(&self) -> Option<&str> {
        let plain = !self.stem.contains(|c: char| c.is_ascii_digit());
        let cut = self.stem.strip_suffix(['e', 'i', 'l', 'y']);
        let cut = cut.filter(|cut| cut.chars().count() >= 2);
        let beginning = cut.unwrap_or(&self.stem);
        (plain && beginning.chars().count() >= 2).then_some(beginning)
    }

    /// The word as typed, when it is not finished.
    fn typed_so_far(&self) -> Option<&String> {
        self.unfinished.as_ref().and(self.words.first())
    }

    /// The word as typed, when it may be misspelled: not when it has a digit, and not a common one,
    /// nor one that is not finished.
    fn misspelled(&self) -> Option<&String> {
        if self.unfinished.is_some() {
            return None;
        }
        self.words.iter().find(|word| {
            let digit = word.contains(char::is_numeric);
            let length = word.chars().count() >= MISSPELLED && word.len() <= MISSPELLED_BYTES;
            length && !digit && !is_common(word)
        })
    }
}

fn merge_policy() -> Box<LogMergePolicy> {
    let mut policy = LogMergePolicy::default();
    policy.set_min_layer_size(SMALL_SEGMENT);
    policy.set_del_docs_ratio_before_merge(MAX_DELETED);
    Box::new(policy)
}

impl From<tantivy::TantivyError> for SearchError {
    fn from(error: tantivy::TantivyError) -> Self {
        Self::Index(error.to_string())
    }
}

/// One stored text the index has read.
#[derive(Debug, Clone)]
struct Known {
    version: u64,
    /// With the text's length in bytes.
    found: Found<usize>,
    /// The tags of its group that it was indexed with. `None`: its group was not live.
    group_tags: Option<Arc<[Bytes]>>,
}

/// A text, and what a filter asks of it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Text {
    pub text: String,
    /// When it happened, in milliseconds since 1970.
    pub when: Option<i64>,
    /// Its own tags. Those of its group are in the group's facts.
    pub tags: Vec<Bytes>,
}

impl Text {
    /// The bytes it counts for.
    pub(crate) fn len(&self) -> usize {
        self.text.len() + self.tags.iter().map(Bytes::len).sum::<usize>()
    }
}

/// What a stored text is to a search. `T`: the text itself, or its length.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Found<T> {
    /// A text of a live group. Its length has that of its tags in it.
    Text(T),
    /// A mark in a text's place.
    Mark,
    /// Read, and broken or of an unknown form.
    Unreadable,
    /// Not read, because its group has no facts, or none that can be read.
    NoFacts,
}

impl Found<Text> {
    fn measured(&self) -> Found<usize> {
        match self {
            Self::Text(text) => Found::Text(text.len()),
            Self::Mark => Found::Mark,
            Self::Unreadable => Found::Unreadable,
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
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum GroupState {
    /// With its tags. Each text of the group has them too.
    Live(Arc<[Bytes]>),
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
    pub found: Found<Text>,
}

/// The fields of one document in the word index.
#[derive(Clone, Copy)]
struct Fields {
    id: Field,
    version: Field,
    text: Field,
    /// When it happened. Only of a text that has a date.
    when: Field,
    /// Its tags and those of its group.
    tags: Field,
}

/// The name of [`Fields::when`].
const WHEN: &str = "when";

/// One workspace's index, and what it holds of each document.
pub(crate) struct WorkspaceIndex {
    /// The owner token it was built under. A version says which text it is only under one token.
    pub token: OwnerToken,
    /// Why the workspace was last refused as too large, and where its marker was.
    pub refused: Option<(Option<u64>, SearchError)>,
    index: Index,
    reader: IndexReader,
    fields: Fields,
    known: BTreeMap<Bytes, Known>,
    /// Each group with stored facts, at the version they were read.
    groups: BTreeMap<Group, (u64, GroupState)>,
    /// The groups whose facts moved, until a catch-up has looked at their texts.
    moved: BTreeSet<Group>,
    /// The bytes of all texts.
    text_bytes: usize,
    charge: usize,
    texts: usize,
    unreadable: usize,
}

/// What a search reads: the index as one finished catch-up left it. Nothing changes it, so a
/// search and the next catch-up do not wait for each other.
pub(crate) struct View {
    /// As [`WorkspaceIndex::token`].
    pub token: OwnerToken,
    /// The version of the space's marker, read before that catch-up began. `None`: there was none.
    pub marker: Option<u64>,
    /// Whether that catch-up read from a recovery read-only copy.
    pub recovery_mode: bool,
    /// The documents a search can find.
    pub documents: usize,
    /// The stored texts that nobody removed and no search can return.
    pub unreadable: usize,
    /// As [`WorkspaceIndex::groups`].
    groups: BTreeMap<Group, (u64, GroupState)>,
    searcher: Searcher,
    fields: Fields,
}

/// A document to look at once more: its place among all that were found, its group, and the hit.
pub(crate) type Candidate<F> = (usize, Group, Hit, F);

/// The documents a search found, best first, each with its score and `F`, what else the search says
/// of it. Each id is read only when it is asked for.
pub(crate) struct Ranking<F> {
    view: Arc<View>,
    found: std::vec::IntoIter<(f32, DocAddress, F)>,
    /// How many were read from the index, each once: taken from `found`.
    pub read: usize,
    /// Those of them that were not handed out yet, of each group that is not settled.
    waiting: BTreeMap<Group, VecDeque<Candidate<F>>>,
    /// The groups that have their hit, or are no longer there.
    settled: BTreeSet<Group>,
}

/// What a typed search found.
pub(crate) struct Typed {
    pub ranking: Ranking<Fit>,
    /// The documents in `ranking`.
    pub matched: usize,
    /// Their groups.
    pub groups: usize,
    /// As [`crate::Answer::guesses_cut`].
    pub guesses_cut: bool,
}

/// How a document fits a query, its score, and where it is.
type Fitting = (Fit, f32, DocAddress);

/// How the documents hold some words.
struct Tally {
    /// How many of the words any document holds, and what these weigh.
    words: usize,
    weight: f32,
    /// How many documents hold each of the words.
    holding: Vec<usize>,
    /// Per segment, per document: how many of the words it holds, their weight, its score. A guess
    /// for a word under [`WEAK_GUESS`] has no weight here.
    held: Vec<Vec<(u16, f32, f32)>>,
}

impl Tally {
    /// Whether a document holds all the words.
    fn full(&self) -> bool {
        let mut documents = self.documents();
        documents.any(|(_, count, ..)| usize::from(count) == self.holding.len())
    }

    /// Each document, how many of the words it holds, their weight, and its score.
    fn documents(&self) -> impl Iterator<Item = (DocAddress, u16, f32, f32)> + '_ {
        let segments = (0..).zip(&self.held);
        segments.flat_map(|(segment, documents)| {
            let documents = (0..).zip(documents);
            documents.map(move |(doc, (count, weight, score))| {
                (DocAddress::new(segment, doc), *count, *weight, *score)
            })
        })
    }
}

impl WorkspaceIndex {
    /// An empty index for texts read under `token`.
    pub(crate) fn new(token: OwnerToken) -> Result<Self, SearchError> {
        let mut schema = Schema::builder();
        let id = schema.add_bytes_field("id", INDEXED | STORED);
        let version = schema.add_u64_field("version", STORED);
        let text = schema.add_text_field(
            "text",
            TextOptions::default().set_indexing_options(
                TextFieldIndexing::default()
                    .set_tokenizer(ANALYZER)
                    .set_index_option(IndexRecordOption::WithFreqs),
            ),
        );
        let when = schema.add_i64_field(WHEN, FAST);
        let tags = schema.add_bytes_field("tags", INDEXED);
        let index = Index::create_in_ram(schema.build());
        index.tokenizers().register(ANALYZER, analyzer());
        let reader = index
            .reader_builder()
            .reload_policy(ReloadPolicy::Manual)
            .try_into()?;
        Ok(Self {
            token,
            refused: None,
            index,
            reader,
            fields: Fields {
                id,
                version,
                text,
                when,
                tags,
            },
            known: BTreeMap::new(),
            groups: BTreeMap::new(),
            moved: BTreeSet::new(),
            text_bytes: 0,
            charge: 0,
            texts: 0,
            unreadable: 0,
        })
    }

    /// What a search reads from now on. `marker` and `recovery_mode` as in [`View`].
    pub(crate) fn view(&self, marker: Option<u64>, recovery_mode: bool) -> View {
        View {
            token: self.token,
            marker,
            recovery_mode,
            documents: self.texts,
            unreadable: self.unreadable,
            groups: self.groups.clone(),
            searcher: self.reader.searcher(),
            fields: self.fields,
        }
    }

    /// The documents a search can find.
    pub(crate) fn documents(&self) -> usize {
        self.texts
    }

    /// The stored texts it knows, and the bytes of those it can search.
    pub(crate) fn stored(&self) -> (usize, usize) {
        (self.known.len(), self.text_bytes)
    }

    /// The bytes of those of `ids` that it can search.
    pub(crate) fn text_bytes<'a>(&self, ids: impl Iterator<Item = &'a Bytes>) -> usize {
        let known = ids.filter_map(|id| self.known.get(id));
        known.map(|known| known.found.len()).sum()
    }

    /// Whether it knows nothing at all.
    pub(crate) fn is_empty(&self) -> bool {
        self.known.is_empty() && self.groups.is_empty()
    }

    /// What its documents count for in [`crate::MAX_OPEN_BYTES`].
    pub(crate) fn charge(&self) -> usize {
        self.charge
    }

    /// Whether it holds `id` at `version`, read or left unread as its group's facts now say, and a
    /// text with the tags its group has now.
    pub(crate) fn holds(&self, id: &[u8], version: u64) -> bool {
        let known = self.known.get(id).filter(|known| known.version == version);
        known.is_some_and(|known| match (self.tags_of(id), known.found) {
            (None, found) => found == Found::NoFacts,
            (Some(_), Found::NoFacts) => false,
            (tags, Found::Text(_)) => known.group_tags.as_ref() == tags,
            (Some(_), Found::Mark | Found::Unreadable) => true,
        })
    }

    /// Whether it holds `id` at any version.
    pub(crate) fn knows(&self, id: &[u8]) -> bool {
        self.known.contains_key(id)
    }

    /// The last id it holds. A load takes them in order, so it goes on after this one.
    pub(crate) fn last_id(&self) -> Option<&Bytes> {
        self.known.keys().next_back()
    }

    /// Whether the group of `id` is deleted. Its texts are as good as gone: they are not kept here,
    /// and count for nothing, so their clearing changes nothing.
    pub(crate) fn hidden(&self, id: &[u8]) -> bool {
        self.group_state(id) == Some(&GroupState::Deleted)
    }

    /// What the text of `id`, which is not hidden, is without reading it: when its group has no
    /// facts to go by.
    pub(crate) fn unread<T>(&self, id: &[u8]) -> Option<Found<T>> {
        (self.tags_of(id).is_none()).then_some(Found::NoFacts)
    }

    fn group_state(&self, id: &[u8]) -> Option<&GroupState> {
        let group = group_of(id).and_then(|group| self.groups.get(&group));
        group.map(|(_, state)| state)
    }

    /// The tags of the group of `id`. `None`: it is not live.
    fn tags_of(&self, id: &[u8]) -> Option<&Arc<[Bytes]>> {
        match self.group_state(id)? {
            GroupState::Live(tags) => Some(tags),
            _ => None,
        }
    }

    /// Whether it holds the facts of `group` at `version`.
    pub(crate) fn has_facts(&self, group: &Group, version: u64) -> bool {
        self.groups.get(group).is_some_and(|(at, _)| *at == version)
    }

    /// Take what the stored facts of `group` say at `version`.
    pub(crate) fn set_facts(&mut self, group: Group, version: u64, state: GroupState) {
        match self.groups.get_mut(&group) {
            // As after every push: its texts go on sharing one list of tags.
            Some((at, same)) if *same == state => *at = version,
            _ => {
                self.groups.insert(group, (version, state));
            }
        }
        self.moved.insert(group);
    }

    /// Forget each group that is not in `stored`.
    pub(crate) fn keep_groups(&mut self, stored: &BTreeSet<Group>) {
        let gone = self.groups.keys().filter(|group| !stored.contains(*group));
        self.moved.extend(gone);
        self.groups.retain(|group, _| stored.contains(group));
    }

    /// The groups whose facts moved since [`Self::looked_at_groups`].
    pub(crate) fn moved(&self) -> &BTreeSet<Group> {
        &self.moved
    }

    /// The texts of every moved group are as stored.
    pub(crate) fn looked_at_groups(&mut self) {
        self.moved.clear();
    }

    /// The ids it holds that start with `prefix`, after `after`, through `last` when given.
    pub(crate) fn ids_between<'a>(
        &'a self,
        prefix: &'a Bytes,
        after: Option<&'a Bytes>,
        last: Option<&'a Bytes>,
    ) -> impl Iterator<Item = &'a Bytes> {
        let range: (Bound<&Bytes>, Bound<&Bytes>) = (
            after.map_or(Bound::Included(prefix), Bound::Excluded),
            last.map_or(Bound::Unbounded, Bound::Included),
        );
        let ids = self.known.range::<Bytes, _>(range).map(|(id, _)| id);
        ids.take_while(move |id| id.starts_with(prefix))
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
            writer.delete_term(Term::from_field_bytes(self.fields.id, id));
        }
        for each in &changed {
            if let Found::Text(text) = &each.found {
                let mut document = doc!(
                    self.fields.id => &each.id[..],
                    self.fields.version => each.version,
                    self.fields.text => text.text.as_str(),
                );
                if let Some(when) = text.when {
                    document.add_i64(self.fields.when, when);
                }
                let of_group = self.tags_of(&each.id).into_iter().flat_map(|tags| &**tags);
                for tag in text.tags.iter().chain(of_group) {
                    document.add_bytes(self.fields.tags, tag);
                }
                writer.add_document(document)?;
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
                group_tags: self.tags_of(&each.id).cloned(),
            };
            self.texts += usize::from(known.found.is_text());
            self.unreadable += usize::from(known.found.unreadable());
            self.text_bytes += known.found.len();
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
        self.text_bytes -= known.found.len();
        self.charge -= known.charge(id);
        self.texts -= usize::from(known.found.is_text());
        self.unreadable -= usize::from(known.found.unreadable());
        true
    }
}

impl View {
    /// Whether it holds the facts of `group` at `version`.
    pub(crate) fn has_facts(&self, group: &Group, version: u64) -> bool {
        self.groups.get(group).is_some_and(|(at, _)| *at == version)
    }

    /// The tags its texts of `group` were indexed with. `None`: it is not live here.
    pub(crate) fn tags_of(&self, group: &Group) -> Option<&[Bytes]> {
        match self.groups.get(group)? {
            (_, GroupState::Live(tags)) => Some(tags),
            _ => None,
        }
    }

    /// The documents that pass `filter` and that a person who typed `words` looks for. No words:
    /// all that pass. By fit, then by score, then the newest first; those without a date last.
    pub(crate) fn search(
        self: Arc<Self>,
        words: &[Word],
        filter: &Filter,
    ) -> Result<Typed, SearchError> {
        let dates = self.dates()?;
        // All ids: they tell the groups, and keep the order of equal documents the same.
        let mut found = Vec::new();
        let (fits, guesses_cut) = self.fits(words, &self.passing(filter)?)?;
        for (fit, score, address) in fits {
            let id = self.hit(score, address)?.id;
            found.push((fit, score, date_of(&dates, address), id, address));
        }
        found.sort_by(|(fit_a, a, when_a, id_a, _), (fit_b, b, when_b, id_b, _)| {
            let worse = fit_a.cmp(fit_b).then(b.total_cmp(a));
            worse.then(when_b.cmp(when_a)).then(id_a.cmp(id_b))
        });
        let groups: BTreeSet<_> = found.iter().map(|(_, _, _, id, _)| group_of(id)).collect();
        let (matched, groups) = (found.len(), groups.len());
        let found = found.into_iter();
        let found = found.map(|(fit, score, _, _, address)| (score, address, fit));
        Ok(Typed {
            ranking: self.ranking(found.collect()),
            matched,
            groups,
            guesses_cut,
        })
    }

    /// The documents of `passing` that fit `words`, and whether a limit left out a guess. Common
    /// words count only when there is no other, and then as typed. Otherwise they only move the
    /// full matches: letting them score everywhere puts `What was the name of the song` above the
    /// plumber when somebody asks for the name of the plumber. An unfinished word that waits only
    /// moves them too.
    fn fits(
        &self,
        words: &[Word],
        passing: &[Vec<bool>],
    ) -> Result<(Vec<Fitting>, bool), SearchError> {
        let mut endings = Endings::new();
        let (last, finished): (Vec<_>, Vec<_>) = words.iter().partition(|word| word.unfinished);
        let (told, mut common): (Vec<&Word>, Vec<_>) =
            finished.into_iter().partition(|word| word.tells());
        let mut telling = Telling::of(told.into_iter(), &mut endings);
        for word in last {
            let (stem, alone) = (endings.cut(&word.text), words.len() == 1);
            if let Some(same) = telling.iter_mut().find(|other| other.stem == stem) {
                same.words.insert(word.text.clone());
            } else if alone || !word.waits() {
                let others = telling.iter().map(|other| other.stem.clone()).collect();
                telling.push(Telling {
                    stem,
                    words: BTreeSet::from([word.text.clone()]),
                    close: Vec::new(),
                    unfinished: Some(Unfinished {
                        others,
                        no_common: !alone,
                    }),
                });
            } else if !telling.is_empty() {
                common.push(word);
            }
        }
        let common = Telling::as_typed(common.into_iter());
        let only_common = telling.is_empty();
        let (mut counted, common) = if only_common {
            (common, telling)
        } else {
            (telling, common)
        };
        let mut tally = self.tally(&counted, counted.len(), passing, &mut endings)?;
        let (mut wider, mut guesses_cut) = (None, false);
        let counts = |held: &Vec<(u16, _, _)>| held.iter().map(|(count, ..)| *count).collect();
        let as_typed: Vec<Vec<u16>> = tally.held.iter().map(counts).collect();
        if !only_common && !tally.full() {
            (wider, guesses_cut) = self.guess(&mut counted, &mut tally, passing, &mut endings)?;
        }
        let guessed = counted.iter().any(|word| !word.close.is_empty());
        let holding = |least: usize| -> Vec<_> {
            let documents = tally.documents().zip(passing.iter().flatten());
            let holding =
                documents.filter(|((_, count, ..), pass)| **pass && usize::from(*count) >= least);
            holding.map(|(document, _)| document).collect()
        };
        let all = |count| usize::from(count) == counted.len();
        let mut full: Vec<_> = passing
            .iter()
            .map(|segment| vec![false; segment.len()])
            .collect();
        // Those that hold every word. No other one does. But none that held fewer before the stored
        // words were tried than another one: words that are right must not lose to guesses.
        let before = |at: &DocAddress| tally.held[at.segment_ord as usize][at.doc_id as usize].0;
        let most = tally.documents().map(|(_, count, ..)| count).max();
        let wider = wider.iter().flat_map(Tally::documents);
        let wider = wider.filter(|(at, count, ..)| all(*count) && Some(before(at)) == most);
        let wider: Vec<_> = wider.collect();
        // 60%, rounded up.
        let least = (3 * counted.len()).div_ceil(5);
        let mut found = holding(least);
        let weak = found.is_empty() && wider.is_empty() && !only_common;
        if weak {
            found = holding(1);
            found.retain(|(_, _, weight, _)| *weight > 0.0);
        }
        for (address, count, ..) in found.iter().chain(&wider) {
            full[address.segment_ord as usize][address.doc_id as usize] = all(*count);
        }
        if !wider.is_empty() {
            found.retain(|(at, ..)| !full[at.segment_ord as usize][at.doc_id as usize]);
            found.extend(wider);
        }
        // A guess removes no document that holds as many words as typed as the best one shown.
        let typed = |at: &DocAddress| as_typed[at.segment_ord as usize][at.doc_id as usize];
        let best = found.iter().map(|(at, ..)| typed(at)).max();
        let best = best.filter(|_| guessed && !weak).map(|best| best.max(1));
        let beside = tally.documents().filter(|(at, count, ..)| {
            let shown =
                usize::from(*count) >= least || full[at.segment_ord as usize][at.doc_id as usize];
            best.is_some_and(|best| typed(at) >= best) && !shown
        });
        let beside = beside.map(|(address, _, _, score)| (Fit::Weak, score, address));
        let more = self.tally(&common, common.len(), &full, &mut endings)?;
        let found = found.into_iter().map(|(address, count, _, score)| {
            let fit = match all(count) {
                true if guessed => Fit::Guessed,
                true => Fit::All,
                false if weak => Fit::Weak,
                false => Fit::Most,
            };
            let (_, _, more) = more.held[address.segment_ord as usize][address.doc_id as usize];
            (fit, score + more, address)
        });
        Ok((found.chain(beside).collect(), guesses_cut))
    }

    /// No document holds all of `counted`, as `tally` says. So take for misspelled the words that
    /// no document holds, and count them in `tally` by the stored words they are close to. When
    /// still no document holds all, and the words are few, the others too, as a mistake may itself
    /// be stored somewhere. That is the first part of the answer, and only its documents that hold
    /// all the words count. The second part: a limit left something out.
    fn guess(
        &self,
        counted: &mut [Telling],
        tally: &mut Tally,
        passing: &[Vec<bool>],
        endings: &mut Endings,
    ) -> Result<(Option<Tally>, bool), SearchError> {
        let may_be = (0..counted.len()).filter(|at| counted[*at].misspelled().is_some());
        let (known, mut unknown): (Vec<_>, Vec<_>) = may_be.partition(|at| tally.holding[*at] > 0);
        // The longest first, then as in `counted`: the limit below depends on the query alone.
        unknown
            .sort_by_key(|at| Reverse(counted[*at].misspelled().map(|word| word.chars().count())));
        let mut cut = unknown.len() > GUESSED_WORDS;
        // What a word may not be a mistake for: the other words, and what one of them is taken for.
        let mut taken: Vec<_> = counted.iter().map(|word| word.stem.clone()).collect();
        // And those that the unfinished word stands for.
        let so_far = counted.iter().find_map(Telling::typed_so_far).cloned();
        for at in unknown.into_iter().take(GUESSED_WORDS) {
            let more;
            (counted[at].close, more) = self.close_to(
                &counted[at],
                &mut taken,
                so_far.as_deref(),
                passing,
                endings,
            )?;
            cut |= more;
        }
        if counted.iter().any(|word| !word.close.is_empty()) {
            *tally = self.tally(counted, counted.len(), passing, endings)?;
        }
        // With a word that nothing comes near, no document holds all. And a long question seldom
        // has all its words in one document, typed right or not: that costs more than it finds.
        let long = counted.len() > GUESSED_WORDS;
        if long || tally.full() || tally.holding.contains(&0) {
            return Ok((None, cut));
        }
        for at in known {
            let more;
            (counted[at].close, more) = self.close_to(
                &counted[at],
                &mut taken,
                so_far.as_deref(),
                passing,
                endings,
            )?;
            cut |= more;
        }
        let wider = self.tally(counted, counted.len(), passing, endings)?;
        Ok((Some(wider), cut))
    }

    /// The stored words that `word` may be a misspelling of, those with one stem as one. None whose
    /// stem is `taken`, and these are then too: a stored word stands for one word of a query. So
    /// none either that begins with `so_far`, the unfinished one. And whether there are more than
    /// [`CLOSE_WORDS`]. **Only words that a document of `passing` holds**: what was removed, or is
    /// outside the filter, must not show, not even in an order.
    ///
    /// One letter more, less or other is one mistake, and so are two neighbours that changed
    /// places. The closest words, then those in most documents. Never a common one or a digit.
    fn close_to(
        &self,
        word: &Telling,
        taken: &mut Vec<String>,
        so_far: Option<&str>,
        passing: &[Vec<bool>],
        endings: &mut Endings,
    ) -> Result<(Vec<Telling>, bool), SearchError> {
        let Some(typed) = word.misspelled() else {
            return Ok((Vec::new(), false));
        };
        let mut close = BTreeMap::<String, usize>::new();
        for mistakes in 1..=2 {
            if mistakes == 2 && typed.chars().count() < TWO_MISTAKES {
                break;
            }
            let term = Term::from_field_text(self.fields.text, typed);
            let near = FuzzyTermQuery::new(term, mistakes, true).automaton()?;
            for (inverted, passing) in self.inverted()?.iter().zip(passing) {
                let io = tantivy::TantivyError::from;
                let mut stored = inverted.terms().search(&near).into_stream().map_err(io)?;
                while stored.advance() {
                    let form = std::str::from_utf8(stored.key()).unwrap_or_default();
                    if is_common(form) || form.contains(char::is_numeric) {
                        continue;
                    }
                    let postings = inverted
                        .read_postings_from_terminfo(stored.value(), IndexRecordOption::Basic);
                    let holding = documents(postings.map_err(io)?);
                    let holding = holding.filter(|(doc, _)| passing[*doc as usize]).count();
                    if holding > 0 {
                        *close.entry(form.to_owned()).or_default() += holding;
                    }
                }
            }
            if !close.is_empty() {
                break;
            }
        }
        close.retain(|form, _| {
            let begins = so_far.is_some_and(|so_far| form.starts_with(so_far));
            !begins && !taken.contains(&endings.cut(form))
        });
        let cut = close.len() > CLOSE_WORDS;
        let mut close: Vec<_> = close.into_iter().collect();
        close.sort_by(|(a, in_a), (b, in_b)| in_b.cmp(in_a).then(a.cmp(b)));
        close.truncate(CLOSE_WORDS);
        let close = close.into_iter().map(|(text, _)| Word {
            text,
            name: false,
            unfinished: false,
        });
        let close: Vec<_> = close.collect();
        let close = Telling::of(close.iter(), endings);
        taken.extend(close.iter().map(|word| word.stem.clone()));
        Ok((close, cut))
    }

    /// The words of each segment.
    fn inverted(&self) -> Result<Vec<Arc<InvertedIndexReader>>, SearchError> {
        let segments = self.searcher.segment_readers().iter();
        let inverted = segments.map(|segment| segment.inverted_index(self.fields.text));
        Ok(inverted.collect::<tantivy::Result<_>>()?)
    }

    fn ranking<F>(self: Arc<Self>, found: Vec<(f32, DocAddress, F)>) -> Ranking<F> {
        Ranking {
            view: self,
            found: found.into_iter(),
            read: 0,
            waiting: BTreeMap::new(),
            settled: BTreeSet::new(),
        }
    }

    fn hit(&self, score: f32, address: DocAddress) -> Result<Hit, SearchError> {
        let found: TantivyDocument = self.searcher.doc(address)?;
        let id = found.get_first(self.fields.id);
        let version = found.get_first(self.fields.version);
        id.and_then(|id| id.as_bytes())
            .zip(version.and_then(|version| version.as_u64()))
            .map(|(id, version)| Hit {
                id: Bytes::copy_from_slice(id),
                version,
                score,
            })
            .ok_or_else(|| SearchError::Index("a hit has no id or no version".to_owned()))
    }

    /// The documents that pass `filter` and that `said`, or a text `pasted` into it, recalls. Each of
    /// the two is judged by itself, and the better score counts, then how new a document is `now`.
    pub(crate) fn recall(
        self: Arc<Self>,
        said: &str,
        pasted: &str,
        filter: &Filter,
        now: i64,
    ) -> Result<Ranking<()>, SearchError> {
        let passing = self.passing(filter)?;
        let mut endings = Endings::new();
        let words = words_of(said);
        let telling = Telling::of(words.iter().filter(|word| word.tells()), &mut endings);
        let (mut fits, known) = self.judge(&telling, &passing, &mut endings)?;
        // `so where do i work` has only common words. Better one text too many than no answer.
        if !known && words.iter().any(|word| is_in(ASKING, &word.text)) {
            let mut subjects = Telling::of(words.iter(), &mut endings);
            subjects.retain(|word| SUBJECTS.contains(&&*word.stem));
            fits = self.judge(&subjects, &passing, &mut endings)?.0;
        }
        let words = words_of(pasted);
        let telling = Telling::of(words.iter().filter(|word| word.tells()), &mut endings);
        fits.extend(self.judge(&telling, &passing, &mut endings)?.0);
        let mut found = BTreeMap::<_, f32>::new();
        for (address, score) in fits {
            let best = found.entry(address).or_default();
            *best = best.max(score);
        }
        let dates = self.dates()?;
        let found = found.into_iter().map(|(address, score)| {
            let when = date_of(&dates, address);
            (score * newness(when, now), when, address)
        });
        let mut found: Vec<_> = found.collect();
        // Equal ones as in a typed search. Few are equal to the end, and only these need their ids.
        found.sort_by(|(a, when_a, _), (b, when_b, _)| b.total_cmp(a).then(when_b.cmp(when_a)));
        let same = |a: &(f32, _, _), b: &(f32, _, _)| (a.0, a.1) == (b.0, b.1);
        for equal in found.chunk_by_mut(same).filter(|equal| equal.len() > 1) {
            let mut by_id = Vec::new();
            for (score, _, address) in &*equal {
                by_id.push((self.hit(*score, *address)?.id, *address));
            }
            by_id.sort();
            for ((_, _, address), (_, next)) in equal.iter_mut().zip(by_id) {
                *address = next;
            }
        }
        let found = found
            .into_iter()
            .map(|(score, _, address)| (score, address, ()));
        Ok(self.ranking(found.collect()))
    }

    /// For each segment, when its documents happened.
    fn dates(&self) -> Result<Vec<Option<Column<i64>>>, SearchError> {
        let segments = self.searcher.segment_readers().iter();
        let dates = segments.map(|segment| segment.fast_fields().column_opt(WHEN));
        Ok(dates.collect::<tantivy::Result<_>>()?)
    }

    /// For each segment, which of its documents are alive and pass `filter`.
    fn passing(&self, filter: &Filter) -> Result<Vec<Vec<bool>>, SearchError> {
        let segments = self.searcher.segment_readers().iter();
        segments
            .map(|segment| self.passing_in(segment, filter))
            .collect::<tantivy::Result<_>>()
            .map_err(SearchError::from)
    }

    fn passing_in(&self, segment: &SegmentReader, filter: &Filter) -> tantivy::Result<Vec<bool>> {
        let alive = segment.alive_bitset();
        let mut pass: Vec<_> = (0..segment.max_doc())
            .map(|doc| alive.is_none_or(|alive| alive.is_alive(doc)))
            .collect();
        if filter.from.is_some() || filter.before.is_some() {
            let dates = segment.fast_fields().column_opt::<i64>(WHEN)?;
            for (doc, pass) in (0..).zip(&mut pass) {
                let when = dates.as_ref().and_then(|dates| dates.first(doc));
                *pass &= when.is_some_and(|when| {
                    filter.from.is_none_or(|from| from <= when)
                        && filter.before.is_none_or(|before| when < before)
                });
            }
        }
        let tags = segment.inverted_index(self.fields.tags)?;
        let tagged = |tag: &Bytes| {
            let term = Term::from_field_bytes(self.fields.tags, tag);
            let postings = tags.read_postings(&term, IndexRecordOption::Basic)?;
            tantivy::Result::Ok(postings.into_iter().flat_map(documents))
        };
        for any in &filter.tags {
            let mut one = vec![false; pass.len()];
            for tag in any {
                tagged(tag)?.for_each(|(doc, _)| one[doc as usize] = true);
            }
            pass.iter_mut()
                .zip(one)
                .for_each(|(pass, one)| *pass &= one);
        }
        for tag in &filter.not_tags {
            tagged(tag)?.for_each(|(doc, _)| pass[doc as usize] = false);
        }
        let ids = segment.inverted_index(self.fields.id)?;
        for group in &filter.not_groups {
            let mut of_group = ids.terms().range().ge(group).into_stream()?;
            while of_group.advance() && of_group.key().starts_with(group) {
                let postings =
                    ids.read_postings_from_terminfo(of_group.value(), IndexRecordOption::Basic)?;
                documents(postings).for_each(|(doc, _)| pass[doc as usize] = false);
            }
        }
        Ok(pass)
    }

    /// The documents of `passing` that a message of these `telling` words recalls, and their scores;
    /// and whether they hold any of the words at all. Any may match, with any ending. A word that none
    /// of these documents holds has no weight and takes no place; of the others the [`RECALL_WORDS`]
    /// rarest count. A document must hold [`RECALL_FLOOR`] of their weight, and two of them unless the
    /// message is a [`SHORT_MESSAGE`].
    fn judge(
        &self,
        telling: &[Telling],
        passing: &[Vec<bool>],
        endings: &mut Endings,
    ) -> Result<(Vec<(DocAddress, f32)>, bool), SearchError> {
        let least = if telling.len() <= SHORT_MESSAGE { 1 } else { 2 };
        let tally = self.tally(telling, RECALL_WORDS, passing, endings)?;
        let found = tally
            .documents()
            .filter(|(_, count, held, _)| *count >= least && *held >= RECALL_FLOOR * tally.weight);
        let found = found.map(|(address, _, _, score)| (address, score));
        Ok((found.collect(), tally.words > 0))
    }

    /// How the documents of `passing` hold the `most` rarest of `telling`. A word that none of them
    /// holds does not count as one of these.
    fn tally(
        &self,
        telling: &[Telling],
        most: usize,
        passing: &[Vec<bool>],
        endings: &mut Endings,
    ) -> Result<Tally, SearchError> {
        let segments = self.searcher.segment_readers();
        let inverted = self.inverted()?;

        // Rarest first. This count also has documents that do not pass, so it only orders the words.
        // It has no deleted ones: when these leave the index depends on how the texts were loaded.
        let mut rarest = Vec::new();
        for (place, word) in telling.iter().enumerate() {
            let mut forms = Vec::new();
            for (at, inverted) in inverted.iter().enumerate() {
                let found = forms_of(word, inverted, endings);
                let found = found.map_err(tantivy::TantivyError::from)?;
                forms.extend(found.into_iter().map(|form| (at, form)));
            }
            let mut documents = 0;
            for (at, (form, _)) in &forms {
                documents += match segments[*at].alive_bitset() {
                    None => form.doc_freq,
                    Some(alive) => inverted[*at]
                        .read_postings_from_terminfo(form, IndexRecordOption::Basic)
                        .map_err(tantivy::TantivyError::from)?
                        .doc_freq_given_deletes(alive),
                };
            }
            if documents > 0 {
                rarest.push((documents, place, forms));
            }
        }
        rarest.sort_by_key(|(documents, ..)| *documents);

        let norms = segments
            .iter()
            .map(|segment| segment.get_fieldnorms_reader(self.fields.text))
            .collect::<tantivy::Result<Vec<_>>>()?;
        // Of all that pass, not of a segment: how the texts are split into these depends on how they
        // were loaded, and no score may.
        let (mut total, mut length) = (0, 0);
        for (norms, passing) in norms.iter().zip(passing) {
            for (doc, _) in (0..).zip(passing).filter(|(_, pass)| **pass) {
                total += 1;
                length += u64::from(norms.fieldnorm(doc));
            }
        }
        let (total, mean) = (total as f32, length as f32 / total as f32);
        let held = passing.iter();
        let mut tally = Tally {
            words: 0,
            weight: 0.0,
            holding: vec![0; telling.len()],
            held: held.map(|all| vec![(0, 0.0, 0.0); all.len()]).collect(),
        };
        for (_, place, forms) in rarest {
            if tally.words == most {
                break;
            }
            // How often each document holds the word, in any form. This is for the order only: a word
            // with another ending is one of the words it holds, and has the whole weight.
            let mut holding = Vec::new();
            for (at, (form, counts)) in forms {
                let postings =
                    inverted[at].read_postings_from_terminfo(&form, IndexRecordOption::WithFreqs);
                for (doc, times) in documents(postings.map_err(tantivy::TantivyError::from)?) {
                    if passing[at][doc as usize] {
                        holding.push(((at, doc), times as f32 * counts));
                    }
                }
            }
            if holding.is_empty() {
                continue;
            }
            // One entry a document. The postings of one form are in order already.
            holding.sort_by_key(|(at, _)| *at);
            holding.dedup_by(|(other, times), (at, all)| {
                let same = other == at;
                *all += if same { *times } else { 0.0 };
                same
            });
            tally.words += 1;
            tally.holding[place] = holding.len();
            let documents = holding.len() as f32;
            let weight = (1.0 + (total - documents + 0.5) / (documents + 0.5)).ln();
            tally.weight += weight;
            let (typed, close) = (telling[place].misspelled(), &telling[place].close);
            let short = typed.is_some_and(|typed| typed.chars().count() < WEAK_GUESS);
            let shown = if short && !close.is_empty() {
                0.0
            } else {
                weight
            };
            for ((at, doc), times) in holding {
                let length = norms[at].fieldnorm(doc) as f32;
                let (count, held, score) = &mut tally.held[at][doc as usize];
                *count += 1;
                *held += shown;
                *score +=
                    weight * times * (K1 + 1.0) / (times + K1 * (1.0 - B + B * length / mean));
            }
        }

        Ok(tally)
    }
}

/// The words in one segment that are `word` with some ending, or that it may be a misspelling or
/// the beginning of, and what each counts.
fn forms_of(
    word: &Telling,
    inverted: &InvertedIndexReader,
    endings: &mut Endings,
) -> std::io::Result<Vec<(TermInfo, f32)>> {
    let mut forms = Vec::new();
    // Each has another stem, so none of their forms is met twice.
    for close in &word.close {
        let guessed = forms_of(close, inverted, endings)?.into_iter();
        forms.extend(guessed.map(|(form, counts)| (form, counts * GUESSED)));
    }
    // As typed.
    for word in &word.words {
        forms.extend(inverted.terms().get(word)?.map(|form| (form, 1.0)));
    }
    if let (Some(unfinished), Some(so_far)) = (&word.unfinished, word.typed_so_far()) {
        let mut stored = inverted.terms().range().ge(so_far).into_stream()?;
        while stored.advance() && stored.key().starts_with(so_far.as_bytes()) {
            let form = std::str::from_utf8(stored.key()).unwrap_or_default();
            // Typed, or one of its endings below. A word with a digit has none, and a user's ids
            // can be many.
            let stem = match form.contains(|c: char| c.is_ascii_digit()) {
                true => form.to_owned(),
                false => endings.cut(form),
            };
            let met = form == so_far || (word.beginning().is_some() && stem == word.stem);
            if !met
                && !unfinished.others.contains(&stem)
                && !(unfinished.no_common && is_common(form))
            {
                forms.push((stored.value().clone(), ONLY_BEGINS));
            }
        }
    }
    let Some(beginning) = word.beginning() else {
        return Ok(forms);
    };
    let mut stored = inverted.terms().range().ge(beginning).into_stream()?;
    while stored.advance() && stored.key().starts_with(beginning.as_bytes()) {
        // A stem keeps its digits, and this one has none.
        if stored.key().iter().any(u8::is_ascii_digit) {
            continue;
        }
        let form = std::str::from_utf8(stored.key()).unwrap_or_default();
        if !word.words.contains(form) && endings.cut(form) == word.stem {
            forms.push((stored.value().clone(), OTHER_ENDING));
        }
    }
    Ok(forms)
}

/// The documents of `postings`, deleted ones too, and how often each holds the term.
fn documents(mut postings: SegmentPostings) -> impl Iterator<Item = (DocId, u32)> {
    std::iter::from_fn(move || {
        let doc = postings.doc();
        (doc != TERMINATED).then(|| {
            let times = postings.term_freq();
            postings.advance();
            (doc, times)
        })
    })
}

/// When the document at `address` happened, by the `dates` of each segment.
fn date_of(dates: &[Option<Column<i64>>], address: DocAddress) -> Option<i64> {
    let dates = dates[address.segment_ord as usize].as_ref();
    dates.and_then(|dates| dates.first(address.doc_id))
}

/// What the score of a document of `when` is multiplied with: 1 when it is new, half when it is old
/// or has no date.
fn newness(when: Option<i64>, now: i64) -> f32 {
    let new = when.map_or(0.0, |when| {
        let age = now.saturating_sub(when).max(0) as f64;
        (-age / HALF_LIFE).exp2()
    });
    (0.5 + 0.5 * new) as f32
}

impl<F> Ranking<F> {
    /// The best document of each of the next best `groups` groups that are not settled. Then, in
    /// case these are gone, the next best of the same groups, in turn, `most` in all. So the many
    /// texts of one conversation do not keep the other groups waiting. None: there are no more.
    pub(crate) fn next(
        &mut self,
        groups: usize,
        most: usize,
    ) -> Result<Vec<Candidate<F>>, SearchError> {
        // One more than `most`: so a group that has more shows it, see `waits`.
        let mut held: usize = self.waiting.values().map(VecDeque::len).sum();
        while self.waiting.len() < groups || held <= most {
            let Some((score, address, fit)) = self.found.next() else {
                break;
            };
            let hit = self.view.hit(score, address)?;
            let group = group_of(&hit.id).expect("only a text of a live group is indexed");
            self.read += 1;
            if !self.settled.contains(&group) {
                let waiting = self.waiting.entry(group).or_default();
                waiting.push_back((self.read, group, hit, fit));
                held += 1;
            }
        }
        let best = self.waiting.values().filter_map(VecDeque::front);
        let mut best: Vec<_> = best.map(|(place, group, ..)| (*place, *group)).collect();
        best.sort_unstable();
        // What is worse than the best of a further group waits for that one.
        let further = best.get(groups).map_or(usize::MAX, |(place, _)| *place);
        let mut next = Vec::new();
        loop {
            let before = next.len();
            for (_, group) in &best {
                let waiting = self.waiting.get_mut(group).expect("it has a best one");
                let better = waiting.front().is_some_and(|(place, ..)| *place < further);
                if better && next.len() < most {
                    next.extend(waiting.pop_front());
                }
            }
            if next.len() == before {
                break;
            }
        }
        self.waiting.retain(|_, waiting| !waiting.is_empty());
        Ok(next)
    }

    /// Whether more documents of `group` are known than were handed out.
    pub(crate) fn waits(&self, group: &Group) -> bool {
        self.waiting.contains_key(group)
    }

    /// No more documents of `group`.
    pub(crate) fn settle(&mut self, group: Group) {
        self.waiting.remove(&group);
        self.settled.insert(group);
    }
}

#[cfg(test)]
mod tests;
