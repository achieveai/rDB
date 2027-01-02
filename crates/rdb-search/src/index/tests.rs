//! [`WorkspaceIndex`] rows: no database. Each is under 1 s.

use std::collections::BTreeSet;

use config_log::retcd_test;
use rdb_api::{Generation, OwnerToken};
use tantivy::index::SegmentId;

use super::*;

fn new_index() -> WorkspaceIndex {
    let token = OwnerToken {
        generation: Generation(1),
        owner_epoch: rdb_api::OwnerEpoch(1),
    };
    WorkspaceIndex::new(token).expect("an empty index")
}

fn text(id: &str, version: u64, text: &str) -> Changed {
    Changed {
        id: Bytes::copy_from_slice(id.as_bytes()),
        version,
        found: Found::Text(Text {
            text: text.to_owned(),
            when: None,
            tags: Vec::new(),
        }),
    }
}

/// Two documents of one group each, whose facts [`with_facts`] says are read.
const A: &str = "the first group.";
const B: &str = "the other group.";

fn with_facts() -> WorkspaceIndex {
    let mut index = new_index();
    for id in [A, B] {
        let group = group_of(id.as_bytes()).expect("a group");
        index.set_facts(group, 1, GroupState::Live(Arc::default()));
    }
    index
}

impl View {
    /// What somebody who types `query` finds, in order.
    fn typed(self: Arc<Self>, query: &str) -> Vec<(Hit, Fit)> {
        let typed = Arc::clone(&self).search(&words_of(query), &Filter::default());
        let found = typed.expect("a search").ranking.found;
        let hits = found.map(|(score, at, fit)| (self.hit(score, at).expect("a hit"), fit));
        hits.collect()
    }

    /// The ids of these documents.
    pub(crate) fn ids(self: Arc<Self>, query: &str) -> Vec<Bytes> {
        self.typed(query)
            .into_iter()
            .map(|(hit, _)| hit.id)
            .collect()
    }
}

fn typed(index: &WorkspaceIndex, query: &str) -> Vec<(Hit, Fit)> {
    Arc::new(index.view(None, false)).typed(query)
}

/// The ids and versions of every document that holds the words of `query`, in id order.
fn found(index: &WorkspaceIndex, query: &str) -> Vec<(String, u64)> {
    let all = typed(index, query).into_iter();
    let all = all.filter(|(_, fit)| *fit == Fit::All);
    let mut found: Vec<_> = all
        .map(|(hit, _)| {
            let id = String::from_utf8(hit.id.to_vec()).expect("a text id");
            (id, hit.version)
        })
        .collect();
    found.sort();
    found
}

/// What somebody who types `query` with `filter` sees, in order: each id and its fit, the scores,
/// and whether a limit left out a guess.
fn fits(index: &WorkspaceIndex, query: &str, filter: &Filter) -> (String, Vec<f32>, bool) {
    shown(index, &words_of(query), filter)
}

/// As [`fits`], of the words that somebody typed.
fn shown(index: &WorkspaceIndex, words: &[Word], filter: &Filter) -> (String, Vec<f32>, bool) {
    let view = Arc::new(index.view(None, false));
    let typed = Arc::clone(&view).search(words, filter);
    let typed = typed.expect("a search");
    let hits = typed.ranking.found.map(|(score, at, fit)| {
        let hit = view.hit(score, at).expect("a hit");
        let id = String::from_utf8(hit.id.to_vec()).expect("a text id");
        (format!("{id} {fit:?}"), score)
    });
    let (hits, scores): (Vec<_>, Vec<_>) = hits.unzip();
    assert_eq!(typed.matched, hits.len());
    (hits.join(", "), scores, typed.guesses_cut)
}

/// A text as [`text`], with one tag.
fn tagged(id: &str, said: &str, tag: &'static [u8]) -> Changed {
    let mut changed = text(id, 1, said);
    if let Found::Text(text) = &mut changed.found {
        text.tags = vec![Bytes::from_static(tag)];
    }
    changed
}

/// The documents with the tag `ws:a`.
fn of_a() -> Filter {
    Filter {
        tags: vec![vec![Bytes::from_static(b"ws:a")]],
        ..Filter::default()
    }
}

fn segments(index: &WorkspaceIndex) -> BTreeSet<SegmentId> {
    let ids = index.index.searchable_segment_ids().expect("segments");
    ids.into_iter().collect()
}

/// Every edit of one document costs a commit of that document, not a rewrite of the workspace:
/// the segment that holds 2,000 documents is the same one after 60 edits, and the small segments
/// the edits leave are merged among themselves, so there are never many. Red with Tantivy's
/// default policy, which counts every segment under 10,000 documents as one size and rewrites
/// them all at each eighth.
#[retcd_test]
fn single_edits_merge_among_themselves_and_leave_the_large_segment_alone() {
    let mut index = new_index();
    let many = (0..2_000).map(|n| text(&format!("d{n}"), 1, &format!("common w{n}")));
    index.apply(&[], many.collect()).expect("the first batch");
    let large = segments(&index);
    assert_eq!(large.len(), 1);
    let mut most = 0;
    for edit in 0..60_u64 {
        let id = format!("d{}", edit * 7);
        let new = text(&id, 2 + edit, &format!("common edited{edit}"));
        index.apply(&[], vec![new]).expect("an edit");
        let now = segments(&index);
        assert!(now.is_superset(&large), "edit {edit} rewrote it");
        most = most.max(now.len());
        assert_eq!(found(&index, &format!("edited{edit}")), [(id, 2 + edit)]);
    }
    assert!((2..=9).contains(&most), "{most} segments at most");
    assert_eq!(index.documents(), 2_000);
}

/// How many documents the index still holds `word` for, removed ones not yet dropped included.
fn held(index: &WorkspaceIndex, word: &str) -> u64 {
    let term = Term::from_field_text(index.fields.text, word);
    index.reader.searcher().doc_freq(&term).expect("doc_freq")
}

/// What the merge policy promises about erasure: a removed text matches nothing at once, and its
/// words leave memory when more than 30% of its segment is deleted, not before. Red with the
/// default policy, which never rewrites a segment for its deleted documents.
#[retcd_test]
fn removed_words_leave_memory_once_over_30_percent_of_the_segment_is_deleted() {
    let mut index = new_index();
    let batch = (0..100).map(|n| text(&format!("d{n:02}"), 1, &format!("common w{n:02}")));
    index.apply(&[], batch.collect()).expect("the batch");
    for n in 0..30 {
        let id = Bytes::from(format!("d{n:02}"));
        assert_eq!(index.apply(&[id], Vec::new()).expect("a remove"), 1);
        assert_eq!(found(&index, &format!("w{n:02}")), []);
    }
    assert_eq!(held(&index, "w00"), 1, "at 30%, the words are still held");
    index
        .apply(&[Bytes::from("d30")], Vec::new())
        .expect("one more");
    for n in 0..=30 {
        assert_eq!(held(&index, &format!("w{n:02}")), 0, "w{n:02}");
    }
    assert_eq!(held(&index, "common"), 69);
    assert_eq!(index.documents(), 69);
}

/// An edit replaces: after five edits the document is one hit, at its last version, and only its
/// last words find it. A remove takes it out, and a remove of what is not there counts nothing.
#[retcd_test]
fn an_edit_replaces_the_words_and_a_remove_drops_them() {
    let mut index = with_facts();
    index
        .apply(&[], vec![text(A, 1, "Alpha one"), text(B, 1, "alpha")])
        .expect("two documents");
    assert_eq!(
        found(&index, "ALPHA"),
        [(A.to_owned(), 1), (B.to_owned(), 1)]
    );
    for version in 2..=6 {
        let new = text(A, version, &format!("beta round{version}"));
        index.apply(&[], vec![new]).expect("an edit");
        assert_eq!(found(&index, "beta"), [(A.to_owned(), version)]);
    }
    assert_eq!(found(&index, "one"), []);
    assert_eq!(found(&index, "round5"), []);
    assert_eq!(found(&index, "alpha"), [(B.to_owned(), 1)]);
    assert_eq!(index.documents(), 2);
    // Each counts its text, its id twice, and the rest.
    assert_eq!(
        index.charge(),
        (11 + 32 + PER_DOCUMENT) + (5 + 32 + PER_DOCUMENT)
    );
    assert_eq!(
        (index.holds(A.as_bytes(), 6), index.holds(A.as_bytes(), 5)),
        (true, false)
    );

    let gone = [Bytes::from(A), Bytes::from("never")];
    assert_eq!(index.apply(&gone, Vec::new()).expect("a remove"), 1);
    assert_eq!(found(&index, "beta"), []);
    assert_eq!((index.documents(), index.charge()), (1, 37 + PER_DOCUMENT));
    index
        .apply(&[Bytes::from(B)], Vec::new())
        .expect("the last");
    index.keep_groups(&BTreeSet::new());
    assert!(index.is_empty());
    assert_eq!(index.charge(), 0);
}

/// A value that is not UTF-8 text drops the words the document had, matches nothing, is known at
/// its version, so it is not read again, and is counted apart.
#[retcd_test]
fn an_unreadable_value_drops_the_old_words_and_is_remembered() {
    let mut index = with_facts();
    index
        .apply(&[], vec![text(A, 1, "alpha"), text(B, 1, "alpha")])
        .expect("two documents");
    let broken = Changed {
        found: Found::Unreadable,
        ..text(A, 2, "")
    };
    index.apply(&[], vec![broken]).expect("an unreadable value");
    assert_eq!(found(&index, "alpha"), [(B.to_owned(), 1)]);
    assert_eq!((index.texts, index.unreadable), (1, 1));
    assert!(index.holds(A.as_bytes(), 2), "known, so not read again");
    assert_eq!(index.charge(), (32 + PER_DOCUMENT) + (37 + PER_DOCUMENT));
    index
        .apply(&[], vec![text(A, 3, "gamma")])
        .expect("text again");
    assert_eq!((index.texts, index.unreadable), (2, 0));
    assert_eq!(found(&index, "gamma"), [(A.to_owned(), 3)]);
}

/// The ids one page answers for: after the page before, through its own last id, and through the
/// end when no page follows. An id on an edge belongs to exactly one page.
#[retcd_test]
fn a_page_answers_for_the_ids_after_the_last_page_through_its_own_last() {
    let mut index = new_index();
    let batch = ["a", "b", "c", "d"].map(|id| text(id, 1, "x"));
    index.apply(&[], batch.into()).expect("four documents");
    let between = |after: Option<&str>, last: Option<&str>| {
        let [after, last] = [after, last].map(|id| id.map(|id| Bytes::from(id.to_owned())));
        index
            .ids_between(&Bytes::new(), after.as_ref(), last.as_ref())
            .map(|id| String::from_utf8(id.to_vec()).expect("a text id"))
            .collect::<String>()
    };
    assert_eq!(between(None, Some("b")), "ab");
    assert_eq!(between(Some("b"), Some("c")), "c");
    assert_eq!(between(Some("c"), None), "d");
    assert_eq!(between(None, None), "abcd");
    // Page edges that are not held any more, or not yet.
    assert_eq!(between(Some("bb"), Some("cc")), "c");
}

/// Best first.
#[retcd_test]
fn a_search_answers_the_best_score_first() {
    let mut index = new_index();
    let mut batch: Vec<_> = (0..9)
        .map(|n| text(&format!("d{n}"), 1, "red and a good many other words"))
        .collect();
    batch.push(text("best", 1, "red red"));
    batch.push(text("blue", 1, "blue-red"));
    index.apply(&[], batch).expect("a batch");
    let hits = typed(&index, "red");
    assert_eq!(hits.len(), 11);
    assert_eq!(&hits[0].0.id[..], b"best");
    let scores: Vec<_> = hits.iter().map(|(hit, _)| hit.score).collect();
    assert!(scores.is_sorted_by(|a, b| a >= b), "{scores:?}");
    assert_eq!(found(&index, "Red BLUE"), [("blue".to_owned(), 1)]);
    assert_eq!(found(&index, "blue green"), []);
}

/// What a typed search says of each text, best first. 60% of the words that count is `Most`, less
/// is `Weak`, and only when nothing that passes the filter has more: a better text that does not
/// pass, or was removed, hides none, and one in another segment does. A question of common words
/// only finds them as typed, and nothing weak; beside others they only move the full matches.
#[retcd_test]
fn a_typed_search_says_how_well_each_text_fits() {
    let tag = Bytes::from_static;
    let mut index = new_index();
    // Each line is a segment of its own.
    for batch in [
        &[
            ("3", "copper zinc nickel"),
            ("2", "copper zinc"),
            ("1", "copper"),
        ][..],
        &[
            ("about", "what was it about"),
            ("it", "what was it"),
            ("was", "what was"),
            ("works", "works news"),
            ("gone", "best lamp kettle garden"),
        ],
        &[
            ("long", "who was the plumber of this town, and so on"),
            ("plumber", "plumber"),
            ("near", "harbour and the boat of it"),
            ("far", "harbour sun sea boat sand rain"),
        ],
        &[("shelf", "old lamp on a shelf")],
        &[("lamp", "best lamp kettle garden")],
    ] {
        let batch = batch.iter().map(|(id, said)| {
            let mut changed = text(id, 1, said);
            if let Found::Text(text) = &mut changed.found {
                text.tags = vec![tag(if *id == "lamp" { b"ws:b" } else { b"ws:a" })];
            }
            changed
        });
        index.apply(&[], batch.collect()).expect("a batch");
    }
    assert_eq!(segments(&index).len(), 5);
    let gone = [Bytes::from("gone")];
    assert_eq!(index.apply(&gone, Vec::new()).expect("a remove"), 1);
    assert_eq!(held(&index, "kettle"), 2, "still in its segment");
    let fits = |query: &str, filter: &Filter| {
        let (hits, scores, _) = fits(&index, query, filter);
        (hits, scores)
    };
    let all = Filter::default();
    let of_a = Filter {
        tags: vec![vec![tag(b"ws:a")]],
        ..Filter::default()
    };
    for (query, filter, want) in [
        ("copper zinc nickel", &all, "3 All, 2 Most"),
        ("copper zinc nickel iron", &all, "3 Most"),
        ("copper zinc nickel iron silver", &all, "3 Most"),
        ("copper zinc iron silver", &all, "2 Weak, 3 Weak, 1 Weak"),
        ("zinc iron", &all, "2 Weak, 3 Weak"),
        ("iron", &all, ""),
        ("lamp kettle garden", &all, "lamp All"),
        ("lamp kettle garden", &of_a, "shelf Weak"),
        ("what was it about", &all, "about All, it Most"),
        ("what was my new help", &all, ""),
        ("work", &all, ""),
        ("who was the plumber", &all, "long All, plumber All"),
        ("plumber", &all, "plumber All, long All"),
    ] {
        assert_eq!(fits(query, filter).0, want, "{query:?}");
    }
    // Two of three. Both have six words, and only one has the common words.
    let (hits, scores) = fits("the harbour of the boat repair", &all);
    assert_eq!(hits, "far Most, near Most");
    assert_eq!(scores[0], scores[1]);
}

/// What counts as a typing mistake, and what does not. One cut each: two for a swap of neighbours;
/// one letter more or less for each length, and one byte; no check for a digit, or for an everyday
/// word, in what is typed or in what is stored; words that are further away, too; other endings of
/// a guess left out; a guess that counts as much as the word; no guess at all.
#[retcd_test]
fn a_typed_search_forgives_typing_mistakes() {
    const CHINESE: &str = "漢字仮名交文章検索誤字多少";
    let mut index = new_index();
    let long = "q".repeat(41);
    let chinese = format!("{CHINESE}長");
    let batch = [
        ("receipt", "a receipt from john smith"),
        ("garden", "garden"),
        ("apartment", "apartment"),
        ("bicycle", "bicycle"),
        ("sink", "sink"),
        ("ticket", "ticket4"),
        ("pork", "pork and what else"),
        ("carpenter", "carpenter"),
        ("carpentry", "carpentry"),
        ("repair", "repair"),
        ("repaired", "repaired"),
        ("long", &long),
        ("chinese", &chinese),
    ];
    let batch = batch.map(|(id, said)| text(id, 1, said));
    index.apply(&[], batch.into()).expect("a batch");
    let fits = |query: &str| fits(&index, query, &Filter::default());
    for (query, want) in [
        ("recipt john smith", "receipt Guessed"),
        // One more, one less, another one, and two that changed places.
        ("gardden", "garden Guessed"),
        ("gardn", "garden Guessed"),
        ("gurden", "garden Guessed"),
        ("gadren", "garden Guessed"),
        // Four letters, and three.
        ("sikn", "sink Guessed"),
        ("snk", ""),
        // Two mistakes, in eight letters and in seven.
        ("apartmxt", "apartment Guessed"),
        ("bycicle", ""),
        // `carpentry` is two away.
        ("carpentet", "carpenter Guessed"),
        // `repaired` is three away, and another ending of what is one away.
        ("repairt", "repair Guessed, repaired Guessed"),
        ("s1nk", ""),
        ("ticketx", ""),
        // `Work` is a name here, and `what` an everyday word.
        ("the Work", ""),
        ("whaat", ""),
        // 40 bytes, and 41. Then 39, and 42.
        (&long[1..], "long Guessed"),
        (&format!("{}x", &long[1..]), ""),
        (CHINESE, "chinese Guessed"),
        (&format!("{CHINESE}短"), ""),
    ] {
        let (hits, _, cut) = fits(query);
        assert_eq!((&hits[..], cut), (want, false), "{query:?}");
    }
    let [guess, word] = ["gardn", "garden"].map(|query| fits(query).1[0]);
    assert!(guess < word, "{guess} for a guess, {word} for the word");
    let scores = fits("repairt").1;
    assert!(scores[0] > scores[1], "{scores:?}");
    assert!(recalled(&index, "gardn").is_empty(), "a recall guesses not");
}

/// Which documents a guess shows, and as what. A word that is stored is tried as a mistake only in
/// a short query, and only for a document that then holds all the words and held no fewer than
/// others before. A stored word stands for one typed word. A guess for a short word alone shows
/// nothing. What holds as many words as typed as the best one shown stays below it, and nothing
/// that holds fewer, was removed or is outside the filter.
/// One cut each: no limit to the length of the query, and one word less; all documents of the
/// second try; no look at what they held before, or only at the typed words; the ones found twice;
/// no end at a full match; words outside the filter counted as held; a stored word for two typed
/// ones, either way; the limit for weak ones one letter more and less; a guess before a full match,
/// and after one that holds most words. What stays below: nothing; what holds one typed word, or
/// none; only what holds more; counted with the guesses.
#[retcd_test]
fn a_guess_shows_only_what_fits_better_by_it() {
    let mut index = new_index();
    let sand = "sand ".repeat(40);
    let full = format!("copper zinc nickel iron silver {sand}");
    let batch = [
        ("full", &full[..]),
        ("two", "copper zinc"),
        ("one", "nickel copper"),
        ("mary", "Mary signed the contact form"),
        ("mark", "Mark called about the contract"),
        ("lena", "lena"),
        ("lina", "lina"),
        ("luna", "luna"),
        ("hall", "a town hall"),
        ("wire", "a wire fence"),
        ("garden", "garden"),
        ("gate", "gate mends"),
        ("apartment", "apartment"),
        ("hanna", "Hanna moved to Berlin"),
        ("anna", "Anna called on Monday"),
        ("soap", "the soap has a fair price"),
        ("ruth", "Ruth is allergic to nuts"),
        ("right", "the warranty of the kettle, and a manual"),
        ("wrong", "a kettel manual"),
    ];
    let mut batch = Vec::from(batch.map(|(id, said)| tagged(id, said, b"ws:a")));
    batch.push(tagged("slip", "nikcel", b"ws:b"));
    batch.push(tagged("slip 2", "irno", b"ws:b"));
    batch.push(tagged("other ruth", "Ruth", b"ws:b"));
    batch.push(tagged("gone", "Ruth", b"ws:a"));
    index.apply(&[], batch).expect("a batch");
    let gone = [Bytes::from("gone")];
    assert_eq!(index.apply(&gone, Vec::new()).expect("a removal"), 1);
    let all = Filter::default();
    for (query, filter, want) in [
        ("copper zinc nikcel", &all, "full Guessed, two Most"),
        ("zinc nikcel", &all, "full Guessed, slip Weak, two Weak"),
        ("anna berlin", &all, "hanna Guessed, anna Weak"),
        ("ruth soup rice", &of_a(), "soap Most, ruth Weak"),
        ("nikcel", &all, "slip All"),
        ("copper zinc nikcel irno", &all, "full Guessed, two Weak"),
        ("warrnty kettel manual", &all, "right Guessed, wrong Most"),
        ("copper zinc iron nikcel", &all, "full Guessed"),
        ("copper zinc iron silver nikcel", &all, "full Most"),
        ("copper zinc iron silver nikcel", &of_a(), "full Guessed"),
        ("mark signed contract", &all, "mark Most"),
        ("lena lina", &all, "lena Weak, lina Weak"),
        ("moscow wall fall", &all, ""),
        ("fire safety workshop", &all, ""),
        ("gaten xylophone", &all, ""),
        ("gardem xylophone", &all, "garden Weak"),
        ("gaten mends quartz xylophone", &all, "gate Weak"),
        (
            "who sent the apartmnet inspection papers",
            &all,
            "apartment Weak",
        ),
    ] {
        let (hits, _, cut) = fits(&index, query, filter);
        assert_eq!((&hits[..], cut), (want, false), "{query:?}");
    }
    let scores = fits(&index, "copper zinc nikcel", &all).1;
    assert!(scores[0] < scores[1], "by fit, not by score: {scores:?}");
}

/// Which words are tried depends on the query and on the living documents that pass the filter: not
/// on what was removed, nor on how the documents were put in, to the last bit of a score. Of the
/// words close to one, 20: those in most documents, equal ones by the alphabet. Of the words nobody
/// stored, four: the longest, then by the alphabet.
/// One cut each: removed documents counted, and those outside the filter; what one segment holds;
/// no order of the close words; another limit, either way; no word of a limit that left something
/// out; the order and the number of the words tried; going on with a word that nothing comes near.
#[retcd_test]
fn the_guesses_tried_depend_on_living_texts_alone() {
    let texts = || {
        let mut texts = Vec::new();
        for letter in "abcdfghjklmnopqrtuvwxz".chars() {
            let tag: &[u8] = if "wx".contains(letter) {
                b"ws:b"
            } else {
                b"ws:a"
            };
            texts.push(tagged(&letter.to_string(), &format!("zork{letter}"), tag));
        }
        texts.push(tagged("more", "zorkz lamp", b"ws:a"));
        texts.push(tagged("carpenter", "carpenter", b"ws:b"));
        texts.push(tagged("carpentry", "carpentry", b"ws:a"));
        texts
    };
    let mut at_once = new_index();
    let all = texts().into_iter().rev().collect();
    at_once.apply(&[], all).expect("one batch");

    let mut in_steps = new_index();
    let gone = ["bork", "cork", "dork"];
    let mut first = Vec::from(gone.map(|word| tagged(word, word, b"ws:a")));
    first.extend(texts());
    let steps = first.split_off(18);
    in_steps.apply(&[], first).expect("a batch");
    for one in steps {
        in_steps.apply(&[], vec![one]).expect("a step");
    }
    let removed = gone.map(Bytes::from);
    assert_eq!(in_steps.apply(&removed, Vec::new()).expect("a remove"), 3);
    assert_eq!(held(&in_steps, "bork"), 1, "still in its segment");
    assert!(segments(&in_steps).len() > 1);

    let twenty = "a b c d f g h j k l m more n o p q r t u v z";
    let all = Filter::default();
    for (query, filter, want, cut) in [
        ("zork", &all, twenty, true),
        ("zork", &of_a(), twenty, false),
        // Nothing is close to one of the two words, so the other one is right.
        ("zorka xylophone", &all, "a", false),
        ("carpentet", &all, "carpenter", false),
        ("carpentet", &of_a(), "carpentry", false),
        ("aaqq abqq acqq adqq carpentet", &all, "carpenter", true),
        ("abqq acqq adqq carpentet", &all, "carpenter", false),
        (
            "aaqqxxqqx abqqxxqqx acqqxxqqx adqqxxqqx carpentet",
            &all,
            "",
            true,
        ),
    ] {
        let found = fits(&in_steps, query, filter);
        assert_eq!(found, fits(&at_once, query, filter), "{query:?}");
        let mut ids: Vec<_> = found.0.split(", ").collect();
        ids.iter_mut()
            .for_each(|hit| *hit = hit.split(' ').next().expect("an id"));
        ids.sort_unstable();
        assert_eq!((&ids.join(" ")[..], found.2), (want, cut), "{query:?}");
    }
}

/// What shows while somebody types: the last word may be only the beginning of one. It waits while
/// it says too little, never counts as a mistake, and a stored word still stands for one typed
/// word.
/// One cut each: no beginning looked for, or also after a space; one letter more and less; a wait
/// for no common word, or for a name, or for the only word; one letter alone is a beginning; common
/// words found beside other words; the stored words of a finished word, or those a guess stands
/// for, counted for the unfinished one; a word typed again counted again; a waiting word that lifts
/// nothing, or that counts beside common words only; what counts less for the order, and counted
/// once; a guess for the unfinished word.
#[retcd_test]
fn the_last_word_may_be_only_the_beginning_of_one() {
    let mut index = new_index();
    let batch = [
        ("tandem", "red tandem bicycle"),
        ("blue", "blue bicycle"),
        ("wine", "red wine"),
        ("cat", "lost cat"),
        ("books", "catalogue of books"),
        ("invoice", "invoice 4471"),
        ("receipt", "receipt from john"),
        ("a plan", "plan with an end"),
        ("plan b", "plan b at the end"),
        ("about", "what was it about"),
        ("tyres", "new tyres"),
        ("paper", "newspaper"),
        ("box", "lamp for somebody"),
        ("painted", "painted"),
        ("painter", "painter"),
        ("son", "son of Will"),
        ("willow", "willow"),
        ("lina", "Lina called"),
        ("lena", "Lena swims"),
        ("signed", "Contract signed in May"),
        ("boat", "Jack called about the boat"),
        ("smith", "jack smith"),
    ];
    let mut batch = Vec::from(batch.map(|(id, said)| tagged(id, said, b"ws:a")));
    batch.push(tagged("gone", "red bicycle", b"ws:a"));
    batch.push(tagged("other", "red bicycle", b"ws:b"));
    index.apply(&[], batch).expect("a batch");
    let gone = [Bytes::from("gone")];
    assert_eq!(index.apply(&gone, Vec::new()).expect("a removal"), 1);
    let while_typing = |words: &str| shown(&index, &words_so_far(words), &of_a());
    for (words, want) in [
        ("red b", "wine All, tandem All"),
        ("red bi", "wine All, tandem All"),
        ("red bic", "tandem All"),
        ("red bic ", "wine Weak, tandem Weak"),
        ("red zeb", "wine Weak, tandem Weak"),
        ("the bic", "blue All, tandem All"),
        ("cat", "cat All, books All"),
        ("cat ", "cat All"),
        ("447", "invoice All"),
        // Two letters, and one that is a word.
        ("bi", ""),
        ("b", "plan b All"),
        // `fro` can become `from`. `Som` is a name, and that `somebody` is none.
        ("receipt fro", "receipt All"),
        ("receipt som", "receipt All"),
        ("lamp Som", "box Weak"),
        ("about Will", "son All, willow All"),
        // Two common words: as any search of these alone.
        ("about will", "about All, boat All"),
        ("new", "tyres All, paper All"),
        ("wha", "about All"),
        // The letter counts for nothing, but for the order.
        ("plan b", "plan b All, a plan All"),
        ("what about the", "about All"),
        // `painted` is the same word, and `painter` another one.
        ("paint", "painted All, painter All"),
        ("bicylce", ""),
        ("bicylce ", "blue Guessed, tandem Guessed"),
        ("recipt joh", "receipt Guessed"),
        ("lena lin", "lena Weak, lina Weak"),
        ("contract jack con", "smith Weak, signed Weak, boat Weak"),
        ("jack smith jack", "smith All"),
    ] {
        assert_eq!(while_typing(words).0, want, "{words:?}");
    }
    assert_eq!(while_typing("what about the"), while_typing("what about "));
    assert_eq!(while_typing(""), fits(&index, "", &of_a()), "nothing typed");
    // Nothing else begins so, or only its plural: the same score as the finished word, to the last
    // bit.
    for words in ["boat", "books", "painted", "tyre"] {
        let finished = fits(&index, words, &of_a());
        assert_eq!(while_typing(words), finished, "{words:?}");
    }
}

/// Nothing typed: the newest first, and those without a date last. Equal ones keep their order,
/// wherever an edit or a merge puts them.
#[retcd_test]
fn without_words_the_newest_comes_first_in_an_order_that_stays() {
    let dated = |id: &str, version| {
        let mut changed = text(id, version, "egg");
        if let Found::Text(text) = &mut changed.found {
            text.when = match &id[..1] {
                "n" => Some(3),
                "e" => Some(-2),
                _ => None,
            };
        }
        changed
    };
    let want = ["n1", "e1", "e2", "e3", "u1", "u2"];
    let mut index = new_index();
    let batch = ["u2", "e3", "e1", "n1", "u1", "e2"].map(|id| dated(id, 1));
    index.apply(&[], batch.into()).expect("a batch");
    let (mut before, mut merges) = (segments(&index), 0);
    for (version, id) in (2..32).zip(want.iter().cycle()) {
        let ids = Arc::new(index.view(None, false)).ids("");
        assert_eq!(ids, want, "before edit {version}");
        index.apply(&[], vec![dated(id, version)]).expect("an edit");
        let now = segments(&index);
        merges += usize::from(now.len() < before.len());
        before = now;
    }
    assert!(merges > 0);
}

/// The documents `message` recalls, best first.
fn recalled(index: &WorkspaceIndex, message: &str) -> Vec<String> {
    recalled_with(index, message, "", &Filter::default(), 0)
}

fn recalled_with(
    index: &WorkspaceIndex,
    said: &str,
    pasted: &str,
    filter: &Filter,
    now: i64,
) -> Vec<String> {
    let view = Arc::new(index.view(None, false));
    let found = Arc::clone(&view).recall(said, pasted, filter, now);
    let found = found.expect("a recall");
    let hits = found.found.map(|(score, at, ())| view.hit(score, at));
    hits.map(|hit| String::from_utf8(hit.expect("a hit").id.to_vec()).expect("a text id"))
        .collect()
}

/// The same texts give the same answer, to the last bit of every score, however they were put in:
/// all at once, or in small steps with edits, and with texts removed whose words are still held.
/// One cut each: the mean length of a segment for that of all that pass, red for a score; equal
/// scores by their place in the index, red for the order of the eggs; removed texts counted when the
/// rarest words of a long message are chosen, red for the long message, which has 13 words.
#[retcd_test]
fn an_answer_depends_on_the_texts_alone() {
    let rare = |n: usize| format!("w{:02}", n % 13);
    // Each holds five of the thirteen, so `w12` is one of the rarest.
    let mut texts: Vec<_> = (0..25)
        .map(|n| {
            let rare: Vec<_> = (n..n + 5).map(rare).collect();
            let long = "pad ".repeat(n * 17 % 40);
            (
                format!("t{n:02}"),
                format!("lamp {} {long}", rare.join(" ")),
            )
        })
        .collect();
    for id in ["egg-2", "egg-4", "egg-3", "egg-1"] {
        texts.push((id.to_owned(), "egg kettle".to_owned()));
    }
    let when = |id: &str| match id {
        "egg-3" => Some(1),
        "egg-4" => Some(2),
        _ => None,
    };
    let changed = |(id, said): &(String, String)| {
        let mut changed = text(id, 1, said);
        if let Found::Text(text) = &mut changed.found {
            text.when = when(id);
        }
        changed
    };
    let mut at_once = new_index();
    let all = texts.iter().rev().map(changed).collect();
    at_once.apply(&[], all).expect("one batch");

    let mut in_steps = new_index();
    let gone: Vec<_> = (0..6).map(|n| format!("x{n}")).collect();
    let before = gone.iter().map(|id| text(id, 1, "w12 lamp pad"));
    let old = text("t24", 0, "w12 egg");
    let first = texts[..20].iter().map(changed);
    let batch = before.chain([old]).chain(first).collect();
    in_steps.apply(&[], batch).expect("the first batch");
    for one in &texts[20..] {
        in_steps.apply(&[], vec![changed(one)]).expect("a step");
    }
    let gone: Vec<_> = gone.into_iter().map(Bytes::from).collect();
    assert_eq!(in_steps.apply(&gone, Vec::new()).expect("a remove"), 6);
    assert_eq!(held(&at_once, "w12"), 9);
    assert_eq!(held(&in_steps, "w12"), 9 + 6, "the removed ones too");
    assert!(segments(&in_steps).len() > 1);

    let now = 10 * 365 * 24 * 60 * 60 * 1_000;
    let every: Vec<_> = (0..13).map(rare).collect();
    let every = every.join(" ");
    let answers = |index: &WorkspaceIndex, asked: &str| {
        let view = Arc::new(index.view(None, false));
        let filter = Filter::default();
        let recall = Arc::clone(&view).recall(asked, "", &filter, now);
        let recall = recall.expect("a recall").found;
        let recall: Vec<_> = recall.map(|(score, at, ())| (score, at)).collect();
        let typed = Arc::clone(&view).search(&words_of(asked), &filter);
        let typed = typed.expect("a search").ranking.found;
        let typed: Vec<_> = typed.map(|(score, at, _)| (score, at)).collect();
        [recall, typed].map(|found| {
            let hits = found.into_iter().map(|(score, at)| {
                let id = view.hit(score, at).expect("a hit").id;
                (String::from_utf8(id.to_vec()).expect("a text id"), score)
            });
            hits.collect::<Vec<_>>()
        })
    };
    for asked in ["lamp", "w03 lamp", "who has the lamp of w12", "egg", &every] {
        let found = answers(&in_steps, asked);
        assert_eq!(found, answers(&at_once, asked), "{asked:?}");
        assert!(found.iter().all(|hits| hits.len() > 3), "{asked:?}");
    }
    for eggs in answers(&in_steps, "egg") {
        let ids: Vec<_> = eggs.iter().map(|(id, _)| &id[..]).collect();
        assert_eq!(ids, ["egg-4", "egg-3", "egg-1", "egg-2"], "newest first");
    }
}

/// Which documents a message recalls. One word is enough only for a message of at most three, and
/// words that nobody stored count for that, but common words do not; else two. They need 30% of the
/// weight, and rare words weigh most. The best one comes first.
#[retcd_test]
fn a_message_recalls_what_holds_enough_of_its_rare_words() {
    let mut index = new_index();
    let mut batch: Vec<_> = (0..20)
        .map(|n| text(&format!("d{n:02}"), 1, "the usual words of it"))
        .collect();
    batch.push(text("boat", 1, "the harbour repair of the boat"));
    batch.push(text("both", 1, "harbour and invoice"));
    batch.push(text("bill", 1, "the invoice"));
    index.apply(&[], batch).expect("a batch");
    for (message, want) in [
        ("harbour", &["both", "boat"][..]),
        ("harbour qqq zzz", &["both", "boat"]),
        ("harbour qqq zzz yyy", &[]),
        ("harbour harbour harbour harbour", &["both", "boat"]),
        ("qqq zzz harbour invoice", &["both"]),
        // The common words do not count, so these are three words.
        ("is a harbour invoice paid", &["both", "bill", "boat"]),
        // `usual` and `words` are two words, and weigh next to nothing here.
        ("usual words harbour repair boat", &["boat"]),
        ("qqq", &[]),
        ("", &[]),
    ] {
        assert_eq!(recalled(&index, message), want, "{message:?}");
    }
    // `bill` holds two of these, and the rare one is most of their weight.
    assert_eq!(recalled(&index, "the invoice"), ["bill", "both"]);
}

/// Only the 12 rarest words count. Here 12 are in one document and 8 more in two others, which
/// would have 30% of the weight of all 20.
#[retcd_test]
fn a_long_message_is_its_twelve_rarest_words() {
    let mut index = new_index();
    let many = |letter: &str, count| -> String {
        let words = (0..count).map(|n| format!("{letter}{n} "));
        words.collect()
    };
    let (rare, common) = (many("r", 12), many("c", 8));
    let mut batch: Vec<_> = (0..20)
        .map(|n| text(&format!("d{n:02}"), 1, "something else"))
        .collect();
    batch.push(text("rare", 1, &rare));
    batch.push(text("common", 1, &common));
    batch.push(text("common too", 1, &common));
    index.apply(&[], batch).expect("a batch");
    assert_eq!(recalled(&index, &format!("{common}{rare}")), ["rare"]);
    let fewer = many("r", 11);
    assert_eq!(
        recalled(&index, &format!("{common}{fewer}")),
        ["rare"],
        "the 12th is one common word, and a document needs two"
    );
    assert_eq!(recalled(&index, &common).len(), 2);
}

/// A word that only removed documents held is a word nobody stored: it takes no part of the weight,
/// although the index may still hold it.
#[retcd_test]
fn the_words_of_a_removed_document_weigh_nothing() {
    let mut index = new_index();
    let mut batch: Vec<_> = (0..20)
        .map(|n| text(&format!("d{n:02}"), 1, "something else"))
        .collect();
    batch.push(text("gone", 1, "ghost wraith"));
    batch.push(text("here", 1, "harbour"));
    index.apply(&[], batch).expect("a batch");
    let message = "ghost wraith harbour";
    assert_eq!(recalled(&index, message), ["gone", "here"]);
    let gone = [Bytes::from("gone")];
    assert_eq!(index.apply(&gone, Vec::new()).expect("a remove"), 1);
    assert_eq!(held(&index, "ghost"), 1, "still in the segment");
    assert_eq!(recalled(&index, message), ["here"]);
}

/// Common words are not looked for, but a message about the speaker's work or back, or that asks who
/// or where, is not left without an answer, however it is put. The word as typed is the better
/// evidence, and another ending is some.
#[retcd_test]
fn a_question_of_common_words_finds_what_it_is_about() {
    let mut index = new_index();
    let texts = [
        ("work", "My work is at the town archive"),
        ("nurse", "I worked as a nurse"),
        ("back", "My back hurts since Tuesday"),
        ("cat", "Our cat hides, they say, when visitors come"),
    ];
    let batch = texts.map(|(id, said)| text(id, 1, said));
    index.apply(&[], batch.into()).expect("a batch");
    for (message, want) in [
        ("Where do I work?", &["work", "nurse"][..]),
        ("where do we work", &["work", "nurse"]),
        ("How is my back?", &["back"]),
        ("Where do I work, zzz?", &["work", "nurse"]),
        ("so where do i work", &["work", "nurse"]),
        ("Hi, where do I work? I forgot.", &["work", "nurse"]),
        ("tell me about work", &["work", "nurse"]),
        ("who can work", &["work", "nurse"]),
        // Not about the speaker and nothing asked, and a word that is no subject.
        ("Thanks, that works!", &[]),
        ("Does it work?", &[]),
        ("What did they say to me?", &[]),
        // The cat is what it is about.
        ("Does my cat work?", &["cat"]),
    ] {
        assert_eq!(recalled(&index, message), want, "{message:?}");
    }
}

/// A capital inside a sentence makes a common word a name.
#[retcd_test]
fn a_common_word_is_looked_for_when_it_is_written_as_a_name() {
    let mut index = new_index();
    let batch = vec![
        text("will", 1, "Will is my lawyer and I say it is ok"),
        text("rain", 1, "rain all day"),
    ];
    index.apply(&[], batch).expect("a batch");
    for (message, want) in [
        ("Call Will", &["will"][..]),
        ("call will", &[]),
        ("Will that do?", &[]),
        ("Thanks. Will do", &[]),
        ("Thanks… Will do", &[]),
        ("They said \"Will do\"", &[]),
        ("ok (Will do)", &[]),
        ("CALL WILL", &[]),
        // Asked for, so it is looked for although it is no name here.
        ("who is will", &["will"]),
        ("That is OK, I think", &[]),
    ] {
        assert_eq!(recalled(&index, message), want, "{message:?}");
    }
}

/// A word finds its other endings, and no other word that begins like it, with or without accents. A
/// word with a digit finds only itself.
#[retcd_test]
fn a_word_finds_its_other_endings() {
    let mut index = new_index();
    let stored = [
        "repaired", "hope", "tries", "capable", "skies", "lying", "carpet", "x4471", "ued", "Café",
        "İzmir",
    ];
    let batch = stored.map(|word| text(word, 1, word));
    index.apply(&[], batch.into()).expect("a batch");
    for (message, want) in [
        ("repairing", Some("repaired")),
        ("hoping", Some("hope")),
        ("trying cry", None),
        ("capabilities", Some("capable")),
        ("sky", Some("skies")),
        ("lying", Some("lying")),
        ("car", None),
        ("x4471", Some("x4471")),
        ("x447", None),
        // Words of one letter have no endings.
        ("u", None),
        // People leave accents out, or type them in.
        ("cafe", Some("Café")),
        ("CAFÉS", Some("Café")),
        // Its lower case is an `i` and a loose dot, which no accent filter takes away.
        ("izmir", Some("İzmir")),
    ] {
        assert_eq!(
            recalled(&index, message),
            Vec::from_iter(want),
            "{message:?}"
        );
    }
    // So it is with typed searches.
    for query in ["cafe", "CAFÉ"] {
        assert_eq!(found(&index, query), [("Café".to_owned(), 1)], "{query:?}");
    }
    // Each document holds one of three words, 33% of the weight: whatever the ending, all of it.
    let found = recalled(&index, "repairing, hoping, capabilities");
    assert_eq!(found.len(), 3, "{found:?}");
}

/// A long paste does not drown the question beside it, nor the other way round. Only a question
/// that is said, and not one in the paste, is judged by common words.
#[retcd_test]
fn a_pasted_text_is_judged_apart() {
    let mut index = new_index();
    let batch = vec![
        text("boat", 1, "the harbour repair of the boat"),
        text("list", 1, "copper zinc nickel iron silver gold tin lead"),
        text("work", 1, "my work with Will"),
    ];
    index.apply(&[], batch).expect("a batch");
    let question = "Who paid the harbour repair last spring?";
    let paste = "copper zinc nickel iron silver gold tin lead";
    let all = Filter::default();
    let mut both = recalled_with(&index, question, paste, &all, 0);
    both.sort();
    assert_eq!(both, ["boat", "list"]);
    let one = format!("{question} {paste}");
    assert_eq!(recalled(&index, &one), ["list"], "why the two are apart");
    assert!(recalled_with(&index, "", "Where do I work?", &all, 0).is_empty());
    assert_eq!(recalled_with(&index, "", "ask Will", &all, 0), ["work"]);
}

/// Of the same words, the newer text comes first, and one without a date last. Also when the newest
/// fits a little less, as a longer one does, so that it is not the order of equal scores.
#[retcd_test]
fn of_the_same_words_the_newer_text_comes_first() {
    const DAY: i64 = 86_400_000;
    let now = 1_000 * DAY;
    let of = |id: &str, when| {
        let said = match id {
            "today" => "my parking place again",
            _ => "my parking place",
        };
        let mut changed = text(id, 1, said);
        if let Found::Text(text) = &mut changed.found {
            text.when = when;
        }
        changed
    };
    let mut index = new_index();
    let batch = vec![
        of("undated", None),
        of("a month", Some(now - 30 * DAY)),
        of("today", Some(now)),
        of("two months", Some(now - 60 * DAY)),
    ];
    index.apply(&[], batch).expect("a batch");
    let all = Filter::default();
    assert_eq!(
        recalled_with(&index, "parking", "", &all, now),
        ["today", "a month", "two months", "undated"]
    );
    assert_eq!(newness(Some(now - 30 * DAY), now), 0.75);
    assert_eq!(newness(Some(now + 30 * DAY), now), 1.0, "as new");
}

/// What a filter lets through, by dates, by a text's own tags and those of its group, and by group.
/// A word that only the others hold is an unknown one.
#[retcd_test]
fn a_filter_is_passed_by_date_tag_and_group() {
    const C: &str = "the third group.";
    const MARCH_1: i64 = 1_772_323_200_000;
    const MARCH_5: i64 = MARCH_1 + 4 * 86_400_000;
    let tag = Bytes::from_static;
    let mut index = new_index();
    let mut batch = Vec::new();
    for (id, of_group, own, when, said) in [
        (
            A,
            &b"ws:a"[..],
            Some(&b"home"[..]),
            Some(MARCH_1),
            "an invoice",
        ),
        (B, b"ws:b", None, Some(MARCH_5), "the invoice of a plumber"),
        (C, b"ws:a", None, None, "one more invoice"),
    ] {
        let group = group_of(id.as_bytes()).expect("a group");
        index.set_facts(group, 1, GroupState::Live([tag(of_group)].into()));
        let mut changed = text(id, 1, said);
        if let Found::Text(text) = &mut changed.found {
            text.when = when;
            text.tags = own.map(tag).into_iter().collect();
        }
        batch.push(changed);
    }
    index.apply(&[], batch).expect("a batch");
    let counted = index.text_bytes([Bytes::from(A)].iter());
    assert_eq!(counted, "an invoice".len() + "home".len());
    let all = Filter::default;
    let tags = |tags: &[&[&'static [u8]]]| Filter {
        tags: tags
            .iter()
            .map(|any| any.iter().map(|one| tag(one)).collect())
            .collect(),
        ..all()
    };
    let from = |from| Filter {
        from: Some(from),
        ..all()
    };
    let before = |before| Filter {
        before: Some(before),
        ..all()
    };
    for (filter, want) in [
        (all(), &[A, B, C][..]),
        (from(MARCH_1), &[A, B]),
        (from(MARCH_1 + 1), &[B]),
        (before(MARCH_5), &[A]),
        (before(MARCH_5 + 1), &[A, B]),
        (tags(&[&[b"ws:a"]]), &[A, C]),
        (tags(&[&[b"ws:a"], &[b"home"]]), &[A]),
        (tags(&[&[b"home", b"ws:b"]]), &[A, B]),
        (tags(&[&[b"ws:"]]), &[]),
        (
            Filter {
                not_tags: vec![tag(b"home")],
                ..all()
            },
            &[B, C],
        ),
        (
            Filter {
                not_groups: vec![*b"the first group."],
                ..all()
            },
            &[B, C],
        ),
    ] {
        let mut found = recalled_with(&index, "invoice", "", &filter, 0);
        found.sort();
        let mut want = want.to_vec();
        want.sort_unstable();
        assert_eq!(found, want, "{filter:?}");
    }
    // `plumber` would have most of the weight here.
    let of_a = tags(&[&[b"ws:a"]]);
    let found = recalled_with(&index, "invoice plumber", "", &of_a, 0);
    assert_eq!(found.len(), 2, "{found:?}");
}
