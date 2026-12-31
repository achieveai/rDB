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
        found: Found::Text(text.to_owned()),
    }
}

/// Two documents of one group each, whose facts [`with_facts`] says are read.
const A: &str = "the first group.";
const B: &str = "the other group.";

fn with_facts() -> WorkspaceIndex {
    let mut index = new_index();
    for id in [A, B] {
        let group = group_of(id.as_bytes()).expect("a group");
        index.set_facts(group, 1, GroupState::Live);
    }
    index
}

/// The ids and versions of every document that holds the words of `query`, in id order.
fn found(index: &WorkspaceIndex, query: &str) -> Vec<(String, u64)> {
    let view = index.view(None, false);
    let (hits, matched) = view.search(&words(query), 100).expect("search");
    assert_eq!(hits.len(), matched, "every match fits the limit here");
    let mut found: Vec<_> = hits
        .into_iter()
        .map(|hit| {
            let id = String::from_utf8(hit.id.to_vec()).expect("a text id");
            (id, hit.version)
        })
        .collect();
    found.sort();
    found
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

/// Best first, at most `limit`, every match counted, and every word needed.
#[retcd_test]
fn a_search_needs_every_word_and_counts_past_the_limit() {
    let mut index = new_index();
    let mut batch: Vec<_> = (0..9)
        .map(|n| text(&format!("d{n}"), 1, "red and a good many other words"))
        .collect();
    batch.push(text("best", 1, "red red"));
    batch.push(text("blue", 1, "blue-red"));
    index.apply(&[], batch).expect("a batch");
    let view = index.view(None, false);
    let (hits, matched) = view.search(&words("red"), 3).expect("search");
    assert_eq!((hits.len(), matched), (3, 11));
    assert_eq!(&hits[0].id[..], b"best");
    assert!(hits.windows(2).all(|pair| pair[0].score >= pair[1].score));
    assert_eq!(found(&index, "Red BLUE"), [("blue".to_owned(), 1)]);
    assert_eq!(found(&index, "blue green"), []);
}

/// The documents `message` recalls, best first.
fn recalled(index: &WorkspaceIndex, message: &str) -> Vec<String> {
    let view = Arc::new(index.view(None, false));
    let found = Arc::clone(&view).recall(words(message)).expect("a recall");
    let hits = found.found.map(|(score, at)| view.hit(score, at));
    hits.map(|hit| String::from_utf8(hit.expect("a hit").id.to_vec()).expect("a text id"))
        .collect()
}

/// Which documents a message recalls. One word is enough only for a message of at most three, and
/// words that nobody stored count for that; else two. They need 30% of the weight, and rare words
/// weigh most. The best one comes first.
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
        ("is a harbour invoice paid", &["both"]),
        // `the` and `usual` are two words, and weigh next to nothing here.
        ("the usual harbour repair boat", &["boat"]),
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
