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
        text: Some(text.to_owned()),
    }
}

/// The ids and versions of every document that holds the words of `query`, in id order.
fn found(index: &WorkspaceIndex, query: &str) -> Vec<(String, u64)> {
    let (hits, matched) = index.search(&words(query), 100).expect("search");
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
    let term = Term::from_field_text(index.text, word);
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
    let mut index = new_index();
    index
        .apply(&[], vec![text("a", 1, "Alpha one"), text("b", 1, "alpha")])
        .expect("two documents");
    assert_eq!(
        found(&index, "ALPHA"),
        [("a".to_owned(), 1), ("b".to_owned(), 1)]
    );
    for version in 2..=6 {
        let new = text("a", version, &format!("beta round{version}"));
        index.apply(&[], vec![new]).expect("an edit");
        assert_eq!(found(&index, "beta"), [("a".to_owned(), version)]);
    }
    assert_eq!(found(&index, "one"), []);
    assert_eq!(found(&index, "round5"), []);
    assert_eq!(found(&index, "alpha"), [("b".to_owned(), 1)]);
    assert_eq!(index.documents(), 2);
    // Each counts its text, its id twice, and the rest.
    assert_eq!(
        index.charge(),
        (11 + 2 + PER_DOCUMENT) + (5 + 2 + PER_DOCUMENT)
    );
    assert_eq!(
        (index.len_at(b"a", 6), index.len_at(b"a", 5)),
        (Some(11), None)
    );

    let gone = [Bytes::from("a"), Bytes::from("never")];
    assert_eq!(index.apply(&gone, Vec::new()).expect("a remove"), 1);
    assert_eq!(found(&index, "beta"), []);
    assert_eq!((index.documents(), index.charge()), (1, 7 + PER_DOCUMENT));
    index
        .apply(&[Bytes::from("b")], Vec::new())
        .expect("the last");
    assert!(index.is_empty());
    assert_eq!(index.charge(), 0);
}

/// A value that is not UTF-8 text drops the words the document had, matches nothing, is known at
/// its version, so it is not read again, and is counted apart.
#[retcd_test]
fn an_unreadable_value_drops_the_old_words_and_is_remembered() {
    let mut index = new_index();
    index
        .apply(&[], vec![text("a", 1, "alpha"), text("b", 1, "alpha")])
        .expect("two documents");
    let broken = Changed {
        text: None,
        ..text("a", 2, "")
    };
    index.apply(&[], vec![broken]).expect("an unreadable value");
    assert_eq!(found(&index, "alpha"), [("b".to_owned(), 1)]);
    assert_eq!((index.documents(), index.unreadable()), (1, 1));
    assert_eq!(index.len_at(b"a", 2), Some(0), "known, so not read again");
    assert_eq!(index.charge(), (2 + PER_DOCUMENT) + (7 + PER_DOCUMENT));
    index
        .apply(&[], vec![text("a", 3, "gamma")])
        .expect("text again");
    assert_eq!((index.documents(), index.unreadable()), (2, 0));
    assert_eq!(found(&index, "gamma"), [("a".to_owned(), 3)]);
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
            .ids_between(after.as_ref(), last.as_ref())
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
    let (hits, matched) = index.search(&words("red"), 3).expect("search");
    assert_eq!((hits.len(), matched), (3, 11));
    assert_eq!(&hits[0].id[..], b"best");
    assert!(hits.windows(2).all(|pair| pair[0].score >= pair[1].score));
    assert_eq!(found(&index, "Red BLUE"), [("blue".to_owned(), 1)]);
    assert_eq!(found(&index, "blue green"), []);
}
