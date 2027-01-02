//! The stored bytes, against the six examples of the design. No database.

use config_log::retcd_test;

use super::*;

pub(crate) fn hex(text: &str) -> Vec<u8> {
    let digits: String = text.split_whitespace().collect();
    (0..digits.len())
        .step_by(2)
        .map(|at| u8::from_str_radix(&digits[at..at + 2], 16).expect("two hex digits"))
        .collect()
}

/// What a push of `user` answers when one of its reads is refused with `error`.
pub(crate) fn refused_read(user: &ScopedDb, error: ApiError) -> PushError {
    Space::new("push", user, 1, Duration::ZERO).wrote_nothing(error)
}

fn document(tags: &[&'static str], when: Option<i64>) -> Document {
    Document {
        rest: Bytes::new(),
        when,
        tags: tags.iter().copied().map(Bytes::from).collect(),
        text: "Hi".to_owned(),
    }
}

fn live(document: Document) -> Record {
    Record::Live {
        when: document.when,
        tags: document.tags,
        text: document.text,
        life: None,
    }
}

/// Every record a build writes, byte for byte, and read back. A build that writes one byte
/// differently leaves texts that no later build may find.
#[retcd_test]
fn the_eight_records_are_the_designs_bytes_both_ways() {
    let dated = hex(
        "FF 01  00 00 00 1F  A2  64 74 61 67 73  81  49 6B 69 6E 64 3A 74 75 72 6E \
         64 77 68 65 6E  1B 00 00 01 A2 2E E6 B0 00  48 69",
    );
    // 1 December 2026, 00:00 UTC.
    let turn = document(&["kind:turn"], Some(1_796_083_200_000));
    assert_eq!(text_value(&turn).expect("a text")[..], dated);
    assert_eq!(Record::of_text(&dated), live(turn));

    let bare = hex("FF 01  00 00 00 07  A1  64 74 61 67 73  80  48 69");
    let plain = document(&[], None);
    assert_eq!(text_value(&plain).expect("a text")[..], bare);
    assert_eq!(Record::of_text(&bare), live(plain));

    // Written from slice 4 on. Read, and refused to a push, from the first.
    let removed = hex("FF 01  00 00 00 0A  A1  67 64 65 6C 65 74 65 64  F5");
    let mark = Record::Deleted { life: None };
    assert_eq!(Record::of_text(&removed), mark);

    let facts = hex("FF 01  A1  64 74 61 67 73  81  47 77 73 3A 68 6F 6D 65");
    let home = vec![Bytes::from("ws:home")];
    assert_eq!(facts_value(&home).expect("facts")[..], facts);
    let read = Record::Live {
        when: None,
        tags: home.clone(),
        text: String::new(),
        life: None,
    };
    assert_eq!(Record::of_facts(&facts), read);

    // The same group, restored in place of a mark at version 500. A move keeps the field.
    let life = "64 6C 69 66 65";
    let facts = hex(&format!(
        "FF 01  A2  {life}  19 01 F4  64 74 61 67 73  81  47 77 73 3A 68 6F 6D 65"
    ));
    let tags = tags_value(&home).expect("tags");
    assert_eq!(restored_facts(tags.clone(), 500)[..], facts);
    let read = Record::Live {
        when: None,
        tags: home,
        text: String::new(),
        life: Some(500),
    };
    assert_eq!(Record::of_facts(&facts), read);
    assert_eq!(retagged(&facts, tags).expect("facts")[..], facts);
    for other in ["20", "F5", "61 35"] {
        let facts = hex(&format!("FF 01  A2  {life}  {other}  64 74 61 67 73  80"));
        assert_eq!(Record::of_facts(&facts), Record::Unreadable, "{other}");
    }

    let deleted = hex("FF 01  A1  67 64 65 6C 65 74 65 64  F5");
    assert_eq!(deleted_facts(None)[..], deleted);
    assert_eq!(Record::of_facts(&deleted), mark);

    // A mark in place of facts at version 500. Whatever stands beside `deleted`, the group is
    // deleted.
    let again = |version| {
        let deleted = "67 64 65 6C 65 74 65 64  F5";
        hex(&format!("FF 01  A2  {life}  {version}  {deleted}"))
    };
    assert_eq!(deleted_facts(Some(500))[..], again("19 01 F4"));
    for (stored, life) in [("19 01 F4", Some(500)), ("61 35", None)] {
        let read = Record::of_facts(&again(stored));
        assert_eq!(read, Record::Deleted { life }, "{stored}");
    }

    let marker = marker();
    assert_eq!(marker.id[..], hex("FF 66 74 73 30"));
    assert_eq!(marker.value[..], hex("FF 01"));
    assert_eq!(text_key(b"g")[..], hex("FF 66 74 73 31 67"));
    assert_eq!(facts_key(&[7; 16])[..6], hex("FF 66 74 73 32 07"));
}

/// Tags are stored in byte order, each once, and read back so. A record that has them another way
/// is broken. 1 to 64 bytes each, and 32 different ones.
#[retcd_test]
fn tags_are_stored_in_order_and_each_once_and_have_limits() {
    let pushed = document(&["b", "a", "aa", "b"], None);
    let in_order = "83  41 61  42 61 61  41 62";
    let stored = hex(&format!(
        "FF 01  00 00 00 0E  A1  64 74 61 67 73  {in_order}  48 69"
    ));
    assert_eq!(text_value(&pushed).expect("a text")[..], stored);
    let read = document(&["a", "aa", "b"], None);
    assert_eq!(Record::of_text(&stored), live(read.clone()));
    let facts = hex(&format!("FF 01  A1  64 74 61 67 73  {in_order}"));
    assert_eq!(facts_value(&pushed.tags).expect("facts")[..], facts);
    for other in ["83  41 62  41 61  42 61 61", "83  41 61  41 61  41 62"] {
        let facts = hex(&format!("FF 01  A1  64 74 61 67 73  {other}"));
        assert_eq!(Record::of_facts(&facts), Record::Unreadable, "{other}");
    }

    let long = |len| vec![Bytes::from(vec![b'x'; len])];
    let many = |count: u8| (0..count).map(|n| Bytes::from(vec![n])).collect::<Vec<_>>();
    for (tags, taken) in [
        (long(0), false),
        (long(1), true),
        (long(64), true),
        (long(65), false),
        (many(32), true),
        ([many(32), many(32)].concat(), true),
        (many(33), false),
    ] {
        let said = checked(&tags);
        assert_eq!(said.is_ok(), taken, "{tags:?}: {said:?}");
        assert!(taken || matches!(said, Err(PushError::Invalid(_))));
    }
}
