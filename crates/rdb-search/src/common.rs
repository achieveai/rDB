//! The English words that say little about what a message is about. Neither a recall nor a typed
//! search looks for them, unless a question has no other.

/// The common words, in byte order. With the pieces that a cut at an apostrophe leaves, such as `don` and `t`.
#[rustfmt::skip]
const COMMON: &[&str] = &[
    "a", "about", "above", "actually", "after", "afternoon", "again", "against", "ago", "ah", "ain", "all",
    "almost", "alright", "also", "although", "always", "am", "an", "and", "another", "any", "anybody", "anyone",
    "anything", "anyway", "are", "aren", "around", "as", "ask", "asked", "at", "away", "awesome",
    "back", "bad", "basically", "be", "because", "been", "before", "being", "below", "best", "better", "between",
    "both", "but", "by", "bye",
    "came", "can", "cannot", "case", "come", "comes", "cool", "correct", "could", "couldn",
    "d", "day", "days", "describe", "did", "didn", "different", "do", "does", "doesn", "doing", "don", "done",
    "down", "during",
    "each", "either", "else", "enough", "etc", "even", "evening", "ever", "every", "everybody", "everyone",
    "everything", "exactly", "example", "excellent", "explain",
    "far", "feel", "few", "find", "fine", "first", "for", "forget", "found", "from", "further",
    "gave", "get", "gets", "getting", "give", "given", "gives", "go", "goes", "going", "gone", "good", "got",
    "great",
    "had", "hadn", "happen", "happened", "has", "hasn", "have", "haven", "having", "he", "hello", "help", "her",
    "here", "hers", "herself", "hey", "hi", "him", "himself", "his", "hm", "hmm", "hope", "how", "however",
    "i", "idea", "if", "im", "in", "instead", "into", "is", "isn", "it", "its", "itself",
    "just",
    "keep", "kind", "knew", "know", "known", "knows",
    "last", "later", "least", "less", "let", "lets", "like", "little", "ll", "lol", "long", "look", "looking",
    "looks", "lot", "lots",
    "m", "made", "make", "makes", "making", "many", "matter", "may", "maybe", "me", "mean", "means", "meant",
    "might", "mind", "mine", "minute", "minutes", "moment", "month", "months", "more", "morning", "most", "much",
    "must", "my", "myself",
    "need", "needed", "needs", "neither", "never", "new", "next", "nice", "no", "nobody", "none", "nope", "nor",
    "not", "nothing", "now",
    "o", "of", "off", "often", "oh", "ok", "okay", "on", "once", "one", "ones", "only", "or", "other", "others",
    "otherwise", "our", "ours", "ourselves", "out", "over", "own",
    "part", "perfect", "perhaps", "please", "possible", "probably", "put",
    "quite",
    "rather", "re", "really", "remember", "remind", "right",
    "s", "said", "same", "saw", "say", "saying", "says", "see", "seem", "seems", "seen", "she", "should",
    "shouldn", "show", "since", "so", "some", "somebody", "someone", "something", "soon", "sorry", "sort",
    "sounds", "still", "stuff", "such", "suggest", "sure",
    "t", "take", "taken", "takes", "talk", "tell", "than", "thank", "thanks", "that", "the", "their", "theirs",
    "them", "themselves", "then", "there", "these", "they", "thing", "things", "think", "this", "those",
    "though", "thought", "through", "thx", "till", "time", "times", "to", "today", "together", "told",
    "tomorrow", "tonight", "too", "took", "towards", "tried", "try", "trying",
    "under", "until", "up", "upon", "us", "use", "used", "using", "usually",
    "ve", "very",
    "want", "wanted", "wants", "was", "wasn", "way", "ways", "we", "week", "weeks", "welcome", "well", "went",
    "were", "weren", "what", "whatever", "when", "where", "whether", "which", "while", "who", "whole", "whom",
    "whose", "why", "will", "with", "within", "without", "won", "wonder", "wondering", "work", "working",
    "works", "would", "wouldn", "write", "wrong",
    "yeah", "year", "years", "yep", "yes", "yesterday", "yet", "you", "your", "yours", "yourself",
];

/// A message with one of [`ASKING`] and no telling word is judged by these, by their stems: `Where do I
/// work?`, `tell me about my back`. A word gets in when it is common, and people also have it, do it or go
/// there, so that it can be all that a question is about. Verbs of talking and thinking, such as `say`
/// and `know`, do not: they are in too many questions to an assistant.
pub(crate) const SUBJECTS: &[&str] = &["back", "go", "may", "will", "work", "write"];

/// The speaker, alone or with others, and the words that ask.
#[rustfmt::skip]
pub(crate) const ASKING: &[&str] = &[
    "how", "i", "me", "mine", "my", "our", "us", "we", "what", "when", "where", "which", "who", "whom", "whose",
    "why",
];

/// Whether `word`, in lower case, is one of `list`, which is in byte order.
pub(crate) fn is_in(list: &[&str], word: &str) -> bool {
    list.binary_search(&word).is_ok()
}

/// Whether `word`, in lower case, is a common one.
pub(crate) fn is_common(word: &str) -> bool {
    is_in(COMMON, word)
}

/// Whether a common word is `beginning`, in lower case, or begins so.
pub(crate) fn begins_common(beginning: &str) -> bool {
    let first = COMMON.partition_point(|word| *word < beginning);
    let word = COMMON.get(first);
    word.is_some_and(|word| word.starts_with(beginning))
}

#[cfg(test)]
#[config_log_macros::retcd_test]
fn the_lists_are_in_order() {
    for list in [COMMON, ASKING] {
        assert!(list.is_sorted());
    }
    assert!(SUBJECTS.iter().all(|word| is_common(word)));
}
