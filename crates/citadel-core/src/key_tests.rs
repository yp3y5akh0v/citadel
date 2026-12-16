use super::*;

#[test]
fn the_end_of_a_prefix_is_the_least_key_after_every_key_that_begins_with_it() {
    assert_eq!(prefix_end(b"ab"), Some(b"ac".to_vec()));
    assert_eq!(prefix_end(&[1, u8::MAX]), Some(vec![2]));
    assert_eq!(prefix_end(&[u8::MAX, u8::MAX]), None);
    assert_eq!(prefix_end(b""), None);
}

#[test]
fn every_key_with_a_prefix_lies_before_its_end_and_no_other_key_at_or_after_the_prefix_does() {
    let prefix = [3, u8::MAX];
    let end = prefix_end(&prefix).unwrap();
    for key in [
        &[3, u8::MAX][..],
        &[3, u8::MAX, 0],
        &[3, u8::MAX, u8::MAX, 9],
    ] {
        assert!(key >= &prefix[..] && key < end.as_slice(), "{key:?}");
    }
    for key in [&[4][..], &[4, 0], &[200]] {
        assert!(key >= end.as_slice(), "{key:?}");
    }
}
