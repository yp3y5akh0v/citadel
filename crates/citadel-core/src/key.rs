//! Keys as a tree orders them: by their bytes.

/// The least key that sorts after every key beginning with `prefix`, if there is one: the
/// end of the range those keys fill.
pub fn prefix_end(prefix: &[u8]) -> Option<Vec<u8>> {
    let last = prefix.iter().rposition(|&byte| byte != u8::MAX)?;
    let mut end = prefix[..=last].to_vec();
    end[last] += 1;
    Some(end)
}

#[cfg(test)]
#[path = "key_tests.rs"]
mod tests;
