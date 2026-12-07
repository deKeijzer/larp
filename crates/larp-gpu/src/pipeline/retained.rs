//! Selects at most 64 additional live graphics pipelines at startup.
use std::collections::HashSet;
use std::io::{self, Read};
use std::sync::LazyLock;

const MAX_KEYS: usize = 64;
const MAX_BYTES: u64 = 16 * 1024;

static KEYS: LazyLock<HashSet<String>> = LazyLock::new(|| load_keys("LARP_RETAIN_PSO_KEYS"));
static LIVE_KEYS: LazyLock<HashSet<String>> = LazyLock::new(|| load_keys("LARP_LIVE_PSO_KEYS"));

pub(super) fn live_keys() -> &'static HashSet<String> {
    &LIVE_KEYS
}

pub(super) fn on_live_registration(key: &str) -> bool {
    LIVE_KEYS.contains(key)
}

fn load_keys(setting: &str) -> HashSet<String> {
    let Some(path) = std::env::var_os(setting) else {
        return HashSet::new();
    };
    let path = std::path::Path::new(&path);
    match std::fs::File::open(path).and_then(parse) {
        Ok(keys) => {
            tracing::info!(setting, count = keys.len(), path = %path.display(), "pipeline: loaded live retention manifest");
            keys
        }
        Err(e) => {
            tracing::warn!(error = %e, path = %path.display(), "pipeline: retention manifest rejected");
            HashSet::new()
        }
    }
}

fn parse(input: impl Read) -> io::Result<HashSet<String>> {
    let invalid = |why| io::Error::new(io::ErrorKind::InvalidData, why);
    let mut text = String::new();
    input.take(MAX_BYTES + 1).read_to_string(&mut text)?;
    if text.len() as u64 > MAX_BYTES {
        return Err(invalid("manifest exceeds 16 KiB"));
    }
    let mut keys = HashSet::new();
    for line in text.trim_start_matches('\u{feff}').lines() {
        let key = line.trim();
        if key.is_empty() || key.starts_with('#') {
            continue;
        }
        if key.len() != 32 || !key.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(invalid("expected one 32-digit hexadecimal pipeline key per line"));
        }
        keys.insert(key.to_ascii_lowercase());
        if keys.len() > MAX_KEYS {
            return Err(invalid("manifest exceeds 64 unique keys"));
        }
    }
    Ok(keys)
}

pub(super) fn selected(key: &str) -> bool {
    !KEYS.is_empty() && KEYS.contains(key)
}

/// A supplied variant key can select its exact variant even when the previous
/// run ended before writing the ordinary quad history.
pub(super) fn quad_selected(base: &str) -> bool {
    !KEYS.is_empty() && KEYS.contains(&super::make::quad_key(base))
}

pub(super) fn trace_requests() -> bool {
    static TRACE: LazyLock<bool> = LazyLock::new(|| std::env::var("LARP_TRACE_PSO_REQUESTS").as_deref() == Ok("1"));
    *TRACE
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keys_are_exact_canonical_and_bounded() {
        let key = "abcdef01000000000000000000000000";
        let text = format!("\u{feff}# run 1\r\n{key}\r\n{}\r\n", key.to_uppercase());
        assert_eq!(parse(text.as_bytes()).unwrap(), HashSet::from([key.to_owned()]));
        assert!(parse(&b"shader label"[..]).is_err());
        let keys: String = (0..=MAX_KEYS).map(|n| format!("{n:032x}\n")).collect();
        assert!(parse(keys.as_bytes()).is_err());
        assert!(parse(&vec![b' '; MAX_BYTES as usize + 1][..]).is_err());
    }
}
