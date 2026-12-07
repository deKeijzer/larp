//! Frozen transitions between first-use pipeline keys. Predictions never supply a description.
use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::io::{self, Read};
use std::path::PathBuf;
use std::sync::LazyLock;

const MAX_BYTES: u64 = 8 * 1024 * 1024;
const MAX_ROWS: usize = 65_536;
const HEADER: &str = "cnf-pipeline-next-v1";

#[derive(Default)]
struct Model {
    next: HashMap<String, String>,
    base_targets: HashSet<String>,
    quad_parents: HashSet<String>,
}

static MODEL: LazyLock<Model> = LazyLock::new(|| {
    let Some(path) = std::env::var_os("LARP_IDLE_PSO_MODEL").map(PathBuf::from) else {
        return Model::default();
    };
    match File::open(&path).and_then(parse) {
        Ok(model) => {
            tracing::info!(links = model.next.len(), path = %path.display(), "pipeline: loaded idle prediction model");
            model
        }
        Err(error) => {
            tracing::warn!(%error, path = %path.display(), "pipeline: idle prediction model rejected");
            Model::default()
        }
    }
});

pub(super) fn next(previous: &str) -> Option<&'static str> {
    MODEL.next.get(previous).map(String::as_str)
}

/// Which objects a live base registration may supply to the prediction scheduler.
pub(super) fn targets(base: &str) -> (bool, bool) {
    (MODEL.base_targets.contains(base), MODEL.quad_parents.contains(base))
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

fn canonical_key(value: &str) -> io::Result<String> {
    if value.len() != 32 || !value.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(invalid("expected a 32-digit hexadecimal key"));
    }
    Ok(value.to_ascii_lowercase())
}

fn count(value: &str) -> io::Result<u64> {
    if !value.bytes().all(|b| b.is_ascii_digit()) {
        return Err(invalid("invalid transition count"));
    }
    value.parse().map_err(|_| invalid("invalid transition count"))
}

fn parse(input: impl Read) -> io::Result<Model> {
    let mut text = String::new();
    input.take(MAX_BYTES + 1).read_to_string(&mut text)?;
    if text.len() as u64 > MAX_BYTES {
        return Err(invalid("idle model exceeds byte limit"));
    }
    let mut lines = text.trim_start_matches('\u{feff}').lines();
    if lines.next() != Some(HEADER) {
        return Err(invalid("unknown idle model header"));
    }
    let mut model = Model::default();
    let mut origins = HashMap::new();
    for (index, row) in lines.enumerate() {
        if index >= MAX_ROWS {
            return Err(invalid("idle model exceeds row limit"));
        }
        let mut fields = row.split('\t');
        let mut field = || fields.next().ok_or_else(|| invalid("missing idle model field"));
        let previous = canonical_key(field()?)?;
        let target = canonical_key(field()?)?;
        let support = count(field()?)?;
        let outgoing = count(field()?)?;
        let parent = match field()? {
            "-" => None,
            key => Some(canonical_key(key)?),
        };
        if fields.next().is_some() || outgoing == 0 || support > outgoing {
            return Err(invalid("invalid idle model row"));
        }
        if let Some(base) = &parent {
            if super::make::quad_key(base) != target {
                return Err(invalid("quad target does not match its base"));
            }
        }
        if origins.insert(target.clone(), parent.clone()).is_some_and(|prior| prior != parent) {
            return Err(invalid("inconsistent parent for prediction target"));
        }
        if support < 2 || support < outgoing.div_ceil(2) {
            continue;
        }
        if model.next.insert(previous, target.clone()).is_some() {
            return Err(invalid("duplicate qualifying predecessor"));
        }
        if let Some(base) = parent {
            model.quad_parents.insert(base);
        } else {
            model.base_targets.insert(target);
        }
    }
    Ok(model)
}

#[cfg(test)]
mod tests {
    use super::*;

    const A: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    const B: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    const C: &str = "cccccccccccccccccccccccccccccccc";

    #[test]
    fn indexes_exact_base_and_verified_quad_at_confidence_boundary() {
        let quad = super::super::make::quad_key(B);
        let rows = format!("{HEADER}\r\n{A}\t{B}\t2\t4\t-\r\n{C}\t{quad}\t3\t5\t{B}\r\n");
        let model = parse(rows.as_bytes()).unwrap();
        assert_eq!(model.next[A], B);
        assert_eq!(model.next[C], quad);
        assert_eq!(model.base_targets, HashSet::from([B.to_owned()]));
        assert_eq!(model.quad_parents, HashSet::from([B.to_owned()]));
    }

    #[test]
    fn weak_links_admit_no_target() {
        let rows = format!("{HEADER}\n{A}\t{B}\t1\t1\t-\n{C}\t{A}\t2\t5\t-\n");
        let model = parse(rows.as_bytes()).unwrap();
        assert!(model.next.is_empty() && model.base_targets.is_empty() && model.quad_parents.is_empty());
    }

    #[test]
    fn rejects_invalid_and_ambiguous_models_atomically() {
        let quad = super::super::make::quad_key(B);
        for bad_tail in [
            format!("{A}\t{C}\t2\t4\t-"),
            format!("{C}\t{B}\t2\t1\t-"),
            format!("{C}\t{B}\t2\t4\t{A}"),
            format!("{C}\t{quad}\t2\t2\t{B}\n{B}\t{quad}\t2\t2\t-"),
            format!("no-key\t{B}\t2\t2\t-"),
            format!("{C}\t{B}\t2\t4\t-\textra"),
        ] {
            let rows = format!("{HEADER}\n{A}\t{B}\t2\t4\t-\n{bad_tail}\n");
            assert!(parse(rows.as_bytes()).is_err(), "{bad_tail}");
        }
        assert!(parse(b"cnf-pipeline-next-v2\n".as_slice()).is_err());
    }

    #[test]
    fn caps_file_bytes_and_row_count_before_use() {
        assert!(parse(io::repeat(b'a').take(MAX_BYTES + 1)).is_err());
        let row = format!("{A}\t{B}\t1\t1\t-\n");
        let rows = format!("{HEADER}\n{}", row.repeat(MAX_ROWS + 1));
        assert!(parse(rows.as_bytes()).is_err());
    }
}
