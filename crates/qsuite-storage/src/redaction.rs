//! Lexical host path detection shared by task diagnostics and backtest summaries.
//! Old errors can refer to a different host or mount. Never consult the filesystem.

fn starts_host_path(rest: &str) -> bool {
    let bytes = rest.as_bytes();
    rest.starts_with("~/")
        || rest.starts_with(r"\\")
        || (bytes.len() >= 3
            && bytes[0].is_ascii_alphabetic()
            && bytes[1] == b':'
            && matches!(bytes[2], b'/' | b'\\'))
        || (rest.starts_with('/') && bytes.get(1).is_some_and(|b| !b.is_ascii_whitespace()))
}

fn punctuation(b: u8) -> bool {
    matches!(
        b,
        b',' | b';' | b'"' | b'\'' | b'`' | b'(' | b')' | b'[' | b']' | b'{' | b'}'
    )
}

fn next_path(next: &str) -> bool {
    starts_host_path(next)
        || ["and", "or"].iter().any(|word| {
            next.get(..word.len())
                .is_some_and(|s| s.eq_ignore_ascii_case(word))
                && next[word.len()..].starts_with([' ', '\t'])
                && starts_host_path(next[word.len()..].trim_start_matches([' ', '\t']))
        })
}

// Spaces and punctuation are legal inside directory names. A later separator
// continues the path unless it begins a separate absolute path. Keep trailing
// prose after a filename and structural delimiters such as ": <OS error>".
fn unquoted_end(text: &str) -> usize {
    let bytes = text.as_bytes();
    let mut end = None;
    let mut dotted = false;
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'\n' | b'\r' => break,
            b':' if bytes
                .get(i + 1)
                .is_none_or(|b| b.is_ascii_whitespace() || punctuation(*b)) =>
            {
                break;
            }
            b'/' | b'\\' => {
                end = None;
                dotted = false;
            }
            b'.' => dotted = true,
            b' ' | b'\t' => {
                let next = text[i..].trim_start_matches([' ', '\t']);
                if next_path(next) {
                    break;
                }
                if dotted {
                    end.get_or_insert(i);
                }
                i = text.len() - next.len();
                continue;
            }
            b if punctuation(b) => {
                end.get_or_insert(i);
            }
            _ => {}
        }
        i += 1;
    }
    text[..end.unwrap_or(i)].trim_end_matches([' ', '\t']).len()
}

// A missing or corrupt pinned manifest can be reported relative to the
// market root. Match the archive layout, leaving the snapshot ID in the
// diagnostic and unrelated relative paths (notably SDK sources) untouched.
fn relative_snapshot_end(prefix: &str, text: &str) -> Option<usize> {
    const ID_LEN: usize = 64;
    let delimiter = |c: char| {
        matches!(c, ':' | '：' | '=' | '\r' | '\n') || (c.is_ascii() && punctuation(c as u8))
    };
    if text.len() < "manifests/".len() + ID_LEN + ".json".len()
        || text.starts_with(char::is_whitespace)
        || prefix.ends_with(|c: char| !delimiter(c) && !c.is_whitespace())
    {
        return None;
    }
    let field = prefix
        .trim_end_matches([' ', '\t'])
        .ends_with([':', '：', '=', '"', '\'', '`']);
    let mut token = text
        .split(|c| delimiter(c) || (!field && c.is_whitespace()))
        .next()?;
    // A nested diagnostic may put its own label before the path. Only
    // consume a whole multi-word value for the final field or quoted paths.
    if field && text[token.len()..].starts_with([':', '：']) {
        token = token.split_whitespace().next()?;
    }
    let (dir, name) = token.rsplit_once(['/', '\\'])?;
    let archive = dir.rsplit(['/', '\\']).next()?;
    let digest = name.get(..ID_LEN)?;
    if !matches!(archive, "manifest.history" | "manifests")
        || !digest.bytes().all(|b| b.is_ascii_hexdigit())
        || !name[ID_LEN..].starts_with(".json")
    {
        return None;
    }
    Some(dir.len() + 1 + digest.len() + ".json".len())
}

/// Return the exclusive byte end of a local path at a token boundary.
/// Keep relative SDK paths, ratios, URLs and API routes intact.
pub fn host_path_end(raw: &str, start: usize) -> Option<usize> {
    let text = raw.get(start..)?;
    let before = raw[..start].chars().next_back();
    if before.is_some_and(|c| c.is_alphanumeric() || matches!(c, '_' | '-' | '.' | '/' | '\\'))
        || (before == Some(':') && text.starts_with("//"))
    {
        return None;
    }
    if !starts_host_path(text) {
        return relative_snapshot_end(&raw[..start], text).map(|end| start + end);
    }
    let end = match before {
        Some(quote @ ('"' | '\'' | '`')) => text.find([quote, '\r', '\n']).unwrap_or(text.len()),
        _ => unquoted_end(text),
    };
    let path = &text[..end];
    if path.starts_with("/api/") && !path.rsplit('/').next()?.contains('.') {
        return None;
    }
    Some(start + end)
}
