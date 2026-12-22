use std::collections::BTreeSet;

pub const MAX_TAGS: usize = 20;
pub const MAX_TAG_LEN: usize = 40;
pub const MAX_NOTE_LEN: usize = 1000;

/// 规范化单个标签：去首尾空白、转小写、长度 1..=40，禁控制字符/空白/逗号。
pub fn normalize_tag(raw: &str) -> Result<String, String> {
    let tag = raw.trim().to_lowercase();
    if tag.is_empty() {
        return Err("tag cannot be empty".into());
    }
    let char_count = tag.chars().count();
    if char_count > MAX_TAG_LEN {
        return Err(format!("tag '{tag}' exceeds {MAX_TAG_LEN} characters"));
    }
    if tag
        .chars()
        .any(|c| c.is_control() || c.is_whitespace() || c == ',')
    {
        return Err(format!(
            "tag '{tag}' cannot contain whitespace, commas, or control characters"
        ));
    }
    Ok(tag)
}

/// 批量规范化、去重并按字典序排序标签集合。
pub fn normalize_tags(raw: &[String]) -> Result<Vec<String>, String> {
    let mut set = BTreeSet::new();
    for entry in raw {
        for part in entry.split(',') {
            let trimmed = part.trim();
            if trimmed.is_empty() {
                continue;
            }
            set.insert(normalize_tag(trimmed)?);
        }
    }
    if set.len() > MAX_TAGS {
        return Err(format!("at most {MAX_TAGS} tags allowed per asset"));
    }
    Ok(set.into_iter().collect())
}

/// 在已有标签列表上原子应用增删并校验上限。
pub fn apply_tag_delta(
    existing: &[String],
    add: &[String],
    remove: &[String],
) -> Result<Vec<String>, String> {
    let mut set: BTreeSet<String> = existing.iter().cloned().collect();
    for r in remove {
        for part in r.split(',') {
            let trimmed = part.trim();
            if trimmed.is_empty() {
                continue;
            }
            set.remove(&normalize_tag(trimmed)?);
        }
    }
    for a in add {
        for part in a.split(',') {
            let trimmed = part.trim();
            if trimmed.is_empty() {
                continue;
            }
            set.insert(normalize_tag(trimmed)?);
        }
    }
    if set.len() > MAX_TAGS {
        return Err(format!("at most {MAX_TAGS} tags allowed per asset"));
    }
    Ok(set.into_iter().collect())
}

/// 解析查询参数中的逗号分隔标签筛选列表（取交集 AND）。
pub fn parse_tag_filter(raw: Option<&str>) -> Result<Vec<String>, String> {
    let Some(raw) = raw else {
        return Ok(Vec::new());
    };
    let mut out = BTreeSet::new();
    for part in raw.split(',') {
        let trimmed = part.trim();
        if trimmed.is_empty() {
            continue;
        }
        out.insert(normalize_tag(trimmed)?);
    }
    Ok(out.into_iter().collect())
}

/// 规范化备注文本：去首尾空白，空串归一为 `None`，上限 1000 字符。
pub fn normalize_note(raw: Option<&str>) -> Result<Option<String>, String> {
    let Some(raw) = raw else {
        return Ok(None);
    };
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    if trimmed.chars().count() > MAX_NOTE_LEN {
        return Err(format!("note exceeds {MAX_NOTE_LEN} characters"));
    }
    Ok(Some(trimmed.to_owned()))
}
