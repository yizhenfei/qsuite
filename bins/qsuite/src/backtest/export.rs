use crate::{Client, Result, Value, json};
use std::{fs, io::Write, path::Path};

fn valid_manifest_token(token: &str) -> bool {
    token == "none" || (token.len() == 64 && token.bytes().all(|b| b.is_ascii_hexdigit()))
}

fn download(
    mut get: impl FnMut(usize, Option<&str>) -> Result<Value>,
    kind: &str,
    mut file: impl Write,
) -> Result<()> {
    let mut count = None;
    let mut pinned_manifest: Option<String> = None;
    for part in 0usize.. {
        let data = get(part, pinned_manifest.as_deref())?;
        if part == 0 && data["unavailable"] == true {
            if kind == "logs" {
                eprintln!("This run has no archived strategy log. Wrote an empty logs.txt.");
                return Ok(());
            }
            return Err(
                "This run has no daily position archive. Export without --include-positions."
                    .into(),
            );
        }
        let n = data["count"].as_u64().ok_or("missing archive length")?;
        if data["part"] != part || n <= part as u64 || *count.get_or_insert(n) != n {
            return Err("inconsistent archive parts".into());
        }
        let resp_manifest = match data.get("market_manifest") {
            None | Some(Value::Null) => None,
            Some(Value::String(s)) if valid_manifest_token(s) => Some(s.clone()),
            Some(_) => return Err("invalid archive market snapshot token".into()),
        };
        if part == 0 {
            pinned_manifest = resp_manifest;
        } else if resp_manifest != pinned_manifest {
            return Err("inconsistent archive market snapshot".into());
        }
        let text = data["text"].as_str().ok_or("missing archive text")?;
        file.write_all(text.as_bytes())?;
        if (part as u64) + 1 == n {
            return Ok(());
        }
    }
    Err("too many archive parts".into())
}

fn publish(
    out: &Path,
    files: &[&str],
    mut write: impl FnMut(&str, fs::File) -> Result<()>,
) -> Result<()> {
    fs::create_dir_all(out)?;
    if !out.symlink_metadata()?.is_dir() || fs::read_dir(out)?.next().is_some() {
        return Err(format!("{} must be an empty, non-symlink directory", out.display()).into());
    }
    let stage = out.join(".qsuite-export");
    fs::create_dir(&stage)?;
    let mut staged = Vec::new();
    let mut published = Vec::new();
    let result = (|| -> Result<()> {
        for name in files {
            let path = stage.join(name);
            let file = fs::File::create_new(&path)?;
            staged.push(path);
            write(name, file)?;
        }
        for item in fs::read_dir(out)? {
            if item?.path() != stage {
                return Err("export directory changed while downloading".into());
            }
        }
        // No replacement is allowed. Publish export.json last as the completion marker.
        for (name, src) in files.iter().zip(&staged) {
            let dest = out.join(name);
            fs::hard_link(src, &dest)?;
            published.push(dest);
        }
        Ok(())
    })();
    if result.is_err() {
        for path in published {
            let _ = fs::remove_file(path);
        }
    }
    for path in staged {
        fs::remove_file(path)?;
    }
    fs::remove_dir(stage)?;
    result
}

pub(super) fn save(
    c: &Client,
    url: &str,
    out: &Path,
    positions: bool,
    logs: bool,
) -> Result<Value> {
    let mut names = Vec::new();
    if positions {
        names.push("positions.csv");
    }
    if logs {
        names.push("logs.txt");
    }
    names.push("export.json");
    publish(out, &names, |name, mut file| {
        let kind = match name {
            "positions.csv" => "positions",
            "logs.txt" => "logs",
            _ => {
                serde_json::to_writer_pretty(&mut file, &c.get(url)?)?;
                file.sync_all()?;
                return Ok(());
            }
        };
        download(
            |part, market_manifest| {
                let path = match market_manifest {
                    Some(id) => format!("{url}/{kind}/{part}?market_manifest={id}"),
                    None => format!("{url}/{kind}/{part}"),
                };
                c.get(&path)
            },
            kind,
            &mut file,
        )?;
        file.sync_all()?;
        Ok(())
    })?;
    Ok(json!({"path":out.join("export.json")}))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn legacy_and_truncated_archive_do_not_create_fake_positions() {
        let mut bytes = Vec::new();
        let missing = |_, _: Option<&str>| Ok(json!({"unavailable":true}));
        download(missing, "logs", &mut bytes).unwrap();
        assert!(bytes.is_empty());
        assert!(download(missing, "positions", &mut bytes).is_err());
        assert!(
            download(
                |i, _| Ok(json!({"part":i,"count":2+i,"text":"one"})),
                "logs",
                &mut bytes
            )
            .is_err()
        );
        bytes.clear();
        download(
            |i, _| Ok(json!({"part":i,"count":2,"text":(["日志","\n"][i])})),
            "logs",
            &mut bytes,
        )
        .unwrap();
        assert_eq!(bytes, "日志\n".as_bytes());
    }
    #[test]
    fn download_pins_market_manifest_across_parts_and_rejects_snapshot_drift() {
        let m1 = "a".repeat(64);
        let m2 = "b".repeat(64);
        let mut seen = Vec::new();
        let mut bytes = Vec::new();
        download(
            |part, manifest| {
                seen.push((part, manifest.map(str::to_owned)));
                Ok(json!({
                    "part": part,
                    "count": 2,
                    "text": if part == 0 { "h\n" } else { "r\n" },
                    "market_manifest": m1,
                }))
            },
            "positions",
            &mut bytes,
        )
        .unwrap();
        assert_eq!(bytes, b"h\nr\n");
        assert_eq!(seen, vec![(0, None), (1, Some(m1.clone()))]);

        // Reject all three snapshot drift directions on subsequent parts:
        // 1) Some(a) -> Some(b)
        bytes.clear();
        assert!(
            download(
                |part, _| {
                    Ok(json!({
                        "part": part,
                        "count": 2,
                        "text": "x\n",
                        "market_manifest": if part == 0 { &m1 } else { &m2 },
                    }))
                },
                "positions",
                &mut bytes,
            )
            .is_err()
        );

        // 2) None -> Some(m1) (e.g. legacy dev part 0 + new candidate part 1)
        bytes.clear();
        assert!(
            download(
                |part, _| {
                    if part == 0 {
                        Ok(json!({"part": 0, "count": 2, "text": "h\n"}))
                    } else {
                        Ok(json!({"part": 1, "count": 2, "text": "r\n", "market_manifest": &m1}))
                    }
                },
                "positions",
                &mut bytes,
            )
            .is_err()
        );

        // 3) None -> Some("none")
        bytes.clear();
        assert!(
            download(
                |part, _| {
                    if part == 0 {
                        Ok(json!({"part": 0, "count": 2, "text": "h\n"}))
                    } else {
                        Ok(json!({"part": 1, "count": 2, "text": "r\n", "market_manifest": "none"}))
                    }
                },
                "positions",
                &mut bytes,
            )
            .is_err()
        );

        // 4) Some(m1) -> None (e.g. new candidate part 0 + legacy dev part 1)
        bytes.clear();
        assert!(
            download(
                |part, _| {
                    if part == 0 {
                        Ok(json!({"part": 0, "count": 2, "text": "h\n", "market_manifest": &m1}))
                    } else {
                        Ok(json!({"part": 1, "count": 2, "text": "r\n"}))
                    }
                },
                "positions",
                &mut bytes,
            )
            .is_err()
        );

        // 5) Some("none") -> None
        bytes.clear();
        assert!(
            download(
                |part, _| {
                    if part == 0 {
                        Ok(json!({"part": 0, "count": 2, "text": "h\n", "market_manifest": "none"}))
                    } else {
                        Ok(json!({"part": 1, "count": 2, "text": "r\n"}))
                    }
                },
                "positions",
                &mut bytes,
            )
            .is_err()
        );

        // Consistent None -> None and Some("none") -> Some("none") succeed.
        bytes.clear();
        download(
            |part, manifest| {
                assert_eq!(manifest, None);
                Ok(json!({"part": part, "count": 2, "text": if part == 0 { "a\n" } else { "b\n" }}))
            },
            "positions",
            &mut bytes,
        )
        .unwrap();
        assert_eq!(bytes, b"a\nb\n");

        bytes.clear();
        download(
            |part, manifest| {
                assert_eq!(manifest, if part == 0 { None } else { Some("none") });
                Ok(json!({
                    "part": part,
                    "count": 2,
                    "text": if part == 0 { "c\n" } else { "d\n" },
                    "market_manifest": "none",
                }))
            },
            "positions",
            &mut bytes,
        )
        .unwrap();
        assert_eq!(bytes, b"c\nd\n");

        // Reject malformed market_manifest token.
        bytes.clear();
        assert!(
            download(
                |part, _| {
                    Ok(json!({
                        "part": part,
                        "count": 1,
                        "text": "x\n",
                        "market_manifest": "bad/token",
                    }))
                },
                "positions",
                &mut bytes,
            )
            .is_err()
        );
    }
    #[test]
    fn refuse_other_exports_and_clean_up_interrupted_writes() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("report");
        let names = ["logs.txt", "export.json"];
        assert!(
            publish(&dir, &names, |name, _| if name == "export.json" {
                Err("interrupted".into())
            } else {
                Ok(())
            })
            .is_err()
        );
        assert_eq!(fs::read_dir(&dir).unwrap().count(), 0);
        fs::write(dir.join("positions.csv"), "old").unwrap();
        assert!(publish(&dir, &names, |_, _| Ok(())).is_err());
        assert_eq!(
            fs::read_to_string(dir.join("positions.csv")).unwrap(),
            "old"
        );
        #[cfg(unix)]
        {
            let link = tmp.path().join("link");
            let empty = tmp.path().join("empty");
            fs::create_dir(&empty).unwrap();
            std::os::unix::fs::symlink(&empty, &link).unwrap();
            assert!(publish(&link, &names, |_, _| Ok(())).is_err());
        }
    }
    #[test]
    fn refuse_legacy_csv_report_directory() {
        let tmp = tempfile::tempdir().unwrap();
        let legacy = [
            "summary.json",
            "equity.csv",
            "trades.csv",
            "orders.csv",
            "positions.csv",
        ];
        for file in legacy {
            let dir = tmp.path().join(format!("has_{file}"));
            fs::create_dir(&dir).unwrap();
            fs::write(dir.join(file), "legacy-content").unwrap();
            assert!(publish(&dir, &["export.json"], |_, _| Ok(())).is_err());
            assert!(!dir.join("export.json").exists());
            assert_eq!(
                fs::read_to_string(dir.join(file)).unwrap(),
                "legacy-content"
            );
        }
        let all = tmp.path().join("all_legacy");
        fs::create_dir(&all).unwrap();
        for file in legacy {
            fs::write(all.join(file), format!("old-{file}")).unwrap();
        }
        assert!(publish(&all, &["export.json"], |_, _| Ok(())).is_err());
        assert!(!all.join("export.json").exists());
        for file in legacy {
            assert_eq!(
                fs::read_to_string(all.join(file)).unwrap(),
                format!("old-{file}")
            );
        }
    }
}
