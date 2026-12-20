use super::*;
use std::io::{Cursor, Error, ErrorKind, Read, Seek, SeekFrom, Write};

#[derive(Default)]
struct FaultFile {
    bytes: Cursor<Vec<u8>>,
    budget: usize,
    interrupt: bool,
    zero: bool,
    seek_fails: bool,
    free: Option<u64>,
}

impl WindowFile for FaultFile {
    fn available_bytes(&self) -> Option<u64> {
        self.free
    }
}

impl Seek for FaultFile {
    fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
        if self.seek_fails {
            return Err(Error::other("node-123 /private/file"));
        }
        self.bytes.seek(pos)
    }
}

impl Read for FaultFile {
    fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
        Err(Error::new(
            ErrorKind::PermissionDenied,
            "node-123 /private/file",
        ))
    }
}

fn full() -> Error {
    Error::from_raw_os_error(rustix::io::Errno::NOSPC.raw_os_error())
}

impl Write for FaultFile {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        if std::mem::take(&mut self.interrupt) {
            return Err(ErrorKind::Interrupted.into());
        }
        if self.zero {
            return Ok(0);
        }
        if self.budget == 0 {
            return Err(full());
        }
        let n = self.bytes.write(&data[..data.len().min(self.budget)])?;
        self.budget -= n;
        Ok(n)
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn layout(rows: usize) -> Samples {
    Samples {
        rows,
        securities: 1,
        row_offsets: (0..=rows).collect(),
        sample_cells: (0..rows).collect(),
    }
}

fn fold(start: usize) -> Fold {
    Fold {
        train: start..start + 2,
        valid: None,
        pred: start + 2..start + 3,
    }
}

fn block(rows: Range<usize>) -> FeatureBlock {
    FeatureBlock {
        columns: vec![vec![2.; rows.len()], vec![-0.; rows.len()]],
        samples: rows.clone(),
        rows,
    }
}

fn window(file: FaultFile, rolling: bool) -> TrainingWindow<FaultFile> {
    let folds = if rolling {
        vec![fold(0), fold(1)]
    } else {
        vec![fold(0)]
    };
    TrainingWindow::with_file(&layout(folds.len() + 2), &[1.; 4], &folds, 2, 0, |_| {
        Ok(file)
    })
    .unwrap()
}

#[test]
fn create_and_first_write_report_capacity_without_error_text() {
    let result =
        TrainingWindow::<FaultFile>::with_file(&layout(3), &[1.; 3], &[fold(0)], 2, 0, |_| {
            Err(full())
        });
    let message = result.err().unwrap().to_string();
    assert!(message.contains("operation=create kind=ENOSPC os_error=28 planned_bytes=16 written_bytes=0 page_range=0..0 high_water_bytes=0 available_bytes="), "{message}");
    let mut cache = window(FaultFile::default(), false);
    let message = cache
        .append(&block(0..2), &|| false)
        .unwrap_err()
        .to_string();
    assert!(message.ends_with("operation=write kind=ENOSPC os_error=28 planned_bytes=16 written_bytes=0 page_range=0..0 high_water_bytes=0 available_bytes=unknown"), "{message}");
    assert_eq!(cache.written, 0);
    assert!(cache.dataset(0..1, 0, "training", &|| false).is_err());
}

#[test]
fn quota_failure_keeps_its_code_separate_from_enospc() {
    let code = rustix::io::Errno::DQUOT.raw_os_error();
    let result =
        TrainingWindow::<FaultFile>::with_file(&layout(3), &[1.; 3], &[fold(0)], 2, 0, |_| {
            Err(Error::from_raw_os_error(code))
        });
    let message = result.err().unwrap().to_string();
    assert!(
        message.contains(&format!("operation=create kind=EDQUOT os_error={code} ")),
        "{message}"
    );
}

#[test]
fn partial_pages_do_not_publish_rows_and_wrap_does_not_grow_file() {
    for (rows, prefix, expected_range) in [
        (0, 3, "0..3"),
        (1, 0, "8..8"),
        (1, 3, "8..11"),
        (2, 3, "0..3"),
    ] {
        let budget = rows * 8 + prefix;
        let mut cache = window(
            FaultFile {
                budget,
                interrupt: true,
                free: Some(0),
                ..Default::default()
            },
            rows == 2,
        );
        if rows > 0 {
            cache.append(&block(0..rows), &|| false).unwrap();
        }
        let message = cache
            .append(&block(rows..rows + 1), &|| false)
            .unwrap_err()
            .to_string();
        assert!(message.ends_with(&format!("operation=write kind=ENOSPC os_error=28 planned_bytes=16 written_bytes={budget} page_range={expected_range} high_water_bytes={} available_bytes=0", budget.min(16))), "{message}");
        assert_eq!(cache.written, rows);
    }
}

#[test]
fn seek_read_and_zero_progress_failures_keep_the_original_category() {
    for (file, expected) in [
        (
            FaultFile {
                seek_fails: true,
                ..Default::default()
            },
            "operation=seek_write kind=Other",
        ),
        (
            FaultFile {
                zero: true,
                ..Default::default()
            },
            "operation=write kind=WriteZero",
        ),
    ] {
        let message = window(file, false)
            .append(&block(0..2), &|| false)
            .unwrap_err()
            .to_string();
        assert!(message.contains(expected), "{message}");
        assert!(!message.contains("node-123") && !message.contains("/private"));
    }
    let mut cache = window(
        FaultFile {
            budget: 16,
            free: Some(123),
            ..Default::default()
        },
        false,
    );
    cache.append(&block(0..2), &|| false).unwrap();
    for (seek_fails, expected) in [
        (true, "operation=seek_read kind=Other"),
        (false, "operation=read kind=PermissionDenied"),
    ] {
        let Storage::Disk(spill) = &mut cache.storage else {
            panic!()
        };
        spill.file.seek_fails = seek_fails;
        let message = cache
            .dataset(0..2, 0, "training", &|| false)
            .unwrap_err()
            .to_string();
        assert!(message.contains(expected), "{message}");
        assert!(!message.contains("node-123") && !message.contains("/private"));
        assert!(message.ends_with(
            "written_bytes=16 page_range=0..16 high_water_bytes=16 available_bytes=123"
        ));
    }
}

#[test]
fn exact_threshold_and_anonymous_file_match_bitwise() {
    for limit in [0, 16] {
        let mut cache = TrainingWindow::new(&layout(3), &[1.; 3], &[fold(0)], 2, limit).unwrap();
        assert_eq!(cache.on_disk(), limit == 0);
        assert_eq!(cache.bytes(), 16);
        cache.append(&block(0..2), &|| false).unwrap();
        let (data, labels) = cache.dataset(0..2, 0, "training", &|| false).unwrap();
        assert_eq!(bits(&data), bits(&[2., -0., 2., -0.]));
        assert_eq!(bits(&labels), bits(&[1., 1.]));
    }
}
