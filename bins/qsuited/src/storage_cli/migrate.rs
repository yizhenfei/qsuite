use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File, Metadata, OpenOptions, TryLockError},
    io::{ErrorKind, Write as _},
    path::{Component, Path, PathBuf},
};

use clap::Args;
use qsuite_storage::{PathSource, StorageLayout, fs as storage_fs};
use qsuite_store::{MANIFEST_FILE, Manifest, hash_and_size_file, validate_market_manifest};
use rusqlite::{Connection, OpenFlags};

use super::{Result, nearest_existing_dir, path_text};

mod database;
pub(super) use database::check_source_database;

const STAGE: &str = ".storage-migration";
const STAGE_MARKER: &str = "in-progress";
const STAGE_ID: &[u8] = b"qsuited storage migration v1\n";
const TEMP_DB: &str = ".tmp.qsuite.db";

#[derive(Args)]
pub struct Options {
    #[arg(long, value_name = "DIRECTORY")]
    from_market: PathBuf,
    #[arg(long, value_name = "FILE")]
    from_research_db: PathBuf,
    #[arg(long, value_name = "DIRECTORY")]
    from_scheduler_state: Option<PathBuf>,
    #[arg(long, value_name = "DIRECTORY")]
    to_home: PathBuf,
    #[arg(long)]
    dry_run: bool,
}

#[derive(PartialEq, Eq)]
struct Asset {
    source: PathBuf,
    fingerprint: (u64, String),
}

#[derive(Default)]
struct Assets {
    files: BTreeMap<PathBuf, Asset>,
    dirs: BTreeSet<PathBuf>,
}

pub fn run(options: Options) -> Result<()> {
    let home = checked_absolute(&options.to_home)?;
    let market = checked_absolute(&options.from_market)?;
    let research = checked_absolute(&options.from_research_db)?;
    let state = options
        .from_scheduler_state
        .as_deref()
        .map(checked_absolute)
        .transpose()?;
    let layout = StorageLayout::new(home, PathSource::Cli);
    for source in [&market, &research].into_iter().chain(state.iter()) {
        disjoint(&layout.home_dir, source)?;
    }
    require_dir(&market)?;
    if let Some(state) = &state {
        require_dir(state)?;
    }
    path_text(&layout.home_dir)?;
    let scheduler = state.as_ref().map(|state| state.join("qsuited.db"));
    let sources = database::Sources::new(&research, scheduler.as_deref())?;
    let mut assets = Assets::default();
    assets.market(&market)?;
    validate_market_manifest(&market)?;
    if !options.dry_run {
        storage_fs::ensure_dir(&layout.home_dir, 0o750)?;
    }
    let _lock = lock_target(&layout, !options.dry_run)?;
    let prior = inspect_target(&layout)?;
    if !options.dry_run {
        recover(&layout, &prior)?;
    }
    let (preview, copied_bytes) = {
        let mut conn = Connection::open_in_memory()?;
        let summary = sources.import(&mut conn, &layout, Some((&mut assets, state.as_deref())))?;
        let bytes = available_space(&layout.db_dir(), &sources, &assets)?;
        (summary, bytes)
    };
    let summary = if options.dry_run {
        preview
    } else {
        let stage = layout.home_dir.join(STAGE);
        create_stage(&stage)?;
        match apply(&stage, &sources, &layout, &assets) {
            Ok(result) => {
                if let Err(error) = fs::remove_dir_all(&stage) {
                    tracing::warn!(path = %stage.display(), %error, "could not remove migration staging directory");
                }
                result
            }
            Err(error) => {
                if let Err(cleanup_error) =
                    inspect_target(&layout).and_then(|partial| recover(&layout, &partial))
                {
                    tracing::warn!(path = %stage.display(), error = %cleanup_error, "could not clean up interrupted migration");
                }
                return Err(error);
            }
        }
    };

    if options.dry_run {
        println!("Dry run passed");
        if !prior.is_empty() {
            println!("Retry will replace files from an interrupted migration");
        }
    } else {
        println!("Migrated to {}", layout.home_dir.display());
    }
    for (table, count) in summary {
        println!("{table}: {count} rows");
    }
    if options.dry_run {
        println!("Legacy database integrity and foreign keys: ok");
    } else {
        println!("Database integrity and foreign keys: ok");
    }
    println!(
        "Verified {} files ({copied_bytes} source bytes including databases)",
        assets.files.len()
    );
    println!();
    println!("[paths]");
    println!(
        "home_dir = {}",
        toml::Value::String(path_text(&layout.home_dir)?.to_owned())
    );
    Ok(())
}

fn apply(
    stage: &Path,
    sources: &database::Sources,
    layout: &StorageLayout,
    assets: &Assets,
) -> Result<database::Summary> {
    let staged = StorageLayout::new(stage.to_path_buf(), PathSource::Derived);
    storage_fs::ensure_dir(&staged.db_dir(), 0o700)?;
    storage_fs::ensure_dir(&layout.db_dir(), 0o750)?;
    let mut db_file = OpenOptions::new();
    db_file.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        db_file.mode(0o600);
    }
    let staged_db = staged.db_dir().join(TEMP_DB);
    let file = db_file.open(&staged_db)?;
    file.sync_all()?;
    sync_dir(&staged.db_dir())?;
    sync_dir(stage)?;
    sync_dir(&layout.home_dir)?;

    let db_path = layout.db_dir().join(TEMP_DB);
    fs::hard_link(&staged_db, &db_path)?;
    let db = tempfile::TempPath::try_from_path(&db_path)?;
    sync_dir(&layout.db_dir())?;
    let mut conn = Connection::open_with_flags(
        &db,
        OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_URI,
    )?;
    conn.pragma_update(None, "journal_mode", "MEMORY")?;
    let summary = sources.import(&mut conn, layout, None)?;
    conn.close().map_err(|(_, error)| error)?;
    assets.copy_to(stage)?;
    sources.verify_unchanged()?;
    file.sync_all()?;

    for relative in assets.dirs.iter().rev() {
        sync_dir(&stage.join(relative))?;
    }
    sync_dir(stage)?;
    for relative in &assets.dirs {
        storage_fs::ensure_dir(&layout.home_dir.join(relative), 0o750)?;
    }
    for relative in assets.files.keys() {
        fs::hard_link(stage.join(relative), layout.home_dir.join(relative))?;
    }
    for relative in assets.dirs.iter().rev() {
        sync_dir(&layout.home_dir.join(relative))?;
    }
    sync_dir(&layout.home_dir)?;
    let destination = layout.db_path();
    if metadata(&destination)?.is_some() {
        return Err(format!(
            "target storage is already initialized: {}",
            destination.display()
        )
        .into());
    }
    db.persist_noclobber(&destination)
        .map_err(|error| error.error)?;
    sync_dir(&layout.db_dir())?;
    Ok(summary)
}

fn available_space(target: &Path, sources: &database::Sources, assets: &Assets) -> Result<u128> {
    let bytes = sources.bytes()
        + assets
            .files
            .values()
            .map(|asset| u128::from(asset.fingerprint.0))
            .sum::<u128>();
    let existing = nearest_existing_dir(target)?;
    let free = storage_fs::disk_usage(&existing)?.free_bytes;
    if 2 * u128::from(free) <= 3 * bytes {
        return Err(format!(
            "insufficient disk space at {}: {free} bytes free for {bytes} source bytes",
            existing.display()
        )
        .into());
    }
    Ok(bytes)
}

fn checked_absolute(path: &Path) -> Result<PathBuf> {
    let absolute = std::path::absolute(path)?;
    let mut current = PathBuf::new();
    for component in absolute.components() {
        if component == Component::ParentDir {
            if !current.is_dir() {
                return Err(format!("cannot resolve parent of {}", current.display()).into());
            }
            current.pop();
            continue;
        }
        current.push(component.as_os_str());
        match fs::symlink_metadata(&current) {
            Ok(meta) if meta.is_symlink() => {
                #[cfg(target_os = "macos")]
                {
                    let canonical = fs::canonicalize(&current)?;
                    if ["/var", "/tmp", "/etc"]
                        .iter()
                        .any(|alias| current == Path::new(alias))
                        && canonical == Path::new("/private").join(current.strip_prefix("/")?)
                    {
                        current = canonical;
                        continue;
                    }
                }
                return Err(
                    format!("symbolic link in migration path: {}", current.display()).into(),
                );
            }
            Ok(_) => {}
            Err(error) if error.kind() == ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
    }
    Ok(current)
}

fn disjoint(left: &Path, right: &Path) -> Result<()> {
    let same_as_ancestor = |path: &Path, other: &Path| -> Result<bool> {
        let Some(metadata) = metadata(path)? else {
            return Ok(false);
        };
        for ancestor in other.ancestors() {
            if fs::symlink_metadata(ancestor).is_ok_and(|ancestor| same_file(&metadata, &ancestor))
            {
                return Ok(true);
            }
        }
        Ok(false)
    };
    if left.starts_with(right)
        || right.starts_with(left)
        || same_as_ancestor(left, right)?
        || same_as_ancestor(right, left)?
    {
        return Err(format!(
            "migration paths overlap: {} and {}",
            left.display(),
            right.display()
        )
        .into());
    }
    Ok(())
}

fn metadata(path: &Path) -> Result<Option<Metadata>> {
    match fs::symlink_metadata(path) {
        Ok(meta) if meta.is_symlink() => {
            Err(format!("symbolic link in migration path: {}", path.display()).into())
        }
        Ok(meta) => Ok(Some(meta)),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}

fn require_dir(path: &Path) -> Result<()> {
    if !metadata(path)?.is_some_and(|meta| meta.is_dir()) {
        return Err(format!("expected a directory at {}", path.display()).into());
    }
    Ok(())
}

fn regular_file(path: &Path) -> Result<Option<Metadata>> {
    match metadata(path)? {
        Some(meta) if !meta.is_file() => {
            Err(format!("expected a regular file at {}", path.display()).into())
        }
        meta => Ok(meta),
    }
}

#[cfg(unix)]
fn same_file(left: &Metadata, right: &Metadata) -> bool {
    use std::os::unix::fs::MetadataExt as _;
    left.dev() == right.dev() && left.ino() == right.ino()
}

#[cfg(not(unix))]
fn same_file(_left: &Metadata, _right: &Metadata) -> bool {
    false
}

fn sync_dir(path: &Path) -> Result<()> {
    #[cfg(unix)]
    File::open(path)?.sync_all()?;
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}

fn lock_target(layout: &StorageLayout, create: bool) -> Result<Option<File>> {
    let lock = layout.lock_file();
    let file = if let Some(meta) = regular_file(&lock)? {
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt as _;
            if meta.nlink() != 1 {
                return Err(
                    format!("target lock has multiple hard links: {}", lock.display()).into(),
                );
            }
        }
        File::open(&lock)?
    } else if create {
        let mut options = OpenOptions::new();
        options.read(true).write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt as _;
            options.mode(0o600);
        }
        match options.open(&lock) {
            Ok(file) => file,
            Err(error) if error.kind() == ErrorKind::AlreadyExists => {
                return lock_target(layout, false)?
                    .map(Some)
                    .ok_or_else(|| "target lock disappeared during acquisition".into());
            }
            Err(error) => return Err(error.into()),
        }
    } else {
        return Ok(None);
    };
    match file.try_lock() {
        Ok(()) => Ok(Some(file)),
        Err(TryLockError::WouldBlock) => {
            Err(format!("target storage is locked: {}", lock.display()).into())
        }
        Err(TryLockError::Error(error)) => Err(error.into()),
    }
}

fn inspect_target(layout: &StorageLayout) -> Result<Vec<PathBuf>> {
    let home = &layout.home_dir;
    let stage = home.join(STAGE);
    let mut partial = Vec::new();
    if metadata(home)?.is_none() {
        return Ok(partial);
    }
    require_dir(home)?;
    if metadata(&layout.db_path())?.is_some() {
        return Err(format!(
            "target storage is already initialized: {}",
            layout.db_path().display()
        )
        .into());
    }
    let recovering = if let Some(meta) = metadata(&stage)? {
        let marker = stage.join(STAGE_MARKER);
        if !meta.is_dir() {
            return Err(format!(
                "unrecognized migration staging directory: {}",
                stage.display()
            )
            .into());
        }
        let marker_data = match regular_file(&marker)? {
            Some(meta) if meta.len() <= STAGE_ID.len() as u64 => fs::read(&marker)?,
            None => Vec::new(),
            Some(_) => return Err("invalid migration staging marker".into()),
        };
        if marker_data != STAGE_ID
            && (!STAGE_ID.starts_with(&marker_data)
                || fs::read_dir(&stage)?
                    .any(|entry| !entry.is_ok_and(|entry| entry.path() == marker)))
        {
            return Err(format!(
                "unrecognized migration staging directory: {}",
                stage.display()
            )
            .into());
        }
        true
    } else {
        false
    };
    let mut dirs = vec![home.clone()];
    while let Some(dir) = dirs.pop() {
        for entry in fs::read_dir(dir)? {
            let path = entry?.path();
            let relative = path.strip_prefix(home)?;
            if relative == Path::new(STAGE) || path == layout.lock_file() {
                continue;
            }
            let meta = fs::symlink_metadata(&path)?;
            if meta.is_dir() {
                dirs.push(path);
            } else if recovering
                && meta.is_file()
                && regular_file(&checked_absolute(&stage.join(relative))?)?
                    .is_some_and(|staged| same_file(&meta, &staged))
            {
                partial.push(path);
            } else {
                return Err(format!("target contains existing data: {}", path.display()).into());
            }
        }
    }
    Ok(partial)
}

fn recover(layout: &StorageLayout, partial: &[PathBuf]) -> Result<()> {
    for path in partial {
        fs::remove_file(path)?;
        sync_dir(
            path.parent()
                .ok_or("published file has no parent directory")?,
        )?;
    }
    let stage = layout.home_dir.join(STAGE);
    if metadata(&stage)?.is_some() {
        fs::remove_dir_all(stage)?;
        sync_dir(&layout.home_dir)?;
    }
    Ok(())
}

fn create_stage(path: &Path) -> Result<()> {
    let mut builder = fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt as _;
        builder.mode(0o700);
    }
    builder.create(path)?;
    let mut marker = File::create_new(path.join(STAGE_MARKER))?;
    marker.write_all(STAGE_ID)?;
    marker.sync_all()?;
    sync_dir(path)?;
    sync_dir(path.parent().ok_or("staging directory has no parent")?)?;
    Ok(())
}

impl Assets {
    fn add_dir(&mut self, relative: &Path) {
        self.dirs.extend(
            relative
                .ancestors()
                .take_while(|part| !part.as_os_str().is_empty())
                .map(Path::to_path_buf),
        );
    }

    fn add_file(&mut self, source: PathBuf, relative: PathBuf) -> Result<&Asset> {
        if regular_file(&source)?.is_none() {
            return Err(format!("missing migration source file: {}", source.display()).into());
        }
        if let Some(parent) = relative.parent() {
            self.add_dir(parent);
        }
        let fingerprint = hash_and_size_file(&source)?;
        if let Some(previous) = self.files.get(&relative)
            && (previous.source != source || previous.fingerprint != fingerprint)
        {
            return Err(format!("conflicting migration inputs for {}", relative.display()).into());
        }
        Ok(self.files.entry(relative).or_insert(Asset {
            source,
            fingerprint,
        }))
    }

    fn market(&mut self, market: &Path) -> Result<()> {
        self.manifest(market, Path::new(MANIFEST_FILE))?;
        let patches = Path::new("patches");
        if metadata(&market.join(patches))?.is_some() {
            self.patch_tree(market, patches)?;
        }
        let history = Path::new("manifest.history");
        if metadata(&market.join(history))?.is_some() {
            require_dir(&market.join(history))?;
            self.add_dir(&Path::new("market").join(history));
            for entry in fs::read_dir(market.join(history))? {
                let entry = entry?;
                if entry.path().extension().is_some_and(|ext| ext == "json") {
                    self.manifest(market, &history.join(entry.file_name()))?;
                }
            }
        }
        Ok(())
    }

    fn manifest(&mut self, market: &Path, relative: &Path) -> Result<()> {
        let source = checked_absolute(&market.join(relative))?;
        let asset = self.add_file(source.clone(), Path::new("market").join(relative))?;
        let manifest: Manifest = serde_json::from_slice(&fs::read(&source)?)?;
        if hash_and_size_file(&source)? != asset.fingerprint {
            return Err(format!("manifest changed during migration: {}", source.display()).into());
        }
        manifest.validate_header()?;
        for entry in [
            &manifest.tables.trading_calendar,
            &manifest.tables.security_info,
            &manifest.tables.security_industry,
            &manifest.tables.share_capital,
            &manifest.tables.etf_nav,
            &manifest.tables.corporate_action,
            &manifest.tables.index_daily_bar,
            &manifest.tables.index_constituent,
        ]
        .into_iter()
        .flatten()
        {
            self.parquet(market, &entry.path, entry.byte_size, &entry.sha256)?;
        }
        if let Some(daily) = manifest.tables.daily_bar {
            for partition in daily.partitions {
                self.parquet(
                    market,
                    &partition.path,
                    partition.byte_size,
                    &partition.sha256,
                )?;
            }
        }
        Ok(())
    }

    fn parquet(&mut self, market: &Path, path: &str, size: u64, sha256: &str) -> Result<()> {
        let relative = Path::new(path);
        if relative.extension().is_none_or(|ext| ext != "parquet")
            || !relative
                .components()
                .all(|part| matches!(part, Component::Normal(_)))
        {
            return Err(format!("unsafe manifest path: {path}").into());
        }
        let source = checked_absolute(&market.join(relative))?;
        let file = self.add_file(source, Path::new("market").join(relative))?;
        if file.fingerprint.0 != size || file.fingerprint.1 != sha256 {
            return Err(format!("market checksum or size mismatch: {path}").into());
        }
        Ok(())
    }

    fn patch_tree(&mut self, market: &Path, relative: &Path) -> Result<()> {
        let source = market.join(relative);
        require_dir(&source)?;
        self.add_dir(&Path::new("market").join(relative));
        for entry in fs::read_dir(source)? {
            let entry = entry?;
            let child = relative.join(entry.file_name());
            if entry.file_type()?.is_dir() {
                self.patch_tree(market, &child)?;
            } else {
                self.add_file(entry.path(), Path::new("market").join(child))?;
            }
        }
        Ok(())
    }

    fn copy_to(&self, stage: &Path) -> Result<()> {
        for relative in &self.dirs {
            storage_fs::ensure_dir(&stage.join(relative), 0o750)?;
        }
        for (relative, asset) in &self.files {
            let source = checked_absolute(&asset.source)?;
            regular_file(&source)?.ok_or("source file was removed during migration")?;
            let mut source = File::open(source)?;
            let destination = stage.join(relative);
            storage_fs::atomic_write_file(&destination, |target| {
                std::io::copy(&mut source, target)?;
                Ok(())
            })?;
            if hash_and_size_file(&destination)? != asset.fingerprint {
                return Err(
                    format!("file changed during migration: {}", asset.source.display()).into(),
                );
            }
        }
        Ok(())
    }
}
