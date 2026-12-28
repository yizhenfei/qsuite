use super::{Arc, Images, Library, Path, Result, Threads};
use libloading::os::unix::{Library as UnixLibrary, RTLD_LOCAL, RTLD_NOW};
use sha2::{Digest, Sha256};
use std::{
    fs::{File, Metadata},
    os::{fd::AsRawFd, unix::fs::MetadataExt},
    sync::Mutex,
};

// Official CPU v4.6.0 and libgomp1 from Debian 12 (release/CI) or 13 (dev).
// Revalidate the ABI, global state and team-size traces before changing either.
const LIGHTGBM: &str = "237f15e1362a5abab4be0fae14aebba7bb278763f3412a82c50ab9d1fc0dc8bd";
const GOMP: &[&str] = &[
    "f9a9ad78a8dc39c0e90a265ffa551fae6c92a40f360889b44a7e141f9a2adfb1", // 12.2.0-14+deb12u1
    "6456b504ac347bd50c419667440b691f6966ad8aff5309d2f06c977fe2f9debe", // 14.2.0-19
];
const GOMP_PATH: &str = "/usr/lib/x86_64-linux-gnu/libgomp.so.1";
static CACHE: Mutex<Option<Arc<Images>>> = Mutex::new(None);

#[derive(Debug, PartialEq)]
struct Id {
    dev: u64,
    ino: u64,
    len: u64,
    ctime: (i64, i64),
}
impl From<Metadata> for Id {
    fn from(m: Metadata) -> Self {
        Self {
            dev: m.dev(),
            ino: m.ino(),
            len: m.len(),
            ctime: (m.ctime(), m.ctime_nsec()),
        }
    }
}
#[derive(Debug)]
pub(super) struct Backing {
    files: [File; 2],
    ids: [Id; 2],
    _runtime: Library,
}

fn verify(file: &File, label: &str, expected: &[&str]) -> Result<String> {
    let mut hash = Sha256::new();
    std::io::copy(&mut &*file, &mut hash)?;
    let actual = format!("{:x}", hash.finalize());
    if !expected.contains(&actual.as_str()) {
        return Err(
            format!("unverified {label} build (sha256 {actual}, expected {expected:?})").into(),
        );
    }
    Ok(actual)
}

fn load(file: &File) -> Result<Library> {
    // Keep the descriptor alive as long as the loader can reuse its name.
    let path = format!("/proc/self/fd/{}", file.as_raw_fd());
    // SAFETY: both files have been checked before loading either one.
    Ok(unsafe { UnixLibrary::open(Some(path), RTLD_LOCAL | RTLD_NOW) }?.into())
}

fn provider(maps: &str, addr: usize, expected: &Id) -> bool {
    maps.lines().any(|line| {
        let mut fields = line.split_ascii_whitespace();
        let Some((lo, hi)) = fields.next().and_then(|v| v.split_once('-')) else {
            return false;
        };
        let (Ok(lo), Ok(hi)) = (usize::from_str_radix(lo, 16), usize::from_str_radix(hi, 16))
        else {
            return false;
        };
        if !(lo..hi).contains(&addr) {
            return false;
        }
        let Some((major, minor)) = fields.nth(2).and_then(|v| v.split_once(':')) else {
            return false;
        };
        fields.next().and_then(|v| v.parse::<u64>().ok()) == Some(expected.ino)
            && u32::from_str_radix(major, 16) == Ok(rustix::fs::major(expected.dev))
            && u32::from_str_radix(minor, 16) == Ok(rustix::fs::minor(expected.dev))
    })
}
fn require(lib: &Library, global: &UnixLibrary, maps: &str, id: &Id, name: &str) -> Result<()> {
    // Resolve as data only. Calls through the typed pointers follow verification.
    let ptr = unsafe { *lib.get::<*const ()>(name.as_bytes())? };
    if !provider(maps, ptr as usize, id) {
        return Err(format!("unverified symbol provider for {name}").into());
    }
    if let Ok(other) = unsafe { global.get::<*const ()>(name.as_bytes()) }
        && *other != ptr
    {
        return Err(format!("unexpected global override of {name}").into());
    }
    Ok(())
}

fn ids(files: &[File; 2]) -> Result<[Id; 2]> {
    Ok([files[0].metadata()?.into(), files[1].metadata()?.into()])
}
pub(super) fn open(path: &Path) -> Result<Arc<Images>> {
    // CI and non-system installs can keep the pair side by side. Never
    // replace a present but invalid companion with another library.
    let sibling = path.with_file_name("libgomp.so.1");
    let runtime_path = match sibling.symlink_metadata() {
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Path::new(GOMP_PATH),
        Err(err) => return Err(err.into()),
        Ok(_) => &sibling,
    };
    let files = [File::open(path)?, File::open(runtime_path)?];
    let key = ids(&files)?;
    let mut cache = CACHE.lock().map_err(|_| "LightGBM loader poisoned")?;
    if let Some(images) = cache.as_ref() {
        if images._pinned.ids != key || ids(&images._pinned.files)? != key {
            return Err(
                "LightGBM 4.6.0 or libgomp identity changed, refusing to mix builds in one process"
                    .into(),
            );
        }
        return Ok(Arc::clone(images));
    }
    let sha256 = [
        verify(&files[0], "Linux LightGBM v4.6.0", &[LIGHTGBM])?,
        verify(&files[1], "Debian libgomp1", GOMP)?,
    ];
    if ids(&files)? != key {
        return Err("library changed during verification".into());
    }
    let runtime = load(&files[1])?;
    let lib = load(&files[0])?;
    let maps = std::fs::read_to_string("/proc/self/maps")?;
    let global = UnixLibrary::this();
    for name in [
        "OMP_NUM_THREADS",
        "OMP_SET_NUM_THREADS",
        "LGBM_DEFAULT_NUM_THREADS",
        "LGBM_MAX_NUM_THREADS",
        "LGBM_GetMaxThreads",
        "LGBM_BoosterCreate",
        "LGBM_DatasetCreateFromMat",
        "LGBM_BoosterPredictForMat",
        "LGBM_BoosterLoadModelFromString",
    ] {
        require(&lib, &global, &maps, &key[0], name)?;
    }
    for name in [
        "omp_get_max_threads",
        "omp_get_num_threads",
        "omp_get_thread_num",
        "omp_set_num_threads",
        "omp_get_thread_limit",
        "omp_get_dynamic",
        "omp_get_level",
        "GOMP_parallel",
        "GOMP_atomic_end",
        "GOMP_atomic_start",
        "GOMP_barrier",
        "GOMP_loop_end_nowait",
        "GOMP_loop_nonmonotonic_dynamic_next",
        "GOMP_loop_nonmonotonic_dynamic_start",
        "GOMP_loop_nonmonotonic_guided_next",
        "GOMP_loop_nonmonotonic_guided_start",
    ] {
        require(&lib, &global, &maps, &key[1], name)?;
    }
    if ids(&files)? != key {
        return Err("library changed during load".into());
    }
    // SAFETY: pointers come from this verified build and live with both handles.
    let threads = unsafe {
        Threads {
            park: *lib.get(b"OMP_SET_NUM_THREADS\0")?,
            effective: *lib.get(b"OMP_NUM_THREADS\0")?,
            current: *lib.get(b"omp_get_max_threads\0")?,
            set: *lib.get(b"omp_set_num_threads\0")?,
            dynamic: *lib.get(b"omp_get_dynamic\0")?,
            level: *lib.get(b"omp_get_level\0")?,
            limit: *lib.get(b"omp_get_thread_limit\0")?,
            cap: *lib.get(b"LGBM_GetMaxThreads\0")?,
        }
    };
    let images = Arc::new(Images {
        lib,
        sha256,
        threads,
        _pinned: Backing {
            files,
            ids: key,
            _runtime: runtime,
        },
    });
    *cache = Some(Arc::clone(&images));
    Ok(images)
}

#[cfg(test)]
mod tests;
