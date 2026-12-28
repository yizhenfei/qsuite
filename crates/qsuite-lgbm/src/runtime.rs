//! Runtime contract for the pinned, CPU-only LightGBM build. Internal functions
//! are used only after verifying the pair of images and their symbol providers.
use super::LgbmError;
use libloading::Library;
use std::ffi::c_int;
use std::path::Path;
use std::sync::Arc;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
type Set = unsafe extern "C" fn(c_int);
type Get = unsafe extern "C" fn() -> c_int;

#[derive(Debug)]
pub(super) struct Images {
    pub lib: Library,
    pub sha256: [String; 2],
    pub threads: Threads,
    #[cfg(all(target_os = "linux", target_arch = "x86_64", target_env = "gnu"))]
    _pinned: pinned::Backing,
}

#[cfg(all(target_os = "linux", target_arch = "x86_64", target_env = "gnu"))]
mod pinned;
#[cfg(all(target_os = "linux", target_arch = "x86_64", target_env = "gnu"))]
pub(super) fn open(path: &Path) -> Result<Arc<Images>> {
    pinned::open(path)
}
#[cfg(not(all(target_os = "linux", target_arch = "x86_64", target_env = "gnu")))]
pub(super) fn open(_: &Path) -> Result<Arc<Images>> {
    Err("no verified LightGBM 4.6.0 and OpenMP runtime pair for this platform".into())
}

#[derive(Debug)]
pub(super) struct Threads {
    park: Set,
    effective: Get,
    current: Get,
    set: Set,
    dynamic: Get,
    level: Get,
    limit: Get,
    cap: unsafe extern "C" fn(*mut c_int) -> c_int,
}

// Does not escape a synchronous call or cross thread boundaries. A writer
// restores the fallback even when the C call failed after changing the default.
pub(super) struct Scope<'a> {
    threads: &'a Threads,
    previous: i32,
    pub target: i32,
    writing: bool,
    _local: std::marker::PhantomData<*mut ()>,
}

impl Threads {
    // Called only with a permit for this image. See dcg::Operation::run.
    pub(super) fn bind(
        &self,
        requested: i32,
        writing: bool,
    ) -> std::result::Result<Scope<'_>, LgbmError> {
        // SAFETY: all these signatures and providers are checked at load time.
        let previous = unsafe { (self.current)() };
        let target = if requested == 0 { previous } else { requested };
        let mut cap = 0;
        if target < 1
            || unsafe {
                (self.level)() != 0
                    || (self.dynamic)() != 0
                    || (self.limit)() < target
                    || (self.cap)(&mut cap) != 0
                    || (cap > 0 && cap < target)
            }
        {
            return Err(LgbmError::Native(format!(
                "cannot guarantee {target} OpenMP threads (check nesting, dynamic teams, runtime limits and LightGBM cap)"
            )));
        }
        if target != previous {
            unsafe { (self.set)(target) };
        }
        Ok(Scope {
            threads: self,
            previous,
            target,
            writing,
            _local: std::marker::PhantomData,
        })
    }
    pub(super) fn effective(&self) -> i32 {
        unsafe { (self.effective)() }
    }
    pub(super) fn park(&self) {
        unsafe { (self.park)(0) }
    }
}
impl Drop for Scope<'_> {
    fn drop(&mut self) {
        if self.writing {
            self.threads.park();
        }
        if self.previous != self.target {
            unsafe { (self.threads.set)(self.previous) }
        }
    }
}
