use std::{
    collections::BTreeMap,
    ffi::c_void,
    fs::{self, File},
    io,
    path::{Path, PathBuf},
    ptr::NonNull,
    str,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

use libloading::Library;
use qsuite_strategy_sdk::{
    ABI_VERSION, AfterTradingContext, BarCloseContext, BarOpenContext, BeforeTradingContext,
    FinishContext, InitContext, NoParams, ParamSpec, Strategy, StrategyContext, StrategyMeta,
    StrategyResult,
    ffi::{
        FfiErrorOut, FfiMetaOut, FfiParam, FfiStr, HostContextHandle, LAYOUT_HASH, PluginDescriptor,
    },
};
use sha2::{Digest, Sha256};

use crate::{PluginLoadError, vtable::with_host_handle};

type PluginEntry = unsafe extern "C" fn() -> PluginDescriptor;

static LIBRARY_LOAD_COUNT: AtomicU64 = AtomicU64::new(0);

pub fn library_load_count() -> u64 {
    LIBRARY_LOAD_COUNT.load(Ordering::Acquire)
}

#[derive(Debug, Clone)]
pub struct PluginInspection {
    pub path: PathBuf,
    pub sha256: String,
    pub abi_version: u32,
    pub layout_hash: u64,
    pub metadata: StrategyMeta,
    pub param_specs: Vec<ParamSpec>,
}

#[derive(Debug, Clone)]
pub struct VerifiedPluginFile {
    path: PathBuf,
    sha256: String,
    file_bytes: u64,
}

impl VerifiedPluginFile {
    pub fn open_and_verify(
        path: impl AsRef<Path>,
        expected_sha256: Option<&str>,
    ) -> Result<Self, PluginLoadError> {
        let path = path.as_ref();
        let meta = fs::symlink_metadata(path)?;
        if meta.file_type().is_symlink() || !meta.file_type().is_file() {
            return Err(PluginLoadError::InvalidFile(format!(
                "expected regular non-symlink plugin file: {}",
                path.display()
            )));
        }
        let mut file = File::open(path)?;
        let file_meta = file.metadata()?;
        if !file_meta.file_type().is_file() || file_meta.len() == 0 {
            return Err(PluginLoadError::InvalidFile(format!(
                "plugin file is empty or not a regular file: {}",
                path.display()
            )));
        }
        let mut hasher = Sha256::new();
        io::copy(&mut file, &mut hasher)?;
        let sha256 = format!("{:x}", hasher.finalize());
        if let Some(expected) = expected_sha256 {
            let normalized = expected.to_ascii_lowercase();
            if sha256 != normalized {
                return Err(PluginLoadError::DigestMismatch {
                    expected: normalized,
                    found: sha256,
                });
            }
        }
        let canonical = fs::canonicalize(path)?;
        Ok(Self {
            path: canonical,
            sha256,
            file_bytes: file_meta.len(),
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn sha256(&self) -> &str {
        &self.sha256
    }

    pub fn file_bytes(&self) -> u64 {
        self.file_bytes
    }
}

pub fn inspect_plugin(path: impl AsRef<Path>) -> Result<PluginInspection, PluginLoadError> {
    let original = path.as_ref().to_path_buf();
    let verified = VerifiedPluginFile::open_and_verify(&original, None)?;
    let shared = SharedPluginLibrary::load_verified(verified)?;
    Ok(PluginInspection {
        path: original,
        sha256: shared.plugin_sha256.clone(),
        abi_version: shared.descriptor.abi_version,
        layout_hash: shared.descriptor.layout_hash,
        metadata: shared.metadata.clone(),
        param_specs: shared.param_specs.clone(),
    })
}

pub struct SharedPluginLibrary {
    // Keep descriptor/metadata valid alongside the owning Arc<Library>.
    descriptor: Arc<PluginDescriptor>,
    library: Arc<Library>,
    metadata: StrategyMeta,
    param_specs: Vec<ParamSpec>,
    plugin_sha256: String,
    path: PathBuf,
    file_bytes: u64,
}

impl SharedPluginLibrary {
    pub fn load_verified(file: VerifiedPluginFile) -> Result<Arc<Self>, PluginLoadError> {
        let library = unsafe { Library::new(&file.path) }
            .map_err(|err| PluginLoadError::LibraryLoad(err.to_string()))?;
        LIBRARY_LOAD_COUNT.fetch_add(1, Ordering::AcqRel);
        let descriptor = unsafe {
            let entry = library
                .get::<PluginEntry>(b"qbt_plugin_entry\0")
                .map_err(|err| PluginLoadError::MissingSymbol(err.to_string()))?;
            entry()
        };
        if descriptor.abi_version != ABI_VERSION {
            return Err(PluginLoadError::AbiMismatch {
                expected: ABI_VERSION,
                found: descriptor.abi_version,
            });
        }
        if descriptor.layout_hash != LAYOUT_HASH {
            return Err(PluginLoadError::LayoutMismatch {
                expected: LAYOUT_HASH,
                found: descriptor.layout_hash,
            });
        }
        let descriptor = Arc::new(descriptor);
        let ptr = NonNull::new((descriptor.create)()).ok_or(PluginLoadError::NullInstance)?;
        let probe = PluginInstance {
            descriptor: Arc::clone(&descriptor),
            ptr,
        };
        let metadata = read_metadata(&probe)?;
        let param_specs = read_param_specs(&probe)?;
        // Destroy the probe instance before publishing the shared library handle.
        drop(probe);
        Ok(Arc::new(Self {
            descriptor,
            library: Arc::new(library),
            metadata,
            param_specs,
            plugin_sha256: file.sha256,
            path: file.path,
            file_bytes: file.file_bytes,
        }))
    }

    pub fn instantiate(self: &Arc<Self>) -> Result<DynamicStrategy, PluginLoadError> {
        let ptr = NonNull::new((self.descriptor.create)()).ok_or(PluginLoadError::NullInstance)?;
        Ok(DynamicStrategy {
            instance: PluginInstance {
                descriptor: Arc::clone(&self.descriptor),
                ptr,
            },
            _library: Arc::clone(&self.library),
            metadata: self.metadata.clone(),
            param_specs: self.param_specs.clone(),
            plugin_sha256: self.plugin_sha256.clone(),
            path: self.path.clone(),
        })
    }

    pub fn plugin_sha256(&self) -> &str {
        &self.plugin_sha256
    }

    pub fn metadata(&self) -> &StrategyMeta {
        &self.metadata
    }

    pub fn param_specs(&self) -> &[ParamSpec] {
        &self.param_specs
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn file_bytes(&self) -> u64 {
        self.file_bytes
    }

    pub fn abi_version(&self) -> u32 {
        self.descriptor.abi_version
    }

    pub fn layout_hash(&self) -> u64 {
        self.descriptor.layout_hash
    }
}

struct PluginInstance {
    descriptor: Arc<PluginDescriptor>,
    ptr: NonNull<c_void>,
}

impl Drop for PluginInstance {
    fn drop(&mut self) {
        unsafe { (self.descriptor.destroy)(self.ptr.as_ptr()) };
    }
}

pub struct DynamicStrategy {
    // Field drop order guarantees `instance.destroy()` runs BEFORE `_library` drops.
    instance: PluginInstance,
    _library: Arc<Library>,
    metadata: StrategyMeta,
    param_specs: Vec<ParamSpec>,
    plugin_sha256: String,
    path: PathBuf,
}

impl DynamicStrategy {
    pub fn load(path: impl AsRef<Path>) -> Result<Self, PluginLoadError> {
        let original = path.as_ref().to_path_buf();
        let verified = VerifiedPluginFile::open_and_verify(&original, None)?;
        let shared = SharedPluginLibrary::load_verified(verified)?;
        let mut strategy = shared.instantiate()?;
        strategy.path = original;
        Ok(strategy)
    }

    pub fn plugin_sha256(&self) -> &str {
        &self.plugin_sha256
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    fn call(
        &mut self,
        ctx: &mut dyn StrategyContext,
        callback: impl FnOnce(
            &PluginDescriptor,
            *mut c_void,
            *mut HostContextHandle,
            *mut FfiErrorOut,
        ) -> i32,
    ) -> StrategyResult<()> {
        let mut error = FfiErrorOut {
            buf: [0; 512],
            len: 0,
        };
        let status = with_host_handle(ctx, |handle| {
            callback(
                &self.instance.descriptor,
                self.instance.ptr.as_ptr(),
                handle,
                &mut error,
            )
        });
        match status {
            0 => Ok(()),
            _ => Err(error.as_str().to_owned()),
        }
    }
}

fn read_metadata(instance: &PluginInstance) -> Result<StrategyMeta, PluginLoadError> {
    let mut out = FfiMetaOut {
        name: [0; 64],
        name_len: 0,
        version: [0; 32],
        version_len: 0,
        description: [0; 256],
        description_len: 0,
    };
    unsafe { (instance.descriptor.metadata)(instance.ptr.as_ptr(), &mut out) };
    fn decode(field: &str, buffer: &[u8], len: usize) -> Result<String, PluginLoadError> {
        let bytes = buffer.get(..len).ok_or_else(|| {
            PluginLoadError::MetadataError(format!("{field} length exceeds buffer"))
        })?;
        str::from_utf8(bytes)
            .map(str::to_owned)
            .map_err(|err| PluginLoadError::MetadataError(format!("{field}: {err}")))
    }
    if out.name_len == 0 {
        return Err(PluginLoadError::MetadataError(
            "missing strategy name".into(),
        ));
    }
    Ok(StrategyMeta {
        name: decode("name", &out.name, out.name_len)?,
        version: decode("version", &out.version, out.version_len)?,
        description: decode("description", &out.description, out.description_len)?,
    })
}

fn read_param_specs(instance: &PluginInstance) -> Result<Vec<ParamSpec>, PluginLoadError> {
    #[derive(serde::Deserialize)]
    struct WireSpec {
        key: String,
        default_value: String,
        description: String,
        #[serde(default)]
        value_type: Option<String>,
        #[serde(default)]
        range: Option<String>,
        #[serde(default)]
        choices: Option<Vec<String>>,
    }
    unsafe extern "C" fn capture(user_data: *mut c_void, json: FfiStr) {
        let out = unsafe { &mut *user_data.cast::<Result<String, String>>() };
        let bytes = unsafe {
            if json.len == 0 {
                &[]
            } else {
                std::slice::from_raw_parts(json.ptr, json.len)
            }
        };
        *out = str::from_utf8(bytes)
            .map(str::to_owned)
            .map_err(|e| format!("invalid UTF-8 in param_specs: {e}"));
    }
    let mut captured: Result<String, String> = Ok(String::from("[]"));
    let code = unsafe {
        (instance.descriptor.param_specs)(
            instance.ptr.as_ptr(),
            capture,
            (&raw mut captured).cast(),
        )
    };
    if code != 0 {
        return Err(PluginLoadError::MetadataError(format!(
            "plugin param_specs callback failed with code {code}"
        )));
    }
    let raw = captured.map_err(PluginLoadError::MetadataError)?;
    let wire: Vec<WireSpec> = serde_json::from_str(&raw)
        .map_err(|e| PluginLoadError::MetadataError(format!("invalid param_specs JSON: {e}")))?;
    Ok(wire
        .into_iter()
        .map(|s| ParamSpec {
            key: s.key,
            default_value: s.default_value,
            description: s.description,
            value_type: s.value_type,
            range: s.range,
            choices: s.choices,
        })
        .collect())
}

macro_rules! forward_callbacks {
    ($(($name:ident, $ctx_ty:ident)),+ $(,)?) => {
        $(fn $name(&mut self, ctx: &mut $ctx_ty<'_>) -> StrategyResult<()> {
            self.call(ctx.as_raw_mut(), |descriptor, instance, handle, error| unsafe {
                (descriptor.$name)(instance, handle, error)
            })
        })+
    };
}

impl Strategy for DynamicStrategy {
    type Params = NoParams;

    fn metadata(&self) -> StrategyMeta {
        self.metadata.clone()
    }

    fn param_specs(&self) -> Vec<ParamSpec> {
        self.param_specs.clone()
    }

    fn init_raw(
        &mut self,
        ctx: &mut InitContext<'_>,
        params: &BTreeMap<String, String>,
    ) -> StrategyResult<()> {
        let params: Vec<_> = params
            .iter()
            .map(|(key, value)| FfiParam {
                key: FfiStr::from_str(key),
                value: FfiStr::from_str(value),
            })
            .collect();
        self.call(
            ctx.as_raw_mut(),
            |descriptor, instance, handle, error| unsafe {
                (descriptor.init)(instance, handle, params.as_ptr(), params.len(), error)
            },
        )
    }

    forward_callbacks!(
        (on_before_trading, BeforeTradingContext),
        (on_bar_open, BarOpenContext),
        (on_bar_close, BarCloseContext),
        (on_after_trading, AfterTradingContext),
        (on_finish, FinishContext)
    );
}
