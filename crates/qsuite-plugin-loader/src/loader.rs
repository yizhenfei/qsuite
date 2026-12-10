use std::{
    collections::BTreeMap,
    ffi::c_void,
    fs::{self, File},
    io,
    path::{Path, PathBuf},
    ptr::NonNull,
    str,
};

use libloading::Library;
use qsuite_strategy_sdk::{
    ABI_VERSION, Strategy, StrategyContext, StrategyMeta, StrategyResult,
    ffi::{
        FfiErrorOut, FfiMetaOut, FfiParam, FfiStr, HostContextHandle, LAYOUT_HASH, PluginDescriptor,
    },
};
use sha2::{Digest, Sha256};

use crate::{PluginLoadError, vtable::with_host_handle};

type PluginEntry = unsafe extern "C" fn() -> PluginDescriptor;

#[derive(Debug, Clone)]
pub struct PluginInspection {
    pub path: PathBuf,
    pub sha256: String,
    pub abi_version: u32,
    pub layout_hash: u64,
    pub metadata: StrategyMeta,
}

pub fn inspect_plugin(path: impl AsRef<Path>) -> Result<PluginInspection, PluginLoadError> {
    let strategy = DynamicStrategy::load(path)?;
    Ok(PluginInspection {
        path: strategy.path,
        sha256: strategy.plugin_sha256,
        abi_version: strategy.instance.descriptor.abi_version,
        layout_hash: strategy.instance.descriptor.layout_hash,
        metadata: strategy.metadata,
    })
}

struct PluginInstance {
    descriptor: PluginDescriptor,
    ptr: NonNull<c_void>,
}

impl Drop for PluginInstance {
    fn drop(&mut self) {
        unsafe { (self.descriptor.destroy)(self.ptr.as_ptr()) };
    }
}

pub struct DynamicStrategy {
    instance: PluginInstance,
    _library: Library,
    metadata: StrategyMeta,
    plugin_sha256: String,
    path: PathBuf,
}

impl DynamicStrategy {
    pub fn load(path: impl AsRef<Path>) -> Result<Self, PluginLoadError> {
        let path = path.as_ref();
        let library_path = fs::canonicalize(path)?;
        let mut hasher = Sha256::new();
        io::copy(&mut File::open(&library_path)?, &mut hasher)?;
        let plugin_sha256 = format!("{:x}", hasher.finalize());

        let library = unsafe { Library::new(&library_path) }
            .map_err(|err| PluginLoadError::LibraryLoad(err.to_string()))?;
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

        let ptr = NonNull::new((descriptor.create)()).ok_or(PluginLoadError::NullInstance)?;
        let instance = PluginInstance { descriptor, ptr };
        let metadata = read_metadata(&instance)?;
        Ok(Self {
            instance,
            _library: library,
            metadata,
            plugin_sha256,
            path: path.to_path_buf(),
        })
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

macro_rules! forward_callbacks {
    ($($name:ident),+ $(,)?) => {
        $(fn $name(&mut self, ctx: &mut dyn StrategyContext) -> StrategyResult<()> {
            self.call(ctx, |descriptor, instance, handle, error| unsafe {
                (descriptor.$name)(instance, handle, error)
            })
        })+
    };
}

impl Strategy for DynamicStrategy {
    fn metadata(&self) -> StrategyMeta {
        self.metadata.clone()
    }

    fn init(
        &mut self,
        ctx: &mut dyn StrategyContext,
        params: &BTreeMap<String, String>,
    ) -> StrategyResult<()> {
        let params: Vec<_> = params
            .iter()
            .map(|(key, value)| FfiParam {
                key: FfiStr::from_str(key),
                value: FfiStr::from_str(value),
            })
            .collect();
        self.call(ctx, |descriptor, instance, handle, error| unsafe {
            (descriptor.init)(instance, handle, params.as_ptr(), params.len(), error)
        })
    }

    forward_callbacks!(
        on_before_trading,
        on_bar_open,
        on_bar_close,
        on_after_trading,
        on_finish
    );
}
