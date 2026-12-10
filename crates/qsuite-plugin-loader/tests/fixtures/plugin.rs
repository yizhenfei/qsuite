use std::{collections::BTreeMap, ffi::c_void, ptr};

use qsuite_strategy_sdk::{
    Strategy, StrategyContext, StrategyMeta, StrategyResult,
    ffi::{FfiMetaOut, PluginDescriptor, make_plugin_descriptor},
};

#[derive(Default)]
struct Fixture {
    panic: bool,
}

impl Strategy for Fixture {
    fn metadata(&self) -> StrategyMeta {
        StrategyMeta {
            name: "fixture".into(),
            version: "1".into(),
            description: "Dynamic loader test".into(),
        }
    }

    fn init(
        &mut self,
        _: &mut dyn StrategyContext,
        params: &BTreeMap<String, String>,
    ) -> StrategyResult<()> {
        self.panic = params.get("mode").is_some_and(|mode| mode == "panic");
        Ok(())
    }

    fn on_bar_open(&mut self, _: &mut dyn StrategyContext) -> StrategyResult<()> {
        assert!(!self.panic, "strategy panic: 停止");
        Err("strategy error: 停止".into())
    }
}

extern "C" fn null_instance() -> *mut c_void {
    ptr::null_mut()
}

unsafe extern "C" fn bad_metadata(_: *const c_void, out: *mut FfiMetaOut) {
    let mut name = [0; 64];
    name[0] = 0xff;
    unsafe {
        out.write(FfiMetaOut {
            name,
            name_len: 1,
            version: [0; 32],
            version_len: 0,
            description: [0; 256],
            description_len: 0,
        });
    }
}

#[unsafe(no_mangle)]
pub extern "C" fn qbt_plugin_entry() -> PluginDescriptor {
    let mut descriptor = make_plugin_descriptor::<Fixture>();
    if cfg!(feature = "wrong-abi") {
        descriptor.abi_version += 1;
    }
    if cfg!(feature = "wrong-layout") {
        descriptor.layout_hash ^= 1;
    }
    if cfg!(any(
        feature = "wrong-abi",
        feature = "wrong-layout",
        feature = "null-instance"
    )) {
        descriptor.create = null_instance;
    }
    if cfg!(feature = "bad-metadata") {
        descriptor.metadata = bad_metadata;
    }
    descriptor
}
