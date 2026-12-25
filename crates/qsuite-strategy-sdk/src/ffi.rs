#![allow(unsafe_code)]

use crate::{
    context::{context_queries, query_type},
    types::write_prefix,
    *,
};
use std::{
    ffi::c_void,
    mem::{MaybeUninit, align_of, size_of},
    panic::{AssertUnwindSafe, catch_unwind},
    ptr::null,
    slice, str,
};

pub(crate) trait AbiLayout {
    const FINGERPRINT: u64;
}

const FNV_OFFSET: u64 = 0xcbf29ce484222325;

pub(crate) const fn hash_bytes(mut hash: u64, bytes: &[u8]) -> u64 {
    let mut index = 0;
    while index < bytes.len() {
        hash = (hash ^ bytes[index] as u64).wrapping_mul(0x100000001b3);
        index += 1;
    }
    hash
}

pub(crate) const fn hash_numbers(mut hash: u64, values: &[u64]) -> u64 {
    let mut index = 0;
    while index < values.len() {
        hash = hash_bytes(hash, &values[index].to_le_bytes());
        index += 1;
    }
    hash
}

macro_rules! struct_layout {
    ($ty:ty; $($field:tt: $field_ty:ty),+ $(,)?) => {{
        let mut hash = $crate::ffi::type_layout::<$ty>();
        $(
            hash = $crate::ffi::hash_bytes(hash, stringify!($field: $field_ty).as_bytes());
            hash = $crate::ffi::hash_numbers(hash, &[std::mem::offset_of!($ty, $field) as u64]);
        )+
        hash
    }};
}
pub(crate) use struct_layout;

pub(crate) const fn type_layout<T>() -> u64 {
    hash_numbers(FNV_OFFSET, &[size_of::<T>() as u64, align_of::<T>() as u64])
}

macro_rules! layout_hash {
    ($($ty:ty),+ $(,)?) => {
        hash_numbers(FNV_OFFSET, &[$(<$ty as AbiLayout>::FINGERPRINT),+])
    };
}
pub const LAYOUT_HASH: u64 = layout_hash! {
    Symbol, FactorView, DateInt, Currency, BarIntervalView, LiquidityRole, Price, Money, Qty,
    SecurityFilter, SecurityInfoView, IndustryView, ShareCapitalView,
    BarView, HistoryBar, CryptoQuoteView, IndexBarView, AccountView, PositionView,
    SubPortfolioView, FutureInfoView, FutureBarView, FuturePositionView,
    OrderRequest, OrderView, FillView,
    TradingPhase, AdjustMode, Side, OrderKind, OrderStatus, RejectReason, LogLevel, SecurityType,
    Exchange, Board, SettlementCycle, FeeType, TradeStatus, RiskStatus,
    FutureProduct, SubPortfolioKind, PositionSide, PositionEffect, OwnershipType,
    FfiSlice<u8>, FfiStr, FfiParam, FfiMetaOut, FfiErrorOut, HostVTable, HostContextHandle, PluginDescriptor,
};

macro_rules! descriptors {
    ($($name:ident $(<$generic:ident>)? : $item:ty),+) => {
        $(#[repr(C)]
        #[derive(Clone, Copy)]
        pub struct $name$(<$generic>)? {
            pub ptr: *const $item,
            pub len: usize,
        }
        impl$(<$generic>)? AbiLayout for $name$(<$generic>)? {
            const FINGERPRINT: u64 = struct_layout!(Self; ptr: *const $item, len: usize);
        }
        impl$(<$generic>)? $name$(<$generic>)? {
            const fn from_parts(ptr: *const $item, len: usize) -> Self {
                Self { ptr, len }
            }
        })+
    };
}
descriptors!(FfiSlice<T>: T, FfiStr: u8);

impl<T> FfiSlice<T> {
    pub const fn empty() -> Self {
        Self::from_parts(null(), 0)
    }
    pub const fn from_slice(slice: &[T]) -> Self {
        Self::from_parts(slice.as_ptr(), slice.len())
    }
    #[expect(
        clippy::missing_safety_doc,
        reason = "Caller supplies valid shared storage for the returned lifetime"
    )]
    pub unsafe fn as_slice<'a>(self) -> &'a [T] {
        if self.len == 0 {
            return &[];
        }
        unsafe { slice::from_raw_parts(self.ptr, self.len) }
    }
}
impl FfiStr {
    #[expect(clippy::should_implement_trait)]
    pub fn from_str(text: &str) -> Self {
        Self::from_parts(text.as_ptr(), text.len())
    }
    #[expect(
        clippy::missing_safety_doc,
        reason = "Caller supplies valid shared bytes for the returned lifetime"
    )]
    pub unsafe fn as_str<'a>(self) -> &'a str {
        let bytes = unsafe { FfiSlice::from_parts(self.ptr, self.len).as_slice() };
        str::from_utf8(bytes).expect("invalid FFI UTF-8")
    }
}

macro_rules! ffi_structs {
    ($(struct $name:ident { $($field:ident: $ty:ty),+ $(,)? })+) => {
        $(
            #[repr(C)] pub struct $name { $(pub $field: $ty),+ }
            impl AbiLayout for $name {
                const FINGERPRINT: u64 = struct_layout!(Self; $($field: $ty),+);
            }
        )+
    };
}
ffi_structs! {
    struct FfiParam { key: FfiStr, value: FfiStr }
    struct FfiMetaOut {
        name: [u8; 64], name_len: usize,
        version: [u8; 32], version_len: usize,
        description: [u8; 256], description_len: usize,
    }
    struct FfiErrorOut { buf: [u8; 512], len: usize }
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct HostContextHandle {
    pub ctx: *mut c_void,
    pub vtable: *const HostVTable,
}
impl AbiLayout for HostContextHandle {
    const FINGERPRINT: u64 = struct_layout!(Self; ctx: *mut c_void, vtable: *const HostVTable);
}
impl FfiErrorOut {
    pub fn write_str(&mut self, text: &str) {
        self.len = write_prefix(&mut self.buf, text);
    }
    pub fn as_str(&self) -> &str {
        self.buf
            .get(..self.len)
            .and_then(|bytes| str::from_utf8(bytes).ok())
            .unwrap_or_default()
    }
}

pub struct FfiContext<'a> {
    handle: &'a mut HostContextHandle,
}
macro_rules! host_query {
    (optional ($($input:ty),*) $output:ty) => {
        unsafe extern "C" fn(*mut c_void, $($input,)* *mut $output) -> bool
    };
    (slice ($($input:ty),*) $output:ty) => {
        unsafe extern "C" fn(*mut c_void, $($input),*) -> FfiSlice<$output>
    };
    ($mode:ident ($($input:ty),*) $output:ty) => {
        unsafe extern "C" fn(*mut c_void, $($input),*) -> $output
    };
}
macro_rules! read_query {
    (optional $call:ident ($($arg:expr),*)) => {{
        let mut out = MaybeUninit::uninit();
        $call($($arg,)* out.as_mut_ptr()).then(|| out.assume_init())
    }};
    (slice $call:ident $args:tt) => { $call$args.as_slice() };
    (date $call:ident $args:tt) => {{
        let date = $call$args;
        (date.0 != DATE_NONE).then_some(date)
    }};
    (value $call:ident $args:tt) => { $call$args };
}
macro_rules! define_host {
    ($($name:ident($($arg:ident: $input:ty),*) -> $mode:ident $output:ty;)*) => {
        #[repr(C)]
        pub struct HostVTable {
            $(pub $name: host_query!($mode ($($input),*) $output),)*
            pub submit_order: unsafe extern "C" fn(*mut c_void, &OrderRequest, &mut OrderId, &mut FfiErrorOut) -> i32,
            pub cancel_order: unsafe extern "C" fn(*mut c_void, OrderId, &mut FfiErrorOut) -> i32,
            pub transfer_cash: unsafe extern "C" fn(*mut c_void, usize, usize, Money, &mut FfiErrorOut) -> i32,
            pub log: unsafe extern "C" fn(*mut c_void, LogLevel, FfiStr),
            pub factor: unsafe extern "C" fn(HostContextHandle, FfiStr, Symbol, *mut f64) -> bool,
            pub factors: unsafe extern "C" fn(HostContextHandle, FfiStr) -> FfiSlice<FactorView>,
        }
        impl AbiLayout for HostVTable {
            const FINGERPRINT: u64 = struct_layout!(Self;
                $($name: host_query!($mode ($($input),*) $output),)*
                submit_order: unsafe extern "C" fn(*mut c_void, &OrderRequest, &mut OrderId, &mut FfiErrorOut) -> i32,
                cancel_order: unsafe extern "C" fn(*mut c_void, OrderId, &mut FfiErrorOut) -> i32,
                transfer_cash: unsafe extern "C" fn(*mut c_void, usize, usize, Money, &mut FfiErrorOut) -> i32,
                log: unsafe extern "C" fn(*mut c_void, LogLevel, FfiStr),
                factor: unsafe extern "C" fn(HostContextHandle, FfiStr, Symbol, *mut f64) -> bool,
                factors: unsafe extern "C" fn(HostContextHandle, FfiStr) -> FfiSlice<FactorView>
            );
        }
        impl StrategyContext for FfiContext<'_> {
            $(fn $name(&self, $($arg: $input),*) -> query_type!($mode $output) {
                unsafe {
                    let call = (*self.handle.vtable).$name;
                    read_query!($mode call (self.handle.ctx $(, $arg)*))
                }
            })*
            fn factor(&self, name: &str, symbol: Symbol) -> Option<f64> {
                unsafe {
                    let call = (*self.handle.vtable).factor;
                    read_query!(optional call (*self.handle, FfiStr::from_str(name), symbol))
                }
            }
            fn factors(&self, name: &str) -> &[FactorView] {
                unsafe {
                    let call = (*self.handle.vtable).factors;
                    read_query!(slice call (*self.handle, FfiStr::from_str(name)))
                }
            }
            fn submit_order(&mut self, req: &OrderRequest) -> StrategyResult<OrderId> {
                let mut id = 0;
                self.trade_call(|host, ctx, err| unsafe { (host.submit_order)(ctx, req, &mut id, err) })?;
                Ok(id)
            }
            fn cancel_order(&mut self, id: OrderId) -> StrategyResult<()> {
                self.trade_call(|host, ctx, err| unsafe { (host.cancel_order)(ctx, id, err) })
            }
            fn transfer_cash(
                &mut self,
                from_pindex: usize,
                to_pindex: usize,
                amount: Money,
            ) -> StrategyResult<()> {
                self.trade_call(|host, ctx, err| unsafe {
                    (host.transfer_cash)(ctx, from_pindex, to_pindex, amount, err)
                })
            }
            fn log(&mut self, level: LogLevel, message: &str) {
                unsafe { ((*self.handle.vtable).log)(self.handle.ctx, level, FfiStr::from_str(message)) }
            }
        }
    };
}
context_queries!(define_host);

impl<'a> FfiContext<'a> {
    #[expect(
        clippy::missing_safety_doc,
        reason = "Caller supplies a valid host and vtable for 'a; shared queries must preserve all borrowed views"
    )]
    pub unsafe fn new(handle: &'a mut HostContextHandle) -> Self {
        Self { handle }
    }

    fn trade_call(
        &mut self,
        call: impl FnOnce(&HostVTable, *mut c_void, &mut FfiErrorOut) -> i32,
    ) -> StrategyResult<()> {
        let mut err = FfiErrorOut {
            buf: [0; 512],
            len: 0,
        };
        match call(unsafe { &*self.handle.vtable }, self.handle.ctx, &mut err) {
            0 => Ok(()),
            _ => Err(err.as_str().to_owned()),
        }
    }
}

fn guard<T>(call: impl FnOnce() -> T, on_panic: impl FnOnce(&str) -> T) -> T {
    catch_unwind(AssertUnwindSafe(call)).unwrap_or_else(|payload| {
        if let Some(message) = payload.downcast_ref::<String>() {
            on_panic(message)
        } else if let Some(message) = payload.downcast_ref::<&str>() {
            on_panic(message)
        } else {
            std::mem::forget(payload);
            on_panic("strategy panicked")
        }
    })
}

fn lifecycle_result(err: *mut FfiErrorOut, call: impl FnOnce() -> StrategyResult<()>) -> i32 {
    let write = |code, message: &str| {
        if !err.is_null() {
            let mut out = FfiErrorOut {
                buf: [0; 512],
                len: 0,
            };
            out.write_str(message);
            unsafe { err.write(out) };
        }
        code
    };
    guard(
        || match call() {
            Ok(()) => write(0, ""),
            Err(message) => write(1, &message),
        },
        |message| write(2, message),
    )
}

pub type EmitJsonFn = unsafe extern "C" fn(*mut c_void, FfiStr);

#[repr(C)]
pub struct PluginDescriptor {
    pub abi_version: u32,
    pub layout_hash: u64,
    pub create: extern "C" fn() -> *mut c_void,
    pub destroy: unsafe extern "C" fn(*mut c_void),
    pub metadata: unsafe extern "C" fn(*const c_void, *mut FfiMetaOut),
    pub param_specs: unsafe extern "C" fn(*const c_void, EmitJsonFn, *mut c_void) -> i32,
    pub init: unsafe extern "C" fn(
        *mut c_void,
        *mut HostContextHandle,
        *const FfiParam,
        usize,
        *mut FfiErrorOut,
    ) -> i32,
    pub on_before_trading:
        unsafe extern "C" fn(*mut c_void, *mut HostContextHandle, *mut FfiErrorOut) -> i32,
    pub on_bar_open:
        unsafe extern "C" fn(*mut c_void, *mut HostContextHandle, *mut FfiErrorOut) -> i32,
    pub on_bar_close:
        unsafe extern "C" fn(*mut c_void, *mut HostContextHandle, *mut FfiErrorOut) -> i32,
    pub on_after_trading:
        unsafe extern "C" fn(*mut c_void, *mut HostContextHandle, *mut FfiErrorOut) -> i32,
    pub on_finish:
        unsafe extern "C" fn(*mut c_void, *mut HostContextHandle, *mut FfiErrorOut) -> i32,
}

impl AbiLayout for PluginDescriptor {
    const FINGERPRINT: u64 = struct_layout!(Self;
        abi_version: u32,
        layout_hash: u64,
        create: extern "C" fn() -> *mut c_void,
        destroy: unsafe extern "C" fn(*mut c_void),
        metadata: unsafe extern "C" fn(*const c_void, *mut FfiMetaOut),
        param_specs: unsafe extern "C" fn(*const c_void, EmitJsonFn, *mut c_void) -> i32,
        init: unsafe extern "C" fn(*mut c_void, *mut HostContextHandle, *const FfiParam, usize, *mut FfiErrorOut) -> i32,
        on_before_trading: unsafe extern "C" fn(*mut c_void, *mut HostContextHandle, *mut FfiErrorOut) -> i32,
        on_bar_open: unsafe extern "C" fn(*mut c_void, *mut HostContextHandle, *mut FfiErrorOut) -> i32,
        on_bar_close: unsafe extern "C" fn(*mut c_void, *mut HostContextHandle, *mut FfiErrorOut) -> i32,
        on_after_trading: unsafe extern "C" fn(*mut c_void, *mut HostContextHandle, *mut FfiErrorOut) -> i32,
        on_finish: unsafe extern "C" fn(*mut c_void, *mut HostContextHandle, *mut FfiErrorOut) -> i32
    );
}

pub fn make_plugin_descriptor<S: Strategy + Default>() -> PluginDescriptor {
    extern "C" fn create<S: Strategy + Default>() -> *mut c_void {
        guard(
            || Box::into_raw(Box::new(S::default())).cast(),
            |_| std::ptr::null_mut(),
        )
    }
    unsafe extern "C" fn destroy<S: Strategy>(state: *mut c_void) {
        guard(
            || {
                if !state.is_null() {
                    drop(unsafe { Box::from_raw(state.cast::<S>()) });
                }
            },
            |_| (),
        );
    }
    unsafe extern "C" fn metadata<S: Strategy>(state: *const c_void, out: *mut FfiMetaOut) {
        let mut buffer = FfiMetaOut {
            name: [0; 64],
            name_len: 0,
            version: [0; 32],
            version_len: 0,
            description: [0; 256],
            description_len: 0,
        };
        if let Some(meta) = guard(|| Some(unsafe { &*state.cast::<S>() }.metadata()), |_| None) {
            buffer.name_len = write_prefix(&mut buffer.name, &meta.name);
            buffer.version_len = write_prefix(&mut buffer.version, &meta.version);
            buffer.description_len = write_prefix(&mut buffer.description, &meta.description);
        }
        unsafe { out.write(buffer) };
    }
    unsafe extern "C" fn param_specs<S: Strategy>(
        state: *const c_void,
        emit: EmitJsonFn,
        user_data: *mut c_void,
    ) -> i32 {
        guard(
            || {
                let specs = unsafe { &*state.cast::<S>() }.param_specs();
                let json = encode_param_specs_json(&specs);
                unsafe { emit(user_data, FfiStr::from_str(&json)) };
                0
            },
            |_| 2,
        )
    }
    unsafe extern "C" fn init<S: Strategy>(
        state: *mut c_void,
        handle: *mut HostContextHandle,
        ptr: *const FfiParam,
        len: usize,
        err: *mut FfiErrorOut,
    ) -> i32 {
        lifecycle_result(err, || unsafe {
            let params = FfiSlice { ptr, len }
                .as_slice()
                .iter()
                .map(|param| {
                    (
                        param.key.as_str().to_owned(),
                        param.value.as_str().to_owned(),
                    )
                })
                .collect();
            let mut raw = FfiContext::new(&mut *handle);
            let mut ctx = InitContext::new(&mut raw);
            (&mut *state.cast::<S>()).init_raw(&mut ctx, &params)
        })
    }
    macro_rules! wrap_cb {
        ($fn_name:ident, $ctx_ty:ident) => {
            unsafe extern "C" fn $fn_name<S: Strategy>(
                state: *mut c_void,
                handle: *mut HostContextHandle,
                err: *mut FfiErrorOut,
            ) -> i32 {
                lifecycle_result(err, || unsafe {
                    let mut raw = FfiContext::new(&mut *handle);
                    let mut ctx = $ctx_ty::new(&mut raw);
                    (&mut *state.cast::<S>()).$fn_name(&mut ctx)
                })
            }
        };
    }
    wrap_cb!(on_before_trading, BeforeTradingContext);
    wrap_cb!(on_bar_open, BarOpenContext);
    wrap_cb!(on_bar_close, BarCloseContext);
    wrap_cb!(on_after_trading, AfterTradingContext);
    wrap_cb!(on_finish, FinishContext);

    PluginDescriptor {
        abi_version: ABI_VERSION,
        layout_hash: LAYOUT_HASH,
        create: create::<S>,
        destroy: destroy::<S>,
        metadata: metadata::<S>,
        param_specs: param_specs::<S>,
        init: init::<S>,
        on_before_trading: on_before_trading::<S>,
        on_bar_open: on_bar_open::<S>,
        on_bar_close: on_bar_close::<S>,
        on_after_trading: on_after_trading::<S>,
        on_finish: on_finish::<S>,
    }
}

#[macro_export]
macro_rules! export_strategy {
    ($strategy:ty $(,)?) => {
        #[allow(unsafe_code)]
        #[unsafe(no_mangle)]
        pub extern "C" fn qbt_plugin_entry() -> $crate::ffi::PluginDescriptor {
            $crate::ffi::make_plugin_descriptor::<$strategy>()
        }
    };
}

#[cfg(test)]
#[path = "tests.rs"]
mod tests;
