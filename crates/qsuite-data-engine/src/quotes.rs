#![allow(clippy::float_arithmetic)]
pub fn at_upper(price: f64, limit: f64) -> bool {
    price >= limit - 1e-9
}
pub fn at_lower(price: f64, limit: f64) -> bool {
    price <= limit + 1e-9
}
pub fn execution_quote(
    mode: crate::ExecPriceMode,
    trading: bool,
    last: f64,
    open: (f64, (bool, bool)),
    vwap: (f64, (bool, bool)),
) -> (f64, bool, bool) {
    let (price, (buy, sell)) = match mode {
        crate::ExecPriceMode::Open => open,
        crate::ExecPriceMode::Vwap => vwap,
    };
    (if trading { price } else { last }, buy, sell)
}
