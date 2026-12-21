#![allow(clippy::float_arithmetic, clippy::float_cmp, clippy::float_cmp_const)]
use crate::{BoolVal, Op};

pub(crate) struct SmaState {
    // 下游滚动算子会重读块边界前的 lag 行，保存重读起点之前的状态。
    pub lag: usize,
    pub values: Vec<f64>,
}

pub(crate) fn sma_panel<'a>(
    input: impl Fn(usize) -> &'a [f64],
    width: usize,
    n: usize,
    m: usize,
    init_row: usize,
    out: &mut [f64],
    mut carry: Option<&mut SmaState>,
) {
    if width == 0 || out.is_empty() {
        return;
    }
    let rows = out.len() / width;
    let alpha = m as f64 / n as f64;
    let checkpoint = carry.as_ref().map(|s| rows.saturating_sub(s.lag));
    let mut state = match &carry {
        Some(s) if !s.values.is_empty() => s.values.clone(),
        _ => vec![f64::NAN; width],
    };
    out[..init_row.min(rows) * width].fill(f64::NAN);
    for t in init_row..rows {
        if checkpoint == Some(t)
            && let Some(saved) = carry.as_deref_mut()
        {
            saved.values.clone_from(&state);
        }
        let base = t * width;
        let row = input(t);
        for i in 0..width {
            let v = row[i];
            if !v.is_finite() {
                out[base + i] = f64::NAN;
            } else if m == n || !state[i].is_finite() {
                state[i] = v;
                out[base + i] = v;
            } else {
                let next = state[i] + alpha * (v - state[i]);
                state[i] = next;
                out[base + i] = next;
            }
        }
    }
    if checkpoint == Some(rows)
        && let Some(saved) = carry
    {
        saved.values = state;
    }
}

const TILE: usize = 16;
const BLOCK_COLS: usize = 512;
const SUFFIX_BYTES: usize = 2 * 1024 * 1024;

pub(crate) enum Rows<'a, T> {
    Panel(&'a crate::engine::Values<'a, T>),
    Shared(Vec<T>),
}

impl<T: Copy> Rows<'_, T> {
    fn row(&self, t: usize, width: usize) -> &[T] {
        match self {
            Self::Panel(v) => v.row(t, width),
            Self::Shared(v) => &v[t..=t],
        }
    }
    fn value(&self, t: usize, width: usize, col: usize) -> T {
        match self {
            Self::Shared(v) => v[t],
            Self::Panel(v) => v.row(t, width)[col],
        }
    }
    fn scratch(&self, size: usize, init: T) -> Vec<T> {
        match self {
            Self::Panel(_) => vec![init; size],
            Self::Shared(_) => Vec::new(),
        }
    }
    fn transpose(
        &self,
        buf: &mut [T],
        rows: usize,
        width: usize,
        c0: usize,
        w: usize,
        map: impl Fn(T) -> T,
    ) {
        if let Self::Panel(v) = self {
            for t in 0..rows {
                let row = &v.row(t, width)[c0..c0 + w];
                for (i, &value) in row.iter().enumerate() {
                    buf[i * rows + t] = map(value);
                }
            }
        }
    }
    fn lane<'b>(&'b self, buf: &'b [T], rows: usize, i: usize) -> &'b [T] {
        match self {
            Self::Panel(_) => &buf[i * rows..(i + 1) * rows],
            Self::Shared(v) => v,
        }
    }
}

struct Lane<'a> {
    x: &'a [f64],
    y: &'a [f64],
    cond: &'a [BoolVal],
}

#[cfg(test)]
pub(crate) fn rolling_panel(
    op: Op,
    d: usize,
    width: usize,
    x: Rows<'_, f64>,
    y: Option<Rows<'_, f64>>,
    cond: Option<Rows<'_, BoolVal>>,
    out: &mut [f64],
) {
    rolling_panel_from(op, d, (width, 0, 0), x, y, cond, out)
}

pub(crate) fn rolling_panel_from(
    op: Op,
    d: usize,
    (width, first, calendar_offset): (usize, usize, usize),
    x: Rows<'_, f64>,
    y: Option<Rows<'_, f64>>,
    cond: Option<Rows<'_, BoolVal>>,
    out: &mut [f64],
) {
    use Op::*;
    if width == 0 || out.is_empty() {
        return;
    }
    let rows = out.len() / width;
    let first = first.min(rows);
    if d == 0 || rows < d {
        out.fill(f64::NAN);
        return;
    }
    if matches!(op, TsDelay | TsDelta | TsRet) {
        let begin = first.max(d);
        out[..begin * width].fill(f64::NAN);
        for (t, row) in out.chunks_exact_mut(width).enumerate().skip(begin) {
            let today = x.row(t, width);
            let past = x.row(t - d, width);
            for ((dst, &a), &b) in row.iter_mut().zip(today).zip(past) {
                *dst = if a.is_nan() {
                    f64::NAN
                } else {
                    match op {
                        TsDelay => b,
                        TsDelta => a - b,
                        TsRet if b > 0. => a / b - 1.,
                        _ => f64::NAN,
                    }
                };
            }
        }
        return;
    }
    if matches!(op, TsMean | TsRank) && d == 1 {
        out[..first * width].fill(f64::NAN);
        for (t, dst) in out.chunks_exact_mut(width).enumerate().skip(first) {
            let row = x.row(t, width);
            // Add +0.0 to canonicalize -0.0 to +0.0, matching the general TsMean path.
            let one = |v: f64| {
                if !v.is_finite() {
                    f64::NAN
                } else if op == TsRank {
                    0.5
                } else {
                    v + 0.0
                }
            };
            if let [v] = row {
                dst.fill(one(*v));
            } else {
                for (v, &value) in dst.iter_mut().zip(row) {
                    *v = one(value);
                }
            }
        }
        return;
    }
    if matches!(op, TsRank | TsRegBetaIf) {
        return scan_panel(op, d, (width, first), x, y, cond, out);
    }
    let mut panel = RollingBlocks {
        calendar_offset,
        x: &x,
        y: y.as_ref(),
        width,
        first,
        d,
        out,
    };
    match op {
        TsMax | TsMin => {
            let max = op == TsMax;
            let best = move |a: f64, b: f64| if max { a.max(b) } else { a.min(b) };
            panel.apply(
                1,
                if max {
                    f64::NEG_INFINITY
                } else {
                    f64::INFINITY
                },
                move |s, p| {
                    if p.valid {
                        s.value = if p.back {
                            best(p.x, s.value)
                        } else {
                            best(s.value, p.x)
                        };
                    }
                },
                move |a, b, _| best(a.value, b.value),
            );
        }
        TsArgMax | TsArgMin => {
            let max = op == TsArgMax;
            let better = move |a: f64, b: f64| if max { a > b } else { a < b };
            panel.apply(
                1,
                (0u32, 0.),
                move |s, p| {
                    if p.valid
                        && (s.n == 0 || better(p.x, s.value.1) || (p.back && p.x == s.value.1))
                    {
                        s.value = (p.k as u32, p.x);
                    }
                },
                move |a, b, w| {
                    let idx = if a.n == 0 || (b.n != 0 && better(b.value.1, a.value.1)) {
                        b.value.0
                    } else {
                        a.value.0
                    };
                    (idx as usize - w.start + 1) as f64
                },
            );
        }
        TsMean => panel.apply(
            1,
            (0., 0.),
            |s, p| {
                if p.valid {
                    if s.n == 0 {
                        s.value.0 = p.x;
                    } else {
                        s.value.1 += p.x - s.value.0;
                    }
                }
            },
            |a, b, _| {
                let mean = |s: State<(f64, f64)>| s.value.0 + s.value.1 / f64::from(s.n);
                if a.n == 0 {
                    return mean(b);
                }
                if b.n == 0 {
                    return mean(a);
                }
                let left = mean(a);
                left + (mean(b) - left) * (f64::from(b.n) / f64::from(a.n + b.n))
            },
        ),
        TsStd => panel.apply(
            2,
            (0., 0.),
            |s, p| {
                if p.valid {
                    let (mean, m2) = &mut s.value;
                    if s.n == 0 {
                        *mean = p.x;
                    } else {
                        let delta = p.x - *mean;
                        *mean += delta / f64::from(s.n + 1);
                        *m2 += delta * (p.x - *mean);
                    }
                }
            },
            |a, b, _| {
                let n = a.n + b.n;
                let delta = b.value.0 - a.value.0;
                let m2 = if a.n == 0 {
                    b.value.1
                } else if b.n == 0 {
                    a.value.1
                } else {
                    a.value.1
                        + b.value.1
                        + delta * delta * (f64::from(a.n) * f64::from(b.n) / f64::from(n))
                };
                (m2.max(0.) / f64::from(n - 1)).sqrt()
            },
        ),
        TsCorr => panel.apply(2, Moments::default(), Moments::update, Moments::correlation),
        TsDecayLinear => panel.apply(
            1,
            Linear::default(),
            |s, p| {
                let v = &mut s.value;
                if p.valid {
                    v.sum += p.x;
                }
                if p.back {
                    v.weighted += v.sum;
                    v.weights += u64::from(s.n + u32::from(p.valid));
                } else if p.valid {
                    v.weighted += p.pos as f64 * p.x;
                    v.weights += p.pos as u64;
                }
            },
            |a, b, w| {
                let num = a.value.weighted + b.value.weighted + w.left as f64 * b.value.sum;
                let den = a.value.weights + b.value.weights + w.left as u64 * u64::from(b.n);
                num / den as f64
            },
        ),
        TsWma => {
            let pow: Vec<_> = (0..=d).map(|m| 0.9_f64.powi(m as i32)).collect();
            panel.apply(
                1,
                (0., 0.),
                |s, p| {
                    let (num, den) = &mut s.value;
                    if p.back {
                        if p.valid {
                            let weight = pow[p.pos - 1];
                            *num += weight * p.x;
                            *den += weight;
                        }
                    } else {
                        *num *= 0.9;
                        *den *= 0.9;
                        if p.valid {
                            *num += p.x;
                            *den += 1.;
                        }
                    }
                },
                |a, b, w| {
                    let shift = pow[d - w.left];
                    (b.value.0 + shift * a.value.0) / (b.value.1 + shift * a.value.1)
                },
            );
        }
        TsProduct => panel.apply(
            1,
            1.,
            |s, p| {
                if p.valid {
                    s.value *= p.x;
                }
            },
            |a, b, w| {
                let prod = a.value * b.value;
                if prod.is_finite() {
                    return prod;
                }
                let retry = (w.start..w.start + d)
                    .map(|t| x.value(t, width, w.col))
                    .filter(|v| v.is_finite())
                    .product::<f64>();
                if retry.is_finite() { retry } else { f64::NAN }
            },
        ),
        TsSumacMax | TsSumacMin => {
            let best = move |a: f64, b: f64| if op == TsSumacMax { a.max(b) } else { a.min(b) };
            panel.apply(
                1,
                (0., 0.),
                move |s, p| {
                    if p.valid {
                        let (sum, extreme) = s.value;
                        s.value = if s.n == 0 {
                            (p.x, p.x)
                        } else if p.back {
                            (p.x + sum, best(p.x, p.x + extreme))
                        } else {
                            (sum + p.x, best(extreme, sum + p.x))
                        };
                    }
                },
                move |a, b, _| {
                    if a.n == 0 {
                        b.value.1
                    } else if b.n == 0 {
                        a.value.1
                    } else {
                        best(a.value.1, a.value.0 + b.value.1)
                    }
                },
            );
        }
        _ => unreachable!(),
    }
}

fn scan_panel(
    op: Op,
    d: usize,
    (width, first): (usize, usize),
    mut x: Rows<'_, f64>,
    y: Option<Rows<'_, f64>>,
    cond: Option<Rows<'_, BoolVal>>,
    out: &mut [f64],
) {
    use Op::*;
    let rows = out.len() / width;
    // Canonicalize non-finite inputs to NaN so branchless < and == counts skip +-Inf identically.
    let finite = |x: f64| if x.is_finite() { x } else { f64::NAN };
    if op == TsRank
        && let Rows::Shared(values) = &mut x
    {
        for v in values {
            *v = finite(*v);
        }
    }
    let size = rows * TILE.min(width);
    let mut tx = x.scratch(size, 0.);
    let mut ty = y.as_ref().map_or_else(Vec::new, |v| v.scratch(size, 0.));
    let mut tc = cond
        .as_ref()
        .map_or_else(Vec::new, |v| v.scratch(size, BoolVal::Missing));
    let mut result = vec![f64::NAN; size];
    let mut tiles = |compute: &mut dyn FnMut(Lane<'_>, &mut [f64])| {
        for c0 in (0..width).step_by(TILE) {
            let w = TILE.min(width - c0);
            if op == TsRank {
                x.transpose(&mut tx, rows, width, c0, w, finite);
            } else {
                x.transpose(&mut tx, rows, width, c0, w, std::convert::identity);
            }
            if let Some(v) = &y {
                v.transpose(&mut ty, rows, width, c0, w, std::convert::identity);
            }
            if let Some(v) = &cond {
                v.transpose(&mut tc, rows, width, c0, w, std::convert::identity);
            }
            for (i, dst) in result.chunks_exact_mut(rows).take(w).enumerate() {
                compute(
                    Lane {
                        x: x.lane(&tx, rows, i),
                        y: y.as_ref().map_or(&[][..], |v| v.lane(&ty, rows, i)),
                        cond: cond.as_ref().map_or(&[][..], |v| v.lane(&tc, rows, i)),
                    },
                    dst,
                );
            }
            for (t, row) in out.chunks_exact_mut(width).enumerate() {
                for (i, v) in row[c0..c0 + w].iter_mut().enumerate() {
                    *v = result[i * rows + t];
                }
            }
        }
    };
    match op {
        TsRank => {
            let mut valid = vec![0usize; rows + 1];
            tiles(&mut |lane, dst| lane.rank(d, first, &mut valid, dst));
        }
        TsRegBetaIf => {
            let mut valid = vec![0usize; rows + 1];
            let mut samples = Vec::with_capacity(rows);
            tiles(&mut |lane, dst| lane.regression(d, first, &mut valid, &mut samples, dst));
        }
        _ => unreachable!(),
    }
}

#[derive(Clone, Copy)]
struct State<T> {
    n: u32,
    value: T,
}
struct Sample {
    k: usize,
    pos: usize,
    back: bool,
    valid: bool,
    x: f64,
    y: f64,
}
struct Window {
    start: usize,
    left: usize,
    col: usize,
}

struct RollingBlocks<'a, 'b> {
    calendar_offset: usize,
    x: &'a Rows<'b, f64>,
    y: Option<&'a Rows<'b, f64>>,
    width: usize,
    d: usize,
    first: usize,
    out: &'a mut [f64],
}

impl RollingBlocks<'_, '_> {
    fn apply<T: Copy>(
        &mut self,
        min: usize,
        init: T,
        update: impl Fn(&mut State<T>, Sample),
        finish: impl Fn(State<T>, State<T>, Window) -> f64,
    ) {
        let (x, y, width, d) = (self.x, self.y, self.width, self.d);
        let out = &mut self.out;
        let rows = out.len() / width;
        let depth = d - 1;
        let limit = SUFFIX_BYTES / size_of::<State<T>>() / depth.max(1);
        let strip = limit.clamp(1, BLOCK_COLS.min(width));
        let empty = State { n: 0, value: init };
        let mut suffix = vec![empty; strip * depth];
        let blank = vec![empty; strip];
        let mut accum = vec![empty; strip];
        let required = (3 * d).div_ceil(5).max(min) as u32;
        // Keep base aligned to d for exact split and FP order on t >= first.
        let effective_first = self.first.max(d - 1);
        let rem = (self.calendar_offset + effective_first) % d;
        let first_block = effective_first - rem;
        out[..effective_first * width].fill(f64::NAN);
        let add = |s: &mut State<T>, k, pos, back, x: f64, y: f64| {
            let valid = x.is_finite() && y.is_finite();
            update(
                s,
                Sample {
                    k,
                    pos,
                    back,
                    valid,
                    x,
                    y,
                },
            );
            s.n += u32::from(valid);
            valid
        };
        // Strip-outer, block-inner keeps suffix state in L2 and preserves exact block boundaries and FP order.
        for c in (0..width).step_by(strip) {
            let end = (c + strip).min(width);
            let w = end - c;
            let accum = &mut accum[..w];
            let inputs = |t| {
                let x = x.row(t, width);
                let y = y.map_or(&[0.][..], |v| v.row(t, width));
                move |j: usize| {
                    (
                        x[if x.len() == 1 { 0 } else { c + j }],
                        y[if y.len() == 1 { 0 } else { c + j }],
                    )
                }
            };
            for base in (first_block..rows).step_by(d) {
                if base > 0 {
                    accum.fill(empty);
                    for i in (d.saturating_sub(base).max(1)..d).rev() {
                        let k = base + i - d;
                        let read = inputs(k);
                        let saved = &mut suffix[(i - 1) * strip..(i - 1) * strip + w];
                        for (j, (a, slot)) in accum.iter_mut().zip(saved).enumerate() {
                            let (x, y) = read(j);
                            add(a, k, d - i, true, x, y);
                            *slot = *a;
                        }
                    }
                }
                accum.fill(empty);
                for i in 0..d.min(rows - base) {
                    let t = base + i;
                    let pos = i + 1;
                    let read = inputs(t);
                    if t < effective_first {
                        for (j, a) in accum.iter_mut().enumerate() {
                            let (x, y) = read(j);
                            add(a, t, pos, false, x, y);
                        }
                        continue;
                    }
                    let prior = if pos == d {
                        &blank[..w]
                    } else {
                        &suffix[i * strip..i * strip + w]
                    };
                    let dst = &mut out[t * width + c..t * width + end];
                    for (j, ((a, &left), v)) in accum.iter_mut().zip(prior).zip(dst).enumerate() {
                        let (x, y) = read(j);
                        let valid = add(a, t, pos, false, x, y);
                        *v = if valid && left.n + a.n >= required {
                            finish(
                                left,
                                *a,
                                Window {
                                    start: t + 1 - d,
                                    left: d - pos,
                                    col: c + j,
                                },
                            )
                        } else {
                            f64::NAN
                        };
                    }
                }
            }
        }
    }
}
#[derive(Default, Clone, Copy)]
struct Linear {
    sum: f64,
    weighted: f64,
    weights: u64,
}

#[derive(Default, Clone, Copy)]
struct Moments {
    mx: f64,
    my: f64,
    xx: f64,
    yy: f64,
    xy: f64,
}
impl Moments {
    fn update(s: &mut State<Self>, p: Sample) {
        if !p.valid {
            return;
        }
        let m = &mut s.value;
        if s.n == 0 {
            m.mx = p.x;
            m.my = p.y;
            return;
        }
        let inv = 1. / f64::from(s.n + 1);
        let dx = p.x - m.mx;
        let dy = p.y - m.my;
        m.mx += dx * inv;
        m.my += dy * inv;
        m.xx += dx * (p.x - m.mx);
        m.yy += dy * (p.y - m.my);
        m.xy += dx * (p.y - m.my);
    }
    fn correlation(a: State<Self>, b: State<Self>, _: Window) -> f64 {
        let n = a.n + b.n;
        let mut m = if a.n == 0 { b.value } else { a.value };
        if a.n != 0 && b.n != 0 {
            let scale = f64::from(a.n) * f64::from(b.n) / f64::from(n);
            let dx = b.value.mx - m.mx;
            let dy = b.value.my - m.my;
            m.xx = m.xx + b.value.xx + dx * dx * scale;
            m.yy = m.yy + b.value.yy + dy * dy * scale;
            m.xy = m.xy + b.value.xy + dx * dy * scale;
        }
        let df = f64::from(n - 1);
        if m.xx / df <= 1e-24 || m.yy / df <= 1e-24 {
            f64::NAN
        } else {
            (m.xy / m.xx.sqrt() / m.yy.sqrt()).clamp(-1., 1.)
        }
    }
}

impl Lane<'_> {
    fn rank(&self, d: usize, first: usize, valid: &mut [usize], out: &mut [f64]) {
        let min = (3 * d).div_ceil(5);
        for (k, &v) in self.x.iter().enumerate() {
            valid[k + 1] = valid[k] + usize::from(v.is_finite());
        }
        out.fill(f64::NAN);
        for (t, dst) in out.iter_mut().enumerate().skip(first.max(d - 1)) {
            let start = t + 1 - d;
            let n = valid[t + 1] - valid[start];
            if self.x[t].is_finite() && n >= min {
                *dst = rank_window(&self.x[start..=t], self.x[t], n);
            }
        }
    }

    fn regression(
        &self,
        d: usize,
        first: usize,
        valid: &mut [usize],
        samples: &mut Vec<(f64, f64)>,
        out: &mut [f64],
    ) {
        samples.clear();
        // Skipping t < first is bit-exact: BetaWindow left-fold matches full run (len >= 2).
        let mut beta = BetaWindow::default();
        for (k, &response) in self.x.iter().enumerate() {
            let predictor = self.y[k];
            if self.cond[k] == BoolVal::True && response.is_finite() && predictor.is_finite() {
                samples.push((predictor, response));
            }
            valid[k + 1] = samples.len();
        }
        out.fill(f64::NAN);
        for (t, dst) in out.iter_mut().enumerate().skip(first.max(d - 1)) {
            let range = valid[t + 1 - d]..valid[t + 1];
            if self.x[t].is_finite() && range.len() >= 2 {
                *dst = beta.update(samples, range);
            }
        }
    }
}

fn rank_window(x: &[f64], today: f64, n: usize) -> f64 {
    if n == 1 {
        return 0.5;
    }
    let mut less = 0usize;
    let mut equal = 0usize;
    for &value in x {
        less += usize::from(value < today);
        equal += usize::from(value == today);
    }
    (less as f64 + 0.5 * (equal - 1) as f64) / (n - 1) as f64
}

#[derive(Default)]
struct BetaWindow {
    start: usize,
    end: usize,
    sums: (f64, f64),
    beta: f64,
}

impl BetaWindow {
    fn update(&mut self, all: &[(f64, f64)], range: std::ops::Range<usize>) -> f64 {
        // Reuse exact range beta or extend same-start (sx, sy) in order; keep (xx, xy) scalar fold exact.
        if self.start == range.start && self.end == range.end {
            return self.beta;
        }
        if self.start != range.start || range.end < self.end {
            self.start = range.start;
            self.end = self.start;
            self.sums = (0., 0.);
        }
        let samples = &all[range.clone()];
        let (bx, by) = samples[0];
        self.sums = all[self.end..range.end]
            .iter()
            .fold(self.sums, |(sx, sy), &(x, y)| {
                (sx + (x - bx), sy + (y - by))
            });
        self.end = range.end;
        let (sx, sy) = self.sums;
        let n = samples.len() as f64;
        let (mx, my) = (sx / n, sy / n);
        let (xx, xy) = samples.iter().fold((0., 0.), |(xx, xy), &(x, y)| {
            let (dx, dy) = (x - bx - mx, y - by - my);
            (xx + dx * dx, xy + dx * dy)
        });
        let beta = xy / xx;
        self.beta = if xx <= 1e-24 || !beta.is_finite() {
            f64::NAN
        } else {
            beta
        };
        self.beta
    }
}

#[cfg(test)]
pub(crate) fn rolling(
    op: Op,
    t: usize,
    d: usize,
    x: impl Fn(usize) -> f64,
    y: impl Fn(usize) -> f64,
) -> f64 {
    use Op::*;
    let today = x(t);
    if today.is_nan() {
        return f64::NAN;
    }
    if matches!(op, TsDelay | TsDelta | TsRet) {
        let Some(past) = t.checked_sub(d).map(&x) else {
            return f64::NAN;
        };
        return match op {
            TsDelay => past,
            TsDelta => today - past,
            TsRet if past > 0.0 => today / past - 1.0,
            _ => f64::NAN,
        };
    }
    if t + 1 < d || !today.is_finite() || (op == TsCorr && !y(t).is_finite()) {
        return f64::NAN;
    }
    let start = t + 1 - d;
    let samples = (start..=t).filter_map(|k| {
        let a = x(k);
        let b = if op == TsCorr { y(k) } else { 0.0 };
        (a.is_finite() && b.is_finite()).then_some((k, a, b))
    });
    let n = samples.clone().count();
    if n < (3 * d).div_ceil(5) || (matches!(op, TsStd | TsCorr) && n < 2) {
        return f64::NAN;
    }
    match op {
        TsMax => samples.map(|(_, a, _)| a).fold(f64::NEG_INFINITY, f64::max),
        TsMin => samples.map(|(_, a, _)| a).fold(f64::INFINITY, f64::min),
        TsArgMax | TsArgMin => {
            let (best_k, _) = samples
                .map(|(k, a, _)| (k, a))
                .reduce(|best, candidate| {
                    if (op == TsArgMax && candidate.1 > best.1)
                        || (op == TsArgMin && candidate.1 < best.1)
                    {
                        candidate
                    } else {
                        best
                    }
                })
                .unwrap();
            (best_k - start + 1) as f64
        }
        TsProduct => {
            let product = samples.map(|(_, a, _)| a).product::<f64>();
            if product.is_finite() {
                product
            } else {
                f64::NAN
            }
        }
        TsRank => {
            if n == 1 {
                return 0.5;
            }
            let less = samples.clone().filter(|&(_, a, _)| a < today).count();
            let equal = samples.filter(|&(_, a, _)| a == today).count();
            (less as f64 + 0.5 * (equal - 1) as f64) / (n - 1) as f64
        }
        TsDecayLinear | TsWma => {
            let (sum, weights) = samples.fold((0.0, 0.0), |(sum, weights), (k, a, _)| {
                let w = if op == TsWma {
                    0.9_f64.powi((t - k) as i32)
                } else {
                    (k - start + 1) as f64
                };
                (sum + w * a, weights + w)
            });
            sum / weights
        }
        TsSumacMax | TsSumacMin => {
            let prefixes = samples.scan(0.0, |sum, (_, a, _)| {
                *sum += a;
                Some(*sum)
            });
            if op == TsSumacMax {
                prefixes.fold(f64::NEG_INFINITY, f64::max)
            } else {
                prefixes.fold(f64::INFINITY, f64::min)
            }
        }
        TsMean | TsStd | TsCorr => {
            // Center on an observed sample before summing to preserve constant series.
            let (_, base_x, base_y) = samples.clone().next().unwrap();
            let (sx, sy) = samples.clone().fold((0.0, 0.0), |(sx, sy), (_, a, b)| {
                (sx + (a - base_x), sy + (b - base_y))
            });
            let (mx, my) = (sx / n as f64, sy / n as f64);
            if op == TsMean {
                return base_x + mx;
            }
            let (xx, yy, xy) = samples.fold((0.0, 0.0, 0.0), |(xx, yy, xy), (_, a, b)| {
                let (a, b) = (a - base_x - mx, b - base_y - my);
                (xx + a * a, yy + b * b, xy + a * b)
            });
            let df = (n - 1) as f64;
            if op == TsStd {
                return (xx / df).sqrt();
            }
            if xx / df <= 1e-24 || yy / df <= 1e-24 {
                return f64::NAN;
            }
            (xy / xx.sqrt() / yy.sqrt()).clamp(-1.0, 1.0)
        }
        _ => unreachable!(),
    }
}

#[cfg(test)]
pub(crate) fn regbeta_if(
    t: usize,
    d: usize,
    y: impl Fn(usize) -> f64,
    x: impl Fn(usize) -> f64,
    cond: impl Fn(usize) -> BoolVal,
) -> f64 {
    if t + 1 < d || !y(t).is_finite() {
        return f64::NAN;
    }
    let samples = (t + 1 - d..=t).filter_map(|k| {
        if cond(k) != BoolVal::True {
            return None;
        }
        let (xk, yk) = (x(k), y(k));
        (xk.is_finite() && yk.is_finite()).then_some((xk, yk))
    });
    let Some((base_x, base_y)) = samples.clone().next() else {
        return f64::NAN;
    };
    let (n, sx, sy) = samples
        .clone()
        .fold((0, 0.0, 0.0), |(n, sx, sy), (xk, yk)| {
            (n + 1, sx + (xk - base_x), sy + (yk - base_y))
        });
    if n < 2 {
        return f64::NAN;
    }
    let (mx, my) = (sx / n as f64, sy / n as f64);
    let (sxx, sxy) = samples.fold((0.0, 0.0), |(sxx, sxy), (xk, yk)| {
        let (dx, dy) = (xk - base_x - mx, yk - base_y - my);
        (sxx + dx * dx, sxy + dx * dy)
    });
    let beta = sxy / sxx;
    if sxx <= 1e-24 || !beta.is_finite() {
        f64::NAN
    } else {
        beta
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use Op::*;

    #[test]
    #[ignore]
    fn bench_rolling_panel_5568x1460() {
        use crate::engine::Values;
        use std::{hint::black_box, time::Instant};
        let (rows, width) = (1460, 5568);
        let len = rows * width;
        let mut seed = 937u64;
        let mut generate = || {
            partition(
                (0..len)
                    .map(|k| {
                        let r = random(&mut seed);
                        if r.is_multiple_of(20) {
                            f64::NAN
                        } else {
                            10. + (k % width) as f64 * 0.01 + (r % 10000) as f64 * 0.0001
                        }
                    })
                    .collect(),
                width,
            )
        };
        let x = generate();
        let y = generate();
        let vx = Values::Borrowed(&x, 0);
        let vy = Values::Borrowed(&y, 0);
        let mut metrics = Vec::new();
        for d in [20, 120] {
            for op in [
                TsMean,
                TsStd,
                TsCorr,
                TsDecayLinear,
                TsWma,
                TsMax,
                TsArgMax,
                TsRank,
                TsRet,
            ] {
                let mut old = Vec::with_capacity(len);
                let mut new = Vec::with_capacity(len);
                let start = Instant::now();
                old.extend((0..len).map(|k| {
                    let (t, i) = (k / width, k % width);
                    rolling(
                        op,
                        t,
                        d,
                        |day| vx.row(day, width)[i],
                        |day| vy.row(day, width)[i],
                    )
                }));
                black_box(&old);
                let legacy = start.elapsed().as_secs_f64() * 1000.;
                let start = Instant::now();
                new.resize(len, f64::NAN);
                rolling_panel(
                    op,
                    d,
                    width,
                    Rows::Panel(&vx),
                    (op == TsCorr).then_some(Rows::Panel(&vy)),
                    None,
                    &mut new,
                );
                black_box(&new);
                let tiled = start.elapsed().as_secs_f64() * 1000.;
                metrics.push(format!(r#"{{"op":"{op:?}","d":{d},"legacy_ms":{legacy:.3},"tiled_ms":{tiled:.3},"speedup":{:.3}}}"#,legacy/tiled));
            }
        }
        println!(
            r#"{{"rows":1460,"cols":5568,"partitions":6,"metrics":[{}]}}"#,
            metrics.join(",")
        );
    }

    const WINDOWS: [usize; 9] = [1, 2, 3, 5, 10, 20, 60, 120, 252];

    fn compare(op: Op, d: usize, k: usize, actual: f64, expected: f64) {
        let ok = if matches!(
            op,
            TsDelay | TsDelta | TsRet | TsMax | TsMin | TsArgMax | TsArgMin | TsRank | TsRegBetaIf
        ) {
            actual.to_bits() == expected.to_bits()
        } else if expected.is_nan() {
            actual.is_nan()
        } else {
            (actual - expected).abs() <= 1e-10 * expected.abs().max(1.)
        };
        assert!(
            ok,
            "{op:?} d={d} k={k} actual={actual:?} expected={expected:?}"
        );
    }

    fn fixture(rows: usize, width: usize, split: bool) -> crate::MarketPanel {
        use crate::{BuiltinField::*, LoadedColumns, MarketPanel};
        use qsuite_core::{Board, Exchange, SecurityId, SecurityInfo, SecurityType, TradeDate};
        let dates: Vec<_> = (0..rows)
            .map(|i| TradeDate::from_days_since_epoch(18000 + i as i32).unwrap())
            .collect();
        let securities: Vec<qsuite_core::SecurityInfo> = (0..width)
            .map(|i| SecurityInfo {
                security_id: SecurityId::new(&format!("{:06}", 600000 + i), Exchange::Sse).unwrap(),
                security_type: SecurityType::Stock,
                exchange: Exchange::Sse,
                board: Board::Main,
                display_name: String::new(),
                list_date: dates[0],
                delist_date: None,
                tick_size: None,
                min_order_qty: None,
                order_qty_step: None,
                settlement_cycle: None,
                fee_type: None,
            })
            .collect();
        let mut seed = 2319;
        let mut sample = || {
            let r = random(&mut seed);
            match r % 40 {
                0 => f64::NAN,
                1 => f64::INFINITY,
                2 => f64::NEG_INFINITY,
                3 => 0.,
                4 => -0.,
                5..=8 => 0.1,
                _ => ((r % 101) as f64 - 50.) / 32.,
            }
        };
        let len = rows * width;
        let a = (0..len)
            .map(|k| match k % width {
                0 => 0.1,
                1 => {
                    if k / width == 253 {
                        1e12
                    } else {
                        1e-3
                    }
                }
                2 => {
                    if (k / width).is_multiple_of(2) {
                        0.
                    } else {
                        -0.
                    }
                }
                3 => [2., -2., 2., f64::NAN, -2.][k / width % 5],
                _ => sample(),
            })
            .collect();
        let b = (0..len).map(|_| sample()).collect();
        let series = (0..rows).map(|_| sample()).collect();
        let cond = (0..len)
            .map(|_| match random(&mut seed) % 5 {
                0 => BoolVal::Missing,
                1 => BoolVal::False,
                _ => BoolVal::True,
            })
            .collect();
        let mut loaded = LoadedColumns::default();
        for (field, data, cols) in [
            (ListDays, a, width),
            (Amount, b, width),
            (BenchClose, series, 1),
        ] {
            loaded.numeric.insert(
                field,
                if split {
                    partition(data, cols)
                } else {
                    ColumnBuffer::contiguous(data, cols)
                },
            );
        }
        loaded.boolean.insert(
            IsSt,
            if split {
                partition(cond, width)
            } else {
                ColumnBuffer::contiguous(cond, width)
            },
        );
        let groups = || ColumnBuffer::contiguous(vec![0; len], width);
        MarketPanel {
            market: qsuite_core::MarketDomain::CnA,
            interval: qsuite_core::BarInterval::D1,
            asset_ids: securities
                .iter()
                .map(|s| s.security_id.to_string())
                .collect(),
            calendar_offset: 0,
            loaded,
            latest_bar_time: qsuite_core::BarTime::from_cn_a_trade_date(dates[rows - 1]),
            bar_times: dates
                .into_iter()
                .map(qsuite_core::BarTime::from_cn_a_trade_date)
                .collect(),
            eval_start_idx: 0,
            securities,
            adj_factor: ColumnBuffer::contiguous(vec![1.; len], width),
            trade_status: ColumnBuffer::contiguous(vec![None; len], width),
            risk_status: ColumnBuffer::contiguous(vec![None; len], width),
            sector_group: groups(),
            industry_group: groups(),
            subindustry_group: groups(),
        }
    }

    #[test]
    fn rolling_calendar_alignment_preserves_window_bits() {
        for d in [1, 2, 7, 13] {
            let x: Vec<_> = (0..6 * d)
                .map(|i| {
                    if i % 17 == 3 {
                        f64::NAN
                    } else {
                        ((i * i + 5) % 31) as f64 / 13.
                    }
                })
                .collect();
            let y: Vec<_> = (0..6 * d).map(|i| (i % 9) as f64 / 7.).collect();
            for op in [
                TsMean,
                TsStd,
                TsCorr,
                TsDecayLinear,
                TsWma,
                TsMax,
                TsMin,
                TsArgMax,
                TsArgMin,
                TsProduct,
                TsSumacMax,
                TsSumacMin,
            ] {
                let run = |offset, first, len| {
                    let mut out = vec![42.; len];
                    rolling_panel_from(
                        op,
                        d,
                        (1, first, offset),
                        Rows::Shared(x[offset..offset + len].to_vec()),
                        (op == TsCorr).then(|| Rows::Shared(y[offset..offset + len].to_vec())),
                        None,
                        &mut out,
                    );
                    out
                };
                let full = run(0, 0, x.len());
                for offset in 0..2 * d {
                    for first in 0..2 * d {
                        for len in [d, 4 * d] {
                            let out = run(offset, first, len);
                            for (t, v) in out.iter().enumerate() {
                                if t < first.max(d - 1) {
                                    assert!(v.is_nan());
                                } else {
                                    assert_eq!(
                                        v.to_bits(),
                                        full[offset + t].to_bits(),
                                        "{op:?} d={d} offset={offset} first={first} t={t}"
                                    );
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn factor_stream_matches_full_evaluation_at_arbitrary_boundaries() {
        use crate::{FactorSpec, FactorStream, UniverseMask, check_factor, evaluate_on_panel_from};
        let (rows, width) = (153, 11);
        for split in [false, true] {
            let mut panel = fixture(rows, width, split);
            panel.calendar_offset = 73;
            panel.eval_start_idx = 102;
            panel.adj_factor = ColumnBuffer::contiguous(
                (0..rows * width)
                    .map(|i| 1.0 + (i % 11 + i / width % 3) as f64)
                    .collect(),
                width,
            );
            panel.sector_group = ColumnBuffer::contiguous(
                (0..rows * width)
                    .map(|i| ((i / width + i % width) % 3) as u16)
                    .collect(),
                width,
            );
            panel.loaded.numeric.insert(
                crate::BuiltinField::AdjClose,
                panel.loaded.numeric[&crate::BuiltinField::ListDays].clone(),
            );
            let mask = UniverseMask::new(
                rows,
                width,
                (0..rows * width).map(|i| i % 17 != 3).collect(),
            )
            .unwrap();
            for (text, recursive) in [
                ("output='list_days'", false),
                ("output='close'", false),
                ("output='ts_sma(close, 7, 3)'", true),
                (
                    "output='ts_delta(cs_ind_neutralize_sector(close), 6)'",
                    false,
                ),
                ("output='ts_mean(to_raw_number(close), 11)'", false),
                (
                    "output='ts_wma(fill_nan(cs_rank(list_days),0.0),20)'",
                    false,
                ),
                (
                    "output='ts_regbeta_if(cs_rank(list_days),to_raw_number(amount),is_st,20)'",
                    false,
                ),
                (
                    "output='cs_ind_neutralize_sector(cs_rank(list_days))'",
                    false,
                ),
                (
                    "a='ts_sma(list_days,5,2)'\noutput='ts_std(list_days,8)'",
                    false,
                ),
                ("output='ts_sma(list_days,n,n)'", false),
                ("output='ts_sma(list_days,n,2)'", true),
                ("output='ts_sma(ts_mean(list_days,10),7,2)'", true),
                ("output='ts_delay(ts_sma(list_days,3,1),13)'", true),
                ("output='ts_sma(ts_sma(cs_rank(list_days),n,2),6,1)'", true),
                (
                    "output='ts_corr(ts_sma(list_days,13,2), to_raw_number(ts_sma(bench_close,7,3)),15)'",
                    true,
                ),
                (
                    "a='ts_sma(list_days,5,1)'\noutput='ts_sma(a+ts_mean(a,11),7,3)+ts_delay(a,4)'",
                    true,
                ),
                (
                    "a='ts_sma(ts_delta(list_days,5),3,1)'\noutput='ts_rank(ts_mean(ts_sma(a,7,2),4),11) + ts_delta(a,13)'",
                    true,
                ),
            ] {
                let spec =
                    FactorSpec::parse_toml(&format!("[params]\nn=9\n[steps]\n{text}")).unwrap();
                let checked = check_factor(&spec).unwrap();
                for start in [0, 1, 17, 73, 102] {
                    let full = evaluate_on_panel_from(&checked, &panel, &mask, start).unwrap();
                    let mut stream = FactorStream::new(&checked, &panel, &mask, start).unwrap();
                    assert_eq!(stream.depends_on_start(), recursive, "{text}");
                    assert!(stream.advance(start).unwrap().is_empty());
                    let mut cursor = start;
                    for n in [1, 4, 5, 1, 7, 1, 18, 22, 48, 1, 85] {
                        let end = (cursor + n).min(rows);
                        let got = stream.advance(end).unwrap();
                        let expected =
                            &full.values[(cursor - start) * width..(end - start) * width];
                        assert_eq!(expected.len(), got.len());
                        for (i, (a, b)) in got.iter().zip(expected).enumerate() {
                            assert_eq!(
                                a.to_bits(),
                                b.to_bits(),
                                "{text} start={start} rows={cursor}..{end} index={i} split={split} {a} vs {b}"
                            );
                        }
                        cursor = end;
                    }
                    assert_eq!(cursor, rows);
                    assert!(stream.advance(rows - 1).is_err());
                    assert!(stream.advance(rows + 1).is_err());
                }
            }
        }
    }

    #[test]
    fn sma_uses_only_planned_history_for_panel_and_series() {
        use crate::{FactorSpec, UniverseMask, check_factor, evaluate_on_panel_from};
        let (rows, width) = (113, 9);
        let mut full = fixture(rows, width, true);
        full.calendar_offset = 11;
        let mask = UniverseMask::new(rows, width, vec![true; rows * width]).unwrap();
        for extra in [1, 5, 13, 27, 51] {
            let mut short = fixture(rows - extra, width, false);
            short.calendar_offset = full.calendar_offset + extra;
            short.bar_times = full.bar_times[extra..].to_vec();
            for (&field, column) in &full.loaded.numeric {
                let cols = column.cols();
                short.loaded.numeric.insert(
                    field,
                    ColumnBuffer::contiguous(
                        column.iter().skip(extra * cols).copied().collect(),
                        cols,
                    ),
                );
            }
            let short_mask =
                UniverseMask::new(rows - extra, width, vec![true; (rows - extra) * width]).unwrap();
            for text in [
                "output='ts_sma(cs_rank(list_days),17,3)'",
                "output='ts_sma(ts_mean(cs_rank(list_days),5),8,2)'",
                "output='list_days + to_raw_number(ts_sma(bench_close,7,2))'",
                "a='ts_sma(cs_rank(list_days),11,3)'\noutput='a+ts_mean(a,7)+ts_delay(a,11)'",
                "output='ts_sma(ts_sma(list_days,5,2),7,3)'",
            ] {
                let spec = FactorSpec::parse_toml(&format!("[steps]\n{text}")).unwrap();
                let checked = check_factor(&spec).unwrap();
                let first = checked.warmup_days;
                let a = evaluate_on_panel_from(&checked, &full, &mask, extra + first).unwrap();
                let b = evaluate_on_panel_from(&checked, &short, &short_mask, first).unwrap();
                assert_eq!(a.bar_times, b.bar_times);
                assert!(a.values.iter().any(|v| v.is_finite()));
                assert!(
                    a.values
                        .iter()
                        .zip(&b.values)
                        .all(|(x, y)| x.to_bits() == y.to_bits()),
                    "{text} extra={extra}"
                );
            }
        }
    }

    #[test]
    fn requested_suffix_is_bit_identical_across_temporal_branches() {
        use crate::{FactorSpec, UniverseMask, check_factor, evaluate_on_panel_from};
        let rows = 337;
        let width = 21;
        let mask = UniverseMask::new(
            rows,
            width,
            (0..rows * width).map(|i| i % 23 != 7).collect(),
        )
        .unwrap();
        for split in [false, true] {
            let mut market = fixture(rows, width, split);
            market.eval_start_idx = 190;
            let evaluate = |text: &str, offset: usize| {
                let factor = FactorSpec::parse_toml(text).unwrap();
                let checked = check_factor(&factor).unwrap_or_else(|e| panic!("{text}: {e:?}"));
                evaluate_on_panel_from(&checked, &market, &mask, offset)
            };
            for e in [
                "cs_rank(list_days)",
                "cs_zscore(cs_rank(list_days))",
                "cs_scale(cs_rank(list_days))",
                "cs_ind_neutralize_sector(cs_rank(list_days))",
                "ts_mean(cs_rank(list_days),7)",
                "ts_rank(cs_rank(list_days),13)",
                "ts_max(cs_rank(list_days),11)",
                "ts_delta(cs_rank(list_days),3)",
                "ts_delay(cs_rank(list_days),3)",
                "ts_ret(cs_rank(list_days),3)",
                "ts_product(cs_rank(list_days),5)",
                "ts_std(ts_mean(cs_rank(list_days),7),11)",
                "ts_corr(cs_rank(list_days),to_raw_number(bench_close), 60)",
                "ts_regbeta_if(cs_rank(list_days),to_raw_number(amount),is_st,20)",
                "ts_regbeta_if(cs_rank(list_days),to_raw_number(amount),cs_rank(list_days) > 0.1,23)",
                "ts_decay_linear(where(is_st,cs_rank(list_days),0.0),5)",
                "ts_wma(fill_nan(cs_rank(list_days),0.0),20)",
                "cs_rank(ts_argmax(list_days,21)) + ts_sumac_min(cs_rank(list_days),8)",
            ] {
                let text = format!("[steps]\noutput='{e}'");
                let full = evaluate(&text, 0).unwrap().values;
                for from in [1, 4, 5, 6, 8, 19, 20, 21, 60, 191, 252, 334, 336, 337] {
                    let got = evaluate(&text, from).unwrap().values;
                    assert_eq!(got.len(), (rows - from) * width);
                    for (i, (a, b)) in got.iter().zip(&full[from * width..]).enumerate() {
                        assert_eq!(
                            a.to_bits(),
                            b.to_bits(),
                            "{e} start={from}, split={split}, index={i}"
                        );
                    }
                }
            }
            let branch = "[params]\nw=20\n[steps]\na='cs_rank(list_days)'\noutput='a+ts_mean(a,w)+ts_delay(a,w)'";
            let full = evaluate(branch, 0).unwrap().values;
            for from in [11, 12, 20, 31, 312, 334, 337] {
                let got = evaluate(branch, from).unwrap().values;
                assert!(
                    got.iter()
                        .zip(&full[from * width..])
                        .all(|(a, b)| a.to_bits() == b.to_bits())
                );
            }
            let missing = "[steps]\noutput='cs_rank(open)'";
            assert_eq!(
                evaluate(missing, 0).unwrap_err(),
                evaluate(missing, rows).unwrap_err()
            );
        }
    }

    #[test]
    fn rolling_panel_matches_legacy() {
        use crate::{BuiltinField::*, FactorSpec, UniverseMask, check_factor, evaluate_on_panel};
        let (rows, width) = (517, 19);
        let mask = UniverseMask::new(rows, width, vec![true; rows * width]).unwrap();
        for split in [false, true] {
            let panel = fixture(rows, width, split);
            let eval = |expr: String| {
                let spec = FactorSpec::parse_toml(&format!("[steps]\noutput = '{expr}'")).unwrap();
                let checked = check_factor(&spec).unwrap_or_else(|e| panic!("{expr}: {e:?}"));
                let values = evaluate_on_panel(&checked, &panel, &mask).unwrap().values;
                assert_eq!(values.len(), rows * width);
                values
            };
            let inputs = &panel.loaded.numeric;
            let a = &inputs[&ListDays];
            let b = &inputs[&Amount];
            let series = &inputs[&BenchClose];
            let cond = &panel.loaded.boolean[&IsSt];
            for d in WINDOWS {
                for op in [
                    TsDelay,
                    TsDelta,
                    TsRet,
                    TsMax,
                    TsMin,
                    TsArgMax,
                    TsArgMin,
                    TsMean,
                    TsStd,
                    TsDecayLinear,
                    TsWma,
                    TsProduct,
                    TsSumacMax,
                    TsSumacMin,
                    TsRank,
                ] {
                    let values = eval(format!("{}(list_days, {d})", op.func_name()));
                    for (k, v) in values.into_iter().enumerate() {
                        let (t, i) = (k / width, k % width);
                        let expected = rolling(op, t, d, |j| a.row(j)[i], |_| 0.);
                        compare(op, d, k, v, expected);
                        if i == 0 && expected.is_finite() && matches!(op, TsMean | TsStd) {
                            assert_eq!(v.to_bits(), expected.to_bits());
                        }
                    }
                }
                let bench = "to_raw_number(bench_close)";
                for (lhs, rhs, x, y) in [
                    ("list_days", "to_raw_number(amount)", a, b),
                    ("list_days", bench, a, series),
                    (bench, "list_days", series, a),
                    (bench, bench, series, series),
                ] {
                    let both_series = x.cols() == 1 && y.cols() == 1;
                    for (op, condition) in [
                        (TsCorr, ""),
                        (TsRegBetaIf, "is_st"),
                        (TsRegBetaIf, "bench_close > 0"),
                    ] {
                        if (op == TsRegBetaIf && d == 1) || (both_series && condition != "is_st") {
                            continue;
                        }
                        let expr = if op == TsCorr {
                            format!("ts_corr({lhs}, {rhs}, {d})")
                        } else {
                            format!("ts_regbeta_if({lhs}, {rhs}, {condition}, {d})")
                        };
                        for (k, v) in eval(expr).into_iter().enumerate() {
                            let (t, i) = (k / width, k % width);
                            let first = |j| x.row(j)[i % x.cols()];
                            let second = |j| y.row(j)[i % y.cols()];
                            let expected = if op == TsCorr {
                                rolling(op, t, d, first, second)
                            } else {
                                regbeta_if(t, d, first, second, |j| {
                                    if condition == "is_st" {
                                        cond.row(j)[i]
                                    } else {
                                        BoolVal::from(series.row(j)[0] > 0.)
                                    }
                                })
                            };
                            compare(op, d, k, v, expected);
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn rolling_blocks_keep_bits_across_strips_and_broadcasts() {
        let rows = 30;
        let width = 2 * BLOCK_COLS + 3;
        let field = |k| match k % 17 {
            0 => f64::NAN,
            1 => f64::INFINITY,
            2 => -0.0,
            3 => 0.0,
            4 => 1e12,
            5 => -1e-16,
            6 => f64::MAX,
            7 => f64::MIN_POSITIVE,
            _ => (k % 7) as f64 - 3.,
        };
        let values = crate::engine::Values::Owned((0..rows * width).map(field).collect());
        let series = (0..rows).map(|i| field(i + 8)).collect::<Vec<_>>();
        for op in [
            TsMean,
            TsStd,
            TsCorr,
            TsMax,
            TsMin,
            TsArgMax,
            TsArgMin,
            TsDecayLinear,
            TsWma,
            TsProduct,
            TsSumacMax,
            TsSumacMin,
        ] {
            for d in [1, 5, 13, 29, 30] {
                let mut panel = vec![42.; rows * width];
                let second = || (op == TsCorr).then(|| Rows::Shared(series.clone()));
                rolling_panel(
                    op,
                    d,
                    width,
                    Rows::Panel(&values),
                    second(),
                    None,
                    &mut panel,
                );
                for col in [
                    0,
                    1,
                    BLOCK_COLS - 1,
                    BLOCK_COLS,
                    BLOCK_COLS + 1,
                    width - 2,
                    width - 1,
                ] {
                    let mut single = vec![43.; rows];
                    let xs = (0..rows).map(|t| field(t * width + col)).collect();
                    rolling_panel(op, d, 1, Rows::Shared(xs), second(), None, &mut single);
                    for (t, expected) in single.iter().enumerate() {
                        let value = panel[t * width + col];
                        assert_eq!(
                            value.to_bits(),
                            expected.to_bits(),
                            "{op:?} d={d}, t={t}, col={col}"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn shared_single_day_means_are_positive_zero_and_reject_nonfinite_values() {
        let xs = vec![
            -0.,
            0.,
            1.,
            -1.,
            f64::MIN_POSITIVE,
            f64::INFINITY,
            f64::NEG_INFINITY,
            f64::NAN,
        ];
        let width = 2 * BLOCK_COLS + 3;
        for d in [1, 4, 7, 8] {
            let mut out = vec![42.; xs.len() * width];
            rolling_panel(
                TsMean,
                d,
                width,
                Rows::Shared(xs.clone()),
                None,
                None,
                &mut out,
            );
            for (t, row) in out.chunks_exact(width).enumerate() {
                let expected = rolling(TsMean, t, d, |s| xs[s], |_| 0.);
                for actual in row {
                    assert_eq!(actual.to_bits(), expected.to_bits(), "d={d}, t={t}");
                }
            }
        }
    }

    #[test]
    fn rank_counts_exclude_nonfinite_values_and_preserve_signed_zero_ties() {
        let xs = vec![
            -0.,
            f64::NEG_INFINITY,
            0.,
            1.,
            -0.,
            f64::INFINITY,
            -2.,
            -2.,
            f64::NAN,
            0.,
            2.,
            -2.,
        ];
        let width = TILE + 1;
        let panel = crate::engine::Values::Owned(
            xs.iter()
                .flat_map(|&v| std::iter::repeat_n(v, width))
                .collect(),
        );
        for d in 1..=xs.len() {
            for data in [Rows::Shared(xs.clone()), Rows::Panel(&panel)] {
                let mut out = vec![0.; width * xs.len()];
                rolling_panel(TsRank, d, width, data, None, None, &mut out);
                for (t, row) in out.chunks_exact(width).enumerate() {
                    let expected = rolling(TsRank, t, d, |i| xs[i], |_| 0.);
                    for v in row {
                        assert_eq!(v.to_bits(), expected.to_bits(), "d={d}, t={t}");
                    }
                }
            }
        }
    }

    #[test]
    fn repeated_and_growing_beta_windows_match_both_original_folds() {
        let xs: Vec<_> = (0..311)
            .map(|i| {
                let x = if i < 7 {
                    1e12
                } else {
                    1e12 + ((i * 13) % 71) as f64 * 1e-4
                };
                (x, ((i * 97) % 103) as f64 - 37.)
            })
            .collect();
        let reference = |points: &[(f64, f64)]| {
            let (bx, by) = points[0];
            let n = points.len() as f64;
            let mx = points.iter().fold(0., |sum, p| sum + (p.0 - bx)) / n;
            let my = points.iter().fold(0., |sum, p| sum + (p.1 - by)) / n;
            let (mut xx, mut xy) = (0., 0.);
            for &(x, y) in points {
                let dx = x - bx - mx;
                xx += dx * dx;
                xy += dx * (y - by - my);
            }
            let value = xy / xx;
            if xx <= 1e-24 || !value.is_finite() {
                f64::NAN
            } else {
                value
            }
        };
        let mut state = BetaWindow::default();
        for range in [0..24, 0..13, 0..2] {
            let expected = reference(&xs[range.clone()]);
            assert_eq!(state.update(&xs, range).to_bits(), expected.to_bits());
        }
        for end in 2usize..=xs.len() {
            if end.is_multiple_of(7) {
                continue;
            }
            let range = (end / 4 * 4).saturating_sub(60)..end;
            let expected = reference(&xs[range.clone()]);
            for _ in 0..2 {
                assert_eq!(
                    state.update(&xs, range.clone()).to_bits(),
                    expected.to_bits()
                );
            }
        }
    }

    #[test]
    fn shared_lanes_and_short_windows() {
        let x = vec![1., f64::NAN, 3., 4., 5., 6., 7.];
        for d in [0, 1, 3, 8] {
            for op in [TsDelay, TsMean, TsRank, TsCorr] {
                let mut out = vec![0.; x.len()];
                rolling_panel(
                    op,
                    d,
                    1,
                    Rows::Shared(x.clone()),
                    (op == TsCorr).then(|| Rows::Shared(x.clone())),
                    None,
                    &mut out,
                );
                for (t, v) in out.into_iter().enumerate() {
                    let expected = if d == 0 {
                        f64::NAN
                    } else {
                        rolling(op, t, d, |j| x[j], |j| x[j])
                    };
                    compare(op, d, t, v, expected);
                }
            }
        }
        let mut out = [0.; 4];
        rolling_panel(
            TsProduct,
            2,
            1,
            Rows::Shared(vec![f64::MAX, 2., 1., 1.]),
            None,
            None,
            &mut out,
        );
        assert!(out[1].is_nan());
        assert_eq!(out[2..], [2., 1.]);
    }

    use crate::ColumnBuffer;

    fn partition<T: Clone>(data: Vec<T>, cols: usize) -> ColumnBuffer<T> {
        let size = (data.len() / cols).div_ceil(6);
        ColumnBuffer::Partitioned {
            blocks: data.chunks(size * cols).map(Into::into).collect(),
            rows: (0..data.len() / cols)
                .map(|t| ((t / size) as u16, ((t % size) * cols) as u32))
                .collect(),
            cols,
        }
    }
    fn random(seed: &mut u64) -> u64 {
        *seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
        *seed >> 16
    }

    #[test]
    fn sma_resumes_after_gaps_with_independent_column_state() {
        let x = [
            f64::NAN,
            100.,
            2.,
            200.,
            6.,
            f64::NAN,
            f64::NAN,
            75.,
            8.,
            100.,
        ];
        let mut out = [0.; 10];
        sma_panel(|t| &x[t * 2..], 2, 2, 1, 0, &mut out, None);
        let expected = [
            f64::NAN,
            100.,
            2.,
            150.,
            4.,
            f64::NAN,
            f64::NAN,
            112.5,
            6.,
            106.25,
        ];
        for (actual, expected) in out.into_iter().zip(expected) {
            if expected.is_nan() {
                assert!(actual.is_nan());
            } else {
                assert_eq!(actual, expected);
            }
        }
    }

    #[test]
    fn sma_preserves_constants_and_full_weight_samples_exactly() {
        let constant = [0.1; 4];
        let mut out = [0.; 4];
        sma_panel(|t| &constant[t..], 1, 3, 1, 0, &mut out, None);
        assert_eq!(out, constant);

        let x = [1e20, 1., -1e20, 2.];
        sma_panel(|t| &x[t..], 1, 5, 5, 0, &mut out, None);
        assert_eq!(out, x);
    }

    #[test]
    fn rolling_gaps_and_full_window() {
        let x = [1., f64::NAN, 3., f64::NAN, 5., 6.];
        let value = |op, t, d| rolling(op, t, d, |i| x[i], |i| 2. * x[i]);
        for op in [
            TsDelay,
            TsDelta,
            TsRet,
            TsMean,
            TsStd,
            TsRank,
            TsMax,
            TsMin,
            TsDecayLinear,
            TsCorr,
            TsArgMax,
            TsArgMin,
            TsProduct,
        ] {
            assert!(value(op, 3, 3).is_nan());
        }
        assert!(value(TsMean, 2, 5).is_nan());
        assert!(value(TsMean, 2, 2).is_nan());
        assert_eq!(value(TsMean, 4, 5), 3.);
        assert_eq!(value(TsStd, 4, 5), 2.);
        assert_eq!(value(TsRank, 4, 5), 1.);
        assert_eq!(value(TsMax, 4, 5), 5.);
        assert_eq!(value(TsMin, 4, 5), 1.);
        assert_eq!(value(TsDecayLinear, 4, 5), 35. / 9.);
        assert!((value(TsCorr, 4, 5) - 1.).abs() < 1e-12);
        assert_eq!(value(TsDelay, 4, 2), 3.);
        assert_eq!(value(TsDelta, 4, 2), 2.);
        assert_eq!(value(TsRet, 4, 2), 5. / 3. - 1.);
    }
    #[test]
    fn weighted_mean_uses_geometric_lag_weights_and_skips_gaps() {
        let x = [4., -2., 10., f64::NAN, 5., f64::INFINITY, 3.];
        let run = |t, d| rolling(TsWma, t, d, |i| x[i], |_| 0.);
        let full = (4. * 0.81 - 2. * 0.9 + 10.) / (0.81 + 0.9 + 1.);
        let gapped = (-2. * 0.729 + 10. * 0.81 + 5.) / (0.729 + 0.81 + 1.);
        assert!((run(2, 3) - full).abs() < 1e-12);
        assert!((run(4, 4) - gapped).abs() < 1e-12);
        assert_eq!(run(0, 1), 4.);
        assert!(run(1, 3).is_nan());
        assert!(run(3, 3).is_nan());
        assert!(run(5, 3).is_nan());
        assert!(run(6, 4).is_nan());
    }

    #[test]
    fn cumulative_extrema_use_nonempty_prefixes_and_skip_gaps() {
        let x = [-4., 7., -9., 2., f64::NAN, -3., f64::INFINITY, 1.];
        for (op, full, gapped) in [(TsSumacMax, 3., 7.), (TsSumacMin, -6., -3.)] {
            let run = |t, d| rolling(op, t, d, |i| x[i], |_| 0.);
            assert_eq!(run(3, 4), full);
            assert_eq!(run(5, 5), gapped);
            assert_eq!(run(0, 1), -4.);
            assert!(run(2, 4).is_nan());
            assert!(run(4, 4).is_nan());
            assert!(run(6, 4).is_nan());
            assert!(run(7, 4).is_nan());
        }
        assert_eq!(rolling(TsSumacMax, 1, 2, |i| [-4., -2.][i], |_| 0.), -4.);
        assert_eq!(rolling(TsSumacMin, 1, 2, |i| [4., 2.][i], |_| 0.), 4.);
    }

    #[test]
    fn constant_windows() {
        let run = |op, d| rolling(op, 4, d, |_| 0.1, |_| 1.);
        assert_eq!(run(TsRank, 5), 0.5);
        assert_eq!(run(TsRank, 1), 0.5);
        assert_eq!(run(TsStd, 5), 0.);
        assert_eq!(run(TsStd, 2), 0.);
        assert!(run(TsCorr, 2).is_nan());
        assert!(run(TsCorr, 5).is_nan());
    }

    #[test]
    fn rolling_arg_extrema_keep_earliest_ties_and_window_positions() {
        let x = [100., -5., 8., f64::NAN, -5., 8., 3.];
        let run = |op, t, d| rolling(op, t, d, |i| x[i], |_| 0.);
        assert_eq!(run(TsArgMax, 6, 6), 2.);
        assert_eq!(run(TsArgMin, 6, 6), 1.);
        assert_eq!(run(TsArgMax, 6, 2), 1.);
        assert_eq!(run(TsArgMin, 6, 2), 2.);
        assert!(run(TsArgMax, 2, 4).is_nan());
        assert!(run(TsArgMin, 4, 2).is_nan());
    }

    #[test]
    fn rolling_product_skips_gaps_and_rejects_overflow() {
        let x = [2., f64::NAN, -3., f64::INFINITY, 4., 0.];
        let run = |t, d| rolling(TsProduct, t, d, |i| x[i], |_| 0.);
        assert_eq!(run(4, 5), -24.);
        assert!(run(4, 4).is_nan());
        assert!(run(3, 4).is_nan());
        assert_eq!(run(5, 2), 0.);
        let large = [f64::MAX, 2.];
        assert!(rolling(TsProduct, 1, 2, |i| large[i], |_| 0.).is_nan());
    }

    #[test]
    fn std_and_corr_with_two_samples() {
        let x = [1., 3.];
        let y = [5., 2.];
        let run = |op, d| rolling(op, 1, d, |i| x[i], |i| y[i]);
        assert!((run(TsStd, 2) - 2_f64.sqrt()).abs() < 1e-12);
        assert!((run(TsCorr, 2) + 1.).abs() < 1e-12);
        assert!(run(TsStd, 1).is_nan());
        assert!(run(TsCorr, 1).is_nan());
    }
}
