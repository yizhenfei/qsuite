#![allow(clippy::float_arithmetic, clippy::float_cmp, clippy::float_cmp_const)]

use std::collections::BTreeMap;
use std::sync::Arc;

use candle_core::{
    CpuStorage, CustomOp1, CustomOp2, CustomOp3, DType, Device, Layout, Shape, Storage, Tensor,
    Var, backprop::GradStore, safetensors,
};
use candle_nn::{Init, LayerNorm, Module, VarBuilder, VarMap};
use pulp::{Arch, Simd, WithSimd};
use rand::{Rng, RngCore, SeedableRng};
use rand_chacha::ChaCha8Rng;

use crate::{DevicePreference, GruError, GruHyperParams, SequenceBatch};

pub fn resolve_device(preference: DevicePreference) -> Result<Device, GruError> {
    let result = match preference {
        DevicePreference::Cpu => return Ok(Device::Cpu),
        DevicePreference::Cuda => Device::new_cuda(0),
        DevicePreference::Metal => Device::new_metal(0),
        DevicePreference::Auto => {
            #[cfg(feature = "cuda")]
            if let Ok(device) = Device::new_cuda(0) {
                return Ok(device);
            }
            #[cfg(feature = "metal")]
            if let Ok(device) = Device::new_metal(0) {
                return Ok(device);
            }
            return Ok(Device::Cpu);
        }
    };
    result.map_err(|error| GruError::DeviceUnavailable(preference, error.to_string()))
}

/// Auto-vectorizable IEEE-754 `expf` approximation (relative error `< 1e-6` on `[-87, 88]`).
#[inline(always)]
pub(crate) fn fast_exp_f32(x: f32) -> f32 {
    const LOG2E: f32 = std::f32::consts::LOG2_E;
    const LN2_HI: f32 = 0.693_359_4_f32;
    const LN2_LO: f32 = -2.121_944_4e-4_f32;
    let x = x.clamp(-87.0, 88.0);
    let n_i = (x * LOG2E + 0.5_f32.copysign(x)) as i32;
    let n = n_i as f32;
    let r = (x - n * LN2_HI) - n * LN2_LO;
    let p = 1.0
        + r * (1.0
            + r * (0.5
                + r * (1.0 / 6.0 + r * (1.0 / 24.0 + r * (1.0 / 120.0 + r * (1.0 / 720.0))))));
    let scale = f32::from_bits(((n_i + 127) as u32) << 23);
    p * scale
}

/// Auto-vectorizable sigmoid (`abs err < 1e-6`).
#[inline(always)]
pub(crate) fn fast_sigmoid_f32(x: f32) -> f32 {
    1.0 / (1.0 + fast_exp_f32(-x.clamp(-87.0, 87.0)))
}

/// Auto-vectorizable tanh (`abs err < 1e-6`).
#[inline(always)]
pub(crate) fn fast_tanh_f32(x: f32) -> f32 {
    let ax = x.abs().min(10.0);
    let e = fast_exp_f32(-2.0 * ax);
    ((1.0 - e) / (1.0 + e)).copysign(x)
}

struct Step0FwdKernel<'a> {
    ih: &'a [f32],
    bhh: &'a [f32],
    out: &'a mut [f32],
    h: usize,
    b: usize,
}

impl WithSimd for Step0FwdKernel<'_> {
    type Output = ();

    #[inline(always)]
    fn with_simd<S: Simd>(self, _simd: S) {
        let (h, b) = (self.h, self.b);
        let plane = h * b;
        let ih_r_all = &self.ih[..plane];
        let ih_z_all = &self.ih[plane..2 * plane];
        let ih_n_all = &self.ih[2 * plane..3 * plane];
        let out_all = &mut self.out[..plane];
        let bhh = &self.bhh[..3 * h];
        for j in 0..h {
            let br = bhh[j];
            let bz = bhh[h + j];
            let bn = bhh[2 * h + j];
            let off = j * b;
            let ih_r = &ih_r_all[off..off + b];
            let ih_z = &ih_z_all[off..off + b];
            let ih_n = &ih_n_all[off..off + b];
            let out_j = &mut out_all[off..off + b];
            for i in 0..b {
                let r = fast_sigmoid_f32(ih_r[i] + br);
                let z = fast_sigmoid_f32(ih_z[i] + bz);
                let n = fast_tanh_f32(ih_n[i] + r * bn);
                out_j[i] = (1.0 - z) * n;
            }
        }
    }
}

struct Step0BwdKernel<'a> {
    ih: &'a [f32],
    bhh: &'a [f32],
    dh: &'a [f32],
    g_ih: &'a mut [f32],
    g_bhh: &'a mut [f32],
    h: usize,
    b: usize,
}

impl WithSimd for Step0BwdKernel<'_> {
    type Output = ();

    #[inline(always)]
    fn with_simd<S: Simd>(self, _simd: S) {
        let (h, b) = (self.h, self.b);
        let plane = h * b;
        let ih_r_all = &self.ih[..plane];
        let ih_z_all = &self.ih[plane..2 * plane];
        let ih_n_all = &self.ih[2 * plane..3 * plane];
        let dh_all = &self.dh[..plane];
        let bhh = &self.bhh[..3 * h];
        let g_bhh = &mut self.g_bhh[..3 * h];
        let (g_ih_r_all, rest) = self.g_ih[..3 * plane].split_at_mut(plane);
        let (g_ih_z_all, g_ih_n_all) = rest.split_at_mut(plane);
        for j in 0..h {
            let br = bhh[j];
            let bz = bhh[h + j];
            let bn = bhh[2 * h + j];
            let off = j * b;
            let ih_r = &ih_r_all[off..off + b];
            let ih_z = &ih_z_all[off..off + b];
            let ih_n = &ih_n_all[off..off + b];
            let dh_j = &dh_all[off..off + b];
            let g_r = &mut g_ih_r_all[off..off + b];
            let g_z = &mut g_ih_z_all[off..off + b];
            let g_n = &mut g_ih_n_all[off..off + b];
            let mut sum_r = 0.0_f32;
            let mut sum_z = 0.0_f32;
            let mut sum_n = 0.0_f32;
            for i in 0..b {
                let r = fast_sigmoid_f32(ih_r[i] + br);
                let z = fast_sigmoid_f32(ih_z[i] + bz);
                let n = fast_tanh_f32(ih_n[i] + r * bn);
                let d = dh_j[i];
                let dz = -d * n * z * (1.0 - z);
                let dn = d * (1.0 - z) * (1.0 - n * n);
                let dr = dn * bn * r * (1.0 - r);
                g_r[i] = dr;
                g_z[i] = dz;
                g_n[i] = dn;
                sum_r += dr;
                sum_z += dz;
                sum_n += dn * r;
            }
            g_bhh[j] = sum_r;
            g_bhh[h + j] = sum_z;
            g_bhh[2 * h + j] = sum_n;
        }
    }
}

struct StepFwdKernel<'a> {
    ih: &'a [f32],
    hh: &'a [f32],
    prev: &'a [f32],
    out: &'a mut [f32],
    plane: usize,
}

impl WithSimd for StepFwdKernel<'_> {
    type Output = ();

    #[inline(always)]
    fn with_simd<S: Simd>(self, _simd: S) {
        let p = self.plane;
        let ih_r = &self.ih[..p];
        let ih_z = &self.ih[p..2 * p];
        let ih_n = &self.ih[2 * p..3 * p];
        let hh_r = &self.hh[..p];
        let hh_z = &self.hh[p..2 * p];
        let hh_n = &self.hh[2 * p..3 * p];
        let prev = &self.prev[..p];
        let out = &mut self.out[..p];
        for idx in 0..p {
            let r = fast_sigmoid_f32(ih_r[idx] + hh_r[idx]);
            let z = fast_sigmoid_f32(ih_z[idx] + hh_z[idx]);
            let n = fast_tanh_f32(ih_n[idx] + r * hh_n[idx]);
            out[idx] = z * prev[idx] + (1.0 - z) * n;
        }
    }
}

struct StepBwdKernel<'a> {
    ih: &'a [f32],
    hh: &'a [f32],
    prev: &'a [f32],
    dh: &'a [f32],
    g_ih: &'a mut [f32],
    g_hh: &'a mut [f32],
    g_prev: &'a mut [f32],
    plane: usize,
}

impl WithSimd for StepBwdKernel<'_> {
    type Output = ();

    #[inline(always)]
    fn with_simd<S: Simd>(self, _simd: S) {
        let p = self.plane;
        let ih_r = &self.ih[..p];
        let ih_z = &self.ih[p..2 * p];
        let ih_n = &self.ih[2 * p..3 * p];
        let hh_r = &self.hh[..p];
        let hh_z = &self.hh[p..2 * p];
        let hh_n = &self.hh[2 * p..3 * p];
        let prev = &self.prev[..p];
        let dh = &self.dh[..p];
        let (g_ih_r, rest_ih) = self.g_ih[..3 * p].split_at_mut(p);
        let (g_ih_z, g_ih_n) = rest_ih.split_at_mut(p);
        let (g_hh_r, rest_hh) = self.g_hh[..3 * p].split_at_mut(p);
        let (g_hh_z, g_hh_n) = rest_hh.split_at_mut(p);
        let g_prev = &mut self.g_prev[..p];
        for idx in 0..p {
            let r = fast_sigmoid_f32(ih_r[idx] + hh_r[idx]);
            let z = fast_sigmoid_f32(ih_z[idx] + hh_z[idx]);
            let h_n = hh_n[idx];
            let n = fast_tanh_f32(ih_n[idx] + r * h_n);
            let h0 = prev[idx];
            let d = dh[idx];
            let dz = d * (h0 - n) * z * (1.0 - z);
            let dn = d * (1.0 - z) * (1.0 - n * n);
            let dr = dn * h_n * r * (1.0 - r);
            g_ih_r[idx] = dr;
            g_ih_z[idx] = dz;
            g_ih_n[idx] = dn;
            g_hh_r[idx] = dr;
            g_hh_z[idx] = dz;
            g_hh_n[idx] = dn * r;
            g_prev[idx] = d * z;
        }
    }
}

struct Step0InferKernel<'a> {
    ih: &'a [f32],
    b_ih: &'a [f32],
    b_hh: &'a [f32],
    out: &'a mut [f32],
    h: usize,
    b: usize,
}

impl WithSimd for Step0InferKernel<'_> {
    type Output = ();

    #[inline(always)]
    fn with_simd<S: Simd>(self, _simd: S) {
        let (h, b) = (self.h, self.b);
        let plane = h * b;
        let ih_r_all = &self.ih[..plane];
        let ih_z_all = &self.ih[plane..2 * plane];
        let ih_n_all = &self.ih[2 * plane..3 * plane];
        let b_ih = &self.b_ih[..3 * h];
        let b_hh = &self.b_hh[..3 * h];
        let out_all = &mut self.out[..plane];
        for j in 0..h {
            let br = b_ih[j] + b_hh[j];
            let bz = b_ih[h + j] + b_hh[h + j];
            let bi_n = b_ih[2 * h + j];
            let bh_n = b_hh[2 * h + j];
            let off = j * b;
            let ih_r = &ih_r_all[off..off + b];
            let ih_z = &ih_z_all[off..off + b];
            let ih_n = &ih_n_all[off..off + b];
            let out_j = &mut out_all[off..off + b];
            for i in 0..b {
                let r = fast_sigmoid_f32(ih_r[i] + br);
                let z = fast_sigmoid_f32(ih_z[i] + bz);
                let n = fast_tanh_f32(ih_n[i] + bi_n + r * bh_n);
                out_j[i] = (1.0 - z) * n;
            }
        }
    }
}

struct StepInferKernel<'a> {
    ih: &'a [f32],
    hh: &'a [f32],
    prev: &'a [f32],
    b_ih: &'a [f32],
    b_hh: &'a [f32],
    out: &'a mut [f32],
    h: usize,
    b: usize,
}

impl WithSimd for StepInferKernel<'_> {
    type Output = ();

    #[inline(always)]
    fn with_simd<S: Simd>(self, _simd: S) {
        let (h, b) = (self.h, self.b);
        let plane = h * b;
        let ih_r_all = &self.ih[..plane];
        let ih_z_all = &self.ih[plane..2 * plane];
        let ih_n_all = &self.ih[2 * plane..3 * plane];
        let hh_r_all = &self.hh[..plane];
        let hh_z_all = &self.hh[plane..2 * plane];
        let hh_n_all = &self.hh[2 * plane..3 * plane];
        let prev_all = &self.prev[..plane];
        let b_ih = &self.b_ih[..3 * h];
        let b_hh = &self.b_hh[..3 * h];
        let out_all = &mut self.out[..plane];
        for j in 0..h {
            let br = b_ih[j] + b_hh[j];
            let bz = b_ih[h + j] + b_hh[h + j];
            let bi_n = b_ih[2 * h + j];
            let bh_n = b_hh[2 * h + j];
            let off = j * b;
            let ih_r = &ih_r_all[off..off + b];
            let ih_z = &ih_z_all[off..off + b];
            let ih_n = &ih_n_all[off..off + b];
            let hh_r = &hh_r_all[off..off + b];
            let hh_z = &hh_z_all[off..off + b];
            let hh_n = &hh_n_all[off..off + b];
            let prev_j = &prev_all[off..off + b];
            let out_j = &mut out_all[off..off + b];
            for i in 0..b {
                let r = fast_sigmoid_f32(ih_r[i] + hh_r[i] + br);
                let z = fast_sigmoid_f32(ih_z[i] + hh_z[i] + bz);
                let n = fast_tanh_f32(ih_n[i] + bi_n + r * (hh_n[i] + bh_n));
                out_j[i] = z * prev_j[i] + (1.0 - z) * n;
            }
        }
    }
}

#[inline]
fn cpu_f32_slice<'a>(
    storage: &'a CpuStorage,
    layout: &Layout,
    op: &'static str,
) -> candle_core::Result<&'a [f32]> {
    if !layout.is_contiguous() {
        return Err(candle_core::Error::Msg(format!(
            "{op} expects contiguous input"
        )));
    }
    let data = match storage {
        CpuStorage::F32(v) => v.as_slice(),
        _ => {
            return Err(candle_core::Error::Msg(format!(
                "{op} expects f32 CPU storage"
            )));
        }
    };
    let start = layout.start_offset();
    let len = layout.shape().elem_count();
    data.get(start..start + len)
        .ok_or_else(|| candle_core::Error::Msg(format!("{op} storage bounds out of range")))
}

#[inline]
fn tensor_f32_slice<'a>(
    storage: &'a Storage,
    layout: &Layout,
    op: &'static str,
) -> candle_core::Result<&'a [f32]> {
    match storage {
        Storage::Cpu(cpu) => cpu_f32_slice(cpu, layout, op),
        _ => Err(candle_core::Error::Msg(format!("{op} requires CPU tensor"))),
    }
}

/// Fused GRU gate op for `t == 0`: `(ih: [3*H, B], b_hh: [3*H]) -> next_h: [H, B]`.
struct GruGateStep0Op {
    hidden_dim: usize,
}

impl CustomOp2 for GruGateStep0Op {
    fn name(&self) -> &'static str {
        "gru_gate_step0"
    }

    fn cpu_fwd(
        &self,
        s_ih: &CpuStorage,
        l_ih: &Layout,
        s_bhh: &CpuStorage,
        l_bhh: &Layout,
    ) -> candle_core::Result<(CpuStorage, Shape)> {
        let (rows, b) = l_ih.shape().dims2()?;
        let h = self.hidden_dim;
        if rows != 3 * h || l_bhh.shape().dims1()? != 3 * h {
            return Err(candle_core::Error::Msg(
                "gru_gate_step0 shape mismatch".into(),
            ));
        }
        let ih = cpu_f32_slice(s_ih, l_ih, self.name())?;
        let bhh = cpu_f32_slice(s_bhh, l_bhh, self.name())?;
        let plane = h * b;
        let mut out = vec![0.0_f32; plane];
        Arch::new().dispatch(Step0FwdKernel {
            ih,
            bhh,
            out: &mut out,
            h,
            b,
        });
        Ok((CpuStorage::F32(out), Shape::from_dims(&[h, b])))
    }

    fn bwd(
        &self,
        arg_ih: &Tensor,
        arg_bhh: &Tensor,
        _res: &Tensor,
        grad_res: &Tensor,
    ) -> candle_core::Result<(Option<Tensor>, Option<Tensor>)> {
        let ih_t = if arg_ih.is_contiguous() {
            arg_ih.clone()
        } else {
            arg_ih.contiguous()?
        };
        let bhh_t = if arg_bhh.is_contiguous() {
            arg_bhh.clone()
        } else {
            arg_bhh.contiguous()?
        };
        let g_t = if grad_res.is_contiguous() {
            grad_res.clone()
        } else {
            grad_res.contiguous()?
        };
        let h = self.hidden_dim;
        let (_, b) = ih_t.dims2()?;
        let plane = h * b;
        let mut g_ih = vec![0.0_f32; 3 * plane];
        let mut g_bhh = vec![0.0_f32; 3 * h];
        {
            let (si, li) = ih_t.storage_and_layout();
            let (sb, lb) = bhh_t.storage_and_layout();
            let (sg, lg) = g_t.storage_and_layout();
            let ih = tensor_f32_slice(&si, li, self.name())?;
            let bhh = tensor_f32_slice(&sb, lb, self.name())?;
            let dh = tensor_f32_slice(&sg, lg, self.name())?;
            Arch::new().dispatch(Step0BwdKernel {
                ih,
                bhh,
                dh,
                g_ih: &mut g_ih,
                g_bhh: &mut g_bhh,
                h,
                b,
            });
        }
        let dev = arg_ih.device();
        Ok((
            Some(Tensor::from_vec(g_ih, (3 * h, b), dev)?),
            Some(Tensor::from_vec(g_bhh, 3 * h, dev)?),
        ))
    }
}

/// Fused GRU gate op for `t > 0`: `(ih: [3*H, B], hh: [3*H, B], prev_h: [H, B]) -> next_h: [H, B]`.
struct GruGateStepOp {
    hidden_dim: usize,
}

impl CustomOp3 for GruGateStepOp {
    fn name(&self) -> &'static str {
        "gru_gate_step"
    }

    fn cpu_fwd(
        &self,
        s_ih: &CpuStorage,
        l_ih: &Layout,
        s_hh: &CpuStorage,
        l_hh: &Layout,
        s_prev: &CpuStorage,
        l_prev: &Layout,
    ) -> candle_core::Result<(CpuStorage, Shape)> {
        let (rows, b) = l_ih.shape().dims2()?;
        let h = self.hidden_dim;
        if rows != 3 * h || l_hh.shape().dims2()? != (3 * h, b) || l_prev.shape().dims2()? != (h, b)
        {
            return Err(candle_core::Error::Msg(
                "gru_gate_step shape mismatch".into(),
            ));
        }
        let ih = cpu_f32_slice(s_ih, l_ih, self.name())?;
        let hh = cpu_f32_slice(s_hh, l_hh, self.name())?;
        let prev = cpu_f32_slice(s_prev, l_prev, self.name())?;
        let plane = h * b;
        let mut out = vec![0.0_f32; plane];
        Arch::new().dispatch(StepFwdKernel {
            ih,
            hh,
            prev,
            out: &mut out,
            plane,
        });
        Ok((CpuStorage::F32(out), Shape::from_dims(&[h, b])))
    }

    fn bwd(
        &self,
        arg_ih: &Tensor,
        arg_hh: &Tensor,
        arg_prev: &Tensor,
        _res: &Tensor,
        grad_res: &Tensor,
    ) -> candle_core::Result<(Option<Tensor>, Option<Tensor>, Option<Tensor>)> {
        let ih_t = if arg_ih.is_contiguous() {
            arg_ih.clone()
        } else {
            arg_ih.contiguous()?
        };
        let hh_t = if arg_hh.is_contiguous() {
            arg_hh.clone()
        } else {
            arg_hh.contiguous()?
        };
        let prev_t = if arg_prev.is_contiguous() {
            arg_prev.clone()
        } else {
            arg_prev.contiguous()?
        };
        let g_t = if grad_res.is_contiguous() {
            grad_res.clone()
        } else {
            grad_res.contiguous()?
        };
        let h = self.hidden_dim;
        let (_, b) = ih_t.dims2()?;
        let plane = h * b;
        let mut g_ih = vec![0.0_f32; 3 * plane];
        let mut g_hh = vec![0.0_f32; 3 * plane];
        let mut g_prev = vec![0.0_f32; plane];
        {
            let (si, li) = ih_t.storage_and_layout();
            let (sh, lh) = hh_t.storage_and_layout();
            let (sp, lp) = prev_t.storage_and_layout();
            let (sg, lg) = g_t.storage_and_layout();
            let ih = tensor_f32_slice(&si, li, self.name())?;
            let hh = tensor_f32_slice(&sh, lh, self.name())?;
            let prev = tensor_f32_slice(&sp, lp, self.name())?;
            let dh = tensor_f32_slice(&sg, lg, self.name())?;
            Arch::new().dispatch(StepBwdKernel {
                ih,
                hh,
                prev,
                dh,
                g_ih: &mut g_ih,
                g_hh: &mut g_hh,
                g_prev: &mut g_prev,
                plane,
            });
        }
        let dev = arg_ih.device();
        Ok((
            Some(Tensor::from_vec(g_ih, (3 * h, b), dev)?),
            Some(Tensor::from_vec(g_hh, (3 * h, b), dev)?),
            Some(Tensor::from_vec(g_prev, (h, b), dev)?),
        ))
    }
}

/// Zero-allocation bias-fused inference op for `t == 0`: takes raw `w_ih @ x_t`.
struct GruGateStep0InferOp {
    hidden_dim: usize,
    b_ih: Arc<[f32]>,
    b_hh: Arc<[f32]>,
}

impl CustomOp1 for GruGateStep0InferOp {
    fn name(&self) -> &'static str {
        "gru_gate_step0_infer"
    }

    fn cpu_fwd(
        &self,
        s_ih: &CpuStorage,
        l_ih: &Layout,
    ) -> candle_core::Result<(CpuStorage, Shape)> {
        let (rows, b) = l_ih.shape().dims2()?;
        let h = self.hidden_dim;
        if rows != 3 * h {
            return Err(candle_core::Error::Msg(
                "gru_gate_step0_infer shape mismatch".into(),
            ));
        }
        let ih = cpu_f32_slice(s_ih, l_ih, self.name())?;
        let plane = h * b;
        let mut out = vec![0.0_f32; plane];
        Arch::new().dispatch(Step0InferKernel {
            ih,
            b_ih: &self.b_ih,
            b_hh: &self.b_hh,
            out: &mut out,
            h,
            b,
        });
        Ok((CpuStorage::F32(out), Shape::from_dims(&[h, b])))
    }
}

/// Zero-allocation bias-fused inference op for `t > 0`: takes raw `(w_ih @ x_t, w_hh @ prev_h, prev_h)`.
struct GruGateStepInferOp {
    hidden_dim: usize,
    b_ih: Arc<[f32]>,
    b_hh: Arc<[f32]>,
}

impl CustomOp3 for GruGateStepInferOp {
    fn name(&self) -> &'static str {
        "gru_gate_step_infer"
    }

    fn cpu_fwd(
        &self,
        s_ih: &CpuStorage,
        l_ih: &Layout,
        s_hh: &CpuStorage,
        l_hh: &Layout,
        s_prev: &CpuStorage,
        l_prev: &Layout,
    ) -> candle_core::Result<(CpuStorage, Shape)> {
        let (rows, b) = l_ih.shape().dims2()?;
        let h = self.hidden_dim;
        if rows != 3 * h || l_hh.shape().dims2()? != (3 * h, b) || l_prev.shape().dims2()? != (h, b)
        {
            return Err(candle_core::Error::Msg(
                "gru_gate_step_infer shape mismatch".into(),
            ));
        }
        let ih = cpu_f32_slice(s_ih, l_ih, self.name())?;
        let hh = cpu_f32_slice(s_hh, l_hh, self.name())?;
        let prev = cpu_f32_slice(s_prev, l_prev, self.name())?;
        let plane = h * b;
        let mut out = vec![0.0_f32; plane];
        Arch::new().dispatch(StepInferKernel {
            ih,
            hh,
            prev,
            b_ih: &self.b_ih,
            b_hh: &self.b_hh,
            out: &mut out,
            h,
            b,
        });
        Ok((CpuStorage::F32(out), Shape::from_dims(&[h, b])))
    }
}

struct GruLayerVars {
    w_ih: Var,
    w_hh: Var,
    b_ih: Var,
    b_hh: Var,
    hidden_dim: usize,
}

struct GruLayerView {
    w_ih: Tensor,
    w_ih_t: Tensor,
    w_hh: Tensor,
    b_ih: Tensor,
    b_ih_col: Tensor,
    b_hh_col: Tensor,
    b_hh_rz_col: Tensor,
    b_hh_n_col: Tensor,
    b_ih_vec: Option<Arc<[f32]>>,
    b_hh_vec: Option<Arc<[f32]>>,
    hidden_dim: usize,
}

impl GruLayerVars {
    fn detach_view(&self) -> Result<GruLayerView, GruError> {
        let h = self.hidden_dim;
        let w_ih = self.w_ih.as_tensor().detach();
        let w_ih_t = w_ih.t()?.contiguous()?;
        let w_hh = self.w_hh.as_tensor().detach();
        let b_ih = self.b_ih.as_tensor().detach();
        let b_ih_col = b_ih.reshape((3 * h, 1))?;
        let b_hh = self.b_hh.as_tensor().detach();
        let b_hh_col = b_hh.reshape((3 * h, 1))?;
        let b_hh_rz_col = b_hh
            .narrow(0, 0, 2 * h)?
            .contiguous()?
            .reshape((2 * h, 1))?;
        let b_hh_n_col = b_hh.narrow(0, 2 * h, h)?.contiguous()?.reshape((h, 1))?;
        let (b_ih_vec, b_hh_vec) = if matches!(w_ih.device(), Device::Cpu) {
            (
                Some(Arc::from(b_ih.to_vec1::<f32>()?.into_boxed_slice())),
                Some(Arc::from(b_hh.to_vec1::<f32>()?.into_boxed_slice())),
            )
        } else {
            (None, None)
        };
        Ok(GruLayerView {
            w_ih,
            w_ih_t,
            w_hh,
            b_ih,
            b_ih_col,
            b_hh_col,
            b_hh_rz_col,
            b_hh_n_col,
            b_ih_vec,
            b_hh_vec,
            hidden_dim: h,
        })
    }
}

/// Fused contiguous feature-major GRU recurrence over `[T, F, B]`.
///
/// On CPU, uses safe-Rust fused `CustomOp2`/`CustomOp3` gate ops with analytic backward and
/// auto-vectorizable activations. On GPU, falls back to standard Candle tensor ops.
#[allow(clippy::too_many_arguments)]
fn gru_recurrence_tfb(
    x_tfb: &Tensor,
    w_ih: &Tensor,
    w_ih_t_for_b1: Option<&Tensor>,
    w_hh: &Tensor,
    b_ih: &Tensor,
    b_ih_col: &Tensor,
    b_hh: &Tensor,
    b_hh_col: &Tensor,
    b_hh_rz_col: &Tensor,
    b_hh_n_col: &Tensor,
    hidden_dim: usize,
    return_all: bool,
) -> Result<(Tensor, Option<Tensor>), GruError> {
    let (t_len, f_len, b_len) = x_tfb.dims3()?;
    if t_len == 0 {
        return Err(GruError::Data("empty GRU sequence".into()));
    }
    let is_cpu = matches!(x_tfb.device(), Device::Cpu);

    let ih_all_b1 = if b_len == 1 {
        let w_ih_t = match w_ih_t_for_b1 {
            Some(t) => t.clone(),
            None => w_ih.t()?,
        };
        Some(
            x_tfb
                .reshape((t_len, f_len))?
                .matmul(&w_ih_t)?
                .broadcast_add(b_ih)?
                .reshape((t_len, 3 * hidden_dim, 1))?,
        )
    } else {
        None
    };

    let mut all_h = return_all.then(|| Vec::with_capacity(t_len));
    let mut h: Option<Tensor> = None;

    for t in 0..t_len {
        let ih_t = if let Some(ih_all) = &ih_all_b1 {
            ih_all.narrow(0, t, 1)?.squeeze(0)?
        } else {
            let x_t = x_tfb.narrow(0, t, 1)?.squeeze(0)?;
            w_ih.matmul(&x_t)?.broadcast_add(b_ih_col)?
        };
        let next_h = if is_cpu {
            if let Some(prev_h) = h {
                let hh_t = w_hh.matmul(&prev_h)?.broadcast_add(b_hh_col)?;
                ih_t.apply_op3(&hh_t, &prev_h, GruGateStepOp { hidden_dim })?
            } else {
                ih_t.apply_op2(b_hh, GruGateStep0Op { hidden_dim })?
            }
        } else {
            let ih_rz = ih_t.narrow(0, 0, 2 * hidden_dim)?;
            let ih_n = ih_t.narrow(0, 2 * hidden_dim, hidden_dim)?;
            if let Some(prev_h) = h {
                let hh_t = w_hh.matmul(&prev_h)?.broadcast_add(b_hh_col)?;
                let hh_rz = hh_t.narrow(0, 0, 2 * hidden_dim)?;
                let hh_n = hh_t.narrow(0, 2 * hidden_dim, hidden_dim)?;
                let rz = candle_nn::ops::sigmoid(&(&ih_rz + &hh_rz)?)?;
                let r = rz.narrow(0, 0, hidden_dim)?;
                let z = rz.narrow(0, hidden_dim, hidden_dim)?;
                let n = (&ih_n + (&r * &hh_n)?)?.tanh()?;
                let one_minus_z = z.affine(-1.0, 1.0)?;
                ((&z * &prev_h)? + (one_minus_z * n)?)?
            } else {
                let rz = candle_nn::ops::sigmoid(&ih_rz.broadcast_add(b_hh_rz_col)?)?;
                let r = rz.narrow(0, 0, hidden_dim)?;
                let z = rz.narrow(0, hidden_dim, hidden_dim)?;
                let n = (&ih_n + r.broadcast_mul(b_hh_n_col)?)?.tanh()?;
                let one_minus_z = z.affine(-1.0, 1.0)?;
                (one_minus_z * n)?
            }
        };
        if let Some(buf) = &mut all_h {
            buf.push(next_h.clone());
        }
        h = Some(next_h);
    }

    let last = h.ok_or_else(|| GruError::Data("empty GRU sequence".into()))?;
    let stacked = match all_h {
        Some(buf) => Some(Tensor::stack(&buf, 0)?),
        None => None,
    };
    Ok((last, stacked))
}

/// Zero-autograd inference recurrence over `[T, F, B]`; on CPU fuses biases into the gate op.
fn gru_recurrence_tfb_infer(
    x_tfb: &Tensor,
    layer: &GruLayerView,
    return_all: bool,
) -> Result<(Tensor, Option<Tensor>), GruError> {
    let (Some(b_ih_vec), Some(b_hh_vec)) = (&layer.b_ih_vec, &layer.b_hh_vec) else {
        return gru_recurrence_tfb(
            x_tfb,
            &layer.w_ih,
            Some(&layer.w_ih_t),
            &layer.w_hh,
            &layer.b_ih,
            &layer.b_ih_col,
            &layer.b_hh_col,
            &layer.b_hh_col,
            &layer.b_hh_rz_col,
            &layer.b_hh_n_col,
            layer.hidden_dim,
            return_all,
        );
    };
    let (t_len, f_len, b_len) = x_tfb.dims3()?;
    if t_len == 0 {
        return Err(GruError::Data("empty GRU sequence".into()));
    }
    let h_dim = layer.hidden_dim;
    let ih_all_b1 = if b_len == 1 {
        Some(
            x_tfb
                .reshape((t_len, f_len))?
                .matmul(&layer.w_ih_t)?
                .reshape((t_len, 3 * h_dim, 1))?,
        )
    } else {
        None
    };

    let mut all_h = return_all.then(|| Vec::with_capacity(t_len));
    let mut h: Option<Tensor> = None;

    for t in 0..t_len {
        let ih_t = if let Some(ih_all) = &ih_all_b1 {
            ih_all.narrow(0, t, 1)?.squeeze(0)?
        } else {
            let x_t = x_tfb.narrow(0, t, 1)?.squeeze(0)?;
            layer.w_ih.matmul(&x_t)?
        };
        let next_h = if let Some(prev_h) = h {
            let hh_t = layer.w_hh.matmul(&prev_h)?;
            ih_t.apply_op3_no_bwd(
                &hh_t,
                &prev_h,
                &GruGateStepInferOp {
                    hidden_dim: h_dim,
                    b_ih: Arc::clone(b_ih_vec),
                    b_hh: Arc::clone(b_hh_vec),
                },
            )?
        } else {
            ih_t.apply_op1_no_bwd(&GruGateStep0InferOp {
                hidden_dim: h_dim,
                b_ih: Arc::clone(b_ih_vec),
                b_hh: Arc::clone(b_hh_vec),
            })?
        };
        if let Some(buf) = &mut all_h {
            buf.push(next_h.clone());
        }
        h = Some(next_h);
    }

    let last = h.ok_or_else(|| GruError::Data("empty GRU sequence".into()))?;
    let stacked = match all_h {
        Some(buf) => Some(Tensor::stack(&buf, 0)?),
        None => None,
    };
    Ok((last, stacked))
}

/// Zero-autograd detached snapshot of a `GruModel` for fast validation and OOS inference.
pub struct GruInferenceView {
    layers: Vec<GruLayerView>,
    norm: Option<LayerNorm>,
    output_w: Tensor,
    output_w_t: Tensor,
    output_b: Tensor,
    output_b_col: Tensor,
    device: Device,
}

impl GruInferenceView {
    pub(crate) fn forward_tfb(&self, input_tfb: &Tensor) -> Result<Tensor, GruError> {
        let mut sequence = input_tfb.clone();
        let last_idx = self.layers.len().saturating_sub(1);
        for (index, layer) in self.layers.iter().enumerate() {
            let is_last = index == last_idx;
            let (last, stacked) = gru_recurrence_tfb_infer(&sequence, layer, !is_last)?;
            if is_last {
                return if let Some(norm) = &self.norm {
                    let h_bh = norm.forward(&last.t()?.contiguous()?)?;
                    Ok(h_bh
                        .matmul(&self.output_w_t)?
                        .broadcast_add(&self.output_b)?
                        .squeeze(1)?)
                } else {
                    Ok(self
                        .output_w
                        .matmul(&last)?
                        .broadcast_add(&self.output_b_col)?
                        .squeeze(0)?)
                };
            }
            sequence = stacked.ok_or_else(|| GruError::Data("missing GRU hidden states".into()))?;
        }
        Err(GruError::Data("empty GRU model".into()))
    }

    pub(crate) fn predict_tfb(&self, input_tfb: &Tensor) -> Result<Vec<f32>, GruError> {
        self.forward_tfb(input_tfb)?.to_vec1().map_err(Into::into)
    }

    pub fn predict(&self, batch: &SequenceBatch) -> Result<Vec<f32>, GruError> {
        if batch.securities.is_empty() {
            return Ok(Vec::new());
        }
        let rows = batch.securities.len();
        let steps = batch.steps;
        let features = batch.features;
        let mut tfb = vec![0.0_f32; batch.values.len()];
        for r in 0..rows {
            for t in 0..steps {
                let src = (r * steps + t) * features;
                for f in 0..features {
                    tfb[(t * features + f) * rows + r] = batch.values[src + f];
                }
            }
        }
        let x_tfb = Tensor::from_vec(tfb, (steps, features, rows), &self.device)?;
        self.predict_tfb(&x_tfb)
    }

    /// Runs a single contiguous trajectory `[1, L, F]` strictly causally with zero autograd overhead.
    pub(crate) fn forward_trajectory(&self, input_1lf: &Tensor) -> Result<Tensor, GruError> {
        let (b, l_len, f_len) = input_1lf.dims3()?;
        if b != 1 || l_len == 0 {
            return Err(GruError::Data(
                "forward_trajectory expects [1, L, F] with L > 0".into(),
            ));
        }
        let mut sequence = input_1lf.reshape((l_len, f_len, 1))?.contiguous()?;
        let last_idx = self.layers.len().saturating_sub(1);
        for (index, layer) in self.layers.iter().enumerate() {
            let (_, stacked) = gru_recurrence_tfb_infer(&sequence, layer, true)?;
            let stacked =
                stacked.ok_or_else(|| GruError::Data("missing GRU hidden states".into()))?;
            if index == last_idx {
                let mut all = stacked.squeeze(2)?;
                if let Some(norm) = &self.norm {
                    all = norm.forward(&all)?;
                }
                return Ok(all
                    .matmul(&self.output_w_t)?
                    .broadcast_add(&self.output_b)?
                    .squeeze(1)?);
            }
            sequence = stacked;
        }
        Err(GruError::Data("empty GRU model".into()))
    }
}

pub struct GruModel {
    weights: BTreeMap<String, Var>,
    layers: Vec<GruLayerVars>,
    norm_vars: Option<(Var, Var)>,
    output_w: Var,
    output_b: Var,
    dropout: f64,
    device: Device,
}

impl GruModel {
    fn build(features: usize, config: &GruHyperParams, device: &Device) -> Result<Self, GruError> {
        config.validate()?;
        let hidden = config.hidden_size;
        if features == 0 || (3 * hidden).checked_mul(features.max(hidden)).is_none() {
            return Err(GruError::InvalidConfig(
                "invalid GRU model dimensions".into(),
            ));
        }
        let vars = VarMap::new();
        let vb = VarBuilder::from_varmap(&vars, DType::F32, device);
        let zero = Init::Const(0.0);
        let one = Init::Const(1.0);
        let mut layers = Vec::with_capacity(config.num_layers);
        for layer in 0..config.num_layers {
            let input_size = if layer == 0 { features } else { hidden };
            let lvb = vb.pp(format!("gru_{layer}"));
            let w_ih_t = lvb.get_with_hints((3 * hidden, input_size), "weight_ih_l0", zero)?;
            let w_hh_t = lvb.get_with_hints((3 * hidden, hidden), "weight_hh_l0", zero)?;
            let b_ih_t = lvb.get_with_hints(3 * hidden, "bias_ih_l0", zero)?;
            let b_hh_t = lvb.get_with_hints(3 * hidden, "bias_hh_l0", zero)?;
            let data = vars.data().lock().expect("GRU variables lock");
            let prefix = format!("gru_{layer}");
            let w_ih = data[&format!("{prefix}.weight_ih_l0")].clone();
            let w_hh = data[&format!("{prefix}.weight_hh_l0")].clone();
            let b_ih = data[&format!("{prefix}.bias_ih_l0")].clone();
            let b_hh = data[&format!("{prefix}.bias_hh_l0")].clone();
            drop(data);
            let _ = (w_ih_t, w_hh_t, b_ih_t, b_hh_t);
            layers.push(GruLayerVars {
                w_ih,
                w_hh,
                b_ih,
                b_hh,
                hidden_dim: hidden,
            });
        }
        let norm_vars = if config.layer_norm {
            let nvb = vb.pp("norm");
            let _nw = nvb.get_with_hints(hidden, "weight", one)?;
            let _nb = nvb.get_with_hints(hidden, "bias", zero)?;
            let data = vars.data().lock().expect("GRU variables lock");
            Some((data["norm.weight"].clone(), data["norm.bias"].clone()))
        } else {
            None
        };
        let ovb = vb.pp("output");
        let _ow = ovb.get_with_hints((1, hidden), "weight", zero)?;
        let _ob = ovb.get_with_hints(1, "bias", zero)?;
        let (output_w, output_b, weights) = {
            let data = vars.data().lock().expect("GRU variables lock");
            let ow = data["output.weight"].clone();
            let ob = data["output.bias"].clone();
            let map: BTreeMap<String, Var> =
                data.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
            (ow, ob, map)
        };
        Ok(Self {
            weights,
            layers,
            norm_vars,
            output_w,
            output_b,
            dropout: config.dropout,
            device: device.clone(),
        })
    }

    pub fn new(
        features: usize,
        config: &GruHyperParams,
        seed: u64,
        device: &Device,
    ) -> Result<Self, GruError> {
        let model = Self::build(features, config, device)?;
        let mut rng = ChaCha8Rng::seed_from_u64(seed);
        for var in model.weights.values().filter(|var| var.rank() == 2) {
            let bound = (var.dims()[1] as f32).sqrt().recip();
            let data = (0..var.elem_count())
                .map(|_| rng.random_range(-bound..bound))
                .collect();
            var.set(&Tensor::from_vec(data, var.shape(), device)?)?;
        }
        Ok(model)
    }

    pub fn from_bytes(
        features: usize,
        config: &GruHyperParams,
        bytes: &[u8],
        device: &Device,
    ) -> Result<Self, GruError> {
        let model = Self::build(features, config, device)?;
        model.restore(bytes)?;
        Ok(model)
    }

    pub fn to_bytes(&self) -> Result<Vec<u8>, GruError> {
        let tensors = self
            .weights
            .iter()
            .map(|(name, var)| Ok((name, var.to_device(&Device::Cpu)?)))
            .collect::<Result<Vec<_>, candle_core::Error>>()?;
        Ok(::safetensors::serialize(tensors, None)?)
    }

    pub(crate) fn restore(&self, bytes: &[u8]) -> Result<(), GruError> {
        let loaded = safetensors::load_buffer(bytes, &self.device)?;
        if loaded.len() != self.weights.len()
            || self.weights.iter().any(|(name, var)| {
                loaded.get(name).is_none_or(|tensor| {
                    tensor.shape() != var.shape() || tensor.dtype() != var.dtype()
                })
            })
        {
            return Err(GruError::Data(
                "weight archive does not match the GRU architecture".into(),
            ));
        }
        for (name, var) in &self.weights {
            var.set(&loaded[name])?;
        }
        Ok(())
    }

    /// Builds a zero-autograd detached snapshot of the current weights for validation/inference.
    pub fn inference_view(&self) -> Result<GruInferenceView, GruError> {
        let layers = self
            .layers
            .iter()
            .map(GruLayerVars::detach_view)
            .collect::<Result<Vec<_>, _>>()?;
        let norm = self
            .norm_vars
            .as_ref()
            .map(|(w, b)| LayerNorm::new(w.as_tensor().detach(), b.as_tensor().detach(), 1e-5));
        let output_w = self.output_w.as_tensor().detach();
        let output_w_t = output_w.t()?.contiguous()?;
        let output_b = self.output_b.as_tensor().detach();
        let output_b_col = output_b.reshape((1, 1))?;
        Ok(GruInferenceView {
            layers,
            norm,
            output_w,
            output_w_t,
            output_b,
            output_b_col,
            device: self.device.clone(),
        })
    }

    pub fn predict(&self, batch: &SequenceBatch) -> Result<Vec<f32>, GruError> {
        if batch.securities.is_empty() {
            return Ok(Vec::new());
        }
        self.inference_view()?.predict(batch)
    }

    #[cfg(test)]
    pub(crate) fn input(&self, batch: &SequenceBatch) -> Result<Tensor, GruError> {
        Ok(Tensor::from_slice(
            &batch.values,
            (batch.securities.len(), batch.steps, batch.features),
            &self.device,
        )?)
    }

    /// Forward pass accepting batch-major `[B, T, F]`; delegates to fused `[T, F, B]` kernel.
    #[cfg(test)]
    pub(crate) fn forward(
        &self,
        input_btf: &Tensor,
        rng: Option<&mut ChaCha8Rng>,
    ) -> Result<Tensor, GruError> {
        let x_tfb = input_btf.permute((1, 2, 0))?.contiguous()?;
        self.forward_tfb(&x_tfb, rng)
    }

    /// Fused forward pass over contiguous feature-major `[T, F, B]`, returning `[B]`.
    pub(crate) fn forward_tfb(
        &self,
        input_tfb: &Tensor,
        mut rng: Option<&mut ChaCha8Rng>,
    ) -> Result<Tensor, GruError> {
        let mut sequence = input_tfb.clone();
        let last_idx = self.layers.len().saturating_sub(1);
        for (index, layer) in self.layers.iter().enumerate() {
            let is_last = index == last_idx;
            let h = layer.hidden_dim;
            let w_ih = layer.w_ih.as_tensor();
            let w_hh = layer.w_hh.as_tensor();
            let b_ih = layer.b_ih.as_tensor();
            let b_ih_col = b_ih.reshape((3 * h, 1))?;
            let b_hh = layer.b_hh.as_tensor();
            let b_hh_col = b_hh.reshape((3 * h, 1))?;
            let b_hh_rz_col = b_hh.narrow(0, 0, 2 * h)?.reshape((2 * h, 1))?;
            let b_hh_n_col = b_hh.narrow(0, 2 * h, h)?.reshape((h, 1))?;
            let (last, stacked) = gru_recurrence_tfb(
                &sequence,
                w_ih,
                None,
                w_hh,
                b_ih,
                &b_ih_col,
                b_hh,
                &b_hh_col,
                &b_hh_rz_col,
                &b_hh_n_col,
                h,
                !is_last,
            )?;
            if is_last {
                return if let Some((nw, nb)) = &self.norm_vars {
                    let norm = LayerNorm::new(nw.as_tensor().clone(), nb.as_tensor().clone(), 1e-5);
                    let h_bh = norm.forward(&last.t()?.contiguous()?)?;
                    let h_bh = self.apply_dropout(h_bh, rng.as_deref_mut())?;
                    let ow_t = self.output_w.as_tensor().t()?;
                    Ok(h_bh
                        .matmul(&ow_t)?
                        .broadcast_add(self.output_b.as_tensor())?
                        .squeeze(1)?)
                } else {
                    let h_hb = self.apply_dropout(last, rng.as_deref_mut())?;
                    let ob_col = self.output_b.as_tensor().reshape((1, 1))?;
                    Ok(self
                        .output_w
                        .as_tensor()
                        .matmul(&h_hb)?
                        .broadcast_add(&ob_col)?
                        .squeeze(0)?)
                };
            }
            let stacked =
                stacked.ok_or_else(|| GruError::Data("missing GRU hidden states".into()))?;
            sequence = self.apply_dropout(stacked, rng.as_deref_mut())?;
        }
        Err(GruError::Data("empty GRU model".into()))
    }

    /// Runs a single contiguous trajectory `[1, L, F]` strictly causally and returns `[L]`.
    pub(crate) fn forward_trajectory(
        &self,
        input_1lf: &Tensor,
        mut rng: Option<&mut ChaCha8Rng>,
    ) -> Result<Tensor, GruError> {
        let (b, l_len, f_len) = input_1lf.dims3()?;
        if b != 1 || l_len == 0 {
            return Err(GruError::Data(
                "forward_trajectory expects [1, L, F] with L > 0".into(),
            ));
        }
        let mut sequence = input_1lf.reshape((l_len, f_len, 1))?.contiguous()?;
        let last_idx = self.layers.len().saturating_sub(1);
        for (index, layer) in self.layers.iter().enumerate() {
            let h = layer.hidden_dim;
            let w_ih = layer.w_ih.as_tensor();
            let w_hh = layer.w_hh.as_tensor();
            let b_ih = layer.b_ih.as_tensor();
            let b_ih_col = b_ih.reshape((3 * h, 1))?;
            let b_hh = layer.b_hh.as_tensor();
            let b_hh_col = b_hh.reshape((3 * h, 1))?;
            let b_hh_rz_col = b_hh.narrow(0, 0, 2 * h)?.reshape((2 * h, 1))?;
            let b_hh_n_col = b_hh.narrow(0, 2 * h, h)?.reshape((h, 1))?;
            let (_, stacked) = gru_recurrence_tfb(
                &sequence,
                w_ih,
                None,
                w_hh,
                b_ih,
                &b_ih_col,
                b_hh,
                &b_hh_col,
                &b_hh_rz_col,
                &b_hh_n_col,
                h,
                true,
            )?;
            let stacked =
                stacked.ok_or_else(|| GruError::Data("missing GRU hidden states".into()))?;
            if index == last_idx {
                let mut all = stacked.squeeze(2)?;
                if let Some((nw, nb)) = &self.norm_vars {
                    let norm = LayerNorm::new(nw.as_tensor().clone(), nb.as_tensor().clone(), 1e-5);
                    all = norm.forward(&all)?;
                }
                let all = self.apply_dropout(all, rng.as_deref_mut())?;
                let ow_t = self.output_w.as_tensor().t()?;
                return Ok(all
                    .matmul(&ow_t)?
                    .broadcast_add(self.output_b.as_tensor())?
                    .squeeze(1)?);
            }
            sequence = self.apply_dropout(stacked, rng.as_deref_mut())?;
        }
        Err(GruError::Data("empty GRU model".into()))
    }

    fn apply_dropout(
        &self,
        tensor: Tensor,
        rng: Option<&mut ChaCha8Rng>,
    ) -> Result<Tensor, GruError> {
        let Some(rng) = rng.filter(|_| self.dropout > 0.0) else {
            return Ok(tensor);
        };
        let keep = 1.0 - self.dropout;
        let threshold = (keep * (u32::MAX as f64)) as u32;
        let scale = keep.recip() as f32;
        let len = tensor.elem_count();
        let mut mask = Vec::with_capacity(len);
        for _ in 0..len {
            mask.push(if rng.next_u32() < threshold {
                scale
            } else {
                0.0
            });
        }
        let mask = Tensor::from_vec(mask, tensor.shape(), &self.device)?;
        Ok((&tensor * &mask)?)
    }

    pub(crate) fn variables(&self) -> Vec<Var> {
        self.weights.values().cloned().collect()
    }

    #[cfg(test)]
    pub(crate) fn named_variables(&self) -> &BTreeMap<String, Var> {
        &self.weights
    }
}

pub(crate) fn activate_positions(
    logits: &Tensor,
    mode: qsuite_eval::TimeSeriesPositionMode,
) -> Result<Tensor, GruError> {
    match mode {
        qsuite_eval::TimeSeriesPositionMode::LongShort => Ok(logits.tanh()?),
        qsuite_eval::TimeSeriesPositionMode::LongOnly => Ok(candle_nn::ops::sigmoid(logits)?),
    }
}

pub(crate) fn clip_gradients(
    variables: &[Var],
    gradients: &mut GradStore,
    max_norm: f64,
) -> Result<(), GruError> {
    let mut squared_norm = 0.0;
    for var in variables {
        if let Some(gradient) = gradients.get(var) {
            squared_norm += f64::from(gradient.sqr()?.sum_all()?.to_scalar::<f32>()?);
        }
    }
    let norm = squared_norm.sqrt();
    if !norm.is_finite() {
        return Err(GruError::Data("non-finite GRU gradient norm".into()));
    }
    if max_norm > 0.0 && norm > max_norm {
        for var in variables {
            if let Some(gradient) = gradients.get(var) {
                let scaled = (gradient * (max_norm / norm))?;
                gradients.insert(var, scaled);
            }
        }
    }
    Ok(())
}
