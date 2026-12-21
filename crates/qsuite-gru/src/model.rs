#![allow(clippy::float_arithmetic, clippy::float_cmp, clippy::float_cmp_const)]

use std::collections::BTreeMap;

use candle_core::{DType, Device, Tensor, Var, backprop::GradStore, safetensors};
use candle_nn::{GRU, GRUConfig, Init, LayerNorm, Linear, Module, RNN, VarBuilder, VarMap};
use rand::{Rng, SeedableRng};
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

pub struct GruModel {
    weights: BTreeMap<String, Var>,
    layers: Vec<GRU>,
    norm: Option<LayerNorm>,
    output: Linear,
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
        let init = GRUConfig {
            w_ih_init: zero,
            w_hh_init: zero,
            ..GRUConfig::default()
        };
        let layers = (0..config.num_layers)
            .map(|layer| {
                let input_size = if layer == 0 { features } else { hidden };
                candle_nn::gru(input_size, hidden, init, vb.pp(format!("gru_{layer}")))
            })
            .collect::<Result<_, _>>()?;
        let norm = config
            .layer_norm
            .then(|| candle_nn::layer_norm(hidden, 1e-5, vb.pp("norm")))
            .transpose()?;
        let output = Linear::new(
            vb.pp("output")
                .get_with_hints((1, hidden), "weight", zero)?,
            Some(vb.pp("output").get_with_hints(1, "bias", zero)?),
        );
        let weights = vars
            .data()
            .lock()
            .expect("GRU variables lock")
            .iter()
            .map(|(name, var)| (name.clone(), var.clone()))
            .collect();
        Ok(Self {
            weights,
            layers,
            norm,
            output,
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

    pub fn predict(&self, batch: &SequenceBatch) -> Result<Vec<f32>, GruError> {
        if batch.securities.is_empty() {
            return Ok(Vec::new());
        }
        self.forward(&self.input(batch)?, None)?
            .to_vec1()
            .map_err(Into::into)
    }

    pub(crate) fn input(&self, batch: &SequenceBatch) -> Result<Tensor, GruError> {
        Ok(Tensor::from_slice(
            &batch.values,
            (batch.securities.len(), batch.steps, batch.features),
            &self.device,
        )?)
    }

    pub(crate) fn forward(
        &self,
        input: &Tensor,
        mut rng: Option<&mut ChaCha8Rng>,
    ) -> Result<Tensor, GruError> {
        let mut sequence = input.clone();
        for (index, layer) in self.layers.iter().enumerate() {
            let states = layer.seq(&sequence)?;
            if index + 1 == self.layers.len() {
                let mut last = states
                    .last()
                    .ok_or_else(|| GruError::Data("empty GRU sequence".into()))?
                    .h()
                    .clone();
                if let Some(norm) = &self.norm {
                    last = norm.forward(&last)?;
                }
                let last = self.apply_dropout(last, rng.as_deref_mut())?;
                return Ok(self.output.forward(&last)?.squeeze(1)?);
            }
            let hidden: Vec<_> = states.iter().map(|state| state.h()).collect();
            sequence = self.apply_dropout(Tensor::stack(&hidden, 1)?, rng.as_deref_mut())?;
        }
        Err(GruError::Data("empty GRU model".into()))
    }

    /// Runs a single contiguous trajectory `[1, L, F]` strictly causally and returns `[L]`.
    pub(crate) fn forward_trajectory(
        &self,
        input: &Tensor,
        mut rng: Option<&mut ChaCha8Rng>,
    ) -> Result<Tensor, GruError> {
        let mut sequence = input.clone();
        for (index, layer) in self.layers.iter().enumerate() {
            let states = layer.seq(&sequence)?;
            if states.is_empty() {
                return Err(GruError::Data("empty GRU sequence".into()));
            }
            let hidden: Vec<_> = states.iter().map(|state| state.h()).collect();
            if index + 1 == self.layers.len() {
                let mut all = Tensor::cat(&hidden, 0)?;
                if let Some(norm) = &self.norm {
                    all = norm.forward(&all)?;
                }
                let all = self.apply_dropout(all, rng.as_deref_mut())?;
                return Ok(self.output.forward(&all)?.squeeze(1)?);
            }
            sequence = self.apply_dropout(Tensor::stack(&hidden, 1)?, rng.as_deref_mut())?;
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
        let mask: Vec<_> = (0..tensor.elem_count())
            .map(|_| {
                if rng.random::<f64>() < keep {
                    keep.recip() as f32
                } else {
                    0.0
                }
            })
            .collect();
        let mask = Tensor::from_vec(mask, tensor.shape(), &self.device)?;
        Ok((&tensor * &mask)?)
    }

    pub(crate) fn variables(&self) -> Vec<Var> {
        self.weights.values().cloned().collect()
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
