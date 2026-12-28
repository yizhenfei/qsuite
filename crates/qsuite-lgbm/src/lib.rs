mod dcg;
mod ffi;
mod runtime;

use dcg::Operation;
use std::ffi::{CStr, CString, c_int, c_void};
use std::fmt;
use std::path::Path;
use std::ptr::{self, NonNull};

use std::sync::Arc;

use thiserror::Error;

#[derive(Debug, Error)]
pub enum LgbmError {
    #[error("LightGBM training cancelled")]
    Cancelled,
    #[error("failed to load LightGBM library: {0}")]
    LibraryLoad(String),
    #[error("invalid LightGBM input: {0}")]
    InvalidInput(String),
    #[error("LightGBM error: {0}")]
    Native(String),
}

#[cfg(target_os = "macos")]
const LIB_NAME: &str = "lib_lightgbm.dylib";
#[cfg(not(target_os = "macos"))]
const LIB_NAME: &str = "lib_lightgbm.so";

const STANDARD_DIRS: &[&str] = &[
    "/usr/local/lib/qsuite-lightgbm",
    "/usr/local/lib",
    "/usr/lib/x86_64-linux-gnu",
    "/usr/lib64",
    "/usr/lib",
];

#[derive(Clone, Debug)]
pub struct LgbmLibrary(Arc<ffi::RawApi>);

impl LgbmLibrary {
    pub fn load(path: Option<&Path>) -> Result<Self, LgbmError> {
        if let Some(path) = path {
            let candidate = if path.is_dir() {
                path.join(LIB_NAME)
            } else {
                path.to_path_buf()
            };
            let error = |reason: &dyn fmt::Display| {
                LgbmError::LibraryLoad(format!("{}: {reason}", candidate.display()))
            };
            let absolute = std::path::absolute(&candidate).map_err(|err| error(&err))?;
            absolute.metadata().map_err(|err| error(&err))?;
            let api = ffi::RawApi::load(&absolute).map_err(|err| error(&err))?;
            return Ok(Self(Arc::new(api)));
        }

        // Name-only dlopen may load code before we can attest the file.
        let candidate = STANDARD_DIRS
            .iter()
            .map(|dir| Path::new(dir).join(LIB_NAME))
            .find(|path| path.is_file())
            .ok_or_else(|| {
                LgbmError::LibraryLoad(
                    "verified Linux LightGBM 4.6.0 required, set [lightgbm] library_path".into(),
                )
            })?;
        Self::load(Some(&candidate))
    }

    /// Hashes of the verified files backing this handle, in LightGBM, libgomp order.
    pub fn runtime_sha256(&self) -> (&str, &str) {
        let [lightgbm, libgomp] = &self.0.images.sha256;
        (lightgbm, libgomp)
    }

    pub fn load_default() -> Result<Self, LgbmError> {
        Self::load(None)
    }
}

pub use qsuite_factor_types::combine::{ImportanceType, Objective, TrainParams, TrainTypeError};
impl From<TrainTypeError> for LgbmError {
    fn from(TrainTypeError::InvalidInput(message): TrainTypeError) -> Self {
        Self::InvalidInput(message)
    }
}
fn native_params(params: &TrainParams) -> Result<CString, LgbmError> {
    params.validate()?;
    CString::new(params.to_param_string())
        .map_err(|_| LgbmError::InvalidInput("parameters contain a NUL byte".into()))
}
#[derive(Debug, Clone, PartialEq)]
pub struct TrainSummary {
    pub iterations_run: usize,
    pub best_iteration: usize,
    pub best_valid_loss: Option<f64>,
}

#[derive(Debug)]
pub struct Dataset {
    handle: NonNull<c_void>,
    width: i32,
    api: Arc<ffi::RawApi>,
}

// SAFETY: All mutating LightGBM dataset calls (`dataset_set_field`) require `&mut self`
// and finish before wrapping a `Dataset` in `Arc`. Once shared across threads, LightGBM
// only performs read-only access to the immutable `Dataset` handle during concurrent
// `Booster` creation and training (each `Booster` owns its own training state buffers).
unsafe impl Send for Dataset {}
unsafe impl Sync for Dataset {}

impl Dataset {
    pub fn from_row_major_f32(
        data: &[f32],
        nrow: usize,
        ncol: usize,
        params: &TrainParams,
        reference: Option<&Self>,
    ) -> Result<Self, LgbmError> {
        if let Some(reference) = reference {
            return Self::from_matrix(
                &reference.api,
                data,
                nrow,
                ncol,
                params,
                Some(reference),
                &|| false,
            );
        }
        let library = LgbmLibrary::load_default()?;
        Self::from_matrix(&library.0, data, nrow, ncol, params, None, &|| false)
    }

    fn from_matrix(
        api: &Arc<ffi::RawApi>,
        data: &[f32],
        nrow: usize,
        ncol: usize,
        params: &TrainParams,
        reference: Option<&Self>,
        stopped: &dyn Fn() -> bool,
    ) -> Result<Self, LgbmError> {
        let (nrow, native_ncol) = matrix_shape(data, nrow, ncol)?;
        if let Some(reference) = reference
            && reference.num_feature()? != ncol
        {
            return Err(LgbmError::InvalidInput(
                "reference feature count differs from the matrix".into(),
            ));
        }
        let width = params.num_threads;
        let params = native_params(params)?;
        let reference = reference.map_or(ptr::null_mut(), |dataset| dataset.handle.as_ptr());
        let mut handle = ptr::null_mut();
        Operation::SetDefault.run(api, width, stopped, || {
            check_native(api, unsafe {
                (api.dataset_create_from_mat)(
                    data.as_ptr().cast(),
                    ffi::C_API_DTYPE_FLOAT32,
                    nrow,
                    native_ncol,
                    1,
                    params.as_ptr(),
                    reference,
                    &mut handle,
                )
            })
        })?;
        let handle = NonNull::new(handle)
            .ok_or_else(|| LgbmError::Native("dataset handle is null".into()))?;
        Ok(Self {
            handle,
            width,
            api: Arc::clone(api),
        })
    }

    fn labeled(
        library: &LgbmLibrary,
        x: &[f32],
        y: &[f32],
        ncol: usize,
        params: &TrainParams,
        reference: Option<&Self>,
        stopped: &dyn Fn() -> bool,
    ) -> Result<Self, LgbmError> {
        let mut dataset =
            Self::from_matrix(&library.0, x, y.len(), ncol, params, reference, stopped)?;
        dataset.set_label(y, stopped)?;
        Ok(dataset)
    }

    pub fn set_label_f32(&mut self, labels: &[f32]) -> Result<(), LgbmError> {
        self.set_label(labels, &|| false)
    }
    fn set_label(&mut self, labels: &[f32], stopped: &dyn Fn() -> bool) -> Result<(), LgbmError> {
        if labels.len() != self.num_data()? || labels.iter().any(|label| !label.is_finite()) {
            return Err(LgbmError::InvalidInput(
                "labels must contain one finite value per row".into(),
            ));
        }
        let len = checked_int(labels.len(), "label count")?;
        Operation::ReadDefault.run(&self.api, self.width, stopped, || {
            check_native(&self.api, unsafe {
                (self.api.dataset_set_field)(
                    self.handle.as_ptr(),
                    c"label".as_ptr(),
                    labels.as_ptr().cast(),
                    len,
                    ffi::C_API_DTYPE_FLOAT32,
                )
            })
        })
    }

    #[expect(clippy::too_many_arguments)]
    pub fn build_with_library(
        library: &LgbmLibrary,
        x: &[f32],
        y: &[f32],
        weights: Option<&[f32]>,
        groups: Option<&[i32]>,
        ncol: usize,
        params: &TrainParams,
        reference: Option<&Self>,
    ) -> Result<Arc<Self>, LgbmError> {
        Self::build_cancellable(
            library,
            x,
            y,
            weights,
            groups,
            ncol,
            params,
            reference,
            &|| false,
        )
    }
    #[expect(
        clippy::too_many_arguments,
        reason = "dataset fields, reference and cancellation belong to one construction"
    )]
    pub fn build_cancellable(
        library: &LgbmLibrary,
        x: &[f32],
        y: &[f32],
        weights: Option<&[f32]>,
        groups: Option<&[i32]>,
        ncol: usize,
        params: &TrainParams,
        reference: Option<&Self>,
        stopped: &dyn Fn() -> bool,
    ) -> Result<Arc<Self>, LgbmError> {
        let mut dataset = Self::labeled(library, x, y, ncol, params, reference, stopped)?;
        if let Some(weights) = weights {
            dataset.set_weight(weights, stopped)?;
        }
        if let Some(groups) = groups {
            dataset.set_group(groups, stopped)?;
        }
        Ok(Arc::new(dataset))
    }

    pub fn set_weight_f32(&mut self, weights: &[f32]) -> Result<(), LgbmError> {
        self.set_weight(weights, &|| false)
    }
    fn set_weight(&mut self, weights: &[f32], stopped: &dyn Fn() -> bool) -> Result<(), LgbmError> {
        if weights.len() != self.num_data()?
            || weights.iter().any(|w| !w.is_finite() || *w < 0.0)
            || !weights.iter().any(|&w| w > 0.0)
        {
            return Err(LgbmError::InvalidInput(
                "weights must be finite, nonnegative, match row count, and include a positive weight"
                    .into(),
            ));
        }
        let len = checked_int(weights.len(), "weight count")?;
        Operation::ReadDefault.run(&self.api, self.width, stopped, || {
            check_native(&self.api, unsafe {
                (self.api.dataset_set_field)(
                    self.handle.as_ptr(),
                    c"weight".as_ptr(),
                    weights.as_ptr().cast(),
                    len,
                    ffi::C_API_DTYPE_FLOAT32,
                )
            })
        })
    }

    pub fn set_group_i32(&mut self, groups: &[i32]) -> Result<(), LgbmError> {
        self.set_group(groups, &|| false)
    }
    fn set_group(&mut self, groups: &[i32], stopped: &dyn Fn() -> bool) -> Result<(), LgbmError> {
        let total = self.num_data()?;
        if groups.is_empty() || groups.iter().any(|&g| g <= 0) {
            return Err(LgbmError::InvalidInput(
                "groups must be non-empty and strictly positive".into(),
            ));
        }
        let sum = groups.iter().try_fold(0usize, |acc, &g| {
            acc.checked_add(usize::try_from(g).unwrap_or(usize::MAX))
        });
        if sum != Some(total) {
            return Err(LgbmError::InvalidInput(format!(
                "group sizes sum ({sum:?}) does not match row count ({total})"
            )));
        }
        let len = checked_int(groups.len(), "group count")?;
        Operation::ReadDefault.run(&self.api, self.width, stopped, || {
            check_native(&self.api, unsafe {
                (self.api.dataset_set_field)(
                    self.handle.as_ptr(),
                    c"group".as_ptr(),
                    groups.as_ptr().cast(),
                    len,
                    ffi::C_API_DTYPE_INT32,
                )
            })
        })
    }

    pub fn num_data(&self) -> Result<usize, LgbmError> {
        let mut count = 0;
        check_native(&self.api, unsafe {
            (self.api.dataset_get_num_data)(self.handle.as_ptr(), &mut count)
        })?;
        native_count(count)
    }

    pub fn num_feature(&self) -> Result<usize, LgbmError> {
        let mut count = 0;
        check_native(&self.api, unsafe {
            (self.api.dataset_get_num_feature)(self.handle.as_ptr(), &mut count)
        })?;
        native_count(count)
    }
}

impl Drop for Dataset {
    fn drop(&mut self) {
        let _ = check_native(&self.api, unsafe {
            (self.api.dataset_free)(self.handle.as_ptr())
        });
    }
}

#[derive(Debug)]
pub struct Booster {
    handle: NonNull<c_void>,
    width: i32,
    api: Arc<ffi::RawApi>,
    _train_ds: Option<Arc<Dataset>>,
    valid_ds: Option<Arc<Dataset>>,
}

impl Booster {
    pub fn train(
        train_x: &[f32],
        train_y: &[f32],
        valid: Option<(&[f32], &[f32])>,
        ncol: usize,
        params: &TrainParams,
    ) -> Result<(Self, TrainSummary), LgbmError> {
        let library = LgbmLibrary::load_default()?;
        Self::train_with_library(&library, train_x, train_y, valid, ncol, params)
    }

    pub fn train_with_library(
        library: &LgbmLibrary,
        train_x: &[f32],
        train_y: &[f32],
        valid: Option<(&[f32], &[f32])>,
        ncol: usize,
        params: &TrainParams,
    ) -> Result<(Self, TrainSummary), LgbmError> {
        Self::train_with_cancellation(library, train_x, train_y, valid, ncol, params, || false)
    }

    pub fn train_with_cancellation(
        library: &LgbmLibrary,
        train_x: &[f32],
        train_y: &[f32],
        valid: Option<(&[f32], &[f32])>,
        ncol: usize,
        params: &TrainParams,
        stopped: impl Fn() -> bool,
    ) -> Result<(Self, TrainSummary), LgbmError> {
        let train_ds = Dataset::build_cancellable(
            library, train_x, train_y, None, None, ncol, params, None, &stopped,
        )?;
        let valid_ds = valid
            .map(|(x, y)| {
                Dataset::build_cancellable(
                    library,
                    x,
                    y,
                    None,
                    None,
                    ncol,
                    params,
                    Some(&train_ds),
                    &stopped,
                )
            })
            .transpose()?;
        Self::train_on_datasets(train_ds, valid_ds, params, stopped)
    }

    pub fn train_owned_with_cancellation<E>(
        library: &LgbmLibrary,
        train_x: Vec<f32>,
        train_y: Vec<f32>,
        build_valid: impl FnOnce() -> Result<Option<(Vec<f32>, Vec<f32>)>, E>,
        ncol: usize,
        params: &TrainParams,
        stopped: impl Fn() -> bool,
    ) -> Result<(Self, TrainSummary), E>
    where
        E: From<LgbmError>,
    {
        let train_ds = Dataset::build_cancellable(
            library, &train_x, &train_y, None, None, ncol, params, None, &stopped,
        )?;
        drop(train_x);
        drop(train_y);
        if stopped() {
            return Err(LgbmError::Cancelled.into());
        }
        let valid_ds = if let Some((vx, vy)) = build_valid()? {
            let dataset = Dataset::build_cancellable(
                library,
                &vx,
                &vy,
                None,
                None,
                ncol,
                params,
                Some(&train_ds),
                &stopped,
            )?;
            drop(vx);
            drop(vy);
            Some(dataset)
        } else {
            None
        };
        Self::train_on_datasets(train_ds, valid_ds, params, stopped).map_err(E::from)
    }

    pub fn train_on_datasets(
        train_ds: Arc<Dataset>,
        valid_ds: Option<Arc<Dataset>>,
        params: &TrainParams,
        stopped: impl Fn() -> bool,
    ) -> Result<(Self, TrainSummary), LgbmError> {
        let api = &Arc::clone(&train_ds.api);
        let native_params = native_params(params)?;
        let higher_is_better = params.objective.is_ranking();
        let mut handle = ptr::null_mut();
        Operation::Create(params.objective).run(api, params.num_threads, &stopped, || {
            check_native(api, unsafe {
                (api.booster_create)(
                    train_ds.handle.as_ptr(),
                    native_params.as_ptr(),
                    &mut handle,
                )
            })
        })?;
        let handle = NonNull::new(handle)
            .ok_or_else(|| LgbmError::Native("booster handle is null".into()))?;
        let mut booster = Self {
            handle,
            width: params.num_threads,
            api: Arc::clone(api),
            _train_ds: Some(train_ds),
            valid_ds,
        };
        if let Some(dataset) = &booster.valid_ds {
            Operation::AddValid(params.objective).run(
                &booster.api,
                booster.width,
                &stopped,
                || {
                    check_native(&booster.api, unsafe {
                        (booster.api.booster_add_valid_data)(
                            booster.handle.as_ptr(),
                            dataset.handle.as_ptr(),
                        )
                    })
                },
            )?;
        }

        let mut summary = TrainSummary {
            iterations_run: 0,
            best_iteration: 0,
            best_valid_loss: None,
        };
        for iteration in 1..=params.num_boost_round {
            if stopped() {
                return Err(LgbmError::Cancelled);
            }
            let finished = Operation::Gradient(params.objective).run(
                api,
                params.num_threads,
                &stopped,
                || booster.update_one_iter(),
            )?;
            summary.iterations_run = iteration;
            if booster.valid_ds.is_some() {
                let metric = Operation::Evaluate(params.objective).run(
                    &booster.api,
                    booster.width,
                    &stopped,
                    || booster.get_eval(1),
                )?;
                let improved = summary.best_valid_loss.is_none_or(|best| {
                    if higher_is_better {
                        metric > best
                    } else {
                        metric < best
                    }
                });
                if improved {
                    summary.best_valid_loss = Some(metric);
                    summary.best_iteration = iteration;
                }
                if params.early_stopping_rounds > 0
                    && iteration - summary.best_iteration >= params.early_stopping_rounds
                {
                    break;
                }
            } else {
                summary.best_iteration = iteration;
            }
            if finished {
                break;
            }
        }
        if stopped() {
            return Err(LgbmError::Cancelled);
        }
        Ok((booster, summary))
    }

    pub fn save_model_to_string(&self, num_iteration: usize) -> Result<String, LgbmError> {
        self.save_cancellable(num_iteration, &|| false)
    }
    pub fn save_cancellable(
        &self,
        num_iteration: usize,
        stopped: &dyn Fn() -> bool,
    ) -> Result<String, LgbmError> {
        let num_iteration = checked_int(num_iteration, "num_iteration")?;
        let mut buffer = vec![0_u8; 64 * 1024];
        loop {
            let mut out_len = 0;
            Operation::ReadDefault.run(&self.api, self.width, stopped, || {
                check_native(&self.api, unsafe {
                    (self.api.booster_save_model_to_string)(
                        self.handle.as_ptr(),
                        0,
                        num_iteration,
                        ffi::C_API_FEATURE_IMPORTANCE_SPLIT,
                        buffer.len() as i64,
                        &mut out_len,
                        buffer.as_mut_ptr().cast(),
                    )
                })
            })?;
            if stopped() {
                return Err(LgbmError::Cancelled);
            }
            let len = usize::try_from(out_len)
                .ok()
                .filter(|&len| len > 0 && len <= isize::MAX as usize)
                .ok_or_else(|| LgbmError::Native(format!("unexpected model length {out_len}")))?;
            if len > buffer.len() {
                buffer.resize(len, 0);
                continue;
            }
            buffer.truncate(len);
            while buffer.last() == Some(&0) {
                buffer.pop();
            }
            return String::from_utf8(buffer)
                .map_err(|err| LgbmError::Native(format!("model is not UTF-8: {err}")));
        }
    }

    pub fn load_from_string(
        library: &LgbmLibrary,
        model_str: &str,
    ) -> Result<(Self, usize), LgbmError> {
        Self::load_cancellable(library, model_str, None, &|| false)
    }
    pub fn load_cancellable(
        library: &LgbmLibrary,
        model_str: &str,
        threads: Option<usize>,
        stopped: &dyn Fn() -> bool,
    ) -> Result<(Self, usize), LgbmError> {
        let width = thread_width(threads)?;
        let model = CString::new(model_str)
            .map_err(|_| LgbmError::InvalidInput("model contains a NUL byte".into()))?;
        let api = &library.0;
        let mut handle = ptr::null_mut();
        let mut num_iterations = 0;
        Operation::ReadDefault.run(api, width, stopped, || {
            check_native(api, unsafe {
                (api.booster_load_model_from_string)(
                    model.as_ptr(),
                    &mut num_iterations,
                    &mut handle,
                )
            })
        })?;
        let handle = NonNull::new(handle)
            .ok_or_else(|| LgbmError::Native("booster handle is null".into()))?;
        let booster = Self {
            handle,
            width,
            api: Arc::clone(api),
            _train_ds: None,
            valid_ds: None,
        };
        if stopped() {
            return Err(LgbmError::Cancelled);
        }
        let mut classes = 0;
        check_native(api, unsafe {
            (api.booster_get_num_classes)(handle.as_ptr(), &mut classes)
        })?;
        if classes != 1 {
            return Err(LgbmError::InvalidInput(
                "expected a model with one prediction per row".into(),
            ));
        }
        Ok((booster, native_count(num_iterations)?))
    }

    pub fn predict_row_major_f32(
        &self,
        x: &[f32],
        nrow: usize,
        ncol: usize,
        num_iteration: usize,
    ) -> Result<Vec<f64>, LgbmError> {
        self.predict_row_major_f32_with_threads(x, nrow, ncol, num_iteration, None)
    }

    pub fn predict_row_major_f32_with_threads(
        &self,
        x: &[f32],
        nrow: usize,
        ncol: usize,
        num_iteration: usize,
        num_threads: Option<usize>,
    ) -> Result<Vec<f64>, LgbmError> {
        self.predict_cancellable(x, nrow, ncol, num_iteration, num_threads, &|| false)
    }
    pub fn predict_cancellable(
        &self,
        x: &[f32],
        nrow: usize,
        ncol: usize,
        num_iteration: usize,
        num_threads: Option<usize>,
        stopped: &dyn Fn() -> bool,
    ) -> Result<Vec<f64>, LgbmError> {
        let width = thread_width(num_threads)?;
        if nrow == 0 && x.is_empty() {
            return Ok(Vec::new());
        }
        let (native_nrow, native_ncol) = matrix_shape(x, nrow, ncol)?;
        if ncol != self.num_feature()? {
            return Err(LgbmError::InvalidInput(
                "model feature count differs from the matrix".into(),
            ));
        }
        let num_iteration = checked_int(num_iteration, "num_iteration")?;
        let param_cstr = num_threads
            .map(|n| CString::new(format!("num_threads={}", n.max(1))))
            .transpose()
            .map_err(|_| LgbmError::InvalidInput("invalid predict parameter string".into()))?;
        let param_ptr = param_cstr.as_ref().map_or(c"".as_ptr(), |s| s.as_ptr());
        let mut predictions = vec![0.0; nrow];
        let mut out_len = 0;
        Operation::SetDefault.run(&self.api, width, stopped, || {
            check_native(&self.api, unsafe {
                (self.api.booster_predict_for_mat)(
                    self.handle.as_ptr(),
                    x.as_ptr().cast(),
                    ffi::C_API_DTYPE_FLOAT32,
                    native_nrow,
                    native_ncol,
                    1,
                    ffi::C_API_PREDICT_NORMAL,
                    0,
                    num_iteration,
                    param_ptr,
                    &mut out_len,
                    predictions.as_mut_ptr(),
                )
            })
        })?;
        if stopped() {
            return Err(LgbmError::Cancelled);
        }
        if out_len != i64::from(native_nrow) {
            return Err(LgbmError::Native(format!(
                "unexpected prediction count {out_len}"
            )));
        }
        Ok(predictions)
    }

    pub fn feature_importance(
        &self,
        num_iteration: usize,
        kind: ImportanceType,
    ) -> Result<Vec<f64>, LgbmError> {
        let num_iteration = checked_int(num_iteration, "num_iteration")?;
        let kind = match kind {
            ImportanceType::Split => ffi::C_API_FEATURE_IMPORTANCE_SPLIT,
            ImportanceType::Gain => ffi::C_API_FEATURE_IMPORTANCE_GAIN,
        };
        let mut importance = vec![0.0; self.num_feature()?];
        check_native(&self.api, unsafe {
            (self.api.booster_feature_importance)(
                self.handle.as_ptr(),
                num_iteration,
                kind,
                importance.as_mut_ptr(),
            )
        })?;
        Ok(importance)
    }

    pub fn num_feature(&self) -> Result<usize, LgbmError> {
        let mut count = 0;
        check_native(&self.api, unsafe {
            (self.api.booster_get_num_feature)(self.handle.as_ptr(), &mut count)
        })?;
        native_count(count)
    }

    fn update_one_iter(&mut self) -> Result<bool, LgbmError> {
        let mut finished = 0;
        check_native(&self.api, unsafe {
            (self.api.booster_update_one_iter)(self.handle.as_ptr(), &mut finished)
        })?;
        Ok(finished != 0)
    }

    fn get_eval(&self, data_index: c_int) -> Result<f64, LgbmError> {
        let mut count = 0;
        check_native(&self.api, unsafe {
            (self.api.booster_get_eval_counts)(self.handle.as_ptr(), &mut count)
        })?;
        let mut results = vec![0.0; native_count(count)?];
        let mut out_len = 0;
        check_native(&self.api, unsafe {
            (self.api.booster_get_eval)(
                self.handle.as_ptr(),
                data_index,
                &mut out_len,
                results.as_mut_ptr(),
            )
        })?;
        match results.first().copied() {
            Some(loss) if out_len == count && loss.is_finite() => Ok(loss),
            _ => Err(LgbmError::Native(
                "expected a finite validation loss".into(),
            )),
        }
    }
}

impl Drop for Booster {
    fn drop(&mut self) {
        let _ = check_native(&self.api, unsafe {
            (self.api.booster_free)(self.handle.as_ptr())
        });
    }
}

fn thread_width(threads: Option<usize>) -> Result<c_int, LgbmError> {
    threads
        .map(|n| checked_int(n.max(1), "thread count"))
        .transpose()
        .map(|w| w.unwrap_or(0))
}
fn matrix_shape(data: &[f32], nrow: usize, ncol: usize) -> Result<(i32, i32), LgbmError> {
    if nrow == 0 || ncol == 0 || nrow.checked_mul(ncol) != Some(data.len()) {
        return Err(LgbmError::InvalidInput(format!(
            "matrix length {} does not match a nonempty {nrow} x {ncol} shape",
            data.len(),
        )));
    }
    Ok((
        checked_int(nrow, "row count")?,
        checked_int(ncol, "feature count")?,
    ))
}

fn checked_int(value: usize, name: &str) -> Result<c_int, LgbmError> {
    c_int::try_from(value)
        .map_err(|_| LgbmError::InvalidInput(format!("{name} exceeds the LightGBM integer range")))
}

fn native_count(count: c_int) -> Result<usize, LgbmError> {
    usize::try_from(count)
        .map_err(|_| LgbmError::Native(format!("unexpected negative count {count}")))
}

fn check_native(api: &ffi::RawApi, status: c_int) -> Result<(), LgbmError> {
    if status == 0 {
        return Ok(());
    }
    let message = unsafe {
        let error = (api.get_last_error)();
        if error.is_null() {
            format!("native call returned {status}")
        } else {
            CStr::from_ptr(error).to_string_lossy().into_owned()
        }
    };
    Err(LgbmError::Native(message))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn training_can_stop_between_boosting_rounds() {
        use std::sync::OnceLock;
        use std::sync::atomic::{AtomicUsize, Ordering};
        // Admission now checks cancellation before creating data too. Anchor this
        // regression to a real completed update, not a count of stop callbacks.
        type Update = unsafe extern "C" fn(ffi::BoosterHandle, *mut c_int) -> c_int;
        static NATIVE: OnceLock<Update> = OnceLock::new();
        static ROUNDS: AtomicUsize = AtomicUsize::new(0);
        unsafe extern "C" fn update(handle: ffi::BoosterHandle, done: *mut c_int) -> c_int {
            let Some(call) = NATIVE.get() else { return -1 };
            // SAFETY: forward the two unchanged arguments to the original entry point.
            let status = unsafe { call(handle, done) };
            if status == 0 {
                ROUNDS.fetch_add(1, Ordering::Relaxed);
            }
            status
        }
        let mut library = LgbmLibrary::load_default().unwrap();
        let api = Arc::get_mut(&mut library.0).unwrap();
        NATIVE.set(api.booster_update_one_iter).unwrap();
        api.booster_update_one_iter = update;
        let x: Vec<_> = (0..100).map(|value| value as f32).collect();
        let params = TrainParams {
            min_data_in_leaf: 2,
            num_threads: 1,
            ..TrainParams::default()
        };
        let result = Booster::train_with_cancellation(&library, &x, &x, None, 1, &params, || {
            ROUNDS.load(Ordering::Relaxed) > 0
        });
        assert!(matches!(result, Err(LgbmError::Cancelled)));
        assert_eq!(ROUNDS.load(Ordering::Relaxed), 1);
    }

    #[test]
    #[allow(clippy::float_arithmetic)]
    fn model_string_round_trip_preserves_predictions() {
        let library = LgbmLibrary::load_default().unwrap();
        let x: Vec<_> = (0..100).map(|value| value as f32).collect();
        let params = TrainParams {
            num_boost_round: 10,
            min_data_in_leaf: 2,
            num_threads: 1,
            ..TrainParams::default()
        };
        let (booster, summary) =
            Booster::train_with_library(&library, &x, &x, None, 1, &params).unwrap();
        let model = booster
            .save_model_to_string(summary.best_iteration)
            .unwrap();
        let (loaded, iterations) = Booster::load_from_string(&library, &model).unwrap();
        drop(library);
        assert_eq!(iterations, summary.best_iteration);
        assert!(!model.contains('\0'));
        let original = booster
            .predict_row_major_f32(&x, x.len(), 1, summary.best_iteration)
            .unwrap();
        drop(booster);
        let restored = loaded
            .predict_row_major_f32(&x, x.len(), 1, iterations)
            .unwrap();
        for (a, b) in original.into_iter().zip(restored) {
            assert!((a - b).abs() <= 1e-12);
        }
    }

    #[test]
    fn explicit_missing_library_returns_a_load_error() {
        let path = Path::new("/nonexistent/lib_lightgbm.so");
        let err = LgbmLibrary::load(Some(path)).unwrap_err();
        assert!(matches!(err, LgbmError::LibraryLoad(_)));
        assert!(err.to_string().contains(&path.display().to_string()));
    }

    #[test]
    fn explicit_standard_library_directory_loads_when_present() {
        if let Some(dir) = STANDARD_DIRS
            .iter()
            .map(Path::new)
            .find(|dir| dir.join(LIB_NAME).is_file())
        {
            LgbmLibrary::load(Some(dir)).unwrap();
        }
    }

    #[test]
    fn deterministic_training_is_bit_exact_across_threads_and_shared_arc_dataset() {
        let library = LgbmLibrary::load_default().unwrap();
        let nrow = 600usize;
        let ncol = 8usize;
        let mut x = Vec::with_capacity(nrow * ncol);
        let mut y = Vec::with_capacity(nrow);
        for r in 0..nrow {
            let mut acc = 0.0_f32;
            for c in 0..ncol {
                let v = (((r * 37 + c * 17) % 97) as f32 - 48.0) / 17.0;
                x.push(v);
                acc += v * (c as f32 + 1.0) * 0.05;
            }
            y.push(acc + ((r % 11) as f32 - 5.0) * 0.02);
        }
        let train_rows = 450usize;
        let valid_rows = nrow - train_rows;
        let (train_x, valid_x) = x.split_at(train_rows * ncol);
        let (train_y, valid_y) = y.split_at(train_rows);

        let base_params = TrainParams {
            num_boost_round: 20,
            early_stopping_rounds: 0,
            learning_rate: 0.05,
            num_leaves: 7,
            max_depth: 4,
            min_data_in_leaf: 5,
            feature_fraction: 0.8,
            bagging_fraction: 0.8,
            bagging_freq: 1,
            seed: 42,
            num_threads: 1,
            ..TrainParams::default()
        };

        let train_ds = Dataset::build_with_library(
            &library,
            train_x,
            train_y,
            None,
            None,
            ncol,
            &base_params,
            None,
        )
        .unwrap();
        let valid_ds = Dataset::build_with_library(
            &library,
            valid_x,
            valid_y,
            None,
            None,
            ncol,
            &base_params,
            Some(&train_ds),
        )
        .unwrap();

        let ref_pred = |seed: i32, threads: i32| -> Vec<u64> {
            let mut p = base_params.clone();
            p.seed = seed;
            p.num_threads = threads;
            let (b, s) = Booster::train_on_datasets(
                Arc::clone(&train_ds),
                Some(Arc::clone(&valid_ds)),
                &p,
                || false,
            )
            .unwrap();
            b.predict_row_major_f32_with_threads(
                valid_x,
                valid_rows,
                ncol,
                s.best_iteration,
                Some(1),
            )
            .unwrap()
            .into_iter()
            .map(f64::to_bits)
            .collect()
        };

        let baseline = ref_pred(42, 1);
        for thr in [2, 4] {
            assert_eq!(
                ref_pred(42, thr),
                baseline,
                "num_threads={thr} diverged from single-threaded baseline"
            );
        }

        let seeds = [42_i32, 1024, 2025];
        let serial: Vec<Vec<u64>> = seeds.iter().map(|&s| ref_pred(s, 1)).collect();
        let parallel: Vec<Vec<u64>> = std::thread::scope(|scope| {
            let handles: Vec<_> = seeds
                .iter()
                .map(|&seed| {
                    let tr = Arc::clone(&train_ds);
                    let va = Arc::clone(&valid_ds);
                    let mut p = base_params.clone();
                    p.seed = seed;
                    p.num_threads = 2;
                    scope.spawn(move || {
                        let (b, s) =
                            Booster::train_on_datasets(tr, Some(va), &p, || false).unwrap();
                        b.predict_row_major_f32_with_threads(
                            valid_x,
                            valid_rows,
                            ncol,
                            s.best_iteration,
                            Some(1),
                        )
                        .unwrap()
                        .into_iter()
                        .map(f64::to_bits)
                        .collect::<Vec<u64>>()
                    })
                })
                .collect();
            handles.into_iter().map(|h| h.join().unwrap()).collect()
        });
        assert_eq!(parallel, serial);
    }
}
