mod ffi;

use std::ffi::{CStr, CString, c_int, c_void};
use std::fmt;
use std::path::Path;
use std::ptr::{self, NonNull};
use std::str::FromStr;
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum LgbmError {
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
    "/opt/homebrew/opt/lightgbm/lib",
    "/opt/homebrew/lib",
    "/usr/local/opt/lightgbm/lib",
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

        let mut failures = Vec::new();
        let candidates = std::iter::once(Path::new(LIB_NAME).to_path_buf()).chain(
            STANDARD_DIRS
                .iter()
                .map(|dir| Path::new(dir).join(LIB_NAME))
                .filter(|path| path.is_file()),
        );
        for candidate in candidates {
            match ffi::RawApi::load(&candidate) {
                Ok(api) => return Ok(Self(Arc::new(api))),
                Err(err) => failures.push(format!("{}: {err}", candidate.display())),
            }
        }
        Err(LgbmError::LibraryLoad(format!(
            "{}. On macOS run `brew install lightgbm`. On Linux install the LightGBM shared library \
             or build it from source. You can set `[lightgbm] library_path` in the QSuite config file.",
            failures.join("; ")
        )))
    }

    pub fn load_default() -> Result<Self, LgbmError> {
        Self::load(None)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Objective {
    Regression,
    Huber,
}

impl fmt::Display for Objective {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Regression => "regression",
            Self::Huber => "huber",
        })
    }
}

impl FromStr for Objective {
    type Err = LgbmError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "regression" => Ok(Self::Regression),
            "huber" => Ok(Self::Huber),
            _ => Err(LgbmError::InvalidInput(format!(
                "unknown objective {value:?}"
            ))),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ImportanceType {
    Split,
    Gain,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TrainParams {
    pub objective: Objective,
    pub num_boost_round: usize,
    pub early_stopping_rounds: usize,
    pub learning_rate: f64,
    pub num_leaves: i32,
    pub max_depth: i32,
    pub min_data_in_leaf: i32,
    pub feature_fraction: f64,
    pub bagging_fraction: f64,
    pub bagging_freq: i32,
    pub lambda_l1: f64,
    pub lambda_l2: f64,
    pub seed: i32,
    pub num_threads: i32,
}

impl Default for TrainParams {
    fn default() -> Self {
        Self {
            objective: Objective::Regression,
            num_boost_round: 100,
            early_stopping_rounds: 30,
            learning_rate: 0.05,
            num_leaves: 15,
            max_depth: 5,
            min_data_in_leaf: 50,
            feature_fraction: 0.8,
            bagging_fraction: 0.8,
            bagging_freq: 1,
            lambda_l1: 0.0,
            lambda_l2: 1.0,
            seed: 42,
            num_threads: 0,
        }
    }
}

impl TrainParams {
    pub fn validate(&self) -> Result<(), LgbmError> {
        checked_int(self.num_boost_round, "num_boost_round")?;
        let checks = [
            (self.num_boost_round > 0, "num_boost_round must be positive"),
            (
                self.learning_rate.is_finite() && self.learning_rate > 0.0,
                "learning_rate must be positive and finite",
            ),
            (
                (2..=131_072).contains(&self.num_leaves),
                "num_leaves must be in 2..=131072",
            ),
            (
                self.max_depth == -1 || self.max_depth > 0,
                "max_depth must be -1 or positive",
            ),
            (
                self.min_data_in_leaf > 0,
                "min_data_in_leaf must be positive",
            ),
            (
                self.feature_fraction > 0.0 && self.feature_fraction <= 1.0,
                "feature_fraction must be in (0, 1]",
            ),
            (
                self.bagging_fraction > 0.0 && self.bagging_fraction <= 1.0,
                "bagging_fraction must be in (0, 1]",
            ),
            (self.bagging_freq >= 0, "bagging_freq must be nonnegative"),
            (
                self.lambda_l1.is_finite() && self.lambda_l1 >= 0.0,
                "lambda_l1 must be finite and nonnegative",
            ),
            (
                self.lambda_l2.is_finite() && self.lambda_l2 >= 0.0,
                "lambda_l2 must be finite and nonnegative",
            ),
            (self.num_threads >= 0, "num_threads must be nonnegative"),
        ];
        for (valid, message) in checks {
            if !valid {
                return Err(LgbmError::InvalidInput(message.into()));
            }
        }
        Ok(())
    }

    pub fn to_param_string(&self) -> String {
        let metric = match self.objective {
            Objective::Regression => "l2",
            Objective::Huber => "huber",
        };
        format!(
            "objective={} metric={metric} num_iterations={} learning_rate={} num_leaves={} \
             max_depth={} min_data_in_leaf={} feature_fraction={} bagging_fraction={} \
             bagging_freq={} lambda_l1={} lambda_l2={} seed={} num_threads={} \
             verbose=-1 force_col_wise=true deterministic=true",
            self.objective,
            self.num_boost_round,
            self.learning_rate,
            self.num_leaves,
            self.max_depth,
            self.min_data_in_leaf,
            self.feature_fraction,
            self.bagging_fraction,
            self.bagging_freq,
            self.lambda_l1,
            self.lambda_l2,
            self.seed,
            self.num_threads,
        )
    }

    fn native_params(&self) -> Result<CString, LgbmError> {
        self.validate()?;
        CString::new(self.to_param_string())
            .map_err(|_| LgbmError::InvalidInput("parameters contain a NUL byte".into()))
    }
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
    api: Arc<ffi::RawApi>,
}

impl Dataset {
    pub fn from_row_major_f32(
        data: &[f32],
        nrow: usize,
        ncol: usize,
        params: &TrainParams,
        reference: Option<&Self>,
    ) -> Result<Self, LgbmError> {
        if let Some(reference) = reference {
            return Self::from_matrix(&reference.api, data, nrow, ncol, params, Some(reference));
        }
        let library = LgbmLibrary::load_default()?;
        Self::from_matrix(&library.0, data, nrow, ncol, params, None)
    }

    fn from_matrix(
        api: &Arc<ffi::RawApi>,
        data: &[f32],
        nrow: usize,
        ncol: usize,
        params: &TrainParams,
        reference: Option<&Self>,
    ) -> Result<Self, LgbmError> {
        let (nrow, native_ncol) = matrix_shape(data, nrow, ncol)?;
        if let Some(reference) = reference
            && reference.num_feature()? != ncol
        {
            return Err(LgbmError::InvalidInput(
                "reference feature count differs from the matrix".into(),
            ));
        }
        let params = params.native_params()?;
        let reference = reference.map_or(ptr::null_mut(), |dataset| dataset.handle.as_ptr());
        let mut handle = ptr::null_mut();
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
        })?;
        let handle = NonNull::new(handle)
            .ok_or_else(|| LgbmError::Native("dataset handle is null".into()))?;
        Ok(Self {
            handle,
            api: Arc::clone(api),
        })
    }

    pub fn set_label_f32(&mut self, labels: &[f32]) -> Result<(), LgbmError> {
        if labels.len() != self.num_data()? || labels.iter().any(|label| !label.is_finite()) {
            return Err(LgbmError::InvalidInput(
                "labels must contain one finite value per row".into(),
            ));
        }
        let len = checked_int(labels.len(), "label count")?;
        check_native(&self.api, unsafe {
            (self.api.dataset_set_field)(
                self.handle.as_ptr(),
                c"label".as_ptr(),
                labels.as_ptr().cast(),
                len,
                ffi::C_API_DTYPE_FLOAT32,
            )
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
    api: Arc<ffi::RawApi>,
    _train_ds: Option<Dataset>,
    valid_ds: Option<Dataset>,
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
        let api = &library.0;
        let native_params = params.native_params()?;
        let mut train_ds = Dataset::from_matrix(api, train_x, train_y.len(), ncol, params, None)?;
        train_ds.set_label_f32(train_y)?;
        let valid_ds = valid
            .map(|(x, y)| {
                let mut dataset =
                    Dataset::from_matrix(api, x, y.len(), ncol, params, Some(&train_ds))?;
                dataset.set_label_f32(y)?;
                Ok::<_, LgbmError>(dataset)
            })
            .transpose()?;

        let mut handle = ptr::null_mut();
        check_native(api, unsafe {
            (api.booster_create)(
                train_ds.handle.as_ptr(),
                native_params.as_ptr(),
                &mut handle,
            )
        })?;
        let handle = NonNull::new(handle)
            .ok_or_else(|| LgbmError::Native("booster handle is null".into()))?;
        let mut booster = Self {
            handle,
            api: Arc::clone(api),
            _train_ds: Some(train_ds),
            valid_ds,
        };
        if let Some(dataset) = &booster.valid_ds {
            check_native(&booster.api, unsafe {
                (booster.api.booster_add_valid_data)(
                    booster.handle.as_ptr(),
                    dataset.handle.as_ptr(),
                )
            })?;
        }

        let mut summary = TrainSummary {
            iterations_run: 0,
            best_iteration: 0,
            best_valid_loss: None,
        };
        for iteration in 1..=params.num_boost_round {
            let finished = booster.update_one_iter()?;
            summary.iterations_run = iteration;
            if booster.valid_ds.is_some() {
                let loss = booster.get_eval(1)?;
                if summary.best_valid_loss.is_none_or(|best| loss < best) {
                    summary.best_valid_loss = Some(loss);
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
        Ok((booster, summary))
    }

    pub fn save_model_to_string(&self, num_iteration: usize) -> Result<String, LgbmError> {
        let num_iteration = checked_int(num_iteration, "num_iteration")?;
        let mut buffer = vec![0_u8; 64 * 1024];
        loop {
            let mut out_len = 0;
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
            })?;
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
        let model = CString::new(model_str)
            .map_err(|_| LgbmError::InvalidInput("model contains a NUL byte".into()))?;
        let api = &library.0;
        let mut handle = ptr::null_mut();
        let mut num_iterations = 0;
        check_native(api, unsafe {
            (api.booster_load_model_from_string)(model.as_ptr(), &mut num_iterations, &mut handle)
        })?;
        let handle = NonNull::new(handle)
            .ok_or_else(|| LgbmError::Native("booster handle is null".into()))?;
        let booster = Self {
            handle,
            api: Arc::clone(api),
            _train_ds: None,
            valid_ds: None,
        };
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
        let mut predictions = vec![0.0; nrow];
        let mut out_len = 0;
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
                c"".as_ptr(),
                &mut out_len,
                predictions.as_mut_ptr(),
            )
        })?;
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
}
