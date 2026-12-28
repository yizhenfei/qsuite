use std::ffi::{c_char, c_double, c_int, c_void};

use std::path::Path;

use super::runtime;
use std::sync::Arc;

pub(crate) type DatasetHandle = *mut c_void;
pub(crate) type BoosterHandle = *mut c_void;

pub(crate) const C_API_DTYPE_FLOAT32: c_int = 0;
pub(crate) const C_API_DTYPE_INT32: c_int = 2;
pub(crate) const C_API_PREDICT_NORMAL: c_int = 0;
pub(crate) const C_API_FEATURE_IMPORTANCE_SPLIT: c_int = 0;
pub(crate) const C_API_FEATURE_IMPORTANCE_GAIN: c_int = 1;

#[derive(Debug)]
pub(crate) struct RawApi {
    pub(crate) get_last_error: unsafe extern "C" fn() -> *const c_char,
    pub(crate) dataset_create_from_mat: unsafe extern "C" fn(
        data: *const c_void,
        data_type: c_int,
        nrow: i32,
        ncol: i32,
        is_row_major: c_int,
        parameters: *const c_char,
        reference: DatasetHandle,
        out: *mut DatasetHandle,
    ) -> c_int,
    pub(crate) dataset_set_field: unsafe extern "C" fn(
        handle: DatasetHandle,
        field_name: *const c_char,
        field_data: *const c_void,
        num_element: c_int,
        data_type: c_int,
    ) -> c_int,
    pub(crate) dataset_get_num_data:
        unsafe extern "C" fn(handle: DatasetHandle, out: *mut c_int) -> c_int,
    pub(crate) dataset_get_num_feature:
        unsafe extern "C" fn(handle: DatasetHandle, out: *mut c_int) -> c_int,
    pub(crate) dataset_free: unsafe extern "C" fn(handle: DatasetHandle) -> c_int,
    pub(crate) booster_create: unsafe extern "C" fn(
        train_data: DatasetHandle,
        parameters: *const c_char,
        out: *mut BoosterHandle,
    ) -> c_int,
    pub(crate) booster_add_valid_data:
        unsafe extern "C" fn(handle: BoosterHandle, valid_data: DatasetHandle) -> c_int,
    pub(crate) booster_update_one_iter:
        unsafe extern "C" fn(handle: BoosterHandle, is_finished: *mut c_int) -> c_int,
    pub(crate) booster_get_eval_counts:
        unsafe extern "C" fn(handle: BoosterHandle, out_len: *mut c_int) -> c_int,
    pub(crate) booster_get_eval: unsafe extern "C" fn(
        handle: BoosterHandle,
        data_idx: c_int,
        out_len: *mut c_int,
        out_results: *mut c_double,
    ) -> c_int,
    pub(crate) booster_predict_for_mat: unsafe extern "C" fn(
        handle: BoosterHandle,
        data: *const c_void,
        data_type: c_int,
        nrow: i32,
        ncol: i32,
        is_row_major: c_int,
        predict_type: c_int,
        start_iteration: c_int,
        num_iteration: c_int,
        parameter: *const c_char,
        out_len: *mut i64,
        out_result: *mut c_double,
    ) -> c_int,
    pub(crate) booster_feature_importance: unsafe extern "C" fn(
        handle: BoosterHandle,
        num_iteration: c_int,
        importance_type: c_int,
        out_results: *mut c_double,
    ) -> c_int,
    pub(crate) booster_get_num_feature:
        unsafe extern "C" fn(handle: BoosterHandle, out_len: *mut c_int) -> c_int,
    pub(crate) booster_save_model_to_string: unsafe extern "C" fn(
        handle: BoosterHandle,
        start_iteration: c_int,
        num_iteration: c_int,
        feature_importance_type: c_int,
        buffer_len: i64,
        out_len: *mut i64,
        out_str: *mut c_char,
    ) -> c_int,
    pub(crate) booster_load_model_from_string: unsafe extern "C" fn(
        model_str: *const c_char,
        out_num_iterations: *mut c_int,
        out: *mut BoosterHandle,
    ) -> c_int,
    pub(crate) booster_get_num_classes:
        unsafe extern "C" fn(handle: BoosterHandle, out: *mut c_int) -> c_int,
    pub(crate) booster_free: unsafe extern "C" fn(handle: BoosterHandle) -> c_int,
    pub(crate) images: Arc<runtime::Images>,
}

impl RawApi {
    pub(crate) fn load(path: &Path) -> Result<Self, Box<dyn std::error::Error>> {
        unsafe {
            let images = runtime::open(path)?;
            let lib = &images.lib;
            Ok(Self {
                get_last_error: *lib.get(b"LGBM_GetLastError\0")?,
                dataset_create_from_mat: *lib.get(b"LGBM_DatasetCreateFromMat\0")?,
                dataset_set_field: *lib.get(b"LGBM_DatasetSetField\0")?,
                dataset_get_num_data: *lib.get(b"LGBM_DatasetGetNumData\0")?,
                dataset_get_num_feature: *lib.get(b"LGBM_DatasetGetNumFeature\0")?,
                dataset_free: *lib.get(b"LGBM_DatasetFree\0")?,
                booster_create: *lib.get(b"LGBM_BoosterCreate\0")?,
                booster_add_valid_data: *lib.get(b"LGBM_BoosterAddValidData\0")?,
                booster_update_one_iter: *lib.get(b"LGBM_BoosterUpdateOneIter\0")?,
                booster_get_eval_counts: *lib.get(b"LGBM_BoosterGetEvalCounts\0")?,
                booster_get_eval: *lib.get(b"LGBM_BoosterGetEval\0")?,
                booster_predict_for_mat: *lib.get(b"LGBM_BoosterPredictForMat\0")?,
                booster_feature_importance: *lib.get(b"LGBM_BoosterFeatureImportance\0")?,
                booster_get_num_feature: *lib.get(b"LGBM_BoosterGetNumFeature\0")?,
                booster_save_model_to_string: *lib.get(b"LGBM_BoosterSaveModelToString\0")?,
                booster_load_model_from_string: *lib.get(b"LGBM_BoosterLoadModelFromString\0")?,
                booster_get_num_classes: *lib.get(b"LGBM_BoosterGetNumClasses\0")?,
                booster_free: *lib.get(b"LGBM_BoosterFree\0")?,
                images,
            })
        }
    }
}
