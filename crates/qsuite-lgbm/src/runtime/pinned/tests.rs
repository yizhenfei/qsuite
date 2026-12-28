use super::*;

fn runtime_path(images: &Images) -> std::path::PathBuf {
    let fd = images._pinned.files[1].as_raw_fd();
    std::fs::read_link(format!("/proc/self/fd/{fd}")).unwrap()
}

#[test]
fn reject_unresolved_names_wrong_provider_and_unknown_mapping() {
    let images = crate::LgbmLibrary::load_default().unwrap().0.images.clone();
    let lib = &images.lib;
    let maps = std::fs::read_to_string("/proc/self/maps").unwrap();
    let this = UnixLibrary::this();
    let [lgbm, gomp] = &images._pinned.ids;
    for (source, id, name) in [
        (maps.as_str(), lgbm, "OMP_SET_NUM_THREADS_MISSING"),
        (maps.as_str(), gomp, "OMP_SET_NUM_THREADS"),
        (maps.as_str(), lgbm, "omp_set_num_threads"),
        ("", gomp, "omp_get_max_threads"),
    ] {
        let error = require(lib, &this, source, id, name)
            .unwrap_err()
            .to_string();
        assert!(error.contains(name), "{error}");
    }
    let error = verify(
        &File::open(runtime_path(&images)).unwrap(),
        "wrong runtime",
        &["bad"],
    )
    .unwrap_err();
    assert!(error.to_string().contains("unverified wrong runtime"));
}

#[test]
fn verified_pair_can_be_reopened_but_a_new_image_cannot_replace_it() {
    let a = crate::LgbmLibrary::load_default().unwrap().0.images.clone();
    let b = crate::LgbmLibrary::load_default().unwrap().0.images.clone();
    assert!(Arc::ptr_eq(&a, &b));
    let error = open(&runtime_path(&a)).unwrap_err();
    assert!(error.to_string().contains("identity changed"));
}
