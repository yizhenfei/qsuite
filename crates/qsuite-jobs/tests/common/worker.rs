use std::path::PathBuf;

pub fn binary() -> PathBuf {
    if let Some(path) = option_env!("CARGO_BIN_EXE_qworker") {
        return PathBuf::from(path);
    }
    let exe = std::env::current_exe().unwrap();
    exe.ancestors()
        .skip(1)
        .find(|p| p.ends_with("deps") || p.ends_with("build"))
        .and_then(|p| p.parent())
        .map(|p| p.join("qworker"))
        .filter(|p| p.is_file())
        .unwrap_or_else(|| panic!("missing sibling qworker for {}", exe.display()))
}
