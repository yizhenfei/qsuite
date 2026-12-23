pub const EMBEDDED_STRATEGY_SDK_FILES: &[(&str, &str)] = &[
    (
        "Cargo.toml",
        "[package]\nname = \"qsuite-strategy-sdk\"\nversion = \"0.1.0\"\nedition = \"2024\"\n\n[features]\nembed-sources = []\n\n[dependencies]\nqsuite-strategy-sdk-macros = { path = \"macros\" }\n",
    ),
    (
        "macros/Cargo.toml",
        "[package]\nname = \"qsuite-strategy-sdk-macros\"\nversion = \"0.1.0\"\nedition = \"2024\"\n\n[lib]\nproc-macro = true\n",
    ),
    (
        "macros/src/lib.rs",
        include_str!("../../qsuite-strategy-sdk-macros/src/lib.rs"),
    ),
    ("src/lib.rs", include_str!("lib.rs")),
    ("src/mock.rs", include_str!("mock.rs")),
    ("src/stats.rs", include_str!("stats.rs")),
    ("src/tests.rs", include_str!("tests.rs")),
    ("src/types.rs", include_str!("types.rs")),
    ("src/context.rs", include_str!("context.rs")),
    ("src/portfolio.rs", include_str!("portfolio.rs")),
    (
        "src/portfolio/filter.rs",
        include_str!("portfolio/filter.rs"),
    ),
    (
        "src/portfolio/allocate.rs",
        include_str!("portfolio/allocate.rs"),
    ),
    (
        "src/portfolio/attribution.rs",
        include_str!("portfolio/attribution.rs"),
    ),
    ("src/ffi.rs", include_str!("ffi.rs")),
];

#[cfg(test)]
mod tests {
    use super::EMBEDDED_STRATEGY_SDK_FILES;

    #[test]
    fn embedded_sdk_excludes_embed_sources() {
        assert!(
            !EMBEDDED_STRATEGY_SDK_FILES
                .iter()
                .any(|(path, _)| *path == "src/embed.rs")
        );
        let manifest = EMBEDDED_STRATEGY_SDK_FILES
            .iter()
            .find(|(path, _)| *path == "Cargo.toml")
            .map(|(_, content)| *content)
            .expect("embedded Cargo.toml");
        assert!(manifest.contains("[features]\nembed-sources = []\n"));
        assert!(!manifest.contains("default ="));
        assert!(
            EMBEDDED_STRATEGY_SDK_FILES
                .iter()
                .all(|(_, content)| !content.is_empty())
        );
    }
}
