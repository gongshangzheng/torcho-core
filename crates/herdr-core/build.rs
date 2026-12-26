#[path = "src/guidance.rs"]
mod guidance;

fn main() {
    embed_design_principles();
    for source in guidance::default_guidance_sources() {
        println!("cargo:rerun-if-changed={}", source.cargo_input);
    }
    for measurement in guidance::default_guidance_measurements(guidance::DEFAULT_GUIDANCE_WORD_BUDGET) {
        if measurement.exceeds_budget() {
            println!("cargo:warning={}", measurement.warning_message());
        }
    }
    println!("cargo:rerun-if-changed=../../distribution/macos-Info.plist");
    if std::env::var("CARGO_CFG_TARGET_OS").as_deref() != Ok("macos") {
        return;
    }
    let plist = include_str!("../../distribution/macos-Info.plist")
        .replace("@VERSION@", &std::env::var("CARGO_PKG_VERSION").unwrap());
    let path = std::path::PathBuf::from(std::env::var_os("OUT_DIR").unwrap()).join("Info.plist");
    std::fs::write(&path, plist).unwrap();
    // Separate arguments preserve paths containing spaces.
    for arg in ["-sectcreate", "__TEXT", "__info_plist"] {
        println!("cargo:rustc-link-arg-bin=herdr-core=-Wl,{arg}");
    }
    println!("cargo:rustc-link-arg-bin=herdr-core={}", path.display());
}

/// The contract version this core answers for. The document carries no version of its own.
const SCHEMA_VERSION: u32 = 1;
const DESIGN_PRINCIPLES: &str = "../../docs/design-principles.org";

fn embed_design_principles() {
    use sha2::Digest;
    println!("cargo:rerun-if-changed={DESIGN_PRINCIPLES}");
    let bytes = std::fs::read(DESIGN_PRINCIPLES).unwrap_or_else(|e| panic!("cannot read {DESIGN_PRINCIPLES}: {e}"));
    std::str::from_utf8(&bytes).unwrap_or_else(|e| panic!("{DESIGN_PRINCIPLES} is not valid UTF-8: {e}"));
    let out = std::path::PathBuf::from(std::env::var_os("OUT_DIR").unwrap());
    std::fs::write(out.join("design_principles.org"), &bytes).unwrap();
    let hex: String = sha2::Sha256::digest(&bytes).iter().map(|byte| format!("{byte:02x}")).collect();
    let source =
        format!("pub const SCHEMA_VERSION: u32 = {SCHEMA_VERSION};\npub const CONTENT_SHA256: &str = \"{hex}\";\n");
    std::fs::write(out.join("design_principles.rs"), source).unwrap();
}
