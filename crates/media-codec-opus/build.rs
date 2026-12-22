//! Builds the pinned libopus 1.6.1 statically with the `cc` crate.
//!
//! Why `cc` and not the upstream CMake: CMake's `OPUS_OSCE` only defines
//! `ENABLE_OSCE`; the blind bandwidth extension (`ENABLE_OSCE_BWE`, needed for
//! `OPUS_SET_OSCE_BWE`) is only defined by the autotools build. `cc` also gives
//! deterministic cross-compilation for the iOS targets without a toolchain file.
//!
//! The configuration mirrors `./configure --enable-dred --enable-osce` (float
//! build, float API on; Deep PLC is implied by DRED/OSCE, exactly as in
//! `configure.ac` and `CMakeLists.txt`):
//!
//! * defines: `OPUS_BUILD VAR_ARRAYS HAVE_LRINT HAVE_LRINTF ENABLE_HARDENING
//!   DISABLE_DEBUG_FLOAT ENABLE_DEEP_PLC ENABLE_DRED ENABLE_OSCE ENABLE_OSCE_BWE
//!   PACKAGE_VERSION="<from package_version>"`
//! * sources: the upstream `*_sources.mk` lists (`OPUS_SOURCES`,
//!   `OPUS_SOURCES_FLOAT`, `CELT_SOURCES`, `SILK_SOURCES`, `SILK_SOURCES_FLOAT`,
//!   `DEEP_PLC_SOURCES`, `DRED_SOURCES`, `OSCE_SOURCES`; `LOSSGEN_SOURCES` is a
//!   training tool and excluded)
//! * aarch64 (macOS, iOS, iOS simulator): NEON intrinsics are presumed (every
//!   aarch64 CPU has Advanced SIMD): `CELT_SOURCES_ARM_NEON_INTR`,
//!   `SILK_SOURCES_ARM_NEON_INTR`, `DNN_SOURCES_NEON` with
//!   `OPUS_ARM_{MAY_HAVE,PRESUME}_{NEON,NEON_INTR}`. In addition the DNN dot
//!   product kernels (`DNN_SOURCES_DOTPROD`, built with `+dotprod`) are selected
//!   at run time (`OPUS_HAVE_RTCD` + `OPUS_ARM_MAY_HAVE_DOTPROD`; upstream
//!   detects `FEAT_DotProd` via sysctl on Apple platforms).
//! * other architectures: portable C (no intrinsics).
//!
//! The C code is always compiled at `-O3`, also in debug Rust builds, because
//! the neural models are unusably slow unoptimised.

use std::collections::HashMap;
use std::env;
use std::fs;
use std::path::{Path, PathBuf};

use sha2::{Digest, Sha256};

fn main() {
    let manifest_dir = PathBuf::from(env::var("CARGO_MANIFEST_DIR").expect("CARGO_MANIFEST_DIR"));
    let src = manifest_dir.join("../../third_party/opus-1.6.1");
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-changed={}", src.display());
    println!("cargo:rerun-if-env-changed=IPHONEOS_DEPLOYMENT_TARGET");
    println!("cargo:rerun-if-env-changed=MACOSX_DEPLOYMENT_TARGET");

    if !src.join("include/opus.h").is_file() || !src.join("dnn/dred_rdovae_dec_data.c").is_file() {
        panic!(
            "\n\nlibopus 1.6.1 sources not found at {}.\n\
             Run `tools/fetch-deps.sh` from the repository root to fetch and verify the pinned \
             third-party sources (see third_party/PINS.md).\n\n",
            src.display()
        );
    }
    let src = src.canonicalize().expect("canonicalize opus source dir");

    let version = read_package_version(&src);
    if version != "1.6.1" {
        panic!(
            "third_party/opus-1.6.1 reports version {version:?}, expected 1.6.1; re-run tools/fetch-deps.sh"
        );
    }

    let mut lists: HashMap<String, Vec<String>> = HashMap::new();
    for mk in [
        "opus_sources.mk",
        "celt_sources.mk",
        "silk_sources.mk",
        "lpcnet_sources.mk",
    ] {
        let path = src.join(mk);
        println!("cargo:rerun-if-changed={}", path.display());
        lists.extend(parse_mk(&fs::read_to_string(&path).expect("read .mk")));
    }
    let list = |name: &str| -> Vec<String> {
        lists
            .get(name)
            .cloned()
            .unwrap_or_else(|| panic!("source list {name} missing in libopus .mk files"))
    };

    let target_arch = env::var("CARGO_CFG_TARGET_ARCH").expect("CARGO_CFG_TARGET_ARCH");
    let aarch64 = target_arch == "aarch64";
    // Feature `neural` (default): Deep PLC, DRED and OSCE with their model data.
    let neural = env::var_os("CARGO_FEATURE_NEURAL").is_some();

    let mut sources: Vec<String> = Vec::new();
    for name in [
        "OPUS_SOURCES",
        "OPUS_SOURCES_FLOAT",
        "CELT_SOURCES",
        "SILK_SOURCES",
        "SILK_SOURCES_FLOAT",
    ] {
        sources.extend(list(name));
    }
    if neural {
        for name in ["DEEP_PLC_SOURCES", "DRED_SOURCES", "OSCE_SOURCES"] {
            sources.extend(list(name));
        }
    }
    if aarch64 {
        for name in [
            "CELT_SOURCES_ARM_RTCD",
            "SILK_SOURCES_ARM_RTCD",
            "CELT_SOURCES_ARM_NEON_INTR",
            "SILK_SOURCES_ARM_NEON_INTR",
        ] {
            sources.extend(list(name));
        }
        if neural {
            for name in ["DNN_SOURCES_ARM_RTCD", "DNN_SOURCES_NEON"] {
                sources.extend(list(name));
            }
        }
    }

    let mut base = cc::Build::new();
    base.include(src.join("include"))
        .include(&src)
        .include(src.join("celt"))
        .include(src.join("silk"))
        .include(src.join("silk/float"))
        .include(src.join("silk/fixed"))
        .include(src.join("dnn"))
        .define("OPUS_BUILD", None)
        .define("VAR_ARRAYS", None)
        .define("HAVE_LRINT", None)
        .define("HAVE_LRINTF", None)
        .define("ENABLE_HARDENING", None)
        .define("DISABLE_DEBUG_FLOAT", None)
        .define("PACKAGE_VERSION", Some(format!("\"{version}\"").as_str()))
        .opt_level(3)
        .warnings(false)
        .flag_if_supported("-fvisibility=hidden")
        .flag_if_supported("-fno-math-errno");
    if neural {
        base.define("ENABLE_DEEP_PLC", None)
            .define("ENABLE_DRED", None)
            .define("ENABLE_OSCE", None)
            .define("ENABLE_OSCE_BWE", None);
    }
    if aarch64 {
        base.define("OPUS_HAVE_RTCD", None)
            .define("OPUS_ARM_MAY_HAVE_NEON", None)
            .define("OPUS_ARM_MAY_HAVE_NEON_INTR", None)
            .define("OPUS_ARM_PRESUME_NEON", None)
            .define("OPUS_ARM_PRESUME_NEON_INTR", None);
        if neural {
            base.define("OPUS_ARM_MAY_HAVE_DOTPROD", None);
        }
    }

    let mut lib = base.clone();
    for f in &sources {
        lib.file(src.join(f));
    }
    if aarch64 && neural {
        // Dot-product kernels need the extension enabled for this file only;
        // they are only called after run-time detection reports FEAT_DotProd.
        let mut dotprod = base.clone();
        dotprod.flag("-march=armv8.2-a+dotprod");
        for f in list("DNN_SOURCES_DOTPROD") {
            dotprod.file(src.join(f));
        }
        for obj in dotprod.compile_intermediates() {
            lib.object(obj);
        }
    }
    lib.compile("opus");

    // Model identity: SHA-256 over the compiled DRED model data and the
    // constants that define its bitstream. Sender and receiver must agree on
    // this for DRED to decode meaningfully.
    let dred_model_files = [
        "dnn/dred_rdovae_enc_data.c",
        "dnn/dred_rdovae_enc_data.h",
        "dnn/dred_rdovae_dec_data.c",
        "dnn/dred_rdovae_dec_data.h",
        "dnn/dred_rdovae_stats_data.c",
        "dnn/dred_rdovae_stats_data.h",
        "dnn/dred_rdovae_constants.h",
        "dnn/dred_config.h",
    ];
    let all_model_files = [
        "dnn/dred_rdovae_enc_data.c",
        "dnn/dred_rdovae_dec_data.c",
        "dnn/dred_rdovae_stats_data.c",
        "dnn/plc_data.c",
        "dnn/fargan_data.c",
        "dnn/pitchdnn_data.c",
        "dnn/lace_data.c",
        "dnn/nolace_data.c",
        "dnn/bbwenet_data.c",
    ];
    let out_dir = PathBuf::from(env::var("OUT_DIR").expect("OUT_DIR"));
    let dred_hash = hash_files(&src, &dred_model_files);
    let all_hash = hash_files(&src, &all_model_files);
    let dred_exp_version = read_define(&src.join("dnn/dred_config.h"), "DRED_EXPERIMENTAL_VERSION");
    fs::write(
        out_dir.join("build_info.rs"),
        format!(
            "/// libopus version compiled in (from `package_version`).\n\
             pub const BUILD_OPUS_VERSION: &str = {version:?};\n\
             /// SHA-256 over the DRED model data and bitstream constants.\n\
             pub const BUILD_DRED_MODEL_SHA256: &str = {dred_hash:?};\n\
             /// SHA-256 over every compiled neural model data file.\n\
             pub const BUILD_ALL_MODELS_SHA256: &str = {all_hash:?};\n\
             /// `DRED_EXPERIMENTAL_VERSION` from `dnn/dred_config.h`.\n\
             pub const BUILD_DRED_EXPERIMENTAL_VERSION: u32 = {dred_exp_version};\n\
             /// Whether NEON intrinsics were compiled in.\n\
             pub const BUILD_NEON: bool = {aarch64};\n\
             /// Whether Deep PLC, DRED and OSCE (feature `neural`) were compiled in.\n\
             pub const BUILD_NEURAL: bool = {neural};\n"
        ),
    )
    .expect("write build_info.rs");
}

fn read_package_version(src: &Path) -> String {
    let text = fs::read_to_string(src.join("package_version")).expect("read package_version");
    text.lines()
        .find_map(|l| l.trim().strip_prefix("PACKAGE_VERSION="))
        .map(|v| v.trim_matches('"').to_string())
        .expect("PACKAGE_VERSION in package_version")
}

fn read_define(path: &Path, name: &str) -> u32 {
    let text = fs::read_to_string(path).expect("read header");
    text.lines()
        .find_map(|l| {
            let mut it = l.split_whitespace();
            (it.next() == Some("#define") && it.next() == Some(name))
                .then(|| it.next())
                .flatten()
        })
        .and_then(|v| v.parse().ok())
        .unwrap_or_else(|| panic!("#define {name} not found in {}", path.display()))
}

/// Parses `NAME = \ file \ file` assignments from the upstream .mk lists.
fn parse_mk(text: &str) -> HashMap<String, Vec<String>> {
    let joined = text.replace("\\\n", " ");
    let mut out = HashMap::new();
    for line in joined.lines() {
        if let Some((name, rest)) = line.split_once('=') {
            let name = name.trim();
            if name.is_empty() || name.contains(char::is_whitespace) {
                continue;
            }
            let files = rest.split_whitespace().map(str::to_string).collect();
            out.insert(name.to_string(), files);
        }
    }
    out
}

fn hash_files(src: &Path, files: &[&str]) -> String {
    let mut h = Sha256::new();
    for f in files {
        let data = fs::read(src.join(f)).unwrap_or_else(|e| panic!("read {f}: {e}"));
        h.update(f.as_bytes());
        h.update((data.len() as u64).to_le_bytes());
        h.update(&data);
    }
    h.finalize().iter().map(|b| format!("{b:02x}")).collect()
}
