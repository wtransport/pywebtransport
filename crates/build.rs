//! Build integration.

use std::env;
use std::error;
use std::io::{self, ErrorKind};
use std::path::PathBuf;

use bindgen::Builder;
use cc::Build;

fn main() -> Result<(), Box<dyn error::Error>> {
    let manifest_directory = PathBuf::from(env::var("CARGO_MANIFEST_DIR")?);
    let vendor_directory = manifest_directory.join("vendor");
    let lsqpack_directory = vendor_directory.join("ls-qpack");
    let wincompat_directory = lsqpack_directory.join("wincompat");
    let xxhash_directory = vendor_directory.join("xxhash");

    let lsqpack_c = lsqpack_directory.join("lsqpack.c");
    let lsqpack_h = lsqpack_directory.join("lsqpack.h");
    let lsxpack_header_h = lsqpack_directory.join("lsxpack_header.h");

    let is_windows = env::var("CARGO_CFG_TARGET_OS").as_deref() == Ok("windows");

    let mut build = Build::new();
    build
        .file(&lsqpack_c)
        .include(&lsqpack_directory)
        .include(&xxhash_directory)
        .define("XXH_INLINE_ALL", None)
        .warnings(false);

    if is_windows {
        build.include(&wincompat_directory);
    }

    build.compile("lsqpack");

    println!("cargo:rerun-if-changed={}", vendor_directory.display());

    let mut builder = Builder::default();

    for header in [&lsqpack_h, &lsxpack_header_h] {
        builder = builder.header(header.to_str().ok_or_else(|| {
            io::Error::new(
                ErrorKind::InvalidData,
                format!(
                    "build_path convert failed actual={} expected=utf8",
                    header.display()
                ),
            )
        })?);
    }

    if is_windows {
        builder = builder.clang_arg(format!("-I{}", wincompat_directory.display()));
    }

    let bindings = builder
        .allowlist_function("lsqpack_.*")
        .allowlist_type("lsqpack_.*")
        .allowlist_function("lsxpack_.*")
        .allowlist_type("lsxpack_.*")
        .allowlist_var("LSQPACK_.*")
        .rustified_enum("lsqpack_read_header_status")
        .rustified_enum("lsqpack_enc_status")
        .use_core()
        .parse_callbacks(Box::new(bindgen::CargoCallbacks::new()))
        .generate()?;

    let out_path = PathBuf::from(env::var("OUT_DIR")?);
    bindings.write_to_file(out_path.join("bindings.rs"))?;

    Ok(())
}
