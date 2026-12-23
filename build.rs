use std::path::PathBuf;
use std::process::Command;

fn main() {
    println!("cargo:rerun-if-changed=csrc/rdma_shim.h");
    println!("cargo:rerun-if-changed=csrc/rdma_shim.c");
    println!("cargo:rerun-if-changed=build.rs");

    let mut build = cc::Build::new();
    build
        .file("csrc/rdma_shim.c")
        .include("csrc")
        .opt_level(3)
        .warnings(true)
        .extra_warnings(true);

    let target_os = std::env::var("CARGO_CFG_TARGET_OS").unwrap_or_default();
    let mut has_verbs = false;

    if target_os == "macos" {
        if let Some(sdk) = find_macos_sdk() {
            let verbs_h = sdk.join("usr/include/infiniband/verbs.h");
            if verbs_h.is_file() {
                has_verbs = true;
            }
            build.flag("-isysroot").flag(sdk.to_str().unwrap());
        } else if PathBuf::from("/usr/include/infiniband/verbs.h").is_file() {
            has_verbs = true;
        }
    }

    if has_verbs {
        build.define("TBCP_HAS_VERBS_H", "1");
    } else {
        println!(
            "cargo:warning=infiniband/verbs.h not found in SDK; building tbcp without native RDMA transport (TCP fallback only)"
        );
        build.define("TBCP_HAS_VERBS_H", "0");
    }

    build.compile("tbcp_rdma_shim");
}

fn find_macos_sdk() -> Option<PathBuf> {
    if let Ok(sdkroot) = std::env::var("SDKROOT") {
        let p = PathBuf::from(sdkroot);
        if p.join("usr/include/infiniband/verbs.h").is_file() {
            return Some(p);
        }
    }
    let out = Command::new("xcrun")
        .args(["--show-sdk-path"])
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    let s = String::from_utf8_lossy(&out.stdout).trim().to_string();
    if s.is_empty() {
        None
    } else {
        Some(PathBuf::from(s))
    }
}
