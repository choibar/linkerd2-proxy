//! Links the transport archives, which meson builds in the DPUMesh repository
//! (`ninja -C src/transport/build`), and the DOCA libraries they use.

use std::path::Path;

const BUILD_DIR: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../../src/transport/build");

const ARCHIVES: [&str; 3] = [
    "libdmesh_dpu.a",
    "peer/libdmesh_peer.a",
    "device/dpa_kernel.a",
];

const LIBRARIES: [&str; 10] = [
    "doca-common",
    "doca-comch",
    "doca-dpa",
    "libflexio",
    "doca-rdma",
    "doca-verbs",
    "libibverbs",
    "librdmacm",
    "libssl",
    "libcrypto",
];

fn main() {
    for archive in ARCHIVES {
        let path = Path::new(BUILD_DIR).join(archive);
        assert!(
            path.exists(),
            "{} is missing: run `ninja -C src/transport/build` in the DPUMesh repository",
            path.display()
        );
        println!("cargo:rerun-if-changed={}", path.display());
        let (directory, name) = (path.parent().unwrap(), path.file_name().unwrap());
        println!("cargo:rustc-link-search=native={}", directory.display());
        // Left out of the rlib (-bundle), as meson's archives are thin: they refer
        // to the object files. Linked whole, as they refer to each other and the
        // DPA kernels register themselves.
        println!(
            "cargo:rustc-link-lib=static:-bundle,+whole-archive,+verbatim={}",
            name.to_str().unwrap()
        );
    }
    // After the archives, whose references keep them from being dropped.
    for library in LIBRARIES {
        pkg_config::probe_library(library)
            .unwrap_or_else(|error| panic!("pkg-config does not find {library}: {error}"));
    }
}
