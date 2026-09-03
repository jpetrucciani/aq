{ pkgs ? import
    (fetchTarball {
      # nixup: pin=jpetrucciani/nix;
      name = "jpetrucciani-2026-09-02";
      url = "https://github.com/jpetrucciani/nix/archive/c073f6d6ac29dd202922c1bb2a30c3e98d1a4651.tar.gz";
      sha256 = "1x56bqny3piffivylgqjd5hdgbmcmqmg06l9pi8nfnnynzprb8zr";
    })
    { overlays = [ rustOverlay ]; }
, rustOverlay ? import
    (fetchTarball {
      name = "oxalica-2026-08-13";
      url = "https://github.com/oxalica/rust-overlay/archive/892c035d7c2ff75acd5da10424a47ab454e1f3dc.tar.gz";
      sha256 = "12c31q5mi3391yfjma808nhy6sliynyf68wviqch5ni0fv86m618";
    })
}:
let
  name = "aq";
  muslTarget = "x86_64-unknown-linux-musl";

  rust = pkgs.rust-bin.selectLatestNightlyWith (toolchain: toolchain.default.override {
    extensions = [ "rust-src" "rustc-dev" "rust-analyzer" ];
    targets = [
      muslTarget
      "aarch64-unknown-linux-musl"
      "x86_64-pc-windows-gnu"
    ];
  });

  rustPlatform = pkgs.makeRustPlatform {
    cargo = rust;
    rustc = rust;
  };

  mingw = pkgs.pkgsCross.mingwW64;

  scripts = with pkgs; {
    fmt = writers.writeBashBin "fmt" ''
      set -euo pipefail
      cargo fmt
    '';

    clippy_all = writers.writeBashBin "clippy_all" ''
      set -euo pipefail
      cargo clippy --all --benches --tests --examples --all-features -- -D warnings
    '';

    test_all_features = writers.writeBashBin "test_all_features" ''
      set -euo pipefail
      cargo test --all-features
    '';

    test_no_default_features = writers.writeBashBin "test_no_default_features" ''
      set -euo pipefail
      cargo test --no-default-features
    '';

    quality = writers.writeBashBin "quality" ''
      set -euo pipefail
      cargo fmt --check
      cargo clippy --all --benches --tests --examples --all-features -- -D warnings
      cargo test --all-features
      cargo test --no-default-features
    '';

    docs_build = writers.writeBashBin "docs_build" ''
      set -euo pipefail
      (
        cd docs
        bun install --frozen-lockfile
        bun run docs:build
      )
    '';

    jq_compat = writers.writeBashBin "jq_compat" ''
      set -euo pipefail
      python3 scripts/jq_compat_report.py
    '';

    jq_upstream_compat = writers.writeBashBin "jq_upstream_compat" ''
      set -euo pipefail
      python3 scripts/jq_upstream_report.py
    '';

    jq_upstream_benchmark = writers.writeBashBin "jq_upstream_benchmark" ''
      set -euo pipefail
      python3 scripts/jq_upstream_benchmark.py
    '';

    yq_upstream_benchmark = writers.writeBashBin "yq_upstream_benchmark" ''
      set -euo pipefail
      python3 scripts/yq_upstream_benchmark.py
    '';

    build_static = writers.writeBashBin "build_static" ''
      set -euo pipefail
      cargo zigbuild --release --locked --all-features --target ${muslTarget}
    '';
  };

  packages = with pkgs; [
    bun
    cargo-zigbuild
    jq
    jfmt
    pkg-config
    python314
    rust
    yq-go
    zig
    mingw.stdenv.cc
    # mingw.windows.pthreads
  ] ++ builtins.attrValues scripts;

  shell = pkgs.mkShellNoCC {
    inherit name packages;
    RUST_SRC_PATH = "${rust}/lib/rustlib/src/rust/library";
  };

  bin = rustPlatform.buildRustPackage {
    pname = name;
    version = "0.0.0";
    src = pkgs.hax.filterSrc { path = ./.; };
    cargoLock.lockFile = ./Cargo.lock;
    auditable = false;
    strictDeps = true;
    nativeBuildInputs = with pkgs; [
      cargo-zigbuild
      pkg-config
      zig
    ];
    buildPhase = ''
      export HOME="$(mktemp -d)"
      cargo zigbuild --release --locked --all-features --target ${muslTarget}
    '';
    installPhase = ''
      mkdir -p "$out/bin"
      cp "target/${muslTarget}/release/${name}" "$out/bin/${name}"
    '';
    meta.mainProgram = name;
  };
in
(shell.overrideAttrs (_: { inherit name; })) // {
  inherit bin scripts;
}
