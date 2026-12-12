{ pkgs ? import
    (fetchTarball {
      # nixup: pin=jpetrucciani/nix;
      name = "jpetrucciani-2026-12-11";
      url = "https://github.com/jpetrucciani/nix/archive/40cbc56e08c5c60de1afa3ddbd318e4eea70926d.tar.gz";
      sha256 = "0b55vs5c04r4xynks7wvl8jgq03mmmr3wd46f1rf1wqvi40w511w";
    })
    { overlays = [ rustOverlay ]; }
, rustOverlay ? import
    (fetchTarball {
      name = "oxalica-2026-09-23";
      url = "https://github.com/oxalica/rust-overlay/archive/fb058ecf6d14837ea152a3d5225ce7f88ee5cde1.tar.gz";
      sha256 = "0y0pwkdqm4zcbwb2d5xnxwjbngbvssvn853lswnn84jmk559qmfk";
    })
}:
let
  name = "aq";
  muslTarget = "x86_64-unknown-linux-musl";

  rust = pkgs.rust-bin.stable.latest.default.override {
    extensions = [ "rust-src" "rustc-dev" "rust-analyzer" ];
    targets = [
      muslTarget
      "aarch64-unknown-linux-musl"
      "x86_64-pc-windows-gnu"
    ];
  };

  rustPlatform = pkgs.makeRustPlatform {
    cargo = rust;
    rustc = rust;
  };

  mingw = pkgs.pkgsCross.mingw-msvcrt-x86_64;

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

    # hyperfine comparison of format conversion and record filtering against yq,
    # dasel, mlr, jq, gojq, and jaq. Reuses the medium datasets that
    # scripts/large_benchmark.py generates.
    format_benchmark = writers.writeBashBin "format_benchmark" ''
      set -euo pipefail
      aq="''${AQ:-target/release/aq}"
      data="''${DATA:-tmp/bench-data}"
      out="''${OUT:-benchmarks/format-benchmark}"
      runs="''${RUNS:-5}"
      json="$data/v1-records-json-medium-20000.json"
      jsonl="$data/v1-records-jsonl-medium-20000.jsonl"
      yaml="$data/v1-records-yaml-medium-20000.yaml"
      toml="$data/v1-records-toml-medium-20000.toml"
      csv="$data/v1-records-csv-medium-20000.csv"
      for f in "$aq" "$json" "$jsonl" "$yaml" "$toml" "$csv"; do
        [ -e "$f" ] || { echo "missing $f (cargo build --release; python3 scripts/large_benchmark.py --sizes medium)" >&2; exit 2; }
      done
      parts="$(mktemp -d)"
      trap 'rm -rf "$parts"' EXIT
      bench() {
        local name="$1"; shift
        echo "== $name" >&2
        hyperfine --warmup 1 --runs "$runs" --style basic \
          --export-markdown "$parts/$name.md" --export-json "$parts/$name.json" "$@" >&2
        printf '### %s\n\n' "$name" >> "$parts/report.md"
        cat "$parts/$name.md" >> "$parts/report.md"
        printf '\n' >> "$parts/report.md"
        jq --arg name "$name" '{case: $name, results: [.results[] | del(.times, .exit_codes)]}' \
          "$parts/$name.json" >> "$parts/report.jsonl"
      }
      bench startup -N \
        -n aq "$aq -n 1" -n jq "jq -n 1" -n gojq "gojq -n 1" -n jaq "jaq -n 1" \
        -n yq "yq -n 1"
      bench jsonl-select -S \
        -n aq "$aq -c 'select(.age > 85) | .id' $jsonl" \
        -n jq "jq -c 'select(.age > 85) | .id' $jsonl" \
        -n gojq "gojq -c 'select(.age > 85) | .id' $jsonl" \
        -n jaq "jaq -c 'select(.age > 85) | .id' $jsonl" \
        -n mlr "mlr --ijsonl --ojsonl filter '\$age > 85' then cut -f id $jsonl"
      bench json-to-yaml -S \
        -n aq "$aq -o yaml . $json" \
        -n yq "yq -p json -o yaml . $json" \
        -n dasel "dasel -i json -o yaml < $json"
      bench yaml-to-json -S \
        -n aq "$aq -o json . $yaml" \
        -n yq "yq -p yaml -o json . $yaml" \
        -n dasel "dasel -i yaml -o json < $yaml"
      bench toml-to-json -S \
        -n aq "$aq -o json . $toml" \
        -n yq "yq -p toml -o json . $toml" \
        -n dasel "dasel -i toml -o json < $toml"
      bench csv-to-json -S \
        -n aq "$aq -o json . $csv" \
        -n mlr "mlr --icsv --ojson cat $csv" \
        -n yq "yq -p csv -o json . $csv" \
        -n dasel "dasel -i csv -o json < $csv"
      {
        printf '## aq Format Benchmark\n\n'
        printf 'Generated by `format_benchmark` (hyperfine, %s runs after 1 warmup) on the 20k-record medium datasets from `scripts/large_benchmark.py`.\n' "$runs"
        printf 'Timing only: outputs are not compared, and CSV shapes differ (aq reads rows as arrays, the others as objects).\n\n'
        printf -- '- Date: `%s`\n' "$(date -u '+%Y-%m-%d %H:%M UTC')"
        for t in "$aq" jq gojq jaq yq mlr; do
          printf -- '- %s: `%s`\n' "''${t##*/}" "$("$t" --version 2>&1 | head -n1)"
        done
        printf -- '- dasel: `%s`\n' "$(dasel version 2>&1 | head -n1)"
        printf '\n'
        cat "$parts/report.md"
      } > "$out.md"
      jq -s . "$parts/report.jsonl" > "$out.json"
      cat "$out.md"
    '';

    build_static = writers.writeBashBin "build_static" ''
      set -euo pipefail
      cargo zigbuild --release --locked --all-features --target ${muslTarget}
    '';
  };

  packages = with pkgs; [
    actionlint
    bun
    cargo-zigbuild
    dasel
    gojq
    hyperfine
    jaq
    jq
    jfmt
    miller
    perf
    pkg-config
    python314
    rust
    time
    yq-go
    zig
    # mingw.stdenv.cc is intentionally omitted from packages so its Nix
    # setup hook does not pollute NIX_LDFLAGS with Windows libm.a (which
    # breaks native Linux rust-lld linking). Cross-compilation env vars
    # below reference its store path directly.
  ] ++ builtins.attrValues scripts;

  shell = pkgs.mkShellNoCC {
    inherit name packages;
    RUST_SRC_PATH = "${rust}/lib/rustlib/src/rust/library";
    shellHook = ''
      export CC="${pkgs.stdenv.cc}/bin/cc"
      export CXX="${pkgs.stdenv.cc}/bin/c++"
      export AR="${pkgs.stdenv.cc}/bin/ar"
      export CC_x86_64_pc_windows_gnu="${mingw.stdenv.cc}/bin/x86_64-w64-mingw32-gcc"
      export CXX_x86_64_pc_windows_gnu="${mingw.stdenv.cc}/bin/x86_64-w64-mingw32-g++"
      export AR_x86_64_pc_windows_gnu="${mingw.stdenv.cc}/bin/x86_64-w64-mingw32-ar"
      export PATH="${mingw.stdenv.cc.bintools.bintools_bin}/bin:$PATH"
      export CARGO_TARGET_X86_64_PC_WINDOWS_GNU_LINKER="${mingw.stdenv.cc}/bin/x86_64-w64-mingw32-gcc"
      export CARGO_TARGET_X86_64_PC_WINDOWS_GNU_RUSTFLAGS="-L native=${mingw.windows.pthreads}/lib -L native=${mingw.windows.mcfgthreads}/lib -C link-arg=-l:libmcfgthread.a -C link-arg=-l:libssp.a -C link-arg=-lntdll -C link-arg=-ladvapi32 -C link-arg=-lmsvcrt -C link-arg=-lkernel32"
    '';
  };

  bin = rustPlatform.buildRustPackage {
    pname = name;
    version = (builtins.fromTOML (builtins.readFile ./Cargo.toml)).package.version;
    src = pkgs.hax.filterSrc { path = ./.; };
    cargoLock.lockFile = ./Cargo.lock;
    auditable = false;
    strictDeps = true;
    # zig's setup hook would swap in `zig build test`; CI runs the cargo tests.
    doCheck = false;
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
