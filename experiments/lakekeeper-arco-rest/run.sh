#!/usr/bin/env bash
set -euo pipefail

arco_pin=e3f652430d4393741ea2ac1171fcdddeadf9726c
lakekeeper_pin=b347211addeb40ff50755776f79ab45e48bc8210
here="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
repo="$(git -C "$here" rev-parse --show-toplevel)"
scratch="$(mktemp -d "${SPIKE_SCRATCH:-${TMPDIR:-/tmp}}/lakekeeper-arco.XXXXXX")"
receipts="${1:?usage: run.sh RECEIPTS_DIRECTORY [--prepare-only]}"
mkdir -p "$receipts"
receipts="$(cd -- "$receipts" && pwd)"
printf 'scratch=%s\n' "$scratch"
df -h "$scratch"

if ! git -C "$repo" cat-file -e "$arco_pin^{commit}" 2>/dev/null; then
    git -C "$repo" fetch --depth=1 --no-tags https://github.com/daxis-io/arco.git "$arco_pin"
fi
mkdir "$scratch/arco"
git -C "$repo" archive "$arco_pin" | tar -xf - -C "$scratch/arco"

lakekeeper="$scratch/lakekeeper"
git init -q "$lakekeeper"
git -C "$lakekeeper" fetch --depth=1 --no-tags https://github.com/lakekeeper/lakekeeper.git "$lakekeeper_pin"
git -C "$lakekeeper" checkout -q --detach FETCH_HEAD
test "$(git -C "$lakekeeper" rev-parse HEAD)" = "$lakekeeper_pin"
cp "$lakekeeper/LICENSE" "$receipts/Lakekeeper.LICENSE"
cp "$lakekeeper/NOTICE" "$receipts/Lakekeeper.NOTICE"

cp "$here/arco_fixture.rs" "$scratch/arco/crates/arco-api/examples/lakekeeper_load_fixture.rs"
mkdir -p "$lakekeeper/crates/lakekeeper/tests"
cp "$here/lakekeeper_load.rs" "$lakekeeper/crates/lakekeeper/tests/arco_load.rs"

{
    printf 'harness=%s\narco=%s\nlakekeeper=%s\n' \
        "$(git -C "$repo" rev-parse HEAD)" "$arco_pin" "$lakekeeper_pin"
    printf 'arco_toolchain='
    sed -n 's/^channel = "\([^"]*\)"/\1/p' "$scratch/arco/rust-toolchain.toml"
    printf 'lakekeeper_toolchain='
    sed -n 's/^channel = "\([^"]*\)"/\1/p' "$lakekeeper/rust-toolchain.toml"
    shasum -a 256 "$scratch/arco/Cargo.lock" "$lakekeeper/Cargo.lock" \
        "$here/arco_fixture.rs" "$here/lakekeeper_load.rs" "$here/run.sh"
} | tee "$receipts/identity.txt"
if [[ "${2:-}" == --prepare-only ]]; then
    exit 0
fi

export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_NET_GIT_FETCH_WITH_CLI=true
export CARGO_BUILD_JOBS="${CARGO_BUILD_JOBS:-2}"
export CARGO_TARGET_DIR="$scratch/arco-target"
cd "$scratch/arco"
rustc --version | tee "$receipts/arco-rustc.txt"
cargo build --locked -p arco-api --example lakekeeper_load_fixture 2>&1 | tee "$receipts/arco-build.log"

export ARCO_LAKEKEEPER_READY="$scratch/fixture.json"
"$CARGO_TARGET_DIR/debug/examples/lakekeeper_load_fixture" "$ARCO_LAKEKEEPER_READY" \
    >"$receipts/arco-fixture.log" 2>&1 &
fixture_pid=$!
trap 'kill "$fixture_pid" 2>/dev/null || true' EXIT
for ((tries=0; tries<100; tries++)); do
    if [[ -s "$ARCO_LAKEKEEPER_READY" ]]; then
        break
    fi
    if ! kill -0 "$fixture_pid" 2>/dev/null; then
        cat "$receipts/arco-fixture.log"
        exit 1
    fi
    sleep 0.1
done
if [[ ! -s "$ARCO_LAKEKEEPER_READY" ]]; then
    cat "$receipts/arco-fixture.log"
    exit 1
fi

export CARGO_TARGET_DIR="$scratch/lakekeeper-target"
cd "$lakekeeper"
rustc --version | tee "$receipts/lakekeeper-rustc.txt"
cargo test --locked -p lakekeeper --no-default-features --features test-utils --test arco_load -- --nocapture 2>&1 | tee "$receipts/lakekeeper-test.log"
rustup component add clippy 2>&1 | tee "$receipts/lakekeeper-clippy-install.log"
cargo clippy --locked -p lakekeeper --no-default-features --features test-utils --test arco_load --no-deps 2>&1 | tee "$receipts/lakekeeper-clippy.log"

export CARGO_TARGET_DIR="$scratch/arco-target"
cd "$scratch/arco"
cargo clippy --locked -p arco-api --example lakekeeper_load_fixture --no-deps 2>&1 | tee "$receipts/arco-clippy.log"
