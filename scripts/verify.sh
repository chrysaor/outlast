#!/usr/bin/env bash
set -uo pipefail

root=$(cd "$(dirname "$0")/.." && pwd)
cd "$root" || exit 1

ACTIONLINT_IMAGE=rhysd/actionlint:1.7.12@sha256:b1934ee5f1c509618f2508e6eb47ee0d3520686341fec936f3b79331f9315667
GITLEAKS_IMAGE=ghcr.io/gitleaks/gitleaks:v8.30.1@sha256:c00b6bd0aeb3071cbcb79009cb16a60dd9e0a7c60e2be9ab65d25e6bc8abbb7f
RUST_IMAGE=rust:1.100.0-bookworm@sha256:75d26c23c24cc6ea1cdabf0714a6bff8fd7bf3248716043fd7ae86dac7f41b94
CARGO_DENY_VERSION=0.22.2
CARGO_DENY_SHA256_AARCH64=e35a08517fd126a360361b316af76fbbbb55e608ce765010a9b5a537851b80fd
CARGO_DENY_SHA256_X86_64=9f831cfb5d03a5093c0810091a7bd3b5e4724a1288cbe5718d8ce8cef2590adf
SEMVER_CHECKS_VERSION=0.52.0
FEATURE_SETS=("" outbox inbox deadline saga events projection)
WEIGHTS=(all:6 outbox:6 inbox:1 deadline:6 saga:6 events:6 projection:6)
ALL_STEPS=(fmt clippy test doctest doc deny semver weight english actionlint gitleaks msrv)

pull_image() {
  local image=$1 attempt
  docker image inspect "$image" >/dev/null 2>&1 && return 0
  for attempt in 1 2 3; do
    docker pull --quiet "$image" >/dev/null 2>&1 && return 0
    sleep $((attempt * 10))
  done
  docker pull --quiet "$image" >/dev/null
}

docker_host() {
  [ -n "${DOCKER_HOST:-}" ] || DOCKER_HOST=$(docker context inspect --format '{{.Endpoints.docker.Host}}' 2>/dev/null) || true
  [ -z "${DOCKER_HOST:-}" ] || export DOCKER_HOST
}

step_fmt() {
  cargo fmt --all --check
}

step_clippy() {
  local features
  cargo clippy --locked --workspace --all-targets --all-features -- -D warnings || return
  for features in "${FEATURE_SETS[@]}"; do
    echo "clippy: outlast with features [${features}]"
    cargo clippy --locked --manifest-path outlast/Cargo.toml --lib --no-default-features ${features:+--features "$features"} -- -D warnings || return
  done
}

step_test() {
  docker_host
  cargo test --locked --workspace --all-features --all-targets
}

step_doctest() {
  cargo test --locked --workspace --all-features --doc
}

step_doc() {
  RUSTDOCFLAGS="-D warnings" cargo doc --locked --workspace --all-features --no-deps
}

pinned_tool() {
  local tool=$1 url=$2 sha256=$3 archive=$4
  if [ ! -f "$archive" ]; then
    mkdir -p "$(dirname "$archive")" &&
      curl -fsSL --retry 3 --retry-all-errors -o "$archive.part" "$url" && mv "$archive.part" "$archive" || return
  fi
  echo "$sha256  $archive" | shasum -a 256 -c --quiet - ||
    { echo "$tool: the archive $(basename "$archive") does not match its pinned SHA-256" >&2; return 1; }
}

step_deny() {
  local arch sha256 cache archive name
  pull_image "$RUST_IMAGE" || return
  arch=$(docker run --rm "$RUST_IMAGE" uname -m) || return
  case $arch in
    aarch64) sha256=$CARGO_DENY_SHA256_AARCH64 ;;
    x86_64) sha256=$CARGO_DENY_SHA256_X86_64 ;;
    *) echo "verify: no cargo-deny archive is pinned for $arch" >&2; return 1 ;;
  esac
  cache=${INSTALL_CACHE:-$root/build/install}
  name=cargo-deny-$CARGO_DENY_VERSION-$arch-unknown-linux-musl
  archive=$cache/$name.tar.gz
  mkdir -p "$cache/cargo-deny-home" || return
  pinned_tool cargo-deny "https://github.com/EmbarkStudios/cargo-deny/releases/download/$CARGO_DENY_VERSION/$name.tar.gz" "$sha256" "$archive" || return
  docker run --rm --user "$(id -u):$(id -g)" -e HOME=/tmp -e CARGO_HOME=/cargo-home \
    -v "$archive:/cargo-deny.tar.gz:ro" -v "$cache/cargo-deny-home:/cargo-home" -v "$root:/repo:ro" -w /repo "$RUST_IMAGE" \
    sh -c 'tar -xzf /cargo-deny.tar.gz -C /tmp --strip-components 1 && /tmp/cargo-deny --locked check'
}

step_semver() {
  local host sha256 cache archive tool
  host=$(rustc -vV | sed -n 's/^host: //p')
  case $host in
    aarch64-apple-darwin) sha256=5fcfc7bdf38a7c123c0b423d94300814aefd4169cac330423bebcb5383fe8548 ;;
    x86_64-apple-darwin) sha256=c0ca4c5696b8ce3ec6ba1342cede0d91af3ef8884e0e0eec01910052a9f239b1 ;;
    aarch64-unknown-linux-gnu) sha256=86fa1e039a2ae58b440cc13e509c1e0667eee53aa561bb1fc13a0854841c62d4 ;;
    x86_64-unknown-linux-gnu) sha256=3240d156a489369b42e17dddced9cb4bb3e976dc4a84ab1d93e46e47115e0e4b ;;
    *) echo "verify: no cargo-semver-checks archive is pinned for $host" >&2; return 1 ;;
  esac
  cache=${INSTALL_CACHE:-$root/build/install}
  archive=$cache/cargo-semver-checks-$SEMVER_CHECKS_VERSION-$host.tar.gz
  pinned_tool cargo-semver-checks "https://github.com/obi1kenobi/cargo-semver-checks/releases/download/v$SEMVER_CHECKS_VERSION/cargo-semver-checks-$host.tar.gz" "$sha256" "$archive" || return
  tool=$cache/semver-checks
  mkdir -p "$tool" && tar -xzf "$archive" -C "$tool" || return
  "$tool/cargo-semver-checks" semver-checks --manifest-path outlast/Cargo.toml --default-features
}

crates() {
  printf '[package]\nname = "user"\nversion = "0.0.0"\nedition = "2024"\n\n[workspace]\n\n[dependencies]\n%s\n' "$2" >"$1/Cargo.toml" &&
    cp Cargo.lock "$1/Cargo.lock" || return
  cargo tree --quiet --manifest-path "$1/Cargo.toml" -e normal --target x86_64-unknown-linux-gnu --prefix none --format '{p}' |
    awk '$1 != "user" && $1 != "outlast" { print $1, $2 }' | sort -u
}

weigh() {
  local dir=$1 install others without with added count weight part most over=0
  install=$(awk '/^## / { found = ($0 == "## Install") } found && /^```$/ { exit } found && / = / { print }' README.md)
  others=$(grep -v '^outlast = ' <<<"$install")
  grep -q '^sqlx = ' <<<"$others" && grep -q '^tokio = ' <<<"$others" ||
    { echo "weight: the Install section of README.md does not list sqlx and tokio" >&2; return 1; }
  mkdir "$dir/src" && : >"$dir/src/lib.rs" || return
  without=$(crates "$dir" "$others") || return
  for weight in "${WEIGHTS[@]}"; do
    part=${weight%:*} most=${weight#*:}
    if [ "$part" = all ]; then
      with=$(crates "$dir" "$others"$'\n'"outlast = { path = \"$root/outlast\" }") || return
    else
      with=$(crates "$dir" "$others"$'\n'"outlast = { path = \"$root/outlast\", default-features = false, features = [\"$part\"] }") || return
    fi
    added=$(comm -13 <(echo "$without") <(echo "$with"))
    count=$(grep -c . <<<"$added")
    echo "weight: $part adds $count crates, at most $most: $(paste -sd, - <<<"$added")"
    [ "$count" -le "$most" ] || over=1
  done
  return "$over"
}

step_weight() {
  local dir status
  dir=$(mktemp -d) || return
  weigh "$dir"
  status=$?
  rm -rf "$dir"
  return "$status"
}

step_english() {
  git ls-files -z | xargs -0 perl -ne '
    BEGIN { $found = 0 }
    if (-T $ARGV && /[^\x00-\x7F]/) { print "$ARGV:$.: non-ASCII character\n"; $found = 1 }
    close ARGV if eof;
    END { exit $found }'
}

step_actionlint() {
  local workflows=(.github/workflows/*.yml)
  pull_image "$ACTIONLINT_IMAGE" || return
  docker run --rm -v "$root:/repo" -w /repo "$ACTIONLINT_IMAGE" -color "${workflows[@]}"
}

step_gitleaks() {
  local git_dir output status
  git_dir=$(git rev-parse --path-format=absolute --git-common-dir) || return
  pull_image "$GITLEAKS_IMAGE" || return
  output=$(docker run --rm --user "$(id -u):$(id -g)" -v "$root:/repo" -v "$git_dir:$git_dir:ro" \
    -e GIT_CONFIG_COUNT=1 -e GIT_CONFIG_KEY_0=safe.directory -e GIT_CONFIG_VALUE_0='*' \
    "$GITLEAKS_IMAGE" git /repo --redact --verbose --no-color 2>&1)
  status=$?
  echo "$output"
  [ "$status" -eq 0 ] || return "$status"
  if echo "$output" | grep -q ' 0 commits scanned'; then
    echo "gitleaks: no commit was scanned" >&2
    return 1
  fi
}

step_msrv() {
  local msrv
  msrv=$(sed -n 's/^rust-version = "\(.*\)"$/\1/p' Cargo.toml)
  [ -n "$msrv" ] || { echo "verify: Cargo.toml names no rust-version" >&2; return 1; }
  rustup toolchain install "$msrv" --profile minimal --no-self-update &&
    cargo "+$msrv" check --locked --workspace --all-features || return
  docker_host
  cargo "+$msrv" test --locked --workspace --all-features --ignore-rust-version
}

steps=("$@")
[ ${#steps[@]} -gt 0 ] || steps=("${ALL_STEPS[@]}")
for step in "${steps[@]}"; do
  declare -F "step_$step" >/dev/null || { echo "unknown step: $step (known: ${ALL_STEPS[*]})" >&2; exit 2; }
done

failed=()
for step in "${steps[@]}"; do
  echo "==> $step"
  if "step_$step"; then
    echo "<== $step ok"
  else
    echo "<== $step FAILED"
    failed+=("$step")
  fi
done

if [ ${#failed[@]} -gt 0 ]; then
  echo "FAILED: ${failed[*]}"
  exit 1
fi
echo "PASSED: ${steps[*]}"
