STEPS ?=
BENCH ?= outlast-bench compare deadlines parts rebuild claim restart
CHECK_STEPS := fmt clippy test doctest doc deny semver weight english actionlint gitleaks msrv adoption

.DEFAULT_GOAL := help
.PHONY: help verify bench $(CHECK_STEPS)

help:
	@echo "make verify [STEPS=...]   run the checks in order: $$(sed -n 's/^ALL_STEPS=(\(.*\))/\1/p' scripts/verify.sh)"
	@echo "make fmt                  cargo fmt check"
	@echo "make clippy               clippy on every target with all features, then the library with each feature alone"
	@echo "make test                 every test with all features, PostgreSQL through testcontainers"
	@echo "make doctest              the documentation tests"
	@echo "make doc                  cargo doc with warnings as errors"
	@echo "make deny                 cargo-deny: advisories, bans, licenses and sources"
	@echo "make semver               cargo-semver-checks: the public API against the last release on crates.io"
	@echo "make weight               the crates outlast adds to a build with sqlx and tokio, against the most allowed"
	@echo "make english              no non-ASCII character in a tracked text file"
	@echo "make actionlint           lint the GitHub workflows"
	@echo "make gitleaks             scan the whole git history for secrets"
	@echo "make msrv                 cargo check and every test with the rust-version of Cargo.toml"
	@echo "make adoption             a new crate made from the README sends its first message, and how long that takes"
	@echo "make bench [BENCH=...]    the benchmarks of outlast-bench in turn: $(BENCH)"

verify:
	scripts/verify.sh $(STEPS)

$(CHECK_STEPS):
	scripts/verify.sh $@

bench:
	@set -e; for name in $(BENCH); do echo "== $$name"; cargo run --release --locked -p outlast-bench --bin $$name; done
