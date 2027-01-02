# Contributing

Open an issue with the bug or feature form, and a pull request with its checklist. Everyone who takes part follows the [code of conduct](CODE_OF_CONDUCT.md). A vulnerability goes through [SECURITY.md](SECURITY.md), not into an issue. [ROADMAP.md](ROADMAP.md) says what 1.0 needs, and what a release before it may break.

## Run the tests

The integration tests and the example start PostgreSQL 18.7 in a container with Testcontainers, so Docker must be running. Set `OUTLAST_POSTGRES` to another tag of the `postgres` image, such as `15.20-alpine3.25`, to run them on another version, as the `postgres` job of CI does for 15, 16, 17 and 19.

```
cargo test --workspace --all-features --all-targets
cargo test --workspace --all-features --doc
```

`make verify` runs every check: formatting, clippy with every warning an error, the tests, the documentation tests, `cargo doc` with warnings as errors, cargo-deny, cargo-semver-checks, the number of crates that outlast adds to a build, the check that text files are ASCII, actionlint, gitleaks a build and every test on the minimum Rust version, and a new crate that takes the Install section and the Example of the README as they are and must send its first message. `make verify STEPS="fmt clippy"` runs a subset, and `make` alone lists the steps. CI skips the full tests for a pull request that changes only `.md` files and `assets/`, and runs `make verify STEPS="documents doctest doc"` and the checks of the `checks` job.

The fault tests stop a process at a named place. They need the `failpoints` feature:

```
cargo test --manifest-path outlast/Cargo.toml --features failpoints --test outbox_failpoints --test saga_failpoints
```

`tests/releases.rs` runs the last release on crates.io, the dev-dependency `outlast-released`, beside the current code. After a release, set its version to that release. The test `the_release_the_tests_run_beside_is_the_last_one` fails when the next release is prepared and that was not done. Keep `outlast-older` pinned to 0.7.3 to exercise workers from before lease extension. Use `--manifest-path outlast/Cargo.toml` because `-p outlast` names several packages.

## Rules for code

- No comments in code. Names and tests carry the meaning. Public items have doc comments, because the crate warns on missing docs.
- Every guarantee in `outlast/GUARANTEES.md` names the test that shows it. A change to a guarantee changes the test and the page together. A new limit goes into `outlast/LIMITS.md`. `tests/documents.rs` fails on a guarantee without a test, a test name that does not exist and a column that a page does not list.
- A migration that was released never changes. A change to a table is a new entry at the end of the `MIGRATIONS` of its module.
- A change that breaks the public API raises `version` in `outlast/Cargo.toml` to the next minor, 0.8.0 after 0.7.x, in the same pull request, with `cargo update -w` for `Cargo.lock` and the version in the Install section of both READMEs. The `semver` step compares the API with the last release on crates.io and fails without it. It leaves out what the feature `failpoints` adds. It does not see another type of an argument, nor a change of what a call does, so a review looks for these.
- Write code, docs and commit messages in English, in ASCII.
- Add a line to Unreleased in `CHANGELOG.md` for a change that a user notices.

## License

A contribution you submit for inclusion in outlast is licensed under both the Apache License, Version 2.0 and the MIT license, without additional terms.
