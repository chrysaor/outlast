# Security

## Reporting a vulnerability

Report a vulnerability privately with "Report a vulnerability" on the Security tab of the repository. Do not open a public issue or pull request for it. Say what an attacker sends or does, which version and which feature it needs, and what they gain.

A fix goes into a new release, and the advisory is published with it on GitHub. A vulnerability of the crate can then go to the [RustSec advisory database](https://rustsec.org/contributing.html), so that `cargo audit` and `cargo deny` report it.

## Supported versions

Only the newest release gets fixes. outlast is before 1.0, so a fix may come in a release that changes the API. [CHANGELOG.md](CHANGELOG.md) says what changes.

From 1.0 on, fixes go into the newest release, and for six months after a new major the newest release of the major before gets them too, for a vulnerability and for a bug that loses or repeats work. [ROADMAP.md](ROADMAP.md#releases-of-outlast) has the whole rule.

## What counts

outlast is a library inside your service. It runs SQL on the connections you pass and takes no input from a network of its own. A vulnerability is a way for someone who does not control your code or your database to make outlast:

- run SQL they choose,
- write, read or change rows of another stream, key, consumer, saga or projection than the call names,
- put a payload, metadata or a secret into a log, an error or a trace that would not hold it otherwise,
- or keep a worker or the database busy without a bound.

A guarantee of [GUARANTEES.md](outlast/GUARANTEES.md) that does not hold, such as a message sent twice in a way the page rules out, is a bug. Report it as an issue, unless an attacker can cause it on purpose.

## What outlast relies on

- The database role of your connections may create and change the tables of outlast when you migrate, and read and write them when you run. outlast needs no other privilege and never grants one.
- Every value reaches SQL as a bound parameter. The table names are fixed in the code, and the schema comes from the `search_path` of your connections, which you control.
- The logs of outlast hold ids, names, counts and the errors your code returns. They hold no payload or metadata, but an error that your `Transport` or handler returns is logged as it is, so keep secrets out of it.
- Anyone who can write to the tables of outlast can make a worker send, apply or run what they wrote. Guard those tables like the rest of your data.

## Automated checks

| Check | Where | Runs on |
| --- | --- | --- |
| cargo-deny: RustSec advisories, yanked crates, the licences `deny.toml` allows, crates.io as the only source | the `deny` step of `make verify`, job `checks` of `ci.yml` | Pull request and push to `main` |
| gitleaks secret scan of the history | the `gitleaks` step, job `checks` | Pull request and push to `main` |
| actionlint on the workflows | the `actionlint` step, job `checks` | Pull request and push to `main` |
| Secret scanning and push protection of GitHub | the settings of the repository | Every push |
| Dependabot version updates of cargo and GitHub Actions, grouped, after a release is 5 days old | `.github/dependabot.yml` | Weekly |
| Dependabot alerts and security updates: a pull request that raises a crate with a published advisory, without the wait of version updates | the settings of the repository | When an advisory is published |

The workflows have `contents: read` only, check out without keeping the token, and pin every action and image by digest. The tools that `make verify` downloads are pinned by version and SHA-256.

## Review of a change

The checks above find known patterns. A person or an agent that reviews a change asks these questions for the parts it touches. The rules of correctness are in [AGENTS.md](AGENTS.md#code-review-rules).

| Part | Ask |
| --- | --- |
| SQL | Does every value reach SQL as a bound parameter? Is no SQL text built from a value at run time, `sqlx::AssertSqlSafe` included? |
| Rows of others | Does every statement name the stream, key, consumer, saga or projection of the call, and the token of its lease where it writes a result? |
| Logs and errors | Does a log, an error or a trace hold a payload, metadata or a value of a row? |
| Bounds | Is a batch, a page and a retry limited, and does a worker wait between attempts? |
| Migrations | Does a migration grant a privilege, create a function with `SECURITY DEFINER` or change a table outlast does not own? |
| Dependencies | Is a new crate needed, maintained and from crates.io, and does `deny.toml` still allow only what it did? |
| Workflows | Does a workflow keep `contents: read`, pin each action by commit and run no text of a pull request as a script? |
| An exception | Does a new exception of a check name one finding, its reason and its end? |

A finding that can be used on a released version goes through [Reporting a vulnerability](#reporting-a-vulnerability), not into a public comment.
