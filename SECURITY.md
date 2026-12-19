# Security

## What dfparity does and doesn't do

dfparity is a client-side library. It runs inside **your** Spark session or
Databricks notebook, with **your** permissions.

- No network calls, no telemetry, no phone-home.
- No credentials, tokens or connection strings are read, stored or sent.
- No `eval`, `exec`, `pickle`, subprocesses or shell commands.
- The only files it writes are fingerprint JSON files at the path **you** pass
  to `Fingerprint.save(path)`.
- Every SQL statement it runs goes through your `SparkSession` (so Unity Catalog
  / table ACLs apply) and is built only from names you pass in: table names,
  schema names and query strings. Query strings and time-travel specs are
  executed as SQL by design; never pass query text from an untrusted source.
- It reads only the columns being compared. `compare` caches data in Spark
  memory/disk while you inspect a failure; call `r.unpersist()` or use
  `with dp.compare(...) as r:` to release it.
- `Fingerprint` files contain hashes, row counts and column names, **not** row
  values. `r.save(table)` / `report.save(table)` store the report JSON, which
  includes up to `sample_size` example values per difference. Treat those
  tables with the same care as the source data.

## Release and supply chain

- Releases are published to PyPI only from GitHub Actions via
  [PyPI Trusted Publishing](https://docs.pypi.org/trusted-publishers/) (OIDC).
  There is no long-lived PyPI token in the repo, in secrets, or on any laptop.
- The publish job runs only for `v*` tags on this repository, in the `pypi`
  environment, with `id-token: write` and nothing else. It refuses to publish
  if the tag doesn't match `dfparity.__version__`, and it runs the test suite
  first.
- GitHub Actions are pinned to full commit SHAs.
- Dependabot watches the workflow actions and the dev dependencies.
- `pyspark` is the only runtime dependency and it is optional, so installing
  dfparity never replaces the Spark on your cluster.

## Supported versions

Only the latest released version receives fixes.

## Reporting a vulnerability

Please use GitHub's private
[Report a vulnerability](https://github.com/Kyle-j-bush/dfparity/security/advisories/new)
form. Don't open a public issue for security problems.
