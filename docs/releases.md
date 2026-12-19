# Releases & CI/CD

This page is about this fork, `nijanthan-dev/minilake`.

## Continuous integration

Every push and pull request to `main` runs [`ci.yml`](../.github/workflows/ci.yml). It has four jobs:

| Job | What it does |
|---|---|
| `lint` | the pre-commit hooks: `ruff` lint and format, and file hygiene |
| `ui` | lint, type check, unit tests and build of the web UI |
| `test` | the full test suite in Docker, with Terraform |
| `serverless` | builds each serverless image and runs the live tests against it |

You can also start it by hand for a branch, from the *Actions* page.

## Cutting a release

1. Set the version in `pyproject.toml`. Every other part of the code reads it from there.
2. Run `uv lock`.
3. Add an entry to [CHANGELOG.md](../CHANGELOG.md).
4. Change the image tag in the README and in `docs/`. To find them: `grep -rn "minilake:[0-9]" README.md docs`.
5. Merge to `main`, and wait until CI is green.
6. Tag it:

   ```bash
   git tag vX.Y.Z
   git push origin vX.Y.Z
   ```

The tag must have the form `vX.Y.Z`. It starts [`fork-image.yml`](../.github/workflows/fork-image.yml), which:

1. Checks that the tag is the version in `pyproject.toml`, and runs the full test suite. If one of
   them fails, it publishes nothing.
2. Builds the image for `amd64` and `arm64`, and publishes it as `ghcr.io/nijanthan-dev/minilake:X.Y.Z`.
   The build also downloads DuckDB's `delta` extension and the JAR files of Delta and Unity
   Catalog. That is why the image can run without a network. If a download fails, the build fails.
3. Builds the optional serverless images and publishes them as `serverless-4-X.Y.Z`,
   `serverless-5-X.Y.Z` and `serverless-6-X.Y.Z`.

There is no `latest` tag, no PyPI package and no GitHub Release. The package `minilake` on PyPI is
the [original project](https://github.com/dmux/minilake).

`release.yml` and `pages.yml` belong to the original project. All their jobs are skipped in a fork.

## Versioning

Semantic versioning, with the caveat that minilake's contract is *fidelity to the Databricks
API*. A change that makes minilake behave more like real Databricks is a fix, even when it
changes what minilake used to return, for example, a duplicate `create` moving from a
silent `200` to `409 ALREADY_EXISTS`. Those go in the changelog.
