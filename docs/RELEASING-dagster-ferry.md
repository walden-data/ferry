# Releasing dagster-ferry

This document describes the secure, repeatable release process for the
`dagster-ferry` Python distribution (the Dagster integration for Ferry).
The distribution name on PyPI is `dagster-ferry`; the Python import is
`dagster_ferry`. It is a pure-Python hatchling package: exactly one
`py3-none-any` wheel plus one sdist per release.

The release workflow lives in
[`.github/workflows/release-dagster-ferry.yml`](../.github/workflows/release-dagster-ferry.yml).
It is a **separate workflow** from the ferry-core `release.yml`, with its
own tag namespace, GitHub environments, and PyPA Trusted Publisher
registrations, creating an independent trust boundary. The ferry-core
workflow is untouched by this pipeline.

## Relationship to ferry-core

`dagster-ferry` depends on `ferry-core>=0.2.0` (the native Rust engine).
**ferry-core MUST be published to production PyPI first.** The release
workflow has a `check-ferry-core` gate job that fails the whole release if
`ferry-core>=0.2.0` is not installable from production PyPI; both publish
jobs `needs:` this gate. Do not co-publish both packages in one workflow.

Release order:

1. Publish `ferry-core` (follow `docs/RELEASING.md`).
2. Publish `dagster-ferry` (follow this document).

## Supported targets

| Artifact | Tag | Notes |
|----------|-----|-------|
| Wheel | `py3-none-any` | Pure-Python; one wheel for all CPython 3.10–3.13. |
| Source | `sdist` | Includes `pyproject.toml`, `dagster_ferry/`, `tests/`, `README.md`. |

There is no per-interpreter or per-platform wheel; the single pure-Python
wheel installs on every supported Python/architecture combo.

## Version source of truth

The version string in
[`integrations/dagster-ferry/dagster_ferry/_version.py`](../integrations/dagster-ferry/dagster_ferry/_version.py)
(`__version__`) is the release source of truth, cross-checked against
`integrations/dagster-ferry/pyproject.toml` `[project] version`. The
release workflow enforces that, on tag events, the Git tag (minus the
`dagster-ferry-v` prefix) matches both.

Versions are **immutable**: once a version is published to PyPI it cannot
be republished. To ship a fix, bump the version and cut a new tag.

## One-time setup (external settings)

The following external controls are **mandatory prerequisites** before
any production release. **Register Trusted Publishers only AFTER the
branch/tag rulesets are in place.**

### 1. GitHub environments

Create two environments in the repository settings
(**Settings → Environments**):

- `testpypi-dagster-ferry`: add an independent reviewer (prevent
  self-review, no admin bypass) and restrict manual dispatches to the
  default branch. TestPyPI is a public namespace. Any writer who can
  dispatch the workflow can obtain the environment-bound OIDC identity
  without an independent gate, creating namespace and
  social-engineering risk on the second index.
- `pypi-dagster-ferry`: **required**: add a required independent reviewer,
  prevent self-review, and disable admin bypass (or limit it to a narrow
  release role). Configure the environment's **Deployment branches and
  tags** rule: select **Selected branches and tags**, then add a **Tag**
  rule with the pattern `dagster-ferry-v*`. Do **not** select "All tagged
  refs". That would allow non-`dagster-ferry-v*` tags to trigger
  production deployments. Only `dagster-ferry-v*` tags must be permitted.

These environment names are distinct from the ferry-core `testpypi` /
`pypi` environments. Approval and tag-restriction rules are
per-environment; entangling them across packages is an anti-pattern.

### 2. Trusted Publisher (PyPI)

Register `dagster-ferry` on PyPI as a Trusted Publisher via
**Account settings → Publishing → Add a new publisher → GitHub**:

| Field | Value |
|-------|-------|
| PyPI Project Name | `dagster-ferry` |
| Owner | `walden-data` |
| Repository name | `ferry` |
| Workflow filename | `release-dagster-ferry.yml` |
| Environment name | `pypi-dagster-ferry` |

### 3. Trusted Publisher (TestPyPI)

Register `dagster-ferry` on TestPyPI the same way, using environment name
`testpypi-dagster-ferry`. TestPyPI is a separate index; a PyPI
registration does not cover it.

### 4. Protected `main` branch and `dagster-ferry-v*` tag ruleset (mandatory)

**Protected `main` branch ruleset**: already required for ferry-core
releases; see `docs/RELEASING.md`. The same ruleset protects `main` for
both pipelines.

**Protected `dagster-ferry-v*` tag ruleset**: create a ruleset targeting
tag pattern `dagster-ferry-v*` that:

- Restricts who can create, update, or delete tags to a designated
  release role (e.g. maintainers).
- Prohibits tag updates and deletion (tags are immutable).
- Has no bypass by admins, or a tightly limited bypass.

The workflow additionally verifies at publish time that the tagged commit
is an ancestor of `origin/main` (see the ancestry check in `publish-pypi`).
Tag protection alone does not prove commit ancestry or prior code review.
The combination of branch protection, tag protection, and the workflow's
ancestry check closes this gap.

### 5. CODEOWNERS for workflows and release controls (mandatory)

In a public repository, a fork PR can propose changing the trusted
release workflow. General PR review alone does not guarantee review by
the release/security owner. Create a `CODEOWNERS` file at the repository
root (or under `.github/`) that assigns the release/security owner team
to:

- `.github/workflows/release-dagster-ferry.yml`
- `.github/workflows/release.yml`
- `.github/workflows/build-constraints.txt`
- `docs/RELEASING-dagster-ferry.md`
- `docs/RELEASING.md`

Require code-owner review for these paths in the protected-`main`
ruleset. Protect `CODEOWNERS` itself with the same owner set so a fork
PR cannot weaken the ownership gate.

## Release procedure

### 1. Bump the version

Update the version in **both** places (the workflow guard requires them
to match):

- `integrations/dagster-ferry/dagster_ferry/_version.py` → `__version__`
- `integrations/dagster-ferry/pyproject.toml` → `[project] version`

Commit the bump on `main` and merge via a reviewed PR.

### 2. Ensure ferry-core is published

Confirm `ferry-core>=0.2.0` is installable from production PyPI (follow
`docs/RELEASING.md` first). The `check-ferry-core` gate enforces this
automatically, but verifying up front avoids a failed run.

### 3. Optional dry run (build, validate, e2e)

Trigger the **Release dagster-ferry** workflow manually
(**Actions → Release dagster-ferry → Run workflow**) with `dry_run` left
at its default `true`. This builds, validates, and runs a dry-run
compatibility check that installs a locally built ferry-core wheel plus
the validated dagster-ferry wheel and runs the e2e suite. A dry run does
NOT require ferry-core on PyPI and does NOT enable any publish job.

### 4. Optional TestPyPI publication

Trigger the workflow with `dry_run` unchecked. This runs the full
pre-publish chain (validate, ferry-core gate, compatibility matrix,
sdist install) and publishes to TestPyPI only. The `testpypi-dagster-ferry`
environment requires an independent reviewer.

`dagster-ferry` has runtime dependencies (`dagster>=1.8.10`,
`ferry-core>=0.2.0`) that are **not** available on TestPyPI. The safe
verification path is `--no-deps` from TestPyPI, then deps from production
PyPI. **Never use `--extra-index-url`** with TestPyPI: that allows any
package on either index to shadow the intended source (dependency
confusion).

```bash
uv venv verify-env
source verify-env/bin/activate
# Install dagster-ferry from TestPyPI with no deps.
uv pip install --no-deps \
  --index-url https://test.pypi.org/simple/ \
  dagster-ferry==<VERSION>
# Install runtime deps from production PyPI only.
uv pip install \
  --index-url https://pypi.org/simple/ \
  "ferry-core>=0.2.0" "dagster>=1.8.10"
python -c "import dagster_ferry; print(dagster_ferry.__version__, dagster_ferry.__all__)"
```

### 5. Production release

Push a Git tag matching the version:

```bash
git tag dagster-ferry-v<VERSION>
git push origin dagster-ferry-v<VERSION>
```

The `dagster-ferry-v*` tag **push** triggers the workflow. A manual
`workflow_dispatch` against a tag ref cannot trigger production
publication: every production job also requires
`github.event_name == 'push'`.

The `pypi-dagster-ferry` environment requires an independent reviewer to
approve publication. **Reviewers must inspect the tagged commit and the
validated artifact SHA-256 manifest (printed in the validate job logs)
before approval.**

After publication, the `verify-pypi` job installs the exact version from
PyPI (which also resolves `ferry-core>=0.2.0` and `dagster>=1.8.10` from
production PyPI) and imports the package, proving normal dependency
resolution works end-to-end.

### 6. Verify

Confirm the version appears at
<https://pypi.org/project/dagster-ferry/#history> and that the
`verify-pypi` and `compatibility` workflow jobs passed.

The `verify-pypi` job downloads the validated SHA-256 manifest, queries
PyPI JSON for the exact two filenames and SHA-256 digests, and requires
equality with the validated manifest. It then runs the official
`pypi-attestations` verifier (pinned to version 0.0.30) to
cryptographically verify the attestation signature, Fulcio certificate
chain, subject digest, and Rekor transparency evidence. The
`--repository` flag enforces that the signing identity matches this
repository. Verification fails closed after bounded retries: a missing
or mismatched attestation fails the release and requires yank and a new
version.

PEP 740 digital attestations are generated and uploaded automatically by
the `pypa/gh-action-pypi-publish` action using Sigstore. The
attestations cryptographically bind each distribution file's digest to
this repository, workflow, job, and commit via the OIDC identity.

Consumers and maintainers can inspect attestations through:

- **PyPI web UI**: each release file's page at
  <https://pypi.org/project/dagster-ferry/#files> shows a "Provenance"
  section with attestation details when attestations are present.
- **PyPI Integrity API**: provenance for a specific distribution file is
  available at
  `https://pypi.org/integrity/dagster-ferry/<VERSION>/<FILENAME>/provenance`,
  where `<FILENAME>` is the exact wheel or sdist filename. See the
  [PyPI Integrity API documentation](https://docs.pypi.org/api/integrity/).

## Recovery

### Yank a broken release

Yanking is performed through the **PyPI web UI** (there is no CLI
subcommand for yanking):

1. Go to <https://pypi.org/manage/project/dagster-ferry/releases/>.
2. Find the version to yank.
3. Click **Yank**.

Yanking hides the version from default `pip install` (without a version
specifier) but keeps it downloadable for pinned installs.

### Patch release (immutable release / yank recovery)

Releases are immutable; never overwrite or force-push a tag for an
already-released version. To recover:

1. Yank the broken version (above) if it should not be the default
   install target.
2. Bump the version (patch segment) in `_version.py` and `pyproject.toml`.
3. Commit on `main` via a reviewed PR.
4. Cut a new `dagster-ferry-v<NEW_VERSION>` tag and push it.

The production publish job does **not** use `skip-existing`, so a
duplicate version fails loudly. This is the correct behavior for an
immutable release index. TestPyPI also does not use `skip-existing`;
use a fresh version for each exercise.

## TestPyPI caveats

- TestPyPI is a separate, less-trusted package index. Do not treat it as
  a namespace-equivalent mirror of PyPI.
- The `testpypi-dagster-ferry` environment requires an independent
  reviewer (prevent self-review, no admin bypass) because the OIDC
  identity it grants can publish the project namespace on TestPyPI.
  Restrict manual dispatches to the default branch.
- `dagster-ferry` has runtime dependencies (`dagster>=1.8.10`,
  `ferry-core>=0.2.0`) that are **not** on TestPyPI. The safe
  verification path is `--no-deps` against
  `--index-url https://test.pypi.org/simple/` then deps from
  `--index-url https://pypi.org/simple/` (see above). **Never**
  `--extra-index-url` (dependency confusion).
- Neither the TestPyPI nor the production publish job uses
  `skip-existing`. Duplicates fail loudly on both indexes. Use a fresh
  version for every TestPyPI exercise. A broken release requires yank
  and a new version; never overwrite or force-push a tag.

## sdist portability (uv.sources)

`integrations/dagster-ferry/pyproject.toml` carries a `[tool.uv.sources]`
table that links `ferry-core` to the in-tree PyO3 source for local
development. The sdist built by hatchling **does** include
`pyproject.toml` (and therefore the `[tool.uv.sources]` table). This is
safe and does not leak a local-path dependency into published metadata:

- The published `Requires-Dist` (in wheel METADATA and sdist PKG-INFO)
  stays `ferry-core>=0.2.0` (registry). The validation job asserts no
  local-path markers (`file://`, `@ `, `../../crates`, `editable`,
  `path:`) appear in published metadata.
- `[tool.uv.sources]` is a **uv-only** table: `pip` ignores it entirely,
  so a standard PEP 517 `pip install <sdist>` never resolves a
  local-path dependency.
- `uv` only reads `[tool.uv.sources]` during dependency resolution (not
  during a `--no-deps` install). The relative path
  `../../crates/ferry-python` does **not** exist relative to the
  extracted sdist location, so `uv` cannot follow it. It falls back to
  the registry and fails correctly if `ferry-core` is unavailable.
- The validation job proves this empirically: it does a clean
  `uv pip install --no-deps <sdist>` in a venv under `$RUNNER_TEMP` and
  verifies the installed package resolves inside that venv (via
  `importlib.metadata`), not the checkout.

The release `sdist-install` job additionally installs the validated
sdist with deps from production PyPI and runs the e2e suite from a
neutral cwd, proving a full sdist install works end-to-end.

## Security notes

- No PyPI API tokens are stored in GitHub secrets. Publication uses
  [Trusted Publishing](https://docs.pypi.org/trusted-publishers/) (OIDC).
- Default workflow permissions are `contents: read`. The
  `id-token: write` permission is granted only on the `publish-testpypi`
  and `publish-pypi` jobs (job-level, not workflow-level).
- All third-party GitHub Actions are pinned to immutable commit SHAs with
  human-readable version comments (reused from the ferry-core
  `release.yml` where actions overlap, and SHA-pinned in `ci.yml` for the
  floor job). Updates are deliberate, reviewed PRs.
- `uv` is pinned to an exact reviewed version via `setup-uv`, with cache
  explicitly disabled (`enable-cache: false`) on all release jobs. The
  build backend is hash-locked: `build-constraints.txt` pins
  `hatchling==1.27.0` and every transitive build dependency (`packaging`,
  `pluggy`, `pathspec`, `trove-classifiers`) with SHA-256 hashes. The
  build uses `uv build --build-constraints <file> --require-hashes
  --default-index https://pypi.org/simple/ --no-config` so every
  resolved build requirement must carry a matching hash and no
  unlisted transitive dependency can be resolved. `twine` and
  `packaging` are pinned to exact versions in the validation step.
- The `check-ferry-core` gate builds an immutable manifest of every
  non-yanked ferry-core release file and its trusted SHA-256 digest.
  Each downstream cell downloads the interpreter-compatible ferry-core
  wheel from production PyPI, verifies its digest against the gate
  manifest, then installs the local verified wheel with
  `--no-index --no-deps`. This binds each platform-specific wheel to
  the gate's approved release-file manifest. The gate is skipped on dry
  runs so pre-ferry-core build validation works.
- Artifacts are built once and promoted into publish jobs; publication
  never rebuilds.
- A SHA-256 manifest of the validated artifact set is produced after
  validation and verified in each publish job before upload,
  cryptographically binding the validated bytes to the published bytes.
  The publish jobs also enforce that the staging directory contains
  exactly the manifest subjects (fail-closed: no extra files).
- The validator parses METADATA and PKG-INFO structurally (RFC 822) and
  enforces an exact runtime-dependency allowlist (`dagster>=1.8.10`,
  `ferry-core>=0.2.0`) with no extras, no markers, no duplicates, and a
  matching `Requires-Python` field. It also rejects unsafe archive
  members: duplicate names, absolute paths, `..` components,
  backslashes, and NULs. For sdists it rejects symlinks, hardlinks,
  devices, and members outside the sdist root. A malicious or
  accidental extra dependency or unsafe archive cannot pass validation.
- Production publication is gated on the ferry-core gate, the full
  compatibility matrix, and the sdist install all succeeding.
- The `pypi-dagster-ferry` environment requires an independent human
  reviewer, restricts deployments to `dagster-ferry-v*` tags, and the
  workflow verifies the tagged commit is reachable from `origin/main`.
  Protected `main` and `dagster-ferry-v*` tag rulesets are mandatory.
- PEP 740 digital attestations are generated by the official
  `pypa/gh-action-pypi-publish` action (`attestations: true` explicitly
  set) and uploaded alongside the distribution files. The `verify-pypi`
  job runs the official `pypi-attestations` verifier (pinned to
  0.0.30) to cryptographically verify the attestation signature, Fulcio
  certificate chain, subject digest, and Rekor transparency evidence
  against the expected repository identity. Verification fails closed
  after bounded retries. A missing or mismatched attestation fails the
  release and requires yank and a new version.
- The `check-ferry-core` gate fails the release if
  `ferry-core>=0.2.0` is not installable from production PyPI, enforcing
  the coordinated ferry-core-first release order.