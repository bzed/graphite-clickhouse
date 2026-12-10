# e2e Foundation Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** `cmd/e2e-test` runs graphite-clickhouse (this tree) with carbon-clickhouse built from the bzed fork against ClickHouse 25.8, 26.8 and latest, locally (docker or rootless podman) and in GitHub Actions.

**Architecture:** Keep the Docker-CLI harness. Make images configurable and fully qualified, build the carbon-clickhouse image from a pinned fork commit, update ClickHouse fixtures for current servers, add a version filter so CI can fan out per ClickHouse version.

**Tech Stack:** Go, Docker/Podman CLI, GitHub Actions, ClickHouse server images.

**Spec:** `docs/superpowers/specs/2026-12-10-modernization-design.md` (section 1)

## Global Constraints

- ClickHouse versions in every `tests/*/test.toml`: exactly `25.8`, `26.8`, `latest`. `issues/daytime` (pins `msaf1980/carbon-clickhouse:tz`, never run in CI) is out of scope and left untouched.
- Images: `docker.io/clickhouse/clickhouse-server`; carbon-clickhouse default `localhost/carbon-clickhouse:e2e`.
- Pinned fork commit: `1dc838cdfa9c3aa73ce320cca091e691553f5081` in `tests/carbon-clickhouse.ref` (one line, full SHA).
- Fork URL: `https://github.com/bzed/carbon-clickhouse.git`.
- `go.mod`: `replace github.com/lomik/carbon-clickhouse => github.com/bzed/carbon-clickhouse v0.0.0-<date>-1dc838cdfa9c` (use `go get github.com/bzed/carbon-clickhouse@1dc838cdfa9c` to learn the exact pseudo-version, then write it as a replace; keep the `require github.com/lomik/carbon-clickhouse` line).
- Local runs: never more than 4 parallel Go jobs (`-p 4`), `nice -n 19`; temp dirs via `mktemp -d /tmp/...`, never under `$HOME`; label containers you create and remove them.
- Do not change graphite-clickhouse production code in this plan. If e2e fails on new ClickHouse because of a product bug, stop and report it with the failing check — do not paper over it in the fixtures.

## Review Focus

1. **carbon-clickhouse image now runs as non-root `carbon`** → it must still write its data/log into the bind-mounted temp dir. Expect: works with docker and rootless podman. Test: Task 1 `TestCarbonRunArgs` asserts `--user <uid>:<gid>` (docker) / `--userns=keep-id` (podman); Task 3 run proves it.
2. **Host without `/etc/timezone`** (Debian 13, Fedora) → carbon container still starts. Test: Task 1 `TestCarbonRunArgsNoTimezoneFile`.
3. **`-clickhouse` filter names a version no test uses** → harness exits non-zero with a message, not "0 tests, success". Test: Task 1 `TestFilterVersionsUnknown`.
4. **ClickHouse `latest` moves under us** → a failure on `latest` only must be visible as such. Test: Task 4 CI matrix job names include the version; `latest` job is not `continue-on-error`.
5. **Stale `localhost/carbon-clickhouse:e2e` image from an older ref** → local runs silently test old code. Test: Task 2 Makefile target always rebuilds and labels the image with the ref (`--label cch-ref=<sha>`); harness logs the label at start.

---

### Task 1: Harness — images, carbon container user, version filter

**Files:**
- Modify: `cmd/e2e-test/clickhouse.go`, `cmd/e2e-test/carbon-clickhouse.go`, `cmd/e2e-test/main.go`, `cmd/e2e-test/e2etesting.go`
- Create: `cmd/e2e-test/args_test.go`

**Interfaces:**
- Produces:
  - `const ClickhouseDefaultImage = "docker.io/clickhouse/clickhouse-server"`; remove `ClickhouseOldImage` and the version-based image switch.
  - `const CchDefaultImage = "localhost/carbon-clickhouse:e2e"`; `CarbonClickhouse.DockerImage` empty → `os.Getenv("CCH_IMAGE")`, then `CchDefaultImage`. `Version` field is dropped from the image reference when the image already contains a tag (`:`after the last `/`).
  - `func (c *CarbonClickhouse) runArgs(docker string, uid, gid int, tz string, haveTimezoneFile bool) []string` — everything after `docker` for `run`; Start uses it. Adds `--label graphite-ch-e2e=1`; docker → `--user uid:gid`; podman (basename of `docker` is `podman`) → `--userns=keep-id`; mounts `/etc/timezone` only when `haveTimezoneFile`.
  - Same label on the ClickHouse container.
  - Flag `-clickhouse <comma list>`; `func filterVersions(all map[string]bool, want []string) (map[string]bool, error)` — error lists unknown versions.

- [ ] **Step 1: Write failing tests** in `cmd/e2e-test/args_test.go`:
  - `TestCarbonRunArgsDocker`: `runArgs("docker", 1000, 1000, "UTC", true)` contains `"--user","1000:1000"`, `"--label","graphite-ch-e2e=1"`, `"/etc/timezone:/etc/timezone:ro"`, last element `localhost/carbon-clickhouse:e2e` (with `CCH_IMAGE` unset via `t.Setenv("CCH_IMAGE","")`).
  - `TestCarbonRunArgsPodman`: `runArgs("/usr/bin/podman", ...)` contains `"--userns=keep-id"`, not `--user`.
  - `TestCarbonRunArgsNoTimezoneFile`: `haveTimezoneFile=false` → no element contains `/etc/timezone`.
  - `TestCarbonImageFromEnv`: `t.Setenv("CCH_IMAGE","ghcr.io/x/cch:abc")` → last arg `ghcr.io/x/cch:abc`.
  - `TestFilterVersions`: `{25.8,26.8,latest}` with `["26.8"]` → `{26.8}`; with nil → all.
  - `TestFilterVersionsUnknown`: `["24.2"]` → error mentioning `24.2`.
- [ ] **Step 2:** `nice -n 19 go test -p 4 ./cmd/e2e-test/` → FAIL (undefined).
- [ ] **Step 3:** implement per Interfaces; `main.go` applies `filterVersions` after collecting versions, exits 1 on error.
- [ ] **Step 4:** `nice -n 19 go test -p 4 ./cmd/e2e-test/` → PASS; `go vet ./cmd/e2e-test/`.
- [ ] **Step 5:** commit `test(e2e): qualified images, configurable carbon-clickhouse image, version filter`.

---

### Task 2: Build carbon-clickhouse from the pinned fork; go.mod replace

**Files:**
- Create: `tests/carbon-clickhouse.ref`, `tests/build-cch-image.sh`
- Modify: `Makefile`, `go.mod`, `go.sum`, `cmd/e2e-test/main.go` (log image label)

**Interfaces:**
- `tests/build-cch-image.sh` (bash, `set -euf -o pipefail`, shellcheck-clean). Env: `DOCKER` (default `docker`), `CCH_SRC` (optional local checkout), `CCH_IMAGE` (default `localhost/carbon-clickhouse:e2e`). Without `CCH_SRC`: `mktemp -d /tmp/cch-src.XXXXXX`, `git init`, `git fetch --depth 1 https://github.com/bzed/carbon-clickhouse.git "$(cat tests/carbon-clickhouse.ref)"`, checkout `FETCH_HEAD`, trap-remove the dir. Builds with `$DOCKER build --label cch-ref=<sha> -t "$CCH_IMAGE" <src>`; with `CCH_SRC` the label is `git -C "$CCH_SRC" rev-parse HEAD` plus `-dirty` if `git status --porcelain` is non-empty.
- Makefile: `e2e-cch-image:` runs the script; `e2e-test:` unchanged (binary only).
- main.go: at start, `docker image inspect --format '{{index .Config.Labels "cch-ref"}}' <image>` and log it (warn when it differs from `tests/carbon-clickhouse.ref` and `CCH_SRC` is unset).

- [ ] **Step 1:** write the ref file, the script, the Makefile target; `shellcheck tests/build-cch-image.sh` clean.
- [ ] **Step 2:** `go mod edit -replace` per Global Constraints; `go mod tidy`; `nice -n 19 go build -p 4 ./... && nice -n 19 go test -p 4 ./config/...` → PASS (config imports carbon `helper/config`).
- [ ] **Step 3:** `DOCKER=podman make e2e-cch-image` (or docker) → image exists; `podman image inspect --format '{{index .Config.Labels "cch-ref"}}' localhost/carbon-clickhouse:e2e` prints the pinned SHA; `podman run --rm localhost/carbon-clickhouse:e2e carbon-clickhouse -version`.
- [ ] **Step 4:** commit `test(e2e): build carbon-clickhouse from the pinned bzed fork; use the fork in go.mod`.

---

### Task 3: ClickHouse 25.8 / 26.8 / latest and fixtures

**Files:**
- Modify: every `tests/*/test.toml` with `[[test.clickhouse]]`; `tests/clickhouse/rollup{,_tls}/{config.xml,users.xml,init.sql}`

**Decisions:**
- Replace all `[[test.clickhouse]]` blocks by three: `version = "25.8"`, `"26.8"`, `"latest"`, same `dir` (and `tz` if a block had one).
- XML root `<clickhouse>` instead of `<yandex>`. Remove settings ClickHouse 25.8+ rejects or ignores with a startup warning (profile-level `background_pool_size`, `background_schedule_pool_size`, anything else the server log flags) — keep everything else.
- `init.sql` data tables (`graphite`, `graphite_reverse`): `PARTITION BY toYYYYMM(Date)`, codecs `Time UInt32 CODEC(DoubleDelta, ZSTD)`, `Value Float64 CODEC(Gorilla, ZSTD)`, `Timestamp UInt32 CODEC(DoubleDelta, ZSTD)`; index/tag tables: `PARTITION BY toYYYYMM(Date)`. Keep ORDER BY and engines unchanged.

- [ ] **Step 1:** apply the changes.
- [ ] **Step 2:** build: `make e2e-test` and `make` (graphite-clickhouse binary).
- [ ] **Step 3:** run per version, recording results: `for v in 25.8 26.8 latest; do DOCKER_E2E=podman nice -n 19 ./e2e-test -config tests -clickhouse $v -abort; done` (docker if present). Expected: all PASS. On failure: if ClickHouse rejects a config/schema line → fix the fixture; if graphite-clickhouse returns wrong data → stop and report (Global Constraints).
- [ ] **Step 4:** clean up: `podman ps -a --filter label=graphite-ch-e2e=1` empty; remove the `e2e-test` binary.
- [ ] **Step 5:** commit `test(e2e): ClickHouse 25.8/26.8/latest; current XML and best-practice test schemas`.

---

### Task 4: GitHub Actions integration job

**Files:**
- Modify: `.github/workflows/tests.yml`

**Decisions:**
- Remove the `Integration tests` step from the `tests` job. New job `integration`: `runs-on: ubuntu-latest`, `strategy: { fail-fast: false, matrix: { clickhouse: ["25.8", "26.8", "latest"] } }`, name `Integration (ClickHouse ${{ matrix.clickhouse }})`.
- Steps: `actions/checkout@v4` (Plan 3 bumps majors), `actions/setup-go@v5` `go-version: stable`, `make e2e-cch-image`, `make && make e2e-test`, `./e2e-test -config tests -clickhouse ${{ matrix.clickhouse }} -abort -rmi`.
- On failure, upload `/tmp/graphite-clickhouse*/**/*.log` and `/tmp/carbon-clickhouse*/**/*.log` with `actions/upload-artifact@v4` (`if: failure()`), name `e2e-logs-${{ matrix.clickhouse }}`.

- [ ] **Step 1:** edit the workflow; validate with `actionlint` if installed, else `python3 -I -c 'import yaml,sys; yaml.safe_load(open(sys.argv[1]))' .github/workflows/tests.yml`.
- [ ] **Step 2:** commit `ci: e2e integration job per ClickHouse version with the forked carbon-clickhouse`.
- [ ] **Step 3 (controller):** push the branch, open the PR, confirm the three integration jobs pass.
