# Toolchain, Dependencies, Security and CI Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** graphite-clickhouse builds on supported Go, has no reachable vulnerabilities, keeps ClickHouse credentials out of URLs and debug output, limits untrusted HTTP input, and has current CI/release/Docker workflows matching carbon-clickhouse.

**Architecture:** No functional redesign. Module upgrades, two hardening changes at the HTTP edges (server limits, credential handling at the single ClickHouse request choke point in `helper/clickhouse`), golangci-lint `standard`, workflows rewritten after carbon-clickhouse's.

**Tech Stack:** Go 1.26/1.27, GitHub Actions, Docker, nfpm.

**Spec:** `docs/superpowers/specs/2026-12-10-modernization-design.md` (section 3). Depends on: `plans/2026-12-10-prometheus-remote-read.md` merged (Prometheus tree already gone). Template: `~/workspace/vibe/carbon-clickhouse/.github/workflows/*`, `Dockerfile`, `.golangci.yml`, `Makefile`.

## Global Constraints

- `go.mod`: `go 1.26.0`, no `toolchain` directive. No vendoring (this repo never vendored).
- Dependencies: every direct dependency to its latest version **within its current major** (`go get <mod>@latest` per module, not `-u ./...` across majors); indirect `golang.org/x/*`, `google.golang.org/grpc`, `klauspost/compress` latest. Keep `pelletier/go-toml` on v1 (config encoder API), `BurntSushi/toml` → v1.6.0 (used by `tagger/rule.go`).
- `govulncheck ./...` → "No vulnerabilities found" in symbol results after Task 1.
- HTTP servers (main, pprof, Prometheus from Plan 2): `ReadHeaderTimeout: 10 * time.Second`, `IdleTimeout: 2 * time.Minute`; main and Prometheus handlers wrapped in `http.MaxBytesHandler(h, maxRequestBodySize)` with `const maxRequestBodySize = 16 << 20`; over limit → 413.
- ClickHouse credentials: taken from DSN userinfo (`http://user:pass@host`) or query params `user`/`password`, removed from the URL, sent as `X-ClickHouse-User` / `X-ClickHouse-Key` headers. Existing DSNs keep working unchanged.
- Redaction placeholder: `xxxxx` (password only; user names stay visible).
- Action majors, nfpm, images, packagecloud targets: exactly as in carbon-clickhouse master `1dc838c` (`checkout@v7`, `setup-go@v7`, `upload-artifact@v7`, `download-artifact@v8`, `codeql-action@v4`, `docker/metadata-action@v6`, `login@v4`, `build-push@v7`, `setup-buildx@v4`, `softprops/action-gh-release@v3`, `golangci-lint-action@v9` with `v2.16.0`, nfpm `v2.49.1`, `golang:1.27-alpine3.25` / `alpine:3.25`, el/8,9,10, ubuntu jammy/noble, debian bookworm/trixie).
- Tests: `nice -n 19 go test -race -p 4 ./...`; never more than 4 parallel jobs; temp files only under `/tmp`.

## Review Focus

1. **DSN with both userinfo and `user=` param** → query param wins (ClickHouse's own precedence for HTTP is header > params; we pick one deterministically) and neither appears in the outgoing URL. Test: Task 2 `TestCredentialsToHeadersBoth`.
2. **Password with URL-special characters** (`p@ss:w/rd%`) → header carries the decoded password. Test: Task 2 `TestCredentialsToHeadersEscaped`.
3. **Network error to ClickHouse** → logged error string contains no password. Test: Task 2 `TestQueryErrorHasNoPassword` (DSN to a closed port, check `err.Error()`).
4. **`/debug/config` with `[[data-table]]` URLs and `query-params` URLs** → every URL field is redacted, not only `[clickhouse] url`. Test: Task 2 `TestRedactedConfigAllURLs`.
5. **Large legitimate render POST** (many targets, < 16 MiB) still works; 17 MiB → 413. Test: Task 3 `TestMainHandlerBodyLimit`.

---

### Task 1: Go version and dependency upgrades

**Files:**
- Modify: `go.mod`, `go.sum`, any `.go` file a dependency upgrade breaks.

**Interfaces:** none new.

- [ ] **Step 1:** record baseline: `govulncheck ./... | grep -c '^Vulnerability'` and `nice -n 19 go test -p 4 ./... ` (must be green before upgrading).
- [ ] **Step 2:** `go mod edit -go=1.26.0`; `go get` per Global Constraints; `go mod tidy`; fix compile errors.
- [ ] **Step 3:** `go vet ./...` clean; `nice -n 19 go test -race -p 4 ./...` PASS; `TZ=Etc/GMT-5` and `TZ=Etc/GMT+5` runs PASS; `make && ./graphite-clickhouse -config-print-default > /tmp/gch.conf && ./graphite-clickhouse -config /tmp/gch.conf -check-config`; `make config && git diff --exit-code doc/ deploy/` (or commit regenerated docs if defaults text changed); govulncheck → none (paste summary).
- [ ] **Step 4:** e2e smoke: `make e2e-cch-image e2e-test && ./e2e-test -config tests -clickhouse 26.8 -abort` PASS.
- [ ] **Step 5:** commit `build: require Go 1.26, upgrade dependencies`.

---

### Task 2: ClickHouse credentials out of URLs; redacted /debug/config

**Files:**
- Create: `helper/clickhouse/credentials.go`, `helper/clickhouse/credentials_test.go`, `config/redact.go`, `config/redact_test.go`
- Modify: `helper/clickhouse/clickhouse.go` (both request builders, ~L280-320 and ~L470-482), `helper/clickhouse/external-data.go` (debug curl line: add `-H 'X-ClickHouse-User: <user>'`, never the key), `graphite-clickhouse.go` (`/debug/config` handler)

**Interfaces:**
- Produces:
  - `func extractCredentials(u *url.URL) (user, password string, ok bool)` — strips `u.User` and `user`/`password` query params from `u` in place.
  - `func setCredentialHeaders(h http.Header, user, password string)`.
  - `func RedactURL(raw string) string` (in `config`) — replaces the password in userinfo and the `password` query param with `xxxxx`; unparsable input → `"<unparsable url>"`.
  - `func (c *Config) Redacted() *Config` — deep enough copy that every ClickHouse URL field (`ClickHouse.URL`, `ClickHouse.IndexURL`/`TaggedURL`/… whatever exists, each `DataTable` URL, each `QueryParam.URL`) passes through `RedactURL`; the original config is untouched.
- `/debug/config` marshals `cfg.Redacted()`.

- [ ] **Step 1: Write failing tests:**
  - `TestCredentialsToHeadersUserinfo`: `http://u:p@h:8123/?x=1` → URL `http://h:8123/?x=1`, headers `X-Clickhouse-User: u`, `X-Clickhouse-Key: p`.
  - `TestCredentialsToHeadersParams`: `http://h/?user=u&password=p&cancel_http_readonly_queries_on_client_close=1` → URL keeps only the cancel param.
  - `TestCredentialsToHeadersBoth`: userinfo `a:b`, params `user=u&password=p` → headers `u`/`p`.
  - `TestCredentialsToHeadersEscaped`: `http://u:p%40ss%3Aw%2Frd%25@h/` → key `p@ss:w/rd%`.
  - `TestCredentialsNone`: no creds → no headers, URL unchanged.
  - `TestQueryErrorHasNoPassword`: `clickhouse.Query` with DSN `http://u:secret@127.0.0.1:<closed port>/` → error, `!strings.Contains(err.Error(), "secret")`.
  - `TestQuerySendsHeaders`: `httptest.Server` records the request → headers set, `r.URL.RawQuery` has no `password`.
  - `TestRedactURL` table (userinfo, param, both, none, unparsable).
  - `TestRedactedConfigAllURLs`: config with secrets in `[clickhouse] url`, a `[[data-table]] url`, a `query-params` url → `json.Marshal(cfg.Redacted())` contains no `secret`; original `cfg.ClickHouse.URL` still contains it.
  - `TestDebugConfigRedacted` (package `main`, `httptest` against the handler; extract the handler to `func debugConfigHandler(cfg *config.Config) http.HandlerFunc`).
- [ ] **Step 2:** run → FAIL.
- [ ] **Step 3:** implement; apply `extractCredentials` + `setCredentialHeaders` right after `url.Parse(dsn)` in both request builders.
- [ ] **Step 4:** `nice -n 19 go test -race -p 4 ./helper/clickhouse/ ./config/ .` PASS; e2e smoke as Task 1 Step 4 (the e2e ClickHouse uses `default` without password — also run once with `tests/tls`, which uses credentials if it does; otherwise note it).
- [ ] **Step 5:** commit `fix(security): send ClickHouse credentials as headers; redact /debug/config`.

---

### Task 3: HTTP server hardening

**Files:**
- Modify: `graphite-clickhouse.go` (main server L607, pprof L545), `prometheus/run.go`
- Create: `http_limits_test.go` (package `main`)

**Interfaces:**
- Produces: `const maxRequestBodySize = 16 << 20` (package `main`; Prometheus keeps its own read limits from Plan 2 and gets the same timeouts); `func newServer(addr string, h http.Handler) *http.Server` in `graphite-clickhouse.go` used for main and pprof (pprof: `http.DefaultServeMux`, no body limit).

- [ ] **Step 1: Write failing tests:** `TestNewServerTimeouts` (fields equal constants); `TestMainHandlerBodyLimit`: wrap the real mux (extract `func newMux(cfg *config.Config, app *App) http.Handler`) and POST 17 MiB to `/metrics/find/` → 413; POST 1 MiB form → not 413.
- [ ] **Step 2:** run → FAIL. **Step 3:** implement. **Step 4:** `nice -n 19 go test -race -p 4 .` PASS.
- [ ] **Step 5:** commit `fix(http): header/idle timeouts and 16 MiB body limit`.

---

### Task 4: golangci-lint v2 `standard`

**Files:**
- Modify: `.golangci.yml` (replace with carbon-clickhouse's, adjusting `exclude-functions` and the `cmd/e2e-test/` exclusion), any file with findings.

- [ ] **Step 1:** copy config; `golangci-lint run ./...` → list findings (paste count per linter).
- [ ] **Step 2:** fix findings. Real bugs (unchecked errors that lose data, ineffective assignments hiding logic errors) get a one-line note each in the commit body; no `//nolint` without a reason comment.
- [ ] **Step 3:** `golangci-lint run ./...` clean; `nice -n 19 go test -race -p 4 ./...` PASS.
- [ ] **Step 4:** commit `chore: golangci-lint v2 standard config; fix its findings`.

---

### Task 5: CI, release, Docker, packaging; docs

**Files:**
- Delete: `.github/workflows/tests.yml`, `.github/workflows/lint.yml` (merged into `ci.yml`)
- Create: `.github/workflows/ci.yml`, `.github/dependabot.yml`, `.dockerignore`
- Modify: `.github/workflows/{release,docker,codeql,tests-sd}.yml`, `Dockerfile`, `Makefile`, `nfpm.yaml` (if paths need it), `README.md` (badges, schema examples), `doc/index-table.md`, `deploy/doc/config.md` (schema examples) → `make config`

**Decisions:**
- `ci.yml` = carbon-clickhouse's `ci.yml` structure: `lint` (mod tidy diff + golangci-lint), `test` (matrix `oldstable`,`stable`; race + coverage; config print/check; `make config && git diff --exit-code`), `test-timezones` (same six zones), `integration` (the matrix job from Plan 1 moved here, action majors bumped), `govulncheck`, `packages`, `package-test` (same images/arches; smoke: `graphite-clickhouse -version`, systemd unit present, LICENSE in manifest, `-check-config` on the shipped config, shipped config equals `-config-print-default`).
- `tests-sd.yml`: action majors bumped, `permissions: contents: read`, concurrency group.
- `Dockerfile`: carbon-clickhouse's, with user `graphite`, binary `/usr/bin/graphite-clickhouse`, `CMD ["graphite-clickhouse"]`; `docker.yml` smoke test checks `id -un` = `graphite`.
- `Makefile`: drop `TEMPDIR`, `GO_BUILD_FLAGS ?= -trimpath`, packagecloud targets per Global Constraints and only when `PACKAGECLOUD_TOKEN` is set.
- Docs schema examples: data tables with `PARTITION BY toYYYYMM(Date)` and codecs as in Plan 1 Task 3; cite https://clickhouse.com/docs/best-practices.

- [ ] **Step 1:** write the files.
- [ ] **Step 2:** `actionlint` if installed (else YAML parse as in Plan 1); `make clean && make && make DEVEL=1 gox-build`; `podman build -t gch-test:local .` then `podman run --rm gch-test:local graphite-clickhouse -version`, `podman run --rm gch-test:local id -un` = `graphite`, `podman rmi gch-test:local`.
- [ ] **Step 3:** commit `ci: modernise workflows, add govulncheck and dependabot; non-root Docker image`.
- [ ] **Step 4 (controller):** push, open the PR, confirm all workflows green in the fork.
