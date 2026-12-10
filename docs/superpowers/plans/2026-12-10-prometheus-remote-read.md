# Prometheus remote_read Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** graphite-clickhouse serves Prometheus remote_read (`POST /api/v1/read`) from its own small handler; the embedded Prometheus server (PromQL, UI, API) and its dependency tree are gone.

**Architecture:** The `prometheus` package keeps the tagged lookup and fetch path (`finder.FindTagged` → `data.MultiTarget.Fetch`) and replaces the `storage.Storage`/`web` plumbing with an `http.Handler` that decodes a snappy `prompb.ReadRequest`, answers each query with `prompb.TimeSeries` samples, and returns a snappy `prompb.ReadResponse`.

**Tech Stack:** Go, `github.com/prometheus/prometheus/prompb` (only), `github.com/klauspost/compress/snappy`, e2e with `docker.io/prom/prometheus`.

**Spec:** `docs/superpowers/specs/2026-12-10-modernization-design.md` (section 2). Depends on: `plans/2026-12-10-e2e-foundation.md` merged.

## Global Constraints

- Endpoint: `POST /api/v1/read` on `[prometheus] listen` (default stays `":9092"`). Any other path → 404; non-POST → 405.
- Request: `Content-Encoding: snappy` protobuf `prompb.ReadRequest`. Compressed body limit `maxReadRequestSize = 4 << 20` (4 MiB), decoded limit `maxReadRequestDecodedSize = 32 << 20` (32 MiB) checked with `snappy.DecodedLen` before decoding; over → 413; malformed → 400.
- Response: `prompb.ReadResponse` with one `QueryResult` per query, in request order; headers `Content-Type: application/x-protobuf`, `Content-Encoding: snappy`. Only the SAMPLES response type is produced, whatever `AcceptedResponseTypes` says.
- Time range per query comes from `Query.StartTimestampMs`/`EndTimestampMs`; `Query.Hints` may be nil and only supplies `StepMs` (default 60000).
- Labels: path `name?k1=v1&k2=v2` → `__name__=name`, `k1=v1`, `k2=v2`, sorted by name; a path that fails to parse → only `__name__=<path>`.
- Samples: ascending timestamp (ms = seconds × 1000), NaN values skipped, series with no samples omitted.
- Concurrency: `remote-read-concurrency-limit` (default 10) concurrent requests; `0` = unlimited; when full, wait until the request context is done → 503.
- Limiter: reuse `data.GetQueryLimiterFrom("", cfg, from, until)`; limiter timeout → 503; errors of type `*errs.ErrorWithCode` (`helper/errs`, used by the finder, e.g. `ErrCostlySeriesByTag` → 403) → their code; other ClickHouse errors → 500 with the error text.
- Server: `ReadHeaderTimeout: 10 * time.Second`, `IdleTimeout: 2 * time.Minute`.
- Config: `external-url`, `page-title`, `lookback-delta` stay decodable (so `-exact-config` keeps loading old files) but are deprecated via `checkDeprecations` with message `"<key> in [prometheus] is ignored: the embedded Prometheus UI/API was removed, only remote_read is served"`.
- After Task 2: `go list -deps . | grep github.com/prometheus/prometheus/` prints only `prompb` and `model/...` packages; `go.mod` has no `lomik/prometheus-ui-static`, no `k8s.io/klog` replaces, no `linodego` exclude.
- Tests: `nice -n 19 go test -race -p 4 ./...`; temp files only under `/tmp` / `t.TempDir()`.

## Review Focus

1. **Paths written by carbon-clickhouse's remote_write receiver** (URL-escaped values like `path=%2Fvar%2Flog`, `__name__` with `:`) → labels round-trip exactly. Test: Task 1 `TestLabelsEscaped`, and the e2e check in Task 3 uses a label value with `/` and space.
2. **Query with no positive matcher** (`job!="x"`, or only `=""`/`=~".*"`) → the tagged finder would run an unindexed full scan of the tag table; reject with 400 `"at least one matcher must select a non-empty value"` before touching ClickHouse (PromQL itself rejects such selectors, so only hand-made requests hit this). Test: Task 1 `TestReadOnlyNegativeMatchers`.
3. **Prometheus sends `EndTimestampMs` far in the future / `StartTimestampMs` 0** → clamped to the Date range like the old `timeRange` (0 → `until - tagged-autocomplete-days`). Test: Task 1 `TestQueryTimeRange` table.
4. **Two queries in one request** (Prometheus batches `remote_read` selects) → results stay in request order and do not mix series. Test: Task 1 `TestReadTwoQueriesOrder`.
5. **Client cancels** (Prometheus query timeout) → ClickHouse query context is cancelled, concurrency slot released. Test: Task 1 `TestReadReleasesSlotOnCancel`.

---

### Task 1: remote_read handler

**Files:**
- Create: `prometheus/remote_read.go`, `prometheus/remote_read_test.go`
- Modify: `prometheus/labels.go`, `prometheus/labels_test.go`, `prometheus/matcher.go`, `prometheus/querier_select.go` (keep only what the handler reuses: rename to `prometheus/fetch.go`), `prometheus/querier_select_test.go` → `prometheus/fetch_test.go`

**Interfaces:**
- Produces:
  - `func NewReadHandler(cfg *config.Config) *ReadHandler`; `func (h *ReadHandler) ServeHTTP(w http.ResponseWriter, r *http.Request)`.
  - `type ReadHandler struct { cfg *config.Config; sem chan struct{}; fetch func(ctx context.Context, q *prompb.Query) ([]*prompb.TimeSeries, error) }` — `fetch` defaults to `h.fetchClickHouse`; tests replace it.
  - `func queryTimeRange(cfg *config.Config, q *prompb.Query) (from, until int64)` (seconds; replaces `Querier.timeRange`, same clamping rules, `timeNow` var kept for tests).
  - `func Labels(path string) []prompb.Label` (sorted; replaces the `labels.Labels` version).
  - `func makeTaggedFromPromPB(matchers []*prompb.LabelMatcher) ([]finder.TaggedTerm, error)` (exists; `makeTaggedFromPromQL` deleted).
  - errors: `errBadRequest` wrapping → 400, `errTooLarge` → 413, limiter `context.DeadlineExceeded` → 503.

- [ ] **Step 1: Write failing tests** in `prometheus/remote_read_test.go` (helper `doRead(t, h, *prompb.ReadRequest) (*http.Response, *prompb.ReadResponse)` snappy-encodes and decodes):
  - `TestReadSamples`: fake fetch returns one series `{__name__="up", job="a"}` with samples `(1000,1),(2000,2)` → 200, headers per Global Constraints, `len(Results)==1`, series equal.
  - `TestReadTwoQueriesOrder`: fetch echoes a series named after the first matcher's value; request queries `a`,`b` → results `[a]`,`[b]`.
  - `TestReadNilHints`: query without `Hints` → fetch called, 200.
  - `TestReadBadSnappy` → 400; `TestReadBadProto` (valid snappy of garbage) → 400.
  - `TestReadTooLarge`: body `maxReadRequestSize+1` bytes → 413; `TestReadSnappyBomb`: varint header `maxReadRequestDecodedSize+1` + junk → 413.
  - `TestReadMethodNotAllowed`: GET → 405.
  - `TestReadOnlyNegativeMatchers`: real `fetchClickHouse` path with `job!="x"` only → 400 (no ClickHouse contacted: point `cfg.ClickHouse.URL` at a closed `127.0.0.1` port).
  - `TestReadReleasesSlotOnCancel`: limit 1, fetch blocks until ctx done; first request cancelled via its context; second request succeeds (fetch replaced by fast fake) within 1 s.
  - `TestReadConcurrencyFull`: limit 1, slot held, request with 50 ms context → 503.
  - `TestQueryTimeRange` (port the cases from `TestQuerier_timeRange`, inputs as `StartTimestampMs`/`EndTimestampMs`, including 0 and `> 5662310400000`).
  - In `labels_test.go`: convert existing cases to `[]prompb.Label`; add `TestLabelsEscaped`: `up?path=%2Fvar%2Flog&x=a+b` → `path="/var/log"`, `x="a b"`.
  - In `fetch_test.go`: keep the existing fetch-path test adapted to `fetchClickHouse` (it uses a mock ClickHouse); assert NaN points are dropped and timestamps are ms.
- [ ] **Step 2:** `nice -n 19 go test -race -p 4 ./prometheus/` → FAIL (undefined).
- [ ] **Step 3:** implement. `fetchClickHouse`: matchers → terms → limiter enter (as in old `lookup`) → `finder.FindTagged` → `alias.Map` → `data.MultiTarget{TimeFrame{From, Until, MaxDataPoints: 1000*(until-from)/stepSec}: data.NewTargets(nil, am)}.Fetch(ctx, cfg, config.ContextPrometheus, qlimiter, &queueDuration)` → group points by metric (`Data.GroupByMetric`), one `prompb.TimeSeries` per alias display name. Access-log each request via `logs.AccessLog` like the other handlers.
- [ ] **Step 4:** `nice -n 19 go test -race -count=3 -p 4 ./prometheus/` → PASS.
- [ ] **Step 5:** commit `feat(prometheus): own remote_read handler (SAMPLES) with request limits`.

---

### Task 2: Remove the embedded Prometheus server

**Files:**
- Delete: `prometheus/{run_dummy.go,empty_iterator.go,exemplar.go,gatherer.go,local_storage.go,logger.go,metrics_set.go,storage.go,series_set.go,querier.go}`
- Modify: `prometheus/run.go` (rewrite), all remaining `prometheus/*.go` (drop `//go:build !noprom` lines), `config/config.go`, `config/config_test.go`, `graphite-clickhouse.go` (call site unchanged: `prometheus.Run(cfg)`), `go.mod`, `go.sum`, `Makefile` (drop `prometheus/ui` target), `doc/config.md` + `deploy/doc/*` (via `make config`), `README.md`

**Interfaces:**
- `func Run(cfg *config.Config) error` — listens on `cfg.Prometheus.Listen` (bind error returned synchronously, use `net.Listen` then `go srv.Serve(l)`), mux with only `/api/v1/read` → `NewReadHandler(cfg)`; server timeouts per Global Constraints.
- Config: remove `ExternalURL *url.URL` and the external-url computation in `config.go:694-715`; keep `ExternalURLRaw`, `PageTitle`, `LookbackDelta` fields with comment `"deprecated, ignored"`, default zero values; add the three deprecation checks (non-zero value → deprecation entry).
- README: replace the Prometheus section with: what is served, a `remote_read` snippet (`url: http://graphite-clickhouse:9092/api/v1/read`, `read_recent: true`), a "Migrating from the embedded Prometheus UI/API" paragraph (point Grafana at a Prometheus server instead), and that writes go to carbon-clickhouse `[prometheus]` remote_write.

- [ ] **Step 1: Write failing tests:**
  - `prometheus/run_test.go` `TestRunServesOnlyRead`: `Listen: "127.0.0.1:0"` is not observable — make `Run` return the bound address via `func run(cfg *config.Config) (net.Addr, *http.Server, error)` used by `Run`; test: `/api/v1/read` POST with empty-but-valid request → 200; `/api/v1/query` → 404; `/graph` → 404; `srv.ReadHeaderTimeout == 10s`.
  - `config/config_test.go` `TestPrometheusDeprecatedKeys`: config with `[prometheus] page-title = "x"` loads with `-exact-config` semantics (`ReadConfig(path, true, ...)` — use the existing test helper's signature) and yields a deprecation entry for `page-title`.
- [ ] **Step 2:** run → FAIL.
- [ ] **Step 3:** implement; delete files; fix existing config tests that set `ExternalURL`; `go mod edit -dropreplace k8s.io/klog -dropreplace k8s.io/klog/v2 -dropexclude github.com/linode/linodego@v1.0.0`; `go get github.com/prometheus/prometheus@v0.316.0`; `go mod tidy`; `make config`.
- [ ] **Step 4:** `nice -n 19 go test -race -p 4 ./...` PASS; `go vet ./...`; the `go list -deps` check from Global Constraints; `./graphite-clickhouse -config-print-default > /tmp/gch.conf && ./graphite-clickhouse -config /tmp/gch.conf -check-config`; `govulncheck ./...` shows no `prometheus/prometheus` findings.
- [ ] **Step 5:** commit `feat(prometheus)!: serve remote_read only; drop the embedded Prometheus server and UI`.

---

### Task 3: e2e — remote_write in, Prometheus reads back

**Files:**
- Create: `cmd/e2e-test/prometheus.go`, `cmd/e2e-test/promwrite.go`, `tests/prometheus_remote_read/{test.toml,carbon-clickhouse.conf.tpl,graphite-clickhouse.conf.tpl,prometheus.yml.tpl}`
- Modify: `cmd/e2e-test/e2etesting.go` (schema + run hooks), `cmd/e2e-test/carbon-clickhouse.go` (publish the remote_write port), `cmd/e2e-test/graphite-clickhouse.go` (template param `PROM_ADDR`)

**Interfaces:**
- Schema additions to `TestSchema`:
  - `PromWrite []PromWriteSeries `toml:"prom_write"`` — `{Labels map[string]string; Points []Point}` (same `Point`/`rnow` time syntax as `input`); sent after `input` to carbon-clickhouse's remote_write port (`/api/v1/write`, prompb `WriteRequest`, snappy) by `func sendPromWrite(addr string, series []PromWriteSeries, now int64) error`.
  - `Prometheus *PrometheusServer `toml:"prometheus"`` — `{Image string `toml:"image"` (default `docker.io/prom/prometheus:v3.16.0`); Template string `toml:"template"`}`.
  - `PromChecks []*PromQueryCheck `toml:"prom_checks"`` — `{Name, Query, Time string (rnow syntax); Result []PromSample}`, `PromSample{Labels map[string]string; Value float64}`; check = GET `http://<prom>/api/v1/query?query=..&time=..`, compare vector result (order-independent, values within 1e-9).
- Networking: graphite-clickhouse's `[prometheus] listen` = `0.0.0.0:<free port>` in this test's template only; Prometheus container started with `--add-host host.docker.internal:host-gateway` (docker; podman resolves `host.containers.internal` — template param `GCH_HOST` picks the right name), `-p 127.0.0.1:<free>:9090`, `--label graphite-ch-e2e=1`, config bind-mounted read-only; `prometheus.yml.tpl` has `remote_read: [{url: "http://{{.GCH_HOST}}:{{.PROM_PORT}}/api/v1/read", read_recent: true}]` and no scrape configs.
- Carbon template enables `[prometheus] enabled = true, listen = ":2006"`; harness publishes `127.0.0.1:<free>:2006`.

- [ ] **Step 1:** write `tests/prometheus_remote_read/test.toml`: ClickHouse `25.8`,`26.8`,`latest`; `prom_write` series `{__name__="e2e_requests_total", job="api", path="/var/log x"}` points `1@rnow-60, 2@rnow-30, 3@rnow`, and `{__name__="e2e_requests_total", job="worker", path="/tmp"}` points `10@rnow-60, 20@rnow`; checks:
  - `e2e_requests_total{job="api"}` at `rnow` → one sample, value `3`, labels exactly the three above.
  - `sum(e2e_requests_total)` at `rnow` → value `23`.
  - `e2e_requests_total{path="/var/log x"}` at `rnow` → value `3` (escaped label round-trip).
  - `e2e_requests_total{job="nope"}` → empty result.
- [ ] **Step 2:** `make e2e-test && DOCKER_E2E=podman ./e2e-test -config tests/prometheus_remote_read -clickhouse 26.8 -abort` → FAIL (unknown schema keys / not implemented).
- [ ] **Step 3:** implement the schema, `sendPromWrite`, Prometheus container start/stop (wait for `/-/ready`), checks.
- [ ] **Step 4:** run Step 2's command for each of `25.8`, `26.8`, `latest` → PASS; then the full `-config tests` once for `26.8` to make sure nothing else broke; no labelled containers left.
- [ ] **Step 5:** commit `test(e2e): Prometheus remote_write → carbon-clickhouse → remote_read round trip`.
