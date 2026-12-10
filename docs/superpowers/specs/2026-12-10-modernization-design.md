# graphite-clickhouse modernisation — design

Date: 2026-12-10
Status: agreed in conversation (order, Prometheus approach); user asked for the plans directly.
Sibling: `~/workspace/vibe/carbon-clickhouse` (fork `github.com/bzed/carbon-clickhouse`,
master `1dc838cdfa9c3aa73ce320cca091e691553f5081`), modernised 2026-12-09 — its
`docs/superpowers/specs/2026-12-09-modernize-toolchain-design.md` is the template.

## Intent

Bring graphite-clickhouse to the standard carbon-clickhouse reached: supported Go,
no reachable vulnerabilities, hardened HTTP surface, current ClickHouse, working
GitHub CI. Prove the pair works together with end-to-end tests that run **both
forks** against current `clickhouse/clickhouse-server` images in GitHub Actions.
Replace the embedded Prometheus server with a remote_read endpoint.

## Findings (master ab2d8108)

- `go 1.23.1`; CI matrix Go `^1.20`, `^1.21`, `^1`; golangci-lint v2.0.2 with most linters off.
- `govulncheck`: 13 reachable vulnerabilities in 5 modules — `golang.org/x/net` 0.38,
  `google.golang.org/grpc` 1.66, `golang.org/x/text` 0.23, `klauspost/compress` 1.17.9,
  `prometheus/prometheus` 2024-08 pseudo-version.
- `/debug/config` on the main listener, unauthenticated, dumps the whole config
  including ClickHouse URLs (which carry `user`/`password`).
- ClickHouse credentials travel in the URL query string → `/debug/config`, Go HTTP
  error strings (logged), proxy logs.
- Main `http.Server` and pprof listener: no `ReadHeaderTimeout`/`IdleTimeout`;
  request bodies (`find/handler.go:83`, `capabilities/handler.go:53`) unbounded.
- Prometheus: full Prometheus web/PromQL/UI embedded via `web.New` (internal API).
  Upgrade to v0.316.0 = 16 compile errors and recurs every release; brings
  k8s/cloud SDK tree (`klog` replaces, `linodego` exclude). UI from
  `lomik/prometheus-ui-static` (one-person rebuild of upstream assets).
  Only unit tests: `labels_test.go`, `querier_select_test.go`; no e2e.
- e2e (`cmd/e2e-test`, Docker CLI): ClickHouse 21.3/22.8/24.2 (EOL), short image
  names, carbon-clickhouse from upstream `ghcr.io/go-graphite/carbon-clickhouse:latest`.
  ClickHouse XML configs use `<yandex>` root and old profile settings.
- ClickHouse practice: render/find queries filter on the ORDER BY prefix, no `FINAL`,
  default DSN sets `cancel_http_readonly_queries_on_client_close=1` (all fine).
  Example/test schemas use daily partitions and no codecs.

## Decisions

Three sub-projects, in this order, one plan each:

1. **e2e foundation** (`plans/2026-12-10-e2e-foundation.md`)
   - ClickHouse `25.8`, `26.8` (LTS) and `latest`; images fully qualified `docker.io/...`.
   - carbon-clickhouse image built from the fork at the commit pinned in
     `tests/carbon-clickhouse.ref`; local override via `CCH_SRC=<checkout>`.
   - graphite-clickhouse `go.mod`: `replace github.com/lomik/carbon-clickhouse => github.com/bzed/carbon-clickhouse <pseudo-version of the pinned commit>`.
   - CI: GitHub Actions integration job, matrix over ClickHouse version.
   - Test ClickHouse schemas follow best practice (monthly partitions, codecs).
2. **Prometheus remote_read only** (`plans/2026-12-10-prometheus-remote-read.md`) — user chose this over upgrading the embedded server.
   - Own handler at `POST /api/v1/read` on `[prometheus] listen`; SAMPLES response
     type only (Prometheus server accepts it; spec default).
   - Only `github.com/prometheus/prometheus/prompb` (+ its `model/*` deps) stays.
   - Delete PromQL engine, UI, scrape/rules/notifier, `prometheus-ui-static`,
     `noprom` build tag.
   - `[prometheus]` keeps `listen`, `remote-read-concurrency-limit`; `external-url`,
     `page-title`, `lookback-delta` become deprecated no-ops (warning).
   - Breaking for users of PromQL/UI on graphite-clickhouse — accepted; README gets
     a migration note (run Prometheus with `remote_read` to graphite-clickhouse).
   - e2e: remote_write → carbon-clickhouse → ClickHouse → graphite-clickhouse
     remote_read ← real `prom/prometheus` container, checked via its query API.
3. **Toolchain, deps, security, CI** (`plans/2026-12-10-modernize-toolchain.md`)
   - `go 1.26.0`, deps latest within major, govulncheck clean.
   - HTTP: `ReadHeaderTimeout` 10 s, `IdleTimeout` 2 min, body limit 16 MiB.
   - ClickHouse credentials moved from URL to `X-ClickHouse-User`/`X-ClickHouse-Key` headers.
   - `/debug/config` stays, secrets redacted.
   - golangci-lint v2 `standard` set, workflows/Docker/packaging as in carbon-clickhouse.

## Non-goals

- PromQL, Prometheus UI, remote_write *into* graphite-clickhouse, streamed-chunk remote read.
- Changing the ClickHouse data model or query shapes.
- GitLab CI.

## Left to the builder

- Exact fixes for lint findings and dependency API breaks.
- Which obsolete ClickHouse XML settings must go for 25.8+ (found by running e2e).
