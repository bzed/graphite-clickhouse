# E2E Test Follow-ups Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Fix the e2e weaknesses left open by PR bzed/graphite-clickhouse#5: fixed ingestion sleep, an `agg_merge` test that cannot see merge-time rollup, a "data-timeout" check that actually hits the index timeout, a TLS test that never verifies the client cert, vacuous `!=` feature-flag checks, and four limiter dirs that test nothing about limiting.

**Architecture:** Small harness features in `cmd/e2e-test/` (upload wait, `sql_checks`, selective proxy delay), then test-data changes in `tests/<dir>/`. Each task is verified by unit tests plus an e2e run of only the dirs it touches; the last task runs the whole suite.

**Tech Stack:** Go (stdlib `testing`), TOML test configs (pelletier/go-toml v1, strict decoding), rootless podman, ClickHouse `latest` image.

**Spec:** the review findings in the PR #5 description ("Follow-ups") and this plan; no separate spec file.

## Global Constraints

- Branch `test/e2e-followups`, created from `test/e2e-prom-roundtrip` (PR #5). PRs go to `bzed/graphite-clickhouse` only (`gh pr create -R bzed/graphite-clickhouse`), never upstream go-graphite.
- E2E runs use fixed container names: **never run two e2e runs at once**. Command shape: `make e2e-test && DOCKER_E2E=podman ./e2e-test -config tests/<dir> -clickhouse latest -abort` (add `-verbose` when debugging). Image `localhost/carbon-clickhouse:e2e` must carry cch-ref = `tests/carbon-clickhouse.ref` (`make e2e-cch-image DOCKER=podman` if not).
- Unit tests: `GOMAXPROCS=4 go test -count=1 -race -p 4 ./cmd/e2e-test/ ./limiter/`. Lint: `golangci-lint run ./cmd/e2e-test/... ./limiter/...` must report 0 issues (wsl style: blank lines around blocks, before return).
- `TestLoadAllConfigs` (strict TOML) must keep passing: every new TOML key needs a struct field.
- Never use more than half the CPU cores; temp files under `/tmp` only, never `$HOME`; never `sudo`.
- Commit per task, message ends with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.

## Review Focus

- A test whose expected data is empty must also have a positive control in the same dir proving the query path returns data (Tasks 2, 3, 5).
- An e2e check must fail when the feature under test is turned off: every task states the mutation used to prove that and runs it once (temporary edit, reverted).
- Upload wait must not hang: it has a deadline and on timeout fails the test with the leftover file names (Task 1).
- Selective proxy delay must not consume the request body that is then proxied (Task 3: body restored before `httputil.ReverseProxy`).
- Midnight / rnow edges: new inputs use `rnow`-relative times aligned to the 10s precision, no `now`.

---

### Task 1: Wait for carbon-clickhouse uploads instead of a fixed 2s sleep

**Files:**
- Modify: `cmd/e2e-test/carbon-clickhouse.go` (add method), `cmd/e2e-test/e2etesting.go` (`testGraphiteClickhouse`: replace `time.Sleep(2 * time.Second)` after sending input)
- Test: `cmd/e2e-test/carbon-clickhouse_test.go` (new)

**Interfaces:**
- Produces: `func pendingChunks(dataDir string, sentBefore time.Time) ([]string, error)` and `func (c *CarbonClickhouse) WaitUploaded(sentBefore time.Time, timeout time.Duration) error`.

Background: carbon-clickhouse writes chunks to `<data path>/default.<UnixNano><ext>` (`writer/writer.go`, ~line 342 at the pinned ref) and uploaders remove them once every uploader is done. The data dir is host-mounted: `c.storeDir + "/data"`. Confirm the naming and whether per-uploader subdirs/links exist by reading `writer/writer.go` and `uploader/base.go` at the pinned ref (`git -C ../carbon-clickhouse show 704a5bd:writer/writer.go`); `pendingChunks` walks the tree recursively.

- [ ] **Step 1: Write failing tests** `TestPendingChunks`: temp dir with `default.100`, `default.200.lz4`, `sub/default.150`, `default.300`, `other.txt`; `pendingChunks(dir, time.Unix(0, 250))` returns exactly the three names with nano ≤ 250 (sorted); non-`default.` files and unparsable suffixes ignored; missing dir → `nil, nil`. `TestWaitUploaded`: returns nil once a goroutine deletes the pending file; returns an error naming the leftover file after a 300ms timeout.
- [ ] **Step 2: Run** `go test -run 'TestPendingChunks|TestWaitUploaded' ./cmd/e2e-test/` → FAIL (undefined).
- [ ] **Step 3: Implement** both functions; `WaitUploaded` polls every 200ms.
- [ ] **Step 4: Wire it in:** record `sent := time.Now()` after `sendPlain`/`sendPromWrite`; replace the 2s sleep with `test.Cch.WaitUploaded(sent, 60*time.Second)`; on error log it and set `testSuccess = false`. Inputs with `delay` are already sent synchronously, nothing extra needed.
- [ ] **Step 5: Run** unit tests (PASS), then e2e for `tests/agg_latest`, `tests/one_table`, `tests/prometheus_remote_read` → all `"status":"success"`.
- [ ] **Step 6: Commit** `test(e2e): wait for carbon-clickhouse uploads instead of a fixed sleep`.

### Task 2: `sql_checks` and an `agg_merge` test that sees merge-time rollup

**Files:**
- Create: `cmd/e2e-test/sqlcheck.go`, `cmd/e2e-test/sqlcheck_test.go`
- Modify: `cmd/e2e-test/e2etesting.go` (`TestSchema.SQLChecks`, run them in `verifyGraphiteClickhouse` after render checks, count in verifyCount/verifyFailed), `tests/agg_merge/test.toml`

**Interfaces:**
- Consumes: `(*Clickhouse).Exec(sql string) (bool, string)`, `(*Clickhouse).Query(sql string) (string, error)`.
- Produces: `type SQLCheck struct { Name string \`toml:"name"\`; Optimize []string \`toml:"optimize"\`; Query string \`toml:"query"\`; Result []string \`toml:"result"\` }` (TOML `[[test.sql_checks]]`) and `func verifySQL(ch *Clickhouse, check *SQLCheck, now int64) []string`.

Why: graphite-clickhouse rolls up at query time too, so render results are identical before and after `OPTIMIZE`; only the stored rows show whether GraphiteMergeTree rolled up. `{{ .RNOW }}` in `Query` is replaced with the test's resolved `rnow` (epoch seconds) so rows can be selected relative to it.

- [ ] **Step 1: Failing unit tests** for the pure parts: `compareSQLResult(name string, want, got []string) []string` (line-by-line, reports `- ` missing / `+ ` extra / mismatch with index), and `renderSQL(query string, rnow int64) string` substituting `{{ .RNOW }}`.
- [ ] **Step 2: Run** → FAIL. **Step 3: Implement** `verifySQL`: run each `OPTIMIZE TABLE <t> FINAL` (failure = error line), run `Query`, split TSV output on `\n` (trim trailing newline), compare. Resolve `rnow` in `initTest` the same way render checks resolve `rnow` (`datetime.DateParamToEpoch("rnow", tz, now, cfg.Test.Precision)`).
- [ ] **Step 4: agg_merge data:** keep the render checks; add
  - one `[[test.sql_checks]]` with `optimize = ["graphite"]` and `query = "SELECT Path, Time - {{ .RNOW }}, Value FROM graphite WHERE Path LIKE 'test.%' ORDER BY Path, Time"`, expected (tab-separated; confirm ClickHouse number formatting by running):
    `test.avg` -30 3, -20 0, -10 0.5, 0 3; `test.max` -30 3, -20 0, -10 1, 0 4; `test.min` -30 3, -20 0, -10 0, 0 2; `test.sum` -30 3, -20 0, -10 1, 0 6.
    No pre-OPTIMIZE row count assertion: background merges make it nondeterministic.
  - Mutation proof: run once with the rollup XML pattern for `\.sum$` removed locally (do not commit) → the `test.sum` rows must fail.
- [ ] **Step 5: Run** unit tests, e2e `tests/agg_merge` → success. **Step 6: Commit** `test(e2e): sql_checks; agg_merge asserts the rolled-up rows`.

### Task 3: Selective proxy delay; make the data-timeout check test data-timeout

**Files:**
- Modify: `cmd/e2e-test/rproxy.go`, `cmd/e2e-test/e2etesting.go` (`RenderCheck.ProxyDelayMatch`, set before each render check like `SetDelay`), `tests/error_handling/test.toml`, `tests/error_handling/graphite-clickhouse.conf.tpl`
- Test: `cmd/e2e-test/rproxy_test.go` (new)

**Interfaces:**
- Produces: `func (p *HttpReverseProxy) SetDelayMatch(re *regexp.Regexp)`; RenderCheck field `ProxyDelayMatch string \`toml:"proxy_delay_match"\`` compiled in `initTest` (invalid regexp = config error).

Why: the proxy delays every request, so the 1500ms delay trips `index-timeout = "1s"` before any data query runs; the 504 comes from the index lookup.

- [ ] **Step 1: Failing tests** with an `httptest` upstream echoing the body: with match `graphite_index` and delay 300ms, a POST whose body contains `FROM graphite_index` takes ≥300ms; one with `FROM graphite WHERE` is not delayed; the upstream receives the full unchanged body in both cases; nil match delays everything (current behaviour).
- [ ] **Step 2: Run** → FAIL. **Step 3: Implement:** when a match is set, read the body (`io.ReadAll`, cap 16 MiB), restore `r.Body = io.NopCloser(bytes.NewReader(b))`, match against `r.URL.RawQuery + "\n" + string(b)`.
- [ ] **Step 4: error_handling config:** default `[clickhouse] data-timeout = "5s"`; 1h query-param `data-timeout = "1s"` (7h stays `"5s"`). Data check (`from = "rnow-14200"`): `proxy_delay = "1500ms"`, `proxy_delay_match` = a regexp that matches only the data-table query (read `render/data/query.go` for the SQL; table is `graphite`, must not match `graphite_index`/`graphite_tagged`), `timeout = "4s"`, expect `^504: Storage read timeout`. Add a positive control: same delay+match on a short range (`from = "rnow-10"`, default 5s data-timeout) → normal result `[1.0, 2.0]` as the existing `test.long` check. Leave the find/tags index-timeout checks unchanged.
- [ ] **Step 5: Mutation proof:** set the 1h query-param `data-timeout = "5s"` locally → data check must fail. Revert.
- [ ] **Step 6: Run** unit + e2e `tests/error_handling` → success. **Commit** `test(e2e): selective proxy delay; error_handling tests the query-param data-timeout`.

### Task 4: TLS test verifies the client certificate

**Files:**
- Modify: `tests/clickhouse/rollup_tls/config.xml`
- Create: `tests/tls_nocert/` (test.toml + templates)

Facts: `tests/tls/client.crt` and `server.crt` both verify against `tests/clickhouse/rollup_tls/rootCA.crt` (same file as `tests/tls/ca.crt`), so `strict` verification works with the existing certs.

- [ ] **Step 1:** In `config.xml` `<openSSL><server>`: `<verificationMode>strict</verificationMode>` (keep `caConfig`). Run e2e `tests/tls` → success (existing template sends the client cert).
- [ ] **Step 2:** Create `tests/tls_nocert/`: `graphite-clickhouse.conf.tpl` = `tests/tls/graphite-clickhouse.conf.tpl` minus `[[clickhouse.tls.certificates]]` (keep `ca-cert`), `carbon-clickhouse.conf.tpl` and the `[[test.clickhouse]]` blocks copied from `tests/tls`, one input metric, one `render_checks` entry expecting `error_regexp` for the TLS handshake failure (find the exact status/message graphite-clickhouse returns by running it). A separate dir because checks are shared by all gch templates of a test.
- [ ] **Step 3: Mutation proof:** with `verificationMode` back to `none` locally, `tests/tls_nocert` must fail. Revert.
- [ ] **Step 4:** Remove dead `TestSchema.HasTLSSettings` (`e2etesting.go`) if still unused (`grep -rn HasTLSSettings cmd/`). **Commit** `test(e2e): require and verify the ClickHouse client certificate`.

### Task 5: Feature-flag `!=` / `!=~` checks with data that has the tag

**Files:**
- Modify: `tests/feature_flags_dont_match_missing_tags/test.toml`, `tests/feature_flags_both_true/test.toml`, `tests/feature_flags_false/test.toml`, `tests/feature_flags_use_carbon_behaviour/test.toml`

Semantics (`config/config.go:128`, table in `doc/config.md` ~line 102): with `dont-match-missing-tags = true`, `!=`/`!=~` terms do not match series lacking the tag; with false, they do.

- [ ] **Step 1:** In each dir add inputs `request_success_total.counter;app=test;dc=ru;…` and `…;dc=de;…`, plus `…;logger=default` / `…;logger=other` (copy the tag set of the existing `request_success_total.counter` inputs so the `name=` checks select them; values/times like neighbouring inputs).
- [ ] **Step 2:** Update the `seriesByTag('dc!=ru')`, `('dc!=~ru')`, `('name=…','dc!=ru')`, `('name=…','dc!=~ru')` and `logger!=default` checks: expected = `dc=de` / `logger=other` series, plus (flag false only) every series without the tag that the other terms select. Derive from the doc table, then confirm by running; a disagreement with the doc table is a finding to report, not to paper over.
- [ ] **Step 3: Mutation proof:** flip `dont-match-missing-tags` in one dir's template locally → its `!=` checks must fail. Revert.
- [ ] **Step 4: Run** e2e for the four dirs (one at a time) → success. **Commit** `test(e2e): feature-flag != checks with series that carry the tag`.

### Task 6: Limiter tests that test limiting

**Files:**
- Create: `tests/limiter/` (one `test.toml`, `carbon-clickhouse.conf.tpl`, four gch templates `graphite-clickhouse-{adaptive,max,weighted,weighted-noadaptive}.conf.tpl` copied from `tests/limitera|limitermax|limiterw|limiterwn/graphite-clickhouse-internal-aggr-cached.conf.tpl`)
- Delete: `tests/limitera/`, `tests/limitermax/`, `tests/limiterw/`, `tests/limiterwn/`
- Create: `limiter/limiter_test.go`, `limiter/wlimiter_test.go`

The four `test.toml` files are byte-identical sequential smoke checks; keep that smoke coverage with one `test.toml` listing four `[[test.graphite_clickhouse]]` templates. Concurrency behaviour goes to unit tests (`limiter/alimiter_test.go` already covers the adaptive one; `limiter.go` and `wlimiter.go` have none).

- [ ] **Step 1:** Consolidate the dirs (`git mv` one, copy the other templates in, delete the rest; header comment in each template names the variant). Run e2e `tests/limiter` → success, check count = 4 × the old per-dir count.
- [ ] **Step 2: Failing unit tests** for the exported constructors in `limiter/limiter.go` and `limiter/wlimiter.go` (read `interface.go` for `ServerLimiter`): with capacity N, N `Enter` succeed, the N+1-th blocks until a `Leave` (verify with a context timeout ⇒ `Enter` returns an error and `Capacity()`/metrics unchanged); `Leave` frees exactly one slot; concurrent stress with `-race` (50 goroutines, never more than N inside, tracked with an atomic counter and max). For wlimiter also the weighted path (`concurrent` vs `max` semantics as implemented — read the code, test what it promises in its doc comments).
- [ ] **Step 3: Run** `go test -race ./limiter/` → tests exercise real behaviour (if one fails on current code, that's a bug: stop and report, do not change limiter code in this task).
- [ ] **Step 4: Commit** `test: limiter unit tests; merge the four limiter e2e dirs`.

### Task 7: Full verification and PR

- [ ] **Step 1:** `GOMAXPROCS=4 go test -count=1 -race -p 4 ./...` and `golangci-lint run ./...` → clean.
- [ ] **Step 2:** `DOCKER_E2E=podman ./e2e-test -config tests -clickhouse latest` → `"status":"success"`; record configs/checks counts.
- [ ] **Step 3:** Push `test/e2e-followups`; `gh pr create -R bzed/graphite-clickhouse -B test/e2e-prom-roundtrip -H test/e2e-followups` (stacked on PR #5); body lists per task what changed and each mutation proof's result.
