[![CI](https://github.com/bzed/graphite-clickhouse/actions/workflows/ci.yml/badge.svg?branch=master)](https://github.com/bzed/graphite-clickhouse/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/github/license/bzed/graphite-clickhouse)](LICENSE)

# graphite-clickhouse
Graphite cluster backend with ClickHouse support

## Work scheme
![stack.png](doc/stack.png?v3)

Gray components are optional or alternative

## TL;DR
[Preconfigured docker-compose](https://github.com/lomik/graphite-clickhouse-tldr)

### Docker
Docker images are available on [packages](https://github.com/lomik/graphite-clickhouse/pkgs/container/graphite-clickhouse) page.

## Compatibility
- [x] [graphite-web 1.1.0](https://github.com/graphite-project/graphite-web)
- [x] [graphite-web 0.9.15](https://github.com/graphite-project/graphite-web/tree/0.9.15)
- [x] [graphite-web 1.0.0](https://github.com/graphite-project/graphite-web)
- [x] [carbonapi 0.14.1+](https://github.com/go-graphite/carbonapi)
- [x] [carbonzipper](https://github.com/go-graphite/carbonzipper) (DEPRECATED, is part of carbonapi currently)

## Build
Required golang 1.26+
```sh
# build binary
git clone https://github.com/lomik/graphite-clickhouse.git
cd graphite-clickhouse
make
```

## Installation
Debian and Ubuntu packages come from a signed apt repository, see
**<https://bzed.github.io/graphite-clickhouse/>** for the setup (suites `stable` and
`snapshot`). RPMs and debs of every release are attached to the
[GitHub releases](https://github.com/bzed/graphite-clickhouse/releases); the
Docker image is `ghcr.io/bzed/graphite-clickhouse`.

Steps:

1. Setup [Yandex ClickHouse](https://github.com/yandex/ClickHouse) and [carbon-clickhouse](https://github.com/lomik/carbon-clickhouse)
2. Setup and configure `graphite-clickhouse`
3. Add graphite-clickhouse `host:port` to graphite-web [CLUSTER_SERVERS](http://graphite.readthedocs.io/en/latest/config-local-settings.html#cluster-configuration)

## Configuration
See [configuration documentation](./doc/config.md).

## Prometheus
graphite-clickhouse serves the Prometheus `remote_read` API on `[prometheus] listen`
(default `:9092`). This is its only Prometheus interface — there is no embedded
Prometheus UI or query API anymore.

Point a Prometheus server's `remote_read` at it:

```yaml
remote_read:
  - url: http://graphite-clickhouse:9092/api/v1/read
    read_recent: true
```

Writes go to carbon-clickhouse' `[prometheus]` section (its remote_write
receiver), which stores the data in ClickHouse.

### Migrating from the embedded Prometheus UI/API
The embedded Prometheus server and UI (including `/api/v1/query`,
`/api/v1/series`, `/graph` and friends) have been removed. Run a real
Prometheus server, configure it with `remote_read` as above, and point
Grafana at that Prometheus server instead of at graphite-clickhouse.
The `[prometheus] external-url`, `page-title` and `lookback-delta` options
are ignored and deprecated; old config files keep loading.

### Special headers processing

Some HTTP headers are processed specially by the service

#### Request headers

*Grafana headers*: `X-Dashboard-Id`, `X-Grafana-Org-Id`, and `X-Panel-Id` are logged and passed further to the ClickHouse.

*Debug headers* (see [debugging.md](./doc/debugging.md) for details):

- `X-Gch-Debug-External-Data` - when this header is set to anything and every of `directory`, `directory-perm`, and `external-data-perm` parameters in `[debug]` is set and valid, service will save the dump of external data tables in the directory for debug output.
- `X-Gch-Debug-Output` - header to enable special processing for `format=carbonapi_v3_pb` and `format=json` render output.
- `X-Gch-Debug-Protobuf` - header enables the original marshallers for `protobuf` and `carbonapi_v3_pb` to check the binary data integrity.

#### Response headers

- `X-Gch-Request-Id` - the current request ID.
- `X-Cached-Find`    - Flag for find cache hit.

## Run on same host with old graphite-web 0.9.x
By default graphite-web won't connect to CLUSTER_SERVER on localhost. Cheat:
```python
class ForceLocal(str):
    def split(self, *args, **kwargs):
        return ["8.8.8.8", "8080"]

CLUSTER_SERVERS = [ForceLocal("127.0.0.1:9090")]
```
