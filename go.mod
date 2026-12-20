module github.com/lomik/graphite-clickhouse

go 1.26.10

require (
	github.com/BurntSushi/toml v1.6.0
	github.com/bradfitz/gomemcache v0.0.0-20260422231931-4d751bb6e37c
	github.com/cactus/go-statsd-client/v5 v5.1.0
	github.com/go-graphite/carbonapi v0.18.2
	github.com/go-graphite/protocol v1.0.0
	github.com/gogo/protobuf v1.3.2
	github.com/grafana/regexp v0.0.0-20261125153703-2a302228d4e4
	github.com/json-iterator/go v1.1.12
	github.com/klauspost/compress v1.21.0
	github.com/lomik/carbon-clickhouse v0.11.8
	github.com/lomik/graphite-pickle v0.0.0-20171221213606-614e8df42119
	github.com/lomik/og-rek v0.0.0-20170411191824-628eefeb8d80
	github.com/lomik/zapwriter v0.0.0-20210624082824-c1161d1eb463
	github.com/msaf1980/go-expirecache v0.0.3
	github.com/msaf1980/go-metrics v0.0.14
	github.com/msaf1980/go-stringutils v0.1.6
	github.com/msaf1980/go-syncutils v0.0.3
	github.com/msaf1980/go-timeutils v0.0.4
	github.com/pelletier/go-toml v1.9.5
	github.com/pkg/errors v0.9.1
	github.com/prometheus/prometheus v0.317.0
	github.com/stretchr/testify v1.12.1
	go.uber.org/zap v1.28.0
	golang.org/x/sync v0.25.0
)

require (
	github.com/ansel1/merry v1.8.1 // indirect
	github.com/ansel1/merry/v2 v2.2.2 // indirect
	github.com/aristanetworks/gomap v0.0.0-20230726210543-f4e41046dced // indirect
	github.com/cespare/xxhash/v2 v2.3.0 // indirect
	github.com/lomik/stop v0.0.0-20161127103810-188e98d969bd // indirect
	github.com/modern-go/concurrent v0.0.0-20180306012644-bacd9c7ef1dd // indirect
	github.com/modern-go/reflect2 v1.0.3-0.20250322232337-35a7c28c31ee // indirect
	github.com/prometheus/client_model v0.6.3 // indirect
	github.com/prometheus/common v0.74.0 // indirect
	github.com/stretchr/objx v0.5.3 // indirect
	go.uber.org/multierr v1.11.0 // indirect
	go.yaml.in/yaml/v3 v3.0.6 // indirect
	golang.org/x/exp v0.0.0-20261113113407-e3970619a1a4 // indirect
	golang.org/x/text v0.45.0 // indirect
	google.golang.org/protobuf v1.36.12 // indirect
)

// pin the e2e carbon-clickhouse build to the bzed fork (see tests/carbon-clickhouse.ref)
replace github.com/lomik/carbon-clickhouse => github.com/bzed/carbon-clickhouse v0.3.2-0.20261209233121-1dc838cdfa9c

// use the maintained og-rek decoder: lomik/og-rek (2017) trusts the 4-byte declared
// length in BINSTRING/BINUNICODE frames and allocates it before reading the payload,
// so a malicious carbonlink reply can force an arbitrary (multi-GiB) allocation and
// a fatal OOM. kisielk/og-rek v1.3.0 caps the preallocation and fails on short input.
replace github.com/lomik/og-rek => github.com/kisielk/og-rek v1.3.0

// Exclude grpc v1.30.0 because of breaking changes. See #7621.
exclude (
	github.com/grpc-ecosystem/grpc-gateway v1.14.7
	google.golang.org/api v0.30.0
)
