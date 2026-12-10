# Minimal Prometheus server for the e2e test: no scrape configs, it only
# reads series back from graphite-clickhouse via remote_read.
global:
  scrape_interval: 15s
  evaluation_interval: 15s

remote_read:
  - url: "http://{{ .GCH_HOST }}:{{ .PROM_PORT }}/api/v1/read"
    read_recent: true
