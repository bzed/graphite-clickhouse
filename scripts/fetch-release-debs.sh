#!/bin/sh
# Download the graphite-clickhouse .deb files of a GitHub release (needs gh and
# GH_TOKEN/GH_REPO). Without a tag the latest release is used, and having none
# yet (or none with a .deb) is not an error. With a tag the release must exist
# and have the packages.
#
#   scripts/fetch-release-debs.sh <out-dir> [<tag>]
set -eu
[ $# -ge 1 ] && [ $# -le 2 ] || { echo "usage: $0 <out-dir> [<tag>]" >&2; exit 2; }
out=$1
tag=${2:-}
mkdir -p "$out"
if [ -n "$tag" ]; then
	gh release download "$tag" --pattern 'graphite-clickhouse_*.deb' --dir "$out"
else
	gh release download --pattern 'graphite-clickhouse_*.deb' --dir "$out" 2>/dev/null ||
		echo "no release graphite-clickhouse .deb files yet" >&2
fi
