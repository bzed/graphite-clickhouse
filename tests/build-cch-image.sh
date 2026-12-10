#!/usr/bin/env bash
#
# Builds the carbon-clickhouse e2e image from the pinned fork commit listed in
# tests/carbon-clickhouse.ref, or from a local checkout given via CCH_SRC.
# The image gets a cch-ref=<commit-sha> label (with -dirty appended when built
# from an uncommitted local checkout) so the e2e harness can verify the image
# matches the pinned ref.
#
# Env:
#   DOCKER    container CLI to build with (default: docker)
#   CCH_SRC   optional local carbon-clickhouse checkout to build from
#   CCH_IMAGE image tag to produce (default: localhost/carbon-clickhouse:e2e)

set -euf -o pipefail

DOCKER="${DOCKER:-docker}"
CCH_IMAGE="${CCH_IMAGE:-localhost/carbon-clickhouse:e2e}"
CCH_SRC="${CCH_SRC:-}"

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
ref_file="$repo_root/tests/carbon-clickhouse.ref"

if [ -n "$CCH_SRC" ]; then
	cch_ref="$(git -C "$CCH_SRC" rev-parse HEAD)"
	if [ -n "$(git -C "$CCH_SRC" status --porcelain)" ]; then
		cch_ref="$cch_ref-dirty"
	fi
	src_dir="$CCH_SRC"
else
	cch_ref="$(cat "$ref_file")"
	src_dir="$(mktemp -d /tmp/cch-src.XXXXXX)"
	trap 'rm -rf "$src_dir"' EXIT
	git init -q "$src_dir"
	git -C "$src_dir" fetch --depth 1 https://github.com/bzed/carbon-clickhouse.git "$cch_ref"
	git -C "$src_dir" checkout -q FETCH_HEAD
fi

"$DOCKER" build --label "cch-ref=$cch_ref" -t "$CCH_IMAGE" "$src_dir"

echo "built $CCH_IMAGE from $cch_ref"
