NAME:=graphite-clickhouse
DESCRIPTION:="Graphite cluster backend with ClickHouse support"
MODULE:=github.com/lomik/graphite-clickhouse

GO ?= go
export GO111MODULE := on
GO_BUILD_FLAGS ?= -trimpath

DEVEL ?= 0
ifeq ($(DEVEL), 0)
VERSION:=$(shell sh -c 'grep "const Version" $(NAME).go  | cut -d\" -f2')
else
VERSION:=$(shell sh -c 'git describe --always --tags | sed -e "s/^v//i"')
endif

SRCS:=$(shell find . -name '*.go')

all: $(NAME)

.PHONY: clean
clean:
	rm -f $(NAME)
	rm -f $(NAME)-client
	rm -f e2e-test
	rm -rf out
	rm -f *deb *rpm
	rm -f sha256sum md5sum

$(NAME): $(SRCS)
	$(GO) build $(GO_BUILD_FLAGS) -ldflags '-X main.BuildVersion=$(VERSION)' $(MODULE)

debug: $(SRCS)
	$(GO) build -ldflags '-X main.BuildVersion=$(VERSION)' -gcflags=all='-N -l' $(MODULE)

deploy/doc/graphite-clickhouse.conf: $(NAME)
	./$(NAME) -config-print-default > $@

doc/config.md: deploy/doc/graphite-clickhouse.conf deploy/doc/config.md
	@echo 'Generating $@...'
	@printf '[//]: # (This file is built out of deploy/doc/config.md, please do not edit it manually)  \n' > $@
	@printf '[//]: # (To rebuild it run `make config`)\n\n' >> $@
	@cat deploy/doc/config.md >> $@
	@printf '\n```toml\n' >> $@
	@cat deploy/doc/graphite-clickhouse.conf >> $@
	@printf '```\n' >> $@

config: doc/config.md

test:
	$(GO) test -race ./...

.PHONY: e2e-cch-image
e2e-cch-image:
	./tests/build-cch-image.sh

e2e-test: $(NAME)
	$(GO) build $(MODULE)/cmd/e2e-test

client: $(NAME)
	$(GO) build $(MODULE)/cmd/graphite-clickhouse-client

gox-build: out/$(NAME)-linux-amd64 out/$(NAME)-linux-arm64 out/root/etc/$(NAME)/$(NAME).conf

ARCH = amd64 arm64
out/$(NAME)-linux-%: out $(SRCS)
	GOOS=linux GOARCH=$* $(GO) build $(GO_BUILD_FLAGS) -ldflags '-X main.BuildVersion=$(VERSION)' -o $@ $(MODULE)

out:
	mkdir -p out

out/root/etc/$(NAME)/$(NAME).conf: $(NAME)
	mkdir -p "$(shell dirname $@)"
	./$(NAME) -config-print-default > $@

nfpm-deb: gox-build
	$(MAKE) nfpm-build-deb ARCH=amd64
	$(MAKE) nfpm-build-deb ARCH=arm64
nfpm-rpm: gox-build
	$(MAKE) nfpm-build-rpm ARCH=amd64
	$(MAKE) nfpm-build-rpm ARCH=arm64

nfpm-build-%: nfpm.yaml
	NAME=$(NAME) DESCRIPTION=$(DESCRIPTION) ARCH=$(ARCH) VERSION_STRING=$(VERSION) nfpm package --packager $*

# Package file names (used by the checksum targets below) do not carry
# $(VERSION) verbatim: nfpm parses VERSION as semver (version_schema defaults to semver) and renders the prerelease after
# the first '-' as '~<pre>' in a deb name and '~<pre with - replaced by _>' in
# an rpm name (nfpm v2.49.1 deb.go ConventionalFileName, rpm.go formatVersion;
# verified against real v2.49.1 output). DEVEL=1, whose VERSION is `git
# describe` output like 0.14.0-66-gbe2e31b6, therefore names the packages
# graphite-clickhouse_0.14.0~66-gbe2e31b6_amd64.deb and
# graphite-clickhouse-0.14.0~66_gbe2e31b6-1.x86_64.rpm. A release version has
# no '-' and passes through unchanged. VERSION is always v-less and x.y.z here
# (the DEVEL branch strips the tag's leading 'v'), which is what the
# substitutions below assume.
DEB_NAME_VERSION := $(shell printf %s '$(VERSION)' | sed 's/-/~/')
RPM_NAME_VERSION := $(shell printf %s '$(VERSION)' | sed -e 's/-/~/' -e 's/-/_/g')

sum-files: | sha256sum md5sum

# Checksum the packages under their real nfpm names (DEB_NAME_VERSION / RPM_NAME_VERSION carry the '~' prerelease
# form that nfpm renders for DEVEL versions), so DEVEL builds checksum the
# packages they actually produce instead of an empty file list.
md5sum:
	md5sum $(wildcard $(NAME)_$(DEB_NAME_VERSION)*.deb) $(wildcard $(NAME)-$(RPM_NAME_VERSION)*.rpm) > md5sum

sha256sum:
	sha256sum $(wildcard $(NAME)_$(DEB_NAME_VERSION)*.deb) $(wildcard $(NAME)-$(RPM_NAME_VERSION)*.rpm) > sha256sum
