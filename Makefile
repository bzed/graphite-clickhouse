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

# packagecloud push targets fail closed: a missing token, missing packages or
# a failing `package_cloud push` must fail the build, never silently skip.
# The package lists are expanded inside the recipe (at recipe time, not at
# parse time), so `make nfpm-deb packagecloud-push-deb` in a single
# invocation pushes the packages the first target has just built.
#
# Package file names do not carry $(VERSION) verbatim: nfpm parses VERSION as
# semver (version_schema defaults to semver) and renders the prerelease after
# the first '-' as '~<pre>' in a deb name and '~<pre with - replaced by _>' in
# an rpm name (nfpm v2.49.1 deb.go ConventionalFileName, rpm.go formatVersion;
# verified against real v2.49.1 output). DEVEL=1, whose VERSION is `git
# describe` output like 0.14.0-66-gbe2e31b6, therefore names the packages
# graphite-clickhouse_0.14.0~66-gbe2e31b6_amd64.deb and
# graphite-clickhouse-0.14.0~66_gbe2e31b6-1.x86_64.rpm. A release version has
# no '-' and passes through unchanged. VERSION is always v-less and x.y.z here
# (the DEVEL branch strips the tag's leading 'v'), which is what the
# substitutions below assume; any other shape fails closed and the message
# names the pattern that was expected.
DEB_NAME_VERSION := $(shell printf %s '$(VERSION)' | sed 's/-/~/')
RPM_NAME_VERSION := $(shell printf %s '$(VERSION)' | sed -e 's/-/~/' -e 's/-/_/g')

# stop on the first failing command; push failures must abort the recipe
.SHELLFLAGS := -ec

.PHONY: packagecloud-push-rpm
packagecloud-push-rpm:
	@pkgs="$(wildcard $(NAME)-$(RPM_NAME_VERSION)-1.*.rpm)"; \
	test -n "$$pkgs" || { echo "packagecloud-push-rpm: no packages matching $(NAME)-$(RPM_NAME_VERSION)-1.*.rpm - build them with 'make nfpm-rpm' first" >&2; exit 1; }; \
	for pkg in $$pkgs; do \
		package_cloud push $(REPO)/el/8 $${pkg} || exit 1; \
		package_cloud push $(REPO)/el/9 $${pkg} || exit 1; \
		package_cloud push $(REPO)/el/10 $${pkg} || exit 1; \
	done

.PHONY: packagecloud-push-deb
packagecloud-push-deb:
	@pkgs="$(wildcard $(NAME)_$(DEB_NAME_VERSION)_*.deb)"; \
	test -n "$$pkgs" || { echo "packagecloud-push-deb: no packages matching $(NAME)_$(DEB_NAME_VERSION)_*.deb - build them with 'make nfpm-deb' first" >&2; exit 1; }; \
	for pkg in $$pkgs; do \
		package_cloud push $(REPO)/ubuntu/jammy    $${pkg} || exit 1; \
		package_cloud push $(REPO)/ubuntu/noble    $${pkg} || exit 1; \
		package_cloud push $(REPO)/debian/bookworm $${pkg} || exit 1; \
		package_cloud push $(REPO)/debian/trixie   $${pkg} || exit 1; \
	done

# push only when PACKAGECLOUD_TOKEN is set (CI or a local run with a token);
# without a token the push cannot happen at all, and that is an error
packagecloud-push:
ifneq ($(strip $(PACKAGECLOUD_TOKEN)),)
	$(MAKE) packagecloud-push-rpm
	$(MAKE) packagecloud-push-deb
else
	@echo "PACKAGECLOUD_TOKEN is not set - refusing to push to packagecloud" >&2
	@exit 1
endif

packagecloud-autobuilds:
	$(MAKE) packagecloud-push REPO=go-graphite/autobuilds

packagecloud-stable:
	$(MAKE) packagecloud-push REPO=go-graphite/stable

sum-files: | sha256sum md5sum

# Like the packagecloud-push targets, checksum the packages under their real
# nfpm names (DEB_NAME_VERSION / RPM_NAME_VERSION carry the '~' prerelease
# form that nfpm renders for DEVEL versions), so DEVEL builds checksum the
# packages they actually produce instead of an empty file list.
md5sum:
	md5sum $(wildcard $(NAME)_$(DEB_NAME_VERSION)*.deb) $(wildcard $(NAME)-$(RPM_NAME_VERSION)*.rpm) > md5sum

sha256sum:
	sha256sum $(wildcard $(NAME)_$(DEB_NAME_VERSION)*.deb) $(wildcard $(NAME)-$(RPM_NAME_VERSION)*.rpm) > sha256sum
