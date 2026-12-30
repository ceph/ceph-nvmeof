# Make config
MAKEFLAGS += --no-builtin-rules --no-builtin-variables
TARGET_ARCH := $(shell uname -m)
.SUFFIXES:

# Assign default CPU arch related parameters.
# A BASE_DISTRO from the environment or the make command line wins over .env.
# The same rule applies to an explicit CEPH_BRANCH.
_BASE_DISTRO_REQUEST := $(BASE_DISTRO)
_CEPH_BRANCH_REQUEST := $(CEPH_BRANCH)
include .env
ifneq ($(_BASE_DISTRO_REQUEST),)
override BASE_DISTRO := $(_BASE_DISTRO_REQUEST)
endif
ifeq ($(BASE_DISTRO),)
BASE_DISTRO := ubi10
endif

# ubi10 is Rocky Linux 10. ubi9 is CentOS Stream 9 for builds and UBI 9 for
# the SPDK runtime and the CLI. The gateway follows the SPDK image and uses
# that image's system Python (3.12 on ubi10, 3.9 on ubi9) so python3-rados loads.
ifeq ($(BASE_DISTRO),ubi9)
CEPH_SHAMAN_DISTRO := centos/9
SPDK_BUILD_BASE_IMAGE := quay.io/centos/centos:stream9
# ubi9/ubi:latest ships openssl-fips-provider-so, which owns the same fips.so
# as CentOS Stream's openssl-fips-provider. This is the pre-Rocky digest.
UBI9_IMAGE := registry.access.redhat.com/ubi9/ubi@sha256:66233eebd72bb5baa25190d4f55e1dc3fff3a9b77186c1f91a0abdb274452072
SPDK_RUNTIME_BASE_IMAGE := $(UBI9_IMAGE)
SPDK_RPM_EXPORT_BASE_IMAGE := $(UBI9_IMAGE)
NVMEOF_CLI_BASE_IMAGE := $(UBI9_IMAGE)
CEPH_BASE_IMAGE := quay.io/centos/centos:stream9-minimal
ELREPO_RELEASE_RPM := https://www.elrepo.org/elrepo-release-9.el9.elrepo.noarch.rpm
EPEL_RELEASE_RPM := https://dl.fedoraproject.org/pub/epel/epel-release-latest-9.noarch.rpm
CEPH_CLUSTER_EPEL_REPO_URL := https://copr.fedorainfracloud.org/coprs/ceph/el9/repo/epel-9/ceph-el9-epel-9.repo
PYTHON_MINOR := 9
# PDM 2.27+ and tabulate 0.10.0 require Python >= 3.10.
PDM_VERSION := 2.26.9
TABULATE_VERSION := 0.9.0
CENTOS_STREAM_REPOS_RPM := https://mirror.stream.centos.org/9-stream/BaseOS/x86_64/os/Packages/centos-stream-repos-9.0-38.el9.noarch.rpm
CENTOS_GPG_KEYS_RPM := https://mirror.stream.centos.org/9-stream/BaseOS/x86_64/os/Packages/centos-gpg-keys-9.0-38.el9.noarch.rpm
else ifeq ($(BASE_DISTRO),ubi10)
CEPH_SHAMAN_DISTRO := rocky/10
SPDK_BUILD_BASE_IMAGE := quay.io/rockylinux/rockylinux:10
SPDK_RUNTIME_BASE_IMAGE := quay.io/rockylinux/rockylinux:10
SPDK_RPM_EXPORT_BASE_IMAGE := registry.access.redhat.com/ubi10/ubi:latest
NVMEOF_CLI_BASE_IMAGE := quay.io/rockylinux/rockylinux:10
CEPH_BASE_IMAGE := quay.io/rockylinux/rockylinux:10-minimal
ELREPO_RELEASE_RPM := https://www.elrepo.org/elrepo-release-10.el10.elrepo.noarch.rpm
EPEL_RELEASE_RPM := https://dl.fedoraproject.org/pub/epel/epel-release-latest-10.noarch.rpm
CEPH_CLUSTER_EPEL_REPO_URL :=
PYTHON_MINOR := 12
PDM_VERSION := 2.29.4
TABULATE_VERSION := 0.10.0
CENTOS_STREAM_REPOS_RPM :=
CENTOS_GPG_KEYS_RPM :=
else
$(error Unsupported BASE_DISTRO '$(BASE_DISTRO)'. Use ubi10 or ubi9)
endif

# Ceph main no longer publishes centos/9 packages. UBI 9 builds against
# Umbrella, which still publishes EL9. An explicit CEPH_BRANCH from the
# environment or the make command line still wins.
ifeq ($(BASE_DISTRO),ubi9)
ifneq ($(_CEPH_BRANCH_REQUEST),)
override CEPH_BRANCH := $(_CEPH_BRANCH_REQUEST)
else
override CEPH_BRANCH := umbrella
endif
endif

# Single definition of the distro-specific images and repos. Every recipe,
# including Compose targets other than build, receives this set.
export BASE_DISTRO
export CEPH_SHAMAN_DISTRO
export SPDK_BUILD_BASE_IMAGE
export SPDK_RUNTIME_BASE_IMAGE
export SPDK_RPM_EXPORT_BASE_IMAGE
export NVMEOF_CLI_BASE_IMAGE
export CEPH_BASE_IMAGE
export ELREPO_RELEASE_RPM
export EPEL_RELEASE_RPM
export CEPH_CLUSTER_EPEL_REPO_URL
export PYTHON_MINOR
export PDM_VERSION
export TABULATE_VERSION
export CENTOS_STREAM_REPOS_RPM
export CENTOS_GPG_KEYS_RPM

ifneq (, $(filter $(TARGET_ARCH), arm64 aarch64))
ceph_repo_arch = arm64
TARGET_PLATFORM = linux/arm64
SPDK_TARGET_ARCH = armv8-a+crypto
SPDK_CONFIGURE_DSA=
SPDK_MAKEFLAGS = $(shell echo "DPDKBUILD_FLAGS=-Dplatform=generic -j $$(nproc)")
else ifneq (, $(filter $(TARGET_ARCH), amd64 x86_64))
ceph_repo_arch = x86_64
TARGET_PLATFORM = linux/amd64
SPDK_TARGET_ARCH = x86-64-v2
SPDK_CONFIGURE_DSA=--with-idxd
else
$(error Unsupported CPU arch '$(TARGET_ARCH)' !! Set TARGET_ARCH to x86_64, amd64 or arm64, aarch64 arches)
endif

# Includes
include mk/containerized.mk
include mk/demo.mk
include mk/demosecurepsk.mk
include mk/demosecuredhchap.mk
include mk/demosecuredhchap_ctrlr.mk
include mk/misc.mk
include mk/autohelp.mk

## Basic targets:
.DEFAULT_GOAL := all
all: setup $(ALL)

verify: ## Run Python source files through flake8
	@echo Verifying Python source files
	flake8 control/*.py tests/*.py tests/kmip/*.py

setup: ## Configure huge-pages (requires sudo/root password)

	@echo Setup core dump pattern as /tmp/coredump/core.*
	mkdir -p /tmp/coredump
	sudo mkdir -p /var/log/ceph
	sudo chmod 0755 /var/log/ceph
	sudo bash -c 'echo "|/usr/bin/env tee /tmp/coredump/core.%e.%p.%h.%t" > /proc/sys/kernel/core_pattern'
	sudo bash -c 'echo $(HUGEPAGES) > $(HUGEPAGES_DIR)'
	@echo Actual Hugepages allocation: $$(cat $(HUGEPAGES_DIR))
	@[ $$(cat $(HUGEPAGES_DIR)) -eq $(HUGEPAGES) ]

build pull logs down: SVC ?= ceph spdk bdevperf nvmeof nvmeof-devel nvmeof-cli discovery

build: export NVMEOF_GIT_REPO != git remote get-url origin
build: export NVMEOF_GIT_BRANCH != git name-rev --name-only HEAD
build: export NVMEOF_GIT_COMMIT != git rev-parse HEAD
build: export SPDK_GIT_REPO != git -C spdk remote get-url origin
build: export SPDK_GIT_BRANCH != git -C spdk name-rev --name-only HEAD
build: export SPDK_GIT_COMMIT != git rev-parse HEAD:spdk
build: export BUILD_DATE != date -u +"%Y-%m-%d %H:%M:%S %Z"
build: export NVMEOF_GIT_MODIFIED_FILES != git status -s | grep -e "^ *M" | sed 's/^ *M //' | xargs
build: export SPDK_CONFIGURE_DSA := $(SPDK_CONFIGURE_DSA)

# Variables
SHAMAN_FETCH_ATTEMPTS := 3

# Derive CEPH_VERSION from a release tag/number without hitting the network.
# "latest" and raw commit SHAs are filled in from Shaman extra.version below.
CEPH_VERSION_FROM_TAG := $(shell \
	sha="$(CEPH_SHA)"; \
	if printf '%s' "$$sha" | grep -qE '^[vV]?[0-9]+\.[0-9]+\.[0-9]+$$'; then \
		printf '%s' "$$sha" | sed 's/^[vV]//'; \
	fi)
ifneq ($(CEPH_VERSION_FROM_TAG),)
CEPH_VERSION := $(CEPH_VERSION_FROM_TAG)
endif

# Only perform the Ceph Shaman repo lookup when a goal needs the repo URL,
# commit SHA, or derived CEPH_VERSION. Key compose-facing goals off
# DOCKER_COMPOSE_COMMANDS (image tags) plus `up`/`all`/`image_name` and the
# version helpers. `push` does not use Ceph image tags, so it stays offline.
_ceph_lookup_goals := all up image_name ceph-version ceph-env check-ceph-repo-url check-ceph-version $(DOCKER_COMPOSE_COMMANDS)
_ceph_url_goals := build check-ceph-repo-url
_do_ceph_lookup := $(if $(MAKECMDGOALS),$(filter $(_ceph_lookup_goals),$(MAKECMDGOALS)),yes)
# Skip Shaman when X.Y.Z is already known (release tag or env), except for
# goals that need the repo URL / commit SHA.
ifneq ($(CEPH_VERSION),)
ifeq ($(filter $(_ceph_url_goals),$(MAKECMDGOALS)),)
_do_ceph_lookup :=
endif
endif
ifneq ($(_do_ceph_lookup),)
# Fetch shaman repo URL, the git SHA it corresponds to, and X.Y.Z version.
# Output: <url> <sha> <version>
CEPH_SHAMAN_FETCH := $(shell \
	for i in $$(seq 1 $(SHAMAN_FETCH_ATTEMPTS)); do \
		ceph_commit_sha="$(CEPH_SHA)"; \
		ceph_version=; \
		resolved_sha=; \
		tag_sha=; \
		tag_type=; \
		extra_ver=; \
		if [ "$$ceph_commit_sha" = "latest" ]; then \
			idx=$$((i - 1)); \
			search_json=$$(curl -s \
				"https://shaman.ceph.com/api/search/?status=ready&project=ceph&ref=$(CEPH_BRANCH)&flavor=default&distros=$(CEPH_SHAMAN_DISTRO)/$(ceph_repo_arch)"); \
			rec=; \
			if [ -n "$$search_json" ] && printf '%s' "$$search_json" | jq -e 'type == "array" and length > 0' >/dev/null 2>&1; then \
				rec=$$(printf '%s' "$$search_json" | jq -c "sort_by(.modified) | reverse | .[$$idx] // empty"); \
			fi; \
			if [ -z "$$rec" ] || [ "$$rec" = "null" ]; then \
				>&2 echo "Attempt ($$i): No ready Shaman record at index $$idx for branch=$(CEPH_BRANCH) arch=$(ceph_repo_arch)"; \
				sleep 2; \
				continue; \
			fi; \
			ceph_commit_sha=$$(printf '%s' "$$rec" | jq -r '.sha1 // empty'); \
			extra_ver=$$(printf '%s' "$$rec" | jq -r '.extra.version // empty'); \
			ceph_version=$$(printf '%s' "$$extra_ver" | cut -d- -f1); \
			>&2 echo "Attempt ($$i): Using 'latest' commit SHA for arch=$(ceph_repo_arch), branch=$(CEPH_BRANCH): $$ceph_commit_sha version=$$ceph_version"; \
		elif printf '%s' "$$ceph_commit_sha" | grep -qE '^[vV]?[0-9]+\.[0-9]+\.[0-9]+$$'; then \
			ceph_version=$$(printf '%s' "$$ceph_commit_sha" | sed 's/^[vV]//'); \
			tag_name="v$$ceph_version"; \
			>&2 echo "Attempt ($$i): Resolving release tag '$$tag_name' to git commit SHA..."; \
			tag_response=$$(curl -s "https://api.github.com/repos/ceph/ceph/git/ref/tags/$$tag_name"); \
			tag_sha=$$(echo "$$tag_response" | jq -r '.object.sha'); \
			tag_type=$$(echo "$$tag_response" | jq -r '.object.type'); \
			if [ "$$tag_type" = "tag" ]; then \
				>&2 echo "Attempt ($$i): Dereferencing annotated tag..."; \
				resolved_sha=$$(curl -s "https://api.github.com/repos/ceph/ceph/git/tags/$$tag_sha" | jq -r '.object.sha'); \
			elif [ "$$tag_type" = "commit" ]; then \
				resolved_sha="$$tag_sha"; \
			fi; \
			if [ -n "$$resolved_sha" ] && [ "$$resolved_sha" != "null" ]; then \
				>&2 echo "Attempt ($$i): Resolved tag '$$tag_name' to commit SHA: $$resolved_sha"; \
				ceph_commit_sha="$$resolved_sha"; \
			else \
				>&2 echo "Attempt ($$i): Failed to resolve tag '$$tag_name' to a commit SHA"; \
				sleep 2; \
				continue; \
			fi; \
		fi; \
		if ! printf '%s' "$$ceph_commit_sha" | grep -qE '^[0-9a-fA-F]{40}$$'; then \
			>&2 echo "Attempt ($$i): Refused non-SHA value '$$ceph_commit_sha' (expected a 40-char commit SHA)"; \
			sleep 2; \
			continue; \
		fi; \
		ceph_commit_sha=$$(printf '%s' "$$ceph_commit_sha" | tr 'A-F' 'a-f'); \
		>&2 echo "Attempt ($$i): Fetching URL for arch=$(ceph_repo_arch), branch=$(CEPH_BRANCH), sha=$$ceph_commit_sha..."; \
		repo_json=$$(curl -s "https://shaman.ceph.com/api/repos/ceph/$(CEPH_BRANCH)/$$ceph_commit_sha/$(CEPH_SHAMAN_DISTRO)/"); \
		url=$$(echo "$$repo_json" | jq -r '[.[] | select(.status == "ready" and .archs[] == "$(ceph_repo_arch)")] | first | .url // empty'); \
		if [ -n "$$url" ] && [ "$$url" != "null" ]; then \
			if printf '%s' "$$url" | grep -q '[[:space:]]'; then \
				>&2 echo "Attempt ($$i): Refused shaman URL with whitespace: $$url"; \
				sleep 2; \
				continue; \
			fi; \
			if [ -z "$$ceph_version" ]; then \
				extra_ver=$$(echo "$$repo_json" | jq -r '[.[] | select(.status == "ready" and .archs[] == "$(ceph_repo_arch)")] | first | .extra.version // empty'); \
				ceph_version=$$(printf '%s' "$$extra_ver" | cut -d- -f1); \
			fi; \
			if ! printf '%s' "$$ceph_version" | grep -qE '^[0-9]+\.[0-9]+\.[0-9]+$$'; then \
				>&2 echo "Attempt ($$i): Refused CEPH_VERSION '$$ceph_version' (from extra.version='$$extra_ver')"; \
				sleep 2; \
				continue; \
			fi; \
			>&2 echo "Success: Retrieved URL for arch=$(ceph_repo_arch), branch=$(CEPH_BRANCH), sha=$$ceph_commit_sha, version=$$ceph_version: $$url"; \
			printf "%s %s %s" "$$url" "$$ceph_commit_sha" "$$ceph_version"; \
			break; \
		fi; \
		>&2 echo "Retrying... Failed attempt ($$i) for arch=$(ceph_repo_arch), branch=$(CEPH_BRANCH), sha=$$ceph_commit_sha"; \
		sleep 2; \
	done)
CEPH_CLUSTER_CEPH_REPO_BASEURL := $(word 1,$(CEPH_SHAMAN_FETCH))
CEPH_CLUSTER_CEPH_SHA := $(word 2,$(CEPH_SHAMAN_FETCH))
CEPH_SHAMAN_VERSION := $(word 3,$(CEPH_SHAMAN_FETCH))
ifneq ($(CEPH_SHAMAN_VERSION),)
CEPH_VERSION := $(CEPH_SHAMAN_VERSION)
endif
endif

ifneq ($(CEPH_VERSION),)
CEPH_CLUSTER_VERSION ?= $(CEPH_VERSION)
NVMEOF_CEPH_VERSION ?= $(CEPH_VERSION)
SPDK_CEPH_VERSION ?= $(CEPH_VERSION)
endif

CEPH_COMPOSE_EXPORT_TARGETS := up image_name $(DOCKER_COMPOSE_COMMANDS)
$(CEPH_COMPOSE_EXPORT_TARGETS): export CEPH_VERSION := $(CEPH_VERSION)
$(CEPH_COMPOSE_EXPORT_TARGETS): export CEPH_CLUSTER_VERSION := $(CEPH_CLUSTER_VERSION)
$(CEPH_COMPOSE_EXPORT_TARGETS): export NVMEOF_CEPH_VERSION := $(NVMEOF_CEPH_VERSION)
$(CEPH_COMPOSE_EXPORT_TARGETS): export SPDK_CEPH_VERSION := $(SPDK_CEPH_VERSION)

build: export CEPH_CLUSTER_CEPH_REPO_BASEURL := $(CEPH_CLUSTER_CEPH_REPO_BASEURL)
build: export CEPH_CLUSTER_CEPH_SHA := $(CEPH_CLUSTER_CEPH_SHA)
build: check-ceph-repo-url check-ceph-version
pull: check-ceph-version
up: check-ceph-version

check-ceph-repo-url:
	@test -n "$(CEPH_CLUSTER_CEPH_REPO_BASEURL)" && test "$(CEPH_CLUSTER_CEPH_REPO_BASEURL)" != "null" || \
		(>&2 echo "Failure: No ready Ceph Shaman repo for arch=$(ceph_repo_arch), branch=$(CEPH_BRANCH), sha=$(CEPH_CLUSTER_CEPH_SHA) (CEPH_SHA=$(CEPH_SHA)) on $(CEPH_SHAMAN_DISTRO) (BASE_DISTRO=$(BASE_DISTRO))"; \
		 >&2 echo "Shaman has no ready $(CEPH_SHAMAN_DISTRO) repo for this arch/branch/ref."; \
		 exit 1)
	@printf '%s' "$(CEPH_CLUSTER_CEPH_SHA)" | grep -qE '^[0-9a-fA-F]{40}$$' || \
		(>&2 echo "Failure: CEPH_CLUSTER_CEPH_SHA is not a 40-char commit SHA: '$(CEPH_CLUSTER_CEPH_SHA)'"; \
		 exit 1)

check-ceph-version:
	@printf '%s' "$(CEPH_VERSION)" | grep -qE '^[0-9]+\.[0-9]+\.[0-9]+$$' || \
		(>&2 echo "Failure: could not derive CEPH_VERSION from CEPH_SHA=$(CEPH_SHA) CEPH_BRANCH=$(CEPH_BRANCH) (got '$(CEPH_VERSION)')"; \
		 exit 1)

ceph-version: ## Print CEPH_VERSION derived from CEPH_BRANCH and CEPH_SHA
ceph-version: check-ceph-version
	@echo $(CEPH_VERSION)

ceph-env: ## Print export CEPH_* lines for docker compose
ceph-env: check-ceph-version
	@printf 'export CEPH_VERSION=%s\n' '$(CEPH_VERSION)'
	@printf 'export CEPH_CLUSTER_VERSION=%s\n' '$(CEPH_CLUSTER_VERSION)'
	@printf 'export NVMEOF_CEPH_VERSION=%s\n' '$(NVMEOF_CEPH_VERSION)'
	@printf 'export SPDK_CEPH_VERSION=%s\n' '$(SPDK_CEPH_VERSION)'

build: export TARGET_PLATFORM := $(TARGET_PLATFORM)
build: export SPDK_TARGET_ARCH := $(SPDK_TARGET_ARCH)
build: export SPDK_MAKEFLAGS := $(SPDK_MAKEFLAGS)
up: ## Launch services
up: SCALE?= 1 ## Number of gateways
up:
	@$(CURDIR)/tests/ha/start_up.sh $(SCALE)

clean: $(CLEAN) setup  ## Clean-up environment
clean: override HUGEPAGES = 0
clean:
	/usr/bin/rm -f control/proto/gateway_pb2_grpc.py control/proto/gateway_pb2.py control/proto/gateway_pb2.pyi control/proto/monitor_pb2_grpc.py control/proto/monitor_pb2.py control/proto/monitor_pb2.pyi

update-lockfile: run ## Update dependencies in lockfile (pdm.lock)
update-lockfile: SVC=nvmeof-builder-base
update-lockfile: override OPTS+=--entrypoint=pdm
update-lockfile: CMD=update --no-sync --no-isolation --no-self --no-editable

# Re-resolve for CI/Docker: Rocky-style manylinux_2_39 x86_64 + aarch64, any Python 3.12.x.
# Run after `make update-lockfile` so pins stay in sync with dual targets (see README).
regenerate-lockfile: ## Re-resolve pdm.lock for manylinux x86_64 + aarch64 (Python 3.12.x)
regenerate-lockfile: DOCKER_COMPOSE_ENV = DOCKER_BUILDKIT=1 COMPOSE_DOCKER_CLI_BUILD=1
regenerate-lockfile:
	$(DOCKER_COMPOSE_ENV) $(DOCKER_COMPOSE) run --rm --entrypoint pdm $(OPTS) nvmeof-builder-base lock -S cross_platform,inherit_metadata --no-isolation -v --platform manylinux_2_39_x86_64 --python ">=3.12,<3.13"
	$(DOCKER_COMPOSE_ENV) $(DOCKER_COMPOSE) run --rm --entrypoint pdm $(OPTS) nvmeof-builder-base lock --no-isolation -v --platform manylinux_2_39_aarch64 --python ">=3.12,<3.13" --append

protoc: run ## Generate gRPC protocol files
protoc: SVC=nvmeof-builder
protoc: override OPTS+=--entrypoint=pdm
protoc: CMD=run protoc

EXPORT_DIR ?= /tmp ## Directory to export packages (RPM and Python wheel)
export-rpms: SVC=spdk-rpm-export
export-rpms: OPTS=--entrypoint=cp -v $(strip $(EXPORT_DIR)):/tmp
export-rpms: CMD=-r /rpm /tmp
export-rpms: run ## Build SPDK RPMs and copy them to $(EXPORT_DIR)/rpm
	@echo RPMs exported to:
	@find $(strip $(EXPORT_DIR))/rpm -type f

export-python: SVC=nvmeof-python-export
export-python: OPTS=--entrypoint=pdm -v $(strip $(EXPORT_DIR)):/tmp
export-python: CMD=build --no-sdist --no-clean -d /tmp
export-python: run ## Build Ceph NVMe-oF Gateway Python package and copy it to /tmp
	@echo Python wheel exported to:
	@find $(strip $(EXPORT_DIR))/ceph_nvmeof-*.whl

help: AUTOHELP_SUMMARY = Makefile to build and deploy the Ceph NVMe-oF Gateway
help: autohelp

.PHONY: all setup clean help update-lockfile regenerate-lockfile protoc export-rpms export-python check-ceph-repo-url check-ceph-version ceph-version ceph-env
