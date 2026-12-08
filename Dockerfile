# syntax = docker/dockerfile:1.4

ARG NVMEOF_SPDK_VERSION \
    CONTAINER_REGISTRY \
    NVMEOF_TARGET  # either 'gateway' or 'cli'
# Values are selected by BASE_DISTRO in the Makefile.
ARG NVMEOF_CLI_BASE_IMAGE
ARG PYTHON_MINOR

#------------------------------------------------------------------------------
# Base image for NVMEOF_TARGET=cli (nvmeof-cli)
FROM ${NVMEOF_CLI_BASE_IMAGE} AS base-cli
ENV GRPC_DNS_RESOLVER=native
ENTRYPOINT ["python3", "-m", "control.cli"]
CMD []

#------------------------------------------------------------------------------
# Base image for NVMEOF_TARGET=gateway (nvmeof-gateway)
FROM ${CONTAINER_REGISTRY:-quay.io/ceph}/spdk:${NVMEOF_SPDK_VERSION:-NULL} AS base-gateway
RUN \
    --mount=type=cache,target=/var/cache/dnf \
    --mount=type=cache,target=/var/lib/dnf \
    dnf install -y python3-rados python3-rbd gdb dnf-plugins-core openssl && \
    dnf config-manager --set-enabled crb && \
    dnf install -y ceph-mon-client-nvmeof
ENTRYPOINT ["python3", "-m", "control"]
CMD ["-c", "/src/ceph-nvmeof.conf"]

#------------------------------------------------------------------------------
# Intermediate layer for Python set-up
FROM base-$NVMEOF_TARGET AS python-intermediate

# Redeclare so this stage sees the global build args.
ARG PYTHON_MINOR

RUN \
    --mount=type=cache,target=/var/cache/dnf \
    --mount=type=cache,target=/var/lib/dnf \
    dnf update -y

ENV PYTHONUNBUFFERED=1 \
    PYTHONIOENCODING=UTF-8 \
    LC_ALL=C.UTF-8 \
    LANG=C.UTF-8 \
    PIP_NO_CACHE_DIR=off \
    PYTHON_MAJOR=3 \
    PYTHON_MINOR=${PYTHON_MINOR} \
    PDM_PREFER_BINARY=:all:

ARG APPDIR=/src

ARG NVMEOF_NAME \
    NVMEOF_SUMMARY \
    NVMEOF_DESCRIPTION \
    NVMEOF_URL \
    NVMEOF_VERSION \
    NVMEOF_MAINTAINER \
    NVMEOF_TAGS \
    NVMEOF_WANTS \
    NVMEOF_EXPOSE_SERVICES \
    BUILD_DATE \
    NVMEOF_GIT_REPO \
    NVMEOF_GIT_BRANCH \
    NVMEOF_GIT_COMMIT \
    NVMEOF_SPDK_VERSION \
    NVMEOF_CEPH_VERSION \
    NVMEOF_GIT_MODIFIED_FILES \
    SPDK_GIT_REPO \
    SPDK_GIT_BRANCH \
    SPDK_GIT_COMMIT \
    HUGEPAGES \
    HUGEPAGES_DIR

ENV NVMEOF_VERSION="${NVMEOF_VERSION}" \
      NVMEOF_GIT_REPO="${NVMEOF_GIT_REPO}" \
      NVMEOF_GIT_BRANCH="${NVMEOF_GIT_BRANCH}" \
      NVMEOF_GIT_COMMIT="${NVMEOF_GIT_COMMIT}" \
      BUILD_DATE="${BUILD_DATE}" \
      NVMEOF_SPDK_VERSION="${NVMEOF_SPDK_VERSION}" \
      NVMEOF_CEPH_VERSION="${NVMEOF_CEPH_VERSION}" \
      NVMEOF_GIT_MODIFIED_FILES="${NVMEOF_GIT_MODIFIED_FILES}" \
      SPDK_GIT_REPO="${SPDK_GIT_REPO}" \
      SPDK_GIT_BRANCH="${SPDK_GIT_BRANCH}" \
      SPDK_GIT_COMMIT="${SPDK_GIT_COMMIT}" \
      HUGEPAGES="${HUGEPAGES}" \
      HUGEPAGES_DIR="${HUGEPAGES_DIR}"

# Generic labels
LABEL name="$NVMEOF_NAME" \
      version="$NVMEOF_VERSION" \
      summary="$NVMEOF_SUMMARY" \
      description="$NVMEOF_DESCRIPTION" \
      maintainer="$NVMEOF_MAINTAINER" \
      release="" \
      url="$NVMEOF_URL" \
      build-date="$BUILD_DATE" \
      vcs-ref="$NVMEOF_GIT_COMMIT"

# k8s-specific labels
LABEL io.k8s.display-name="$NVMEOF_SUMMARY" \
      io.k8s.description="$NVMEOF_DESCRIPTION"

# k8s-specific labels
LABEL io.openshift.tags="$NVMEOF_TAGS" \
      io.openshift.wants="$NVMEOF_WANTS" \
      io.openshift.expose-services="$NVMEOF_EXPOSE_SERVICES"

# Ceph-specific labels
LABEL io.ceph.component="$NVMEOF_NAME" \
      io.ceph.summary="$NVMEOF_SUMMARY" \
      io.ceph.description="$NVMEOF_DESCRIPTION" \
      io.ceph.url="$NVMEOF_URL" \
      io.ceph.version="$NVMEOF_VERSION" \
      io.ceph.maintainer="$NVMEOF_MAINTAINER" \
      io.ceph.git.repo="$NVMEOF_GIT_REPO" \
      io.ceph.git.branch="$NVMEOF_GIT_BRANCH" \
      io.ceph.git.commit="$NVMEOF_GIT_COMMIT"

ENV PYTHONPATH=$APPDIR/__pypackages__/$PYTHON_MAJOR.$PYTHON_MINOR/lib

WORKDIR $APPDIR

#------------------------------------------------------------------------------
FROM python-intermediate AS builder-base
ARG PDM_VERSION
ARG PDM_INSTALL_CMD=sync \
    PDM_INSTALL_FLAGS="-v --no-isolation --no-self --no-editable" \
    PDM_INSTALL_DEV=""
ENV PDM_INSTALL_FLAGS="$PDM_INSTALL_FLAGS $PDM_INSTALL_DEV"

ENV PDM_CHECK_UPDATE=0

# https://pdm.fming.dev/latest/usage/advanced/#use-pdm-in-a-multi-stage-dockerfile
RUN \
    --mount=type=cache,target=/var/cache/dnf \
    --mount=type=cache,target=/var/lib/dnf \
    dnf install -y python3-pip gcc gcc-c++ python3-devel libffi-devel git openssl-devel zlib-devel

# Install setuptools with the distro pip. Pip 26 cannot remove the UBI 9 rpm copy.
RUN \
    --mount=type=cache,target=/root/.cache/pip \
    pip install -U pip "setuptools<82" wheel cython

RUN \
    --mount=type=cache,target=/root/.cache/pip \
    pip install "pdm==$PDM_VERSION"

RUN \
    --mount=type=cache,target=/root/.cache/pip \
    pip install -U pip "hishel<=1.4.0"

#------------------------------------------------------------------------------
FROM builder-base AS builder

# Build grpcio from source against the container's system OpenSSL instead of
# downloading the PyPI wheel with statically bundled BoringSSL.
ENV GRPC_PYTHON_BUILD_SYSTEM_OPENSSL=1 \
    GRPC_PYTHON_BUILD_SYSTEM_ZLIB=1 \
    PDM_NO_BINARY=grpcio

COPY pyproject.toml pdm.lock pdm.toml ./
# Rocky Linux 10 defaults GCC 14 to -march=x86-64-v3 (__BMI2__), which trips
# vendored Abseil's direct #include <bmi2intrin.h> in grpcio's sdist build.
RUN \
    --mount=type=cache,target=/root/.cache/pdm \
    if [ "$(uname -m)" = "x86_64" ]; then \
        export CFLAGS="${CFLAGS:+${CFLAGS} }-mno-bmi2"; \
        export CXXFLAGS="${CXXFLAGS:+${CXXFLAGS} }-mno-bmi2"; \
    fi && \
    GRPC_PYTHON_BUILD_EXT_COMPILER_JOBS="$(nproc)" \
    pdm "$PDM_INSTALL_CMD" $PDM_INSTALL_FLAGS

# Verify grpcio linked system OpenSSL rather than bundled BoringSSL.
RUN python3 -c "import grpc._cython.cygrpc as c; print(c.__file__)" | \
    xargs ldd | grep -q "libssl\.so"

COPY . .
RUN pdm run protoc

#------------------------------------------------------------------------------
FROM python-intermediate
COPY --from=builder $APPDIR .
