#!/usr/bin/env bash
# Build observer and package artifacts via scripts/ helpers.
set -e

WORKSPACE="${GITHUB_WORKSPACE:?}"
TASK_DIR="${FARM_TASK_DIR:-${SEEKDB_TASK_DIR:?}}"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SCRIPTS_DIR="$SCRIPT_DIR/scripts"

export GITHUB_WORKSPACE="$WORKSPACE"
export FARM_TASK_DIR="$TASK_DIR"
export WORKSPACE
export TASK_DIR
export PACKAGE_TYPE="${RELEASE_MODE:+release}"
export PACKAGE_TYPE="${PACKAGE_TYPE:-debug}"
export MAKE="${MAKE:-make}"
export MAKE_ARGS="${MAKE_ARGS:--j32}"
export PATH="$WORKSPACE/deps/3rd/usr/local/oceanbase/devtools/bin:$PATH"

if [[ -n "${FORWARDING_HOST:-}" ]]; then
  echo "$FORWARDING_HOST mirrors.oceanbase.com" >> /etc/hosts 2>/dev/null || true
fi

deps_dir="$WORKSPACE/deps/init"
if [[ -d "$deps_dir" ]]; then
  shopt -s nullglob
  for f in "$deps_dir"/oceanbase.*.deps; do
    sed -i 's/mirrors.aliyun.com/mirrors.cloud.aliyuncs.com/g' "$f"
  done
  shopt -u nullglob
fi

# The runner image lacks libssl.so.1.1/libcrypto.so.1.1, but the el8 devtools
# cmake fetched by dep_create.sh links against them and fails to start.
# Provide the libs via LD_LIBRARY_PATH when the system does not have them.
openssl11_compat_dir="/tmp/openssl11-compat"
if ! { command -v ldconfig >/dev/null 2>&1 &&
       ldconfig -p 2>/dev/null | grep -q 'libssl\.so\.1\.1'; }; then
  if [[ ! -e "$openssl11_compat_dir/usr/lib64/libssl.so.1.1" ]]; then
    mkdir -p "$openssl11_compat_dir"
    openssl11_rpm="/tmp/openssl-libs-1.1.1k.el8.x86_64.rpm"
    for mirror in "http://mirrors.cloud.aliyuncs.com" "http://mirrors.aliyun.com"; do
      wget -q -T 30 -O "$openssl11_rpm" \
        "$mirror/centos-vault/8.5.2111/BaseOS/x86_64/os/Packages/openssl-libs-1.1.1k-5.el8_5.x86_64.rpm" &&
        (cd "$openssl11_compat_dir" && rpm2cpio "$openssl11_rpm" | cpio -di -u --quiet) &&
        break
    done || true
  fi
  if [[ -e "$openssl11_compat_dir/usr/lib64/libssl.so.1.1" ]]; then
    export LD_LIBRARY_PATH="$openssl11_compat_dir/usr/lib64${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
    echo "[compile.sh] using openssl 1.1 compat libs from $openssl11_compat_dir"
  else
    echo "[compile.sh] WARN: libssl.so.1.1 is missing and could not be provided" >&2
  fi
fi

mkdir -p "$TASK_DIR"
compile_ret=0
if [[ -f "$SCRIPTS_DIR/farm_compile.sh" ]]; then
  set +e
  bash "$SCRIPTS_DIR/farm_compile.sh" 2>&1 | tee "$TASK_DIR/compile.output"
  compile_ret=${PIPESTATUS[0]}
  set -e
else
  echo "[compile.sh] farm_compile.sh is missing."
  compile_ret=1
fi

if [[ -f "$SCRIPTS_DIR/farm_post_compile.sh" ]]; then
  bash "$SCRIPTS_DIR/farm_post_compile.sh" "$compile_ret"
fi

exit "$compile_ret"
