#!/bin/bash
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# This init script installs RStudio Server on the master node of a Cloud
# Dataproc cluster.

set -euxo pipefail

function os_id()       ( set +x ;  grep '^ID=' /etc/os-release | cut -d= -f2 | xargs ; )
function os_version()  ( set +x ;  grep '^VERSION_ID=' /etc/os-release | cut -d= -f2 | xargs ; )
function os_codename() ( set +x ;  grep '^VERSION_CODENAME=' /etc/os-release | cut -d= -f2 | xargs ; )

function version_ge() ( set +x ;  [ "$1" = "$(echo -e "$1\n$2" | sort -V | tail -n1)" ] ; )
function version_gt() ( set +x ;  [ "$1" = "$2" ] && return 1 || version_ge $1 $2 ; )
function version_le() ( set +x ;  [ "$1" = "$(echo -e "$1\n$2" | sort -V | head -n1)" ] ; )
function version_lt() ( set +x ;  [ "$1" = "$2" ] && return 1 || version_le $1 $2 ; )

readonly -A supported_os=(
  ['debian']="10 11 12 13"
  ['rocky']="8 9"
  ['ubuntu']="18.04 20.04 22.04 24.04"
)

# dynamically define OS version test utility functions
if [[ "$(os_id)" == "rocky" ]];
then _os_version=$(os_version | sed -e 's/[^0-9].*$//g')
else _os_version="$(os_version)"; fi
for os_id_val in 'rocky' 'ubuntu' 'debian' ; do
  eval "function is_${os_id_val}() ( set +x ;  [[ \"$(os_id)\" == '${os_id_val}' ]] ; )"

  for osver in $(echo "${supported_os["${os_id_val}"]}") ; do
    eval "function is_${os_id_val}${osver%%.*}() ( set +x ; is_${os_id_val} && [[ \"${_os_version}\" == \"${osver}\" ]] ; )"
    eval "function ge_${os_id_val}${osver%%.*}() ( set +x ; is_${os_id_val} && version_ge \"${_os_version}\" \"${osver}\" ; )"
    eval "function le_${os_id_val}${osver%%.*}() ( set +x ; is_${os_id_val} && version_le \"${_os_version}\" \"${osver}\" ; )"
  done
done

function is_debuntu()  ( set +x ;  is_debian || is_ubuntu ; )

# Only run on the master node
ROLE="$(/usr/share/google/get_metadata_value attributes/dataproc-role)"

USER_NAME="$(/usr/share/google/get_metadata_value attributes/rstudio-user || echo rstudio)"
# Temporarily disable xtrace so USER_PASSWORD is never logged in clear text.
{ set +x; } 2>/dev/null
USER_PASSWORD="$(/usr/share/google/get_metadata_value attributes/rstudio-password || true)"
if [[ -n "${USER_PASSWORD}" ]]; then
  HAS_USER_PASSWORD=1
else
  HAS_USER_PASSWORD=0
fi
set -x

OS_ID=$(lsb_release -is | tr '[:upper:]' '[:lower:]')
OS_CODE=$(lsb_release -cs)

RSTUDIO_SERVER_VERSION=''
if [[ "${OS_ID}" == debian ]] || [[ "${OS_ID}" == ubuntu ]]; then
  RSTUDIO_SERVER_VERSION=1.2.5019
  if [[ "${OS_CODE}" == stretch ]]; then
    RSTUDIO_SERVER_URL=https://download2.rstudio.org/server/debian9/x86_64
  elif [[ "$OS_CODE" == bookworm ]] || [[ "$OS_CODE" == trixie ]] || [[ "${OS_CODE}" == jammy ]] || [[ "${OS_CODE}" == noble ]]; then
  # Choose Ubuntu 22 compatible version, see
  # https://community.rstudio.com/t/dependency-error-when-installing-rstudio-on-ubuntu-22-04-with-libssl/135397.
    RSTUDIO_SERVER_VERSION=2023.09.1-494
    RSTUDIO_SERVER_URL=https://download2.rstudio.org/server/jammy/amd64
  else
    RSTUDIO_SERVER_URL=https://download2.rstudio.org/server/bionic/amd64
  fi
else
  echo "Error: OS ${OS_ID} is not supported"
  exit 1
fi

RSTUDIO_SERVER_PACKAGE=rstudio-server-${RSTUDIO_SERVER_VERSION}-amd64.deb
RSTUDIO_SERVER_PACKAGE_URI=${RSTUDIO_SERVER_URL}/${RSTUDIO_SERVER_PACKAGE}

# Detect dataproc image version from its various names
if (! test -v DATAPROC_IMAGE_VERSION) && test -v DATAPROC_VERSION; then
  DATAPROC_IMAGE_VERSION="${DATAPROC_VERSION}"
fi

function repair_old_backports {
  if ! is_debuntu ; then return ; fi
  # This script uses 'apt-get update' and is therefore potentially dependent on
  # backports repositories which have been archived.  In order to mitigate this
  # problem, we will remove any reference to backports repos older than oldstable

  # https://github.com/GoogleCloudDataproc/initialization-actions/issues/1157
  debdists="https://deb.debian.org/debian/dists"
  oldoldstable=$(curl -s "${debdists}/oldoldstable/Release" | awk '/^Codename/ {print $2}');
  oldstable=$(   curl -s "${debdists}/oldstable/Release"    | awk '/^Codename/ {print $2}');
  stable=$(      curl -s "${debdists}/stable/Release"       | awk '/^Codename/ {print $2}');

  matched_files=( $(grep -rsil '\-backports' /etc/apt/sources.list*||:) )

  for filename in "${matched_files[@]}"; do
    perl -pi -e "s{^(deb[^\s]*) https?://[^/]+/debian ${oldoldstable}-backports }
                  {\$1 https://archive.debian.org/debian ${oldoldstable}-backports }g" "${filename}"
  done

  local security_files=( $(grep -rsil 'bullseye-security' /etc/apt/sources.list*||:) )
  if [[ ${#security_files[@]} -gt 0 ]]; then
    local security_mirror="https://snapshot.debian.org/archive/debian-security/20260830T000000Z"
    if curl -fsSLI --connect-timeout 5 --max-time 10 "https://archive.debian.org/debian-security/dists/bullseye-security/InRelease" >/dev/null 2>&1; then
      security_mirror="https://archive.debian.org/debian-security"
    fi
    for filename in "${security_files[@]}"; do
      sed -i "s|https\?://[^/]\+/debian-security|${security_mirror}|g" "${filename}"
    done
    echo 'Acquire::Check-Valid-Until "false";' > /etc/apt/apt.conf.d/99no-check-valid-until
  fi
}

function update_apt_get() {
  for ((i = 0; i < 10; i++)); do
    if apt-get update; then
      return 0
    fi
    sleep 5
  done
  return 1
}

# Helper to run any command with Fibonacci backoff.
# If all retries fail, returns last attempt's exit code.
# Args: "$@" is the command to run.
function run_with_retries() {
  local retry_backoff=(1 1 2 3 5 8 13 21 34 55 89 144)
  local -a cmd=("$@")
  echo "About to run '${cmd[*]}' with retries..."

  for ((i = 0; i < ${#retry_backoff[@]}; i++)); do
    if "${cmd[@]}"; then
      return 0
    else
      local sleep_time=${retry_backoff[$i]}
      echo "'${cmd[*]}' attempt $((i + 1)) failed! Sleeping ${sleep_time}." >&2
      sleep "${sleep_time}"
    fi
  done

  echo "Final attempt of '${cmd[*]}'..."
  # Let any final error propagate all the way out to any error traps.
  "${cmd[@]}"
}

function install_package() {
  local -r libdeflate0_url="https://archive.ubuntu.com/ubuntu/pool/universe/libd/libdeflate/libdeflate0_1.5-3_amd64.deb"
  local -r libdeflate0_sha256="76ff9779c054cb4012bc88797a5f30e44893ff2364e2d944639d82ab8be87c20"
  local -r libdeflate_dev_url="https://archive.ubuntu.com/ubuntu/pool/universe/libd/libdeflate/libdeflate-dev_1.5-3_amd64.deb"
  local -r libdeflate_dev_sha256="10f253dcb58e7b43bac7880d861293cb42f020bc888d20c5c633c2a3eccc4640"
  local tmp_dir
  tmp_dir="$(mktemp -d)"
  local -r libdeflate0_deb="${tmp_dir}/$(basename "${libdeflate0_url}")"
  local -r libdeflate_dev_deb="${tmp_dir}/$(basename "${libdeflate_dev_url}")"

  if ! (
    wget --https-only -q -O "${libdeflate0_deb}" "${libdeflate0_url}" &&
      echo "${libdeflate0_sha256}  ${libdeflate0_deb}" | sha256sum -c - &&
      wget --https-only -q -O "${libdeflate_dev_deb}" "${libdeflate_dev_url}" &&
      echo "${libdeflate_dev_sha256}  ${libdeflate_dev_deb}" | sha256sum -c - &&
      dpkg -i "${libdeflate0_deb}" &&
      dpkg -i "${libdeflate_dev_deb}"
  ); then
    rm -rf "${tmp_dir}"
    return 1
  fi
  rm -rf "${tmp_dir}"
}

if [[ "${ROLE}" == 'Master' ]]; then
  if [[ ${OS_ID} == debian ]] && [[ $(echo "${DATAPROC_IMAGE_VERSION} <= 2.1" | bc -l) == 1 ]]; then
    repair_old_backports
  fi
  { set +x; } 2>/dev/null
  if [[ -n "${USER_PASSWORD}" ]] && ((${#USER_PASSWORD} < 7)); then
    echo "You must specify a password of at least 7 characters for user '$USER_NAME' through metadata 'rstudio-password'."
    exit 1
  fi
  if [[ -z "${USER_NAME}" ]]; then
    echo "RStudio user name must not be empty."
    exit 2
  fi
  if [[ "${USER_NAME}" == "${USER_PASSWORD}" ]]; then
    echo "RStudio user name and password must not be the same."
    exit 3
  fi
  set -x

  # Install RStudio Server
  if ! command -v gpg &>/dev/null; then
    update_apt_get && apt-get install -y gnupg
  fi
  CRAN_KEYRING='/usr/share/keyrings/cran.gpg'
  mkdir -p /usr/share/keyrings
  if [[ "${OS_ID}" == "ubuntu" ]]; then
    # https://cran.r-project.org/bin/linux/ubuntu/
    curl -fsSL --retry-connrefused --retry 10 --retry-max-time 30 \
      https://cloud.r-project.org/bin/linux/ubuntu/marutter_pubkey.asc |
      gpg --batch --yes --dearmor -o "${CRAN_KEYRING}"
  else
    # https://cran.r-project.org/bin/linux/debian/
    REPOSITORY_KEY=BA4EE5DE858FFFA7CFD8563908FC7B745769E9E4
    curl -fsSL --retry-connrefused --retry 10 --retry-max-time 30 \
      "https://keyserver.ubuntu.com/pks/lookup?op=get&search=0x${REPOSITORY_KEY}" |
      gpg --batch --yes --dearmor -o "${CRAN_KEYRING}"
  fi
  chmod 0644 "${CRAN_KEYRING}"
  cran_suffix="cran40"
  if [[ "${OS_ID}" == "debian" ]] && [[ "${OS_CODE}" == "trixie" ]]; then
    cran_suffix="cran46"
  fi
  echo "deb [signed-by=${CRAN_KEYRING}] https://cran.r-project.org/bin/linux/${OS_ID} ${OS_CODE}-${cran_suffix}/" > /etc/apt/sources.list.d/cran.list
  if [[ ${OS_ID} == ubuntu ]] && [[ $(echo "${DATAPROC_IMAGE_VERSION} < 2.1" | bc -l) == 1 ]]; then
    install_package
  fi
  update_apt_get
  apt-get install -y r-base r-base-dev gdebi-core

  # Download and install RStudio Server package:
  wget -nv --timeout=30 --tries=5 --retry-connrefused ${RSTUDIO_SERVER_PACKAGE_URI} -P /tmp
  gdebi -n /tmp/${RSTUDIO_SERVER_PACKAGE}

  if ! getent group "${USER_NAME}"; then
    groupadd "${USER_NAME}"
  fi
  if ! id -u "${USER_NAME}"; then
    useradd --create-home --gid "${USER_NAME}" "${USER_NAME}"
    if [[ "${HAS_USER_PASSWORD}" -eq 1 ]]; then
      { set +x; } 2>/dev/null
      echo "${USER_NAME}:${USER_PASSWORD}" | chpasswd
      set -x
    fi
  fi
  if [[ "${HAS_USER_PASSWORD}" -eq 0 ]]; then
    service_file=/etc/systemd/system/rstudio-server.service
    if [[ "${OS_CODE}" == "bookworm" ]] || [[ "${OS_CODE}" == "trixie" ]] || [[ "${OS_CODE}" == "jammy" ]] || [[ "${OS_CODE}" == "noble" ]]; then
      service_file=/lib/systemd/system/rstudio-server.service
    fi
    sed -i 's:ExecStart=\(.*\):Environment=USER=rstudio\nExecStart=\1 --auth-none 1:1' "$service_file"
    systemctl daemon-reload
    systemctl restart rstudio-server
  fi
fi
