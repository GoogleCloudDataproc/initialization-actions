#!/bin/bash
#    Copyright 2019 Google, Inc.
#
#    Licensed under the Apache License, Version 2.0 (the "License");
#    you may not use this file except in compliance with the License.
#    You may obtain a copy of the License at
#
#        http://www.apache.org/licenses/LICENSE-2.0
#
#    Unless required by applicable law or agreed to in writing, software
#    distributed under the License is distributed on an "AS IS" BASIS,
#    WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#    See the License for the specific language governing permissions and
#    limitations under the License.

# This script installs CMAK formerly only as Kafka Manager
# on a Dataproc cluster.
#
# Kafka Manager server will be running on the first master node (port 9000 by default).

set -euxo pipefail

readonly KAFKA_MANAGER_HTTP_PORT="$(/usr/share/google/get_metadata_value attributes/kafka-manager-http-port || echo 9000)"
readonly KAFKA_MANAGER_GIT_URI=https://github.com/yahoo/CMAK.git
readonly KAFKA_MANAGER_GIT_DIR=/tmp/kafka-manager
readonly KAFKA_MANAGER_VERSION="cmak-3.0.0.7"
readonly KAFKA_MANAGER_HOME="/opt/kafka-manager-${KAFKA_MANAGER_VERSION}"
readonly ZOOKEEPER_CONFIG=/etc/zookeeper/conf/zoo.cfg

function install_packages(){
   apt-get update
   apt-get install -yq apt-transport-https curl gnupg
}

function add_sources(){
   echo "deb https://repo.scala-sbt.org/scalasbt/debian all main" | tee /etc/apt/sources.list.d/sbt.list

   if [[ $(echo "${DATAPROC_IMAGE_VERSION} >= 3.0" | bc -l) == 1 ]]; then
      curl -sL "https://keyserver.ubuntu.com/pks/lookup?op=get&search=0x2EE0EA64E40A89B84B2DF73499E82A75642AC823" |
         gpg --batch --yes --dearmor -o /etc/apt/trusted.gpg.d/scalasbt-release.gpg
   else
      echo "deb https://repo.scala-sbt.org/scalasbt/debian /" | tee /etc/apt/sources.list.d/sbt_old.list
      curl -sL "https://keyserver.ubuntu.com/pks/lookup?op=get&search=0x2EE0EA64E40A89B84B2DF73499E82A75642AC823" |
         gpg --no-default-keyring --keyring gnupg-ring:/etc/apt/trusted.gpg.d/scalasbt-release.gpg --import
   fi
   chmod 644 /etc/apt/trusted.gpg.d/scalasbt-release.gpg
}

function install_sbt(){
   apt-get update
   apt-get install -yq sbt
}

function ensure_java11(){
   local java_major_version=$(java -version 2>&1 | grep -oP 'version "?(1\.)?\K\d+' || true)
   if [[ "${java_major_version}" =~ ^[0-9]+$ ]] && [[ "${java_major_version}" -ge 17 ]]; then
      if apt-get install -yq openjdk-11-jdk; then
         export JAVA_HOME="/usr/lib/jvm/java-11-openjdk-$(dpkg --print-architecture)"
      else
         local arch="$(dpkg --print-architecture)"
         case "${arch}" in
            amd64) arch="x64" ;;
            arm64) arch="aarch64" ;;
         esac
         mkdir -p /usr/lib/jvm/temurin-11
         curl -fsSL "https://api.adoptium.net/v3/binary/latest/11/ga/linux/${arch}/jdk/hotspot/normal/eclipse" |
            tar -xz -C /usr/lib/jvm/temurin-11 --strip-components=1
         export JAVA_HOME="/usr/lib/jvm/temurin-11"
      fi
      export PATH="${JAVA_HOME}/bin:${PATH}"
   fi
}

function build_cmak(){
   mkdir -p "${KAFKA_MANAGER_GIT_DIR}"
   cd "${KAFKA_MANAGER_GIT_DIR}"
   git clone "${KAFKA_MANAGER_GIT_URI}"
   cd "${KAFKA_MANAGER_GIT_DIR}"/CMAK
   if [[ -n "${JAVA_HOME:-}" ]]; then
      sbt -java-home "${JAVA_HOME}" clean dist
   else
      sbt clean dist
   fi
}

function install_cmak(){
   cp "${KAFKA_MANAGER_GIT_DIR}"/CMAK/target/universal/"${KAFKA_MANAGER_VERSION}".zip /opt
   cd /opt
   unzip "${KAFKA_MANAGER_VERSION}".zip
}

function get_zookeeper_list() {
   local zookeeper_client_port=$(grep 'clientPort' "${ZOOKEEPER_CONFIG}" |
      tail -n 1 |
      cut -d '=' -f 2)
   local zookeeper_list=$(grep '^server.' "${ZOOKEEPER_CONFIG}" |
      tac |
      sort -u -t '=' -k1,1 |
      cut -d '=' -f 2 |
      cut -d ':' -f 1 |
      sed "s/$/:${zookeeper_client_port}/" |
      xargs echo |
      sed "s/ /,/g")
  echo "${zookeeper_list}"
}

function configure_and_start_cmak(){
   local cluster_name=$(hostname | sed 's/\(.*\)-m-0$/\1/g')
   local zkhosts="$(get_zookeeper_list)"

   cd /opt/"${KAFKA_MANAGER_VERSION}"
   sed -i 's/cmak.zkhosts="kafka-manager-zookeeper:2181"/cmak.zkhosts=\"'"${zkhosts}"'\"/g' conf/application.conf

   echo "Starting Kafka Manager server on ${HOSTNAME}:${KAFKA_MANAGER_HTTP_PORT}."
   ./bin/cmak -Dconfig.file=conf/application.conf -Dhttp.port="${KAFKA_MANAGER_HTTP_PORT}" &
}

function remove_old_backports {
  # This script uses 'apt-get update' and is therefore potentially dependent on
  # backports repositories which have been archived.  In order to mitigate this
  # problem, we will remove any reference to backports repos older than oldstable

  # https://github.com/GoogleCloudDataproc/initialization-actions/issues/1157
  oldstable=$(curl -s https://deb.debian.org/debian/dists/oldstable/Release | awk '/^Codename/ {print $2}');
  stable=$(curl -s https://deb.debian.org/debian/dists/stable/Release | awk '/^Codename/ {print $2}');

  local matched_files=( $(grep -rsil '\-backports' /etc/apt/sources.list* || true) )
  if [[ ${#matched_files[@]} -gt 0 ]]; then
    for filename in "${matched_files[@]}"; do
      grep -e "$oldstable-backports" -e "$stable-backports" "$filename" || \
        sed -i -e 's/^.*-backports.*$//' "$filename"
    done
  fi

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

function main(){
   local java_major_version=$(java -version 2>&1 | grep -oP 'version "?(1\.)?\K\d+' || true)
   OS=$(. /etc/os-release && echo "${ID}")

   if [[ ${OS} == debian ]] && [[ $(echo "${DATAPROC_IMAGE_VERSION} <= 2.1" | bc -l) == 1 ]]; then
     remove_old_backports
   fi

   if [[ ${java_major_version} -lt 11 ]]; then
      echo "Error: Java 11 or higher is required for CMAK" >&2
      echo "CMAK has not been installed" >&2
      exit 1
   else
      # Run Kafka Manager on the first master node.
      if [[ "${HOSTNAME}" == *-m || "${HOSTNAME}" == *-m-0 ]]; then
         install_packages
         ensure_java11
         add_sources
         install_sbt
         build_cmak
         install_cmak
         configure_and_start_cmak
      fi
   fi
}

main
echo "All Done"
