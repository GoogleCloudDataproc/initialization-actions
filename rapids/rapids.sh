#!/bin/bash

# Copyright 2019,2020,2021,2022,2024 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# This initialization action script will install rapids on a Dataproc
# cluster.

set -euxo pipefail

function os_id()       { grep '^ID=' /etc/os-release | cut -d= -f2 | xargs ; }
function is_ubuntu()   { [[ "$(os_id)" == 'ubuntu' ]] ; }
function is_ubuntu18() { is_ubuntu && [[ "$(os_version)" == '18.04'* ]] ; }
function is_debian()   { [[ "$(os_id)" == 'debian' ]] ; }
function is_debuntu()  { is_debian || is_ubuntu ; }

function print_metadata_value() {
  local readonly tmpfile=$(mktemp)
  http_code=$(curl -f "${1}" -H "Metadata-Flavor: Google" -w "%{http_code}" \
    -s -o ${tmpfile} 2>/dev/null)
  local readonly return_code=$?
  # If the command completed successfully, print the metadata value to stdout.
  if [[ ${return_code} == 0 && ${http_code} == 200 ]]; then
    cat ${tmpfile}
  fi
  rm -f ${tmpfile}
  return ${return_code}
}

function print_metadata_value_if_exists() {
  local return_code=1
  local readonly url=$1
  print_metadata_value ${url}
  return_code=$?
  return ${return_code}
}

function get_metadata_value() {
  set +x
  local readonly varname=$1
  local -r MDS_PREFIX=http://metadata.google.internal/computeMetadata/v1
  # Print the instance metadata value.
  print_metadata_value_if_exists ${MDS_PREFIX}/instance/${varname}
  return_code=$?
  # If the instance doesn't have the value, try the project.
  if [[ ${return_code} != 0 ]]; then
    print_metadata_value_if_exists ${MDS_PREFIX}/project/${varname}
    return_code=$?
  fi
  set -x
  return ${return_code}
}

function get_metadata_attribute() (
  set +x
  local -r attribute_name="$1"
  local -r default_value="${2:-}"
  get_metadata_value "attributes/${attribute_name}" || echo -n "${default_value}"
)

function is_cuda12() { [[ "${CUDA_VERSION%%.*}" == "12" ]] ; }
function is_cuda11() { [[ "${CUDA_VERSION%%.*}" == "11" ]] ; }

function execute_with_retries() {
  local -r cmd="$*"
  for i in {0..9} ; do
    if eval "$cmd"; then
      return 0 ; fi
    sleep 5
  done
  echo "Cmd '${cmd}' failed."
  return 1
}

function configure_dask_yarn() {
  readonly DASK_YARN_CONFIG_DIR=/etc/dask/
  readonly DASK_YARN_CONFIG_FILE=${DASK_YARN_CONFIG_DIR}/config.yaml
  # Minimal custom configuration is required for this
  # setup. Please see https://yarn.dask.org/en/latest/quickstart.html#usage
  # for information on tuning Dask-Yarn environments.
  mkdir -p "${DASK_YARN_CONFIG_DIR}"

  cat <<EOF >"${DASK_YARN_CONFIG_FILE}"
# Config file for Dask Yarn.
#
# These values are joined on top of the default config, found at
# https://yarn.dask.org/en/latest/configuration.html#default-configuration

yarn:
  environment: python://${DASK_CONDA_ENV}/bin/python

  worker:
    count: 2
    gpus: 1
    class: "dask_cuda.CUDAWorker"
EOF
}

GCS_USE_GCLOUD_STORAGE=""

function gcs_cp() {
  if [[ -z "${GCS_USE_GCLOUD_STORAGE}" ]]; then
    if command -v gcloud >/dev/null 2>&1 && gcloud storage --help >/dev/null 2>&1; then
      GCS_USE_GCLOUD_STORAGE="true"
    else
      GCS_USE_GCLOUD_STORAGE="false"
    fi
  fi
  if [[ "${GCS_USE_GCLOUD_STORAGE}" == "true" ]]; then
    gcloud storage cp "$@"
  else
    gsutil cp "$@"
  fi
}

function configure_dask_tls() {
  # Skip cluster-specific TLS generation during custom image pre-init builds.
  if [[ -z "${ROLE}" || -z "${MASTER}" ]]; then
    echo "Skipping Dask TLS setup (no active cluster role/master)."
    return 0
  fi

  local -r worker_count="$(get_metadata_attribute dataproc-worker-count '0')"
  local -r ca_uri="$(get_metadata_attribute dask-tls-ca-uri '')"
  local -r cert_uri="$(get_metadata_attribute dask-tls-cert-uri '')"
  local -r key_uri="$(get_metadata_attribute dask-tls-key-uri '')"

  getent group dask >/dev/null 2>&1 || groupadd --system dask
  for svc_user in jupyter yarn dataproc hadoop; do
    if id "${svc_user}" >/dev/null 2>&1; then
      usermod -aG dask "${svc_user}"
    fi
  done

  mkdir -p "${DASK_TLS_DIR}"
  chmod 755 "${DASK_TLS_DIR}"

  if [[ -n "${ca_uri}" || -n "${cert_uri}" || -n "${key_uri}" ]]; then
    if [[ -z "${ca_uri}" || -z "${cert_uri}" || -z "${key_uri}" ]]; then
      echo "ERROR: dask-tls-ca-uri, dask-tls-cert-uri, and dask-tls-key-uri must all be set together." >&2
      return 1
    fi
    { set +x; } 2>/dev/null
    local old_umask
    old_umask="$(umask)"
    umask 077
    execute_with_retries "gcs_cp '${ca_uri}' '${DASK_TLS_DIR}/ca.pem'"
    execute_with_retries "gcs_cp '${cert_uri}' '${DASK_TLS_DIR}/worker.pem'"
    execute_with_retries "gcs_cp '${key_uri}' '${DASK_TLS_DIR}/worker-key.pem'"
    cp "${DASK_TLS_DIR}/worker.pem" "${DASK_TLS_DIR}/client.pem"
    cp "${DASK_TLS_DIR}/worker-key.pem" "${DASK_TLS_DIR}/client-key.pem"
    if [[ "$(hostname -s)" == "${MASTER}" ]]; then
      cp "${DASK_TLS_DIR}/worker.pem" "${DASK_TLS_DIR}/scheduler.pem"
      cp "${DASK_TLS_DIR}/worker-key.pem" "${DASK_TLS_DIR}/scheduler-key.pem"
      chmod 0644 "${DASK_TLS_DIR}/scheduler.pem"
      chmod 0600 "${DASK_TLS_DIR}/scheduler-key.pem"
    fi
    chmod 0644 "${DASK_TLS_DIR}/ca.pem" "${DASK_TLS_DIR}/worker.pem" "${DASK_TLS_DIR}/client.pem"
    chmod 0600 "${DASK_TLS_DIR}/worker-key.pem"
    chown root:dask "${DASK_TLS_DIR}/client-key.pem"
    chmod 0640 "${DASK_TLS_DIR}/client-key.pem"
    umask "${old_umask}"
    set -x
  elif [[ ! -f "${DASK_TLS_DIR}/ca.pem" ]]; then
    local -r dataproc_bucket="$(get_metadata_attribute dataproc-bucket '')"
    local -r cluster_uuid="$(get_metadata_attribute dataproc-cluster-uuid '')"
    local bundle_gcs_uri=""
    if [[ -n "${dataproc_bucket}" && -n "${cluster_uuid}" ]]; then
      bundle_gcs_uri="gs://${dataproc_bucket}/dask-tls/${cluster_uuid}/worker-bundle.tar.gz"
    fi

    if [[ "$(hostname -s)" == "${MASTER}" ]]; then
      echo "Generating mutual TLS certificates for Dask standalone cluster..."
      local master_fqdn master_ip san_list
      master_fqdn="$(hostname -f 2>/dev/null || echo "${MASTER}")"
      master_ip="$(hostname -I 2>/dev/null | awk '{print $1}' || true)"
      san_list="DNS:${MASTER},DNS:${master_fqdn},DNS:localhost,IP:127.0.0.1"
      if [[ -n "${master_ip}" && "${master_ip}" != "127.0.0.1" ]]; then
        san_list="${san_list},IP:${master_ip}"
      fi

      { set +x; } 2>/dev/null
      local old_umask
      old_umask="$(umask)"
      umask 077
      local tls_tmp
      tls_tmp="$(mktemp -d)"

      # Ephemeral cluster CA (private key stays strictly on the primary -m node).
      cat >"${tls_tmp}/ca.cnf" <<CAEOF
[req]
distinguished_name = dn
x509_extensions = v3_ca
prompt = no
[dn]
CN = dataproc-dask-ca-${MASTER}
[v3_ca]
basicConstraints = critical,CA:TRUE
keyUsage = critical,keyCertSign,cRLSign
subjectKeyIdentifier = hash
CAEOF
      openssl req -x509 -newkey rsa:2048 -nodes -days 365 \
        -config "${tls_tmp}/ca.cnf" \
        -keyout "${DASK_TLS_DIR}/ca-key.pem" \
        -out "${DASK_TLS_DIR}/ca.pem" >/dev/null

      # Scheduler certificate with SANs for hostname, FQDN, loopback, and primary IP.
      cat >"${tls_tmp}/scheduler.ext" <<EXTEOF
basicConstraints=critical,CA:FALSE
keyUsage=critical,digitalSignature,keyEncipherment
extendedKeyUsage=serverAuth,clientAuth
subjectKeyIdentifier=hash
authorityKeyIdentifier=keyid,issuer
subjectAltName=${san_list}
EXTEOF
      openssl req -newkey rsa:2048 -nodes \
        -keyout "${DASK_TLS_DIR}/scheduler-key.pem" \
        -out "${tls_tmp}/scheduler.csr" \
        -subj "/CN=${MASTER}" >/dev/null
      openssl x509 -req -in "${tls_tmp}/scheduler.csr" \
        -CA "${DASK_TLS_DIR}/ca.pem" -CAkey "${DASK_TLS_DIR}/ca-key.pem" -CAcreateserial \
        -CAserial "${tls_tmp}/ca.srl" \
        -out "${DASK_TLS_DIR}/scheduler.pem" -days 365 \
        -extfile "${tls_tmp}/scheduler.ext" >/dev/null

      # Worker certificate.
      cat >"${tls_tmp}/worker.ext" <<'EXTEOF'
basicConstraints=critical,CA:FALSE
keyUsage=critical,digitalSignature,keyEncipherment
extendedKeyUsage=serverAuth,clientAuth
subjectKeyIdentifier=hash
authorityKeyIdentifier=keyid,issuer
EXTEOF
      openssl req -newkey rsa:2048 -nodes \
        -keyout "${DASK_TLS_DIR}/worker-key.pem" \
        -out "${tls_tmp}/worker.csr" \
        -subj "/CN=dask-worker" >/dev/null
      openssl x509 -req -in "${tls_tmp}/worker.csr" \
        -CA "${DASK_TLS_DIR}/ca.pem" -CAkey "${DASK_TLS_DIR}/ca-key.pem" \
        -CAserial "${tls_tmp}/ca.srl" \
        -out "${DASK_TLS_DIR}/worker.pem" -days 365 \
        -extfile "${tls_tmp}/worker.ext" >/dev/null

      # Client certificate.
      cat >"${tls_tmp}/client.ext" <<'EXTEOF'
basicConstraints=critical,CA:FALSE
keyUsage=critical,digitalSignature,keyEncipherment
extendedKeyUsage=clientAuth
subjectKeyIdentifier=hash
authorityKeyIdentifier=keyid,issuer
EXTEOF
      openssl req -newkey rsa:2048 -nodes \
        -keyout "${DASK_TLS_DIR}/client-key.pem" \
        -out "${tls_tmp}/client.csr" \
        -subj "/CN=dask-client" >/dev/null
      openssl x509 -req -in "${tls_tmp}/client.csr" \
        -CA "${DASK_TLS_DIR}/ca.pem" -CAkey "${DASK_TLS_DIR}/ca-key.pem" \
        -CAserial "${tls_tmp}/ca.srl" \
        -out "${DASK_TLS_DIR}/client.pem" -days 365 \
        -extfile "${tls_tmp}/client.ext" >/dev/null

      chown root:root "${DASK_TLS_DIR}/ca.pem" "${DASK_TLS_DIR}/ca-key.pem" \
        "${DASK_TLS_DIR}/scheduler.pem" "${DASK_TLS_DIR}/scheduler-key.pem" \
        "${DASK_TLS_DIR}/worker.pem" "${DASK_TLS_DIR}/worker-key.pem" \
        "${DASK_TLS_DIR}/client.pem"
      chmod 0644 "${DASK_TLS_DIR}/ca.pem" "${DASK_TLS_DIR}/scheduler.pem" \
        "${DASK_TLS_DIR}/worker.pem" "${DASK_TLS_DIR}/client.pem"
      chmod 0600 "${DASK_TLS_DIR}/ca-key.pem" "${DASK_TLS_DIR}/scheduler-key.pem" \
        "${DASK_TLS_DIR}/worker-key.pem"
      chown root:dask "${DASK_TLS_DIR}/client-key.pem"
      chmod 0640 "${DASK_TLS_DIR}/client-key.pem"

      if [[ "${worker_count}" != "0" ]]; then
        if [[ -z "${bundle_gcs_uri}" ]]; then
          rm -rf "${tls_tmp}"
          umask "${old_umask}"
          set -x
          echo "ERROR: Cannot distribute Dask TLS bundle to workers (dataproc-bucket or dataproc-cluster-uuid missing)." >&2
          return 1
        fi
        tar -czf "${tls_tmp}/worker-bundle.tar.gz" -C "${DASK_TLS_DIR}" \
          ca.pem worker.pem worker-key.pem client.pem client-key.pem
        chmod 0600 "${tls_tmp}/worker-bundle.tar.gz"
        execute_with_retries "gcs_cp '${tls_tmp}/worker-bundle.tar.gz' '${bundle_gcs_uri}'"
      fi

      rm -rf "${tls_tmp}"
      umask "${old_umask}"
      set -x
    else
      if [[ -z "${bundle_gcs_uri}" ]]; then
        echo "ERROR: Cannot fetch Dask TLS bundle from GCS (dataproc-bucket or dataproc-cluster-uuid missing)." >&2
        return 1
      fi
      echo "Fetching Dask mutual TLS bundle from cluster staging bucket..."
      { set +x; } 2>/dev/null
      local old_umask
      old_umask="$(umask)"
      umask 077
      local tls_tmp
      tls_tmp="$(mktemp -d)"
      local downloaded=0
      for attempt in $(seq 1 30); do
        if gcs_cp "${bundle_gcs_uri}" "${tls_tmp}/worker-bundle.tar.gz" >/dev/null 2>&1; then
          downloaded=1
          break
        fi
        sleep 10
      done
      if [[ "${downloaded}" != "1" ]]; then
        rm -rf "${tls_tmp}"
        umask "${old_umask}"
        set -x
        echo "ERROR: Timed out waiting for Dask TLS bundle at ${bundle_gcs_uri}" >&2
        return 1
      fi
      tar -xzf "${tls_tmp}/worker-bundle.tar.gz" -C "${DASK_TLS_DIR}"
      chown root:root "${DASK_TLS_DIR}/ca.pem" "${DASK_TLS_DIR}/worker.pem" \
        "${DASK_TLS_DIR}/worker-key.pem" "${DASK_TLS_DIR}/client.pem"
      chmod 0644 "${DASK_TLS_DIR}/ca.pem" "${DASK_TLS_DIR}/worker.pem" "${DASK_TLS_DIR}/client.pem"
      chmod 0600 "${DASK_TLS_DIR}/worker-key.pem"
      chown root:dask "${DASK_TLS_DIR}/client-key.pem"
      chmod 0640 "${DASK_TLS_DIR}/client-key.pem"
      rm -rf "${tls_tmp}"
      umask "${old_umask}"
      set -x
    fi
  fi

  mkdir -p /etc/dask
  cat <<EOF >/etc/dask/distributed.yaml
distributed:
  comm:
    require-encryption: true
    tls:
      ca-file: ${DASK_TLS_DIR}/ca.pem
      scheduler:
        cert: ${DASK_TLS_DIR}/scheduler.pem
        key: ${DASK_TLS_DIR}/scheduler-key.pem
      worker:
        cert: ${DASK_TLS_DIR}/worker.pem
        key: ${DASK_TLS_DIR}/worker-key.pem
      client:
        cert: ${DASK_TLS_DIR}/client.pem
        key: ${DASK_TLS_DIR}/client-key.pem
EOF
  chmod 0644 /etc/dask/distributed.yaml
}

function install_systemd_dask_worker() {
  echo "Installing systemd Dask Worker service..."
  local -r dask_worker_local_dir="/tmp/${DASK_WORKER_SERVICE}"
  local -r worker_count="$(get_metadata_attribute dataproc-worker-count '0')"
  local scheduler_target="tls://${MASTER}:8786"
  if [[ "${worker_count}" == "0" ]]; then
    scheduler_target="tls://127.0.0.1:8786"
  fi

  mkdir -p "${dask_worker_local_dir}"

  local DASK_WORKER_LAUNCHER="/usr/local/bin/${DASK_WORKER_SERVICE}-launcher.sh"

  cat <<EOF >"${DASK_WORKER_LAUNCHER}"
#!/bin/bash
LOGFILE="/var/log/${DASK_WORKER_SERVICE}.log"
if [[ -d /usr/local/cuda ]]; then
  export CUDA_PATH="/usr/local/cuda"
fi
nvidia-smi -c DEFAULT
echo "dask-cuda-worker starting, logging to \${LOGFILE}"
${DASK_CONDA_ENV}/bin/dask-cuda-worker "${scheduler_target}" \
  --tls-ca-file "${DASK_TLS_DIR}/ca.pem" \
  --tls-cert "${DASK_TLS_DIR}/worker.pem" \
  --tls-key "${DASK_TLS_DIR}/worker-key.pem" \
  --local-directory="${dask_worker_local_dir}" \
  --memory-limit=auto >> "\${LOGFILE}" 2>&1
EOF

  chmod 750 "${DASK_WORKER_LAUNCHER}"

  local -r dask_service_file="/usr/lib/systemd/system/${DASK_WORKER_SERVICE}.service"
  cat <<EOF >"${dask_service_file}"
[Unit]
Description=Dask Worker Service
[Service]
Type=simple
Restart=on-failure
ExecStart=/bin/bash -c 'exec ${DASK_WORKER_LAUNCHER}'
[Install]
WantedBy=multi-user.target
EOF
  chmod 0644 "${dask_service_file}"

  systemctl daemon-reload

  # Enable the service
  if [[ "${ROLE}" != "Master" ]]; then
    enable_worker_service="1"
  else
     local RUN_WORKER_ON_MASTER=$(get_metadata_attribute dask-cuda-worker-on-master 'true')
    # Enable service on single-node cluster (no workers)
    if [[ "${worker_count}" == "0" || "${RUN_WORKER_ON_MASTER}" == "true" ]]; then
      enable_worker_service="1"
    fi
  fi

  if [[ "${enable_worker_service}" == "1" ]]; then
    systemctl enable "${DASK_WORKER_SERVICE}"
    systemctl restart "${DASK_WORKER_SERVICE}"
  fi
}

function install_systemd_dask_scheduler() {
  # only run scheduler on primary master
  if [[ "$(hostname -s)" != "${MASTER}" ]]; then return ; fi
  echo "Installing systemd Dask Scheduler service..."
  local -r dask_scheduler_local_dir="/tmp/${DASK_SCHEDULER_SERVICE}"
  local -r worker_count="$(get_metadata_attribute dataproc-worker-count '0')"
  local scheduler_host="${MASTER}"
  if [[ "${worker_count}" == "0" ]]; then
    scheduler_host="127.0.0.1"
  fi

  mkdir -p "${dask_scheduler_local_dir}"

  local DASK_SCHEDULER_LAUNCHER="/usr/local/bin/${DASK_SCHEDULER_SERVICE}-launcher.sh"

  cat <<EOF >"${DASK_SCHEDULER_LAUNCHER}"
#!/bin/bash
LOGFILE="/var/log/${DASK_SCHEDULER_SERVICE}.log"
echo "dask scheduler starting, logging to \${LOGFILE}"
${DASK_CONDA_ENV}/bin/dask scheduler \
  --host "${scheduler_host}" \
  --port 8786 \
  --dashboard-address 127.0.0.1:8787 \
  --tls-ca-file "${DASK_TLS_DIR}/ca.pem" \
  --tls-cert "${DASK_TLS_DIR}/scheduler.pem" \
  --tls-key "${DASK_TLS_DIR}/scheduler-key.pem" \
  >> "\${LOGFILE}" 2>&1
EOF

  chmod 750 "${DASK_SCHEDULER_LAUNCHER}"

  local -r dask_service_file="/usr/lib/systemd/system/${DASK_SCHEDULER_SERVICE}.service"
  cat <<EOF >"${dask_service_file}"
[Unit]
Description=Dask Scheduler Service
[Service]
Type=simple
Restart=on-failure
ExecStart=/bin/bash -c 'exec ${DASK_SCHEDULER_LAUNCHER}'
[Install]
WantedBy=multi-user.target
EOF
  chmod 0644 "${dask_service_file}"

  systemctl daemon-reload

  # Enable the service
  systemctl enable "${DASK_SCHEDULER_SERVICE}"
}

function install_systemd_dask_service() {
  install_systemd_dask_scheduler
  install_systemd_dask_worker
}

function restart_knox() {
  systemctl stop knox
  rm -rf "${KNOX_HOME}/data/deployments/*"
  systemctl start knox
}

function configure_knox_for_dask() {
  if [[ ! -d "${KNOX_HOME}" ]]; then
    echo "Skip configuring Knox rules for Dask"
    return 0
  fi

  local DASK_UI_PORT=8787
  if [[ -f /etc/knox/conf/topologies/default.xml ]]; then
    sed -i \
      "/<\/topology>/i <service><role>DASK<\/role><url>http://localhost:${DASK_UI_PORT}<\/url><\/service> <service><role>DASKWS<\/role><url>ws:\/\/localhost:${DASK_UI_PORT}<\/url><\/service>" \
      /etc/knox/conf/topologies/default.xml
  fi

  mkdir -p "${KNOX_DASK_DIR}"

  cat >"${KNOX_DASK_DIR}/service.xml" <<'EOF'
<?xml version="1.0" encoding="UTF-8" standalone="yes"?>

<service role="DASK" name="dask" version="0.1.0">
  <policies>
    <policy role="webappsec"/>
    <policy role="authentication" name="Anonymous"/>
    <policy role="rewrite"/>
    <policy role="authorization"/>
  </policies>

  <routes>
    <!-- Javascript paths -->
    <route path="/dask/**/*.js">
      <rewrite apply="DASK/dask/inbound/js/dask" to="request.url"/>
      <rewrite apply="DASK/dask/outbound/js" to="response.body"/>
    </route>
    <route path="/dask/**/*.js?**">
      <rewrite apply="DASK/dask/inbound/js/dask" to="request.url"/>
      <rewrite apply="DASK/dask/outbound/js" to="response.body"/>
    </route>

    <!-- CSS paths -->
    <route path="/dask/**/*.css">
      <rewrite apply="DASK/dask/inbound/css/dask" to="request.url"/>
    </route>

    <!-- General path routing -->
    <route path="/dask">
      <rewrite apply="DASK/dask/inbound/root" to="request.url"/>
      <rewrite apply="DASK/dask/outbound/headers" to="response.headers"/>
    </route>
    <route path="/dask/**">
      <rewrite apply="DASK/dask/inbound/root/path" to="request.url"/>
      <rewrite apply="DASK/dask/outbound/headers" to="response.headers"/>
      <rewrite apply="DASK/dask/outbound/logs" to="response.body"/>
    </route>
    <route path="/dask/**?**">
      <rewrite apply="DASK/dask/inbound/root/query" to="request.url"/>
      <rewrite apply="DASK/dask/outbound/headers" to="response.headers"/>
      <rewrite apply="DASK/dask/outbound/logs" to="response.body"/>
    </route>
  </routes>
  <dispatch classname="org.apache.knox.gateway.dispatch.PassAllHeadersNoChunkedPostDispatch"/>
</service>
EOF

  cat >"${KNOX_DASK_DIR}/rewrite.xml" <<'EOF'
<?xml version="1.0" encoding="UTF-8" standalone="yes"?>

<rules>
  <rule dir="IN" name="DASK/dask/inbound/js/dask" pattern="http://*:*/**/dask/{**}?{**}">
    <rewrite template="{$serviceUrl[DASK]}/{**}?{**}"/>
  </rule>
  <rule dir="IN" name="DASK/dask/inbound/root" pattern="http://*:*/**/dask">
    <rewrite template="{$serviceUrl[DASK]}"/>
  </rule>
  <rule dir="IN" name="DASK/dask/inbound/root/path" pattern="http://*:*/**/dask/{**}">
    <rewrite template="{$serviceUrl[DASK]}/{**}"/>
  </rule>
  <rule dir="IN" name="DASK/dask/inbound/root/query" pattern="http://*:*/**/dask/{**}?{**}">
    <rewrite template="{$serviceUrl[DASK]}/{**}?{**}"/>
  </rule>
  <rule dir="IN" name="DASK/dask/inbound/css/dask" pattern="http://*:*/**/dask/{**}?{**}">
    <rewrite template="{$serviceUrl[DASK]}/{**}?{**}"/>
  </rule>
  <!-- without the /gateway/default prefix -->
  <rule dir="IN" name="DASK/dask/inbound/root/noprefix" pattern="http://*:*/dask">
    <rewrite template="{$serviceUrl[DASK]}"/>
  </rule>

  <rule dir="OUT" name="DASK/dask/outbound/logs" pattern="/logs">
    <rewrite template="{$frontend[path]}/dask/info/logs"/>
  </rule>

  <!-- Rewrite redirect responses Location header -->
  <filter name="DASK/dask/outbound/headers">
    <content type="application/x-http-headers">
      <apply path="Location" rule="DASK/dask/outbound/headers/location"/>
    </content>
  </filter>

  <rule dir="OUT" name="DASK/dask/outbound/headers/location" flow="OR">
    <match pattern="*://*:*/">
      <rewrite template="{$frontend[path]}/dask/"/>
    </match>
    <match pattern="*://*:*/{**}">
      <rewrite template="{$frontend[path]}/dask/{**}"/>
    </match>
    <match pattern="*://*:*/{**}?{**}">
      <rewrite template="{$frontend[path]}/dask/{**}?{**}"/>
    </match>
    <match pattern="/{**}">
      <rewrite template="{$frontend[path]}/dask/{**}"/>
    </match>
    <match pattern="/{**}?{**}">
      <rewrite template="{$frontend[path]}/dask/{**}?{**}"/>
    </match>
  </rule>
</rules>
EOF

  mkdir -p "${KNOX_DASKWS_DIR}"

  cat >"${KNOX_DASKWS_DIR}/service.xml" <<'EOF'
<?xml version="1.0" encoding="UTF-8" standalone="yes"?>

<service role="DASKWS" name="daskws" version="0.1.0">
  <policies>
    <policy role="webappsec"/>
    <policy role="authentication" name="Anonymous"/>
    <policy role="rewrite"/>
    <policy role="authorization"/>
  </policies>

  <routes>

    <route path="/dask/**/ws">
      <rewrite apply="DASKWS/daskws/inbound/ws" to="request.url"/>
    </route>

  </routes>
  <dispatch classname="org.apache.knox.gateway.dispatch.PassAllHeadersNoChunkedPostDispatch"/>
</service>
EOF

  cat >"${KNOX_DASKWS_DIR}/rewrite.xml" <<'EOF'
<?xml version="1.0" encoding="UTF-8" standalone="yes"?>

<rules>
  <rule dir="IN" name="DASKWS/daskws/inbound/ws" pattern="ws://*:*/**/dask/{**}/ws">
    <rewrite template="{$serviceUrl[DASKWS]}/{**}/ws"/>
  </rule>
</rules>
EOF

  chown -R knox:knox "${KNOX_DASK_DIR}" "${KNOX_DASKWS_DIR}"

  # Do not restart knox during pre-init script run
  if [[ -n "${ROLE}" ]]; then
    restart_knox
  fi
}

function configure_fluentd_for_dask() {
  if [[ "$(hostname -s)" == "${MASTER}" ]]; then
    cat >/etc/google-fluentd/config.d/dataproc-dask.conf <<EOF
# Fluentd config for Dask logs

# Dask scheduler
<source>
  @type tail
  path /var/log/dask-scheduler.log
  pos_file /var/tmp/fluentd.dataproc.dask.scheduler.pos
  read_from_head true
  tag google.dataproc.dask-scheduler
  <parse>
    @type none
  </parse>
</source>

<filter google.dataproc.dask-scheduler>
  @type record_transformer
  <record>
    filename dask-scheduler.log
  </record>
</filter>
EOF
  fi

  if [[ "${enable_worker_service}" == "1" ]]; then
    cat >>/etc/google-fluentd/config.d/dataproc-dask.conf <<EOF
# Dask worker
<source>
  @type tail
  path /var/log/dask-worker.log
  pos_file /var/tmp/fluentd.dataproc.dask.worker.pos
  read_from_head true
  tag google.dataproc.dask-worker
  <parse>
    @type none
  </parse>
</source>

<filter google.dataproc.dask-worker>
  @type record_transformer
  <record>
    filename dask-worker.log
  </record>
</filter>
EOF
  fi

  systemctl restart google-fluentd
}

function install_dask_rapids() {
  if is_cuda12 ; then
    local python_spec="python>=3.11"
    local cuda_spec="cuda-version>=12,<13"
    local dask_spec="dask>=2024.7"
    local numba_spec="numba"
  elif is_cuda11 ; then
    local python_spec="python>=3.9"
    local cuda_spec="cuda-version>=11,<12.0a0"
    local dask_spec="dask"
    local numba_spec="numba"
  fi

  rapids_spec="rapids>=${RAPIDS_VERSION}"
  CONDA_PACKAGES=()
  if [[ "${DASK_RUNTIME}" == 'yarn' ]]; then
    # Pin `distributed` and `dask` package versions to old release
    # because `dask-yarn` 0.9 uses skein in a way which
    # is not compatible with `distributed` package 2022.2 and newer:
    # https://github.com/dask/dask-yarn/issues/155

    dask_spec="dask<2022.2"
    python_spec="python>=3.7,<3.8.0a0"
    rapids_spec="rapids<=24.05"
    if is_ubuntu18 ; then
      # the libuuid.so.1 distributed with fiona 1.8.22 dumps core when calling uuid_generate_time_generic
      CONDA_PACKAGES+=("fiona<1.8.22")
    fi
    CONDA_PACKAGES+=('dask-yarn=0.9' "distributed<2022.2")
  fi

  CONDA_PACKAGES+=(
    "${cuda_spec}"
    "${rapids_spec}"
    "${dask_spec}"
    "dask-bigquery"
    "dask-ml"
    "dask-sql"
    "cudf"
    "${numba_spec}"
  )

  # Install cuda, rapids, dask
  mamba="/opt/conda/miniconda3/bin/mamba"
  conda="/opt/conda/miniconda3/bin/conda"

  "${conda}" remove -n dask --all || echo "unable to remove conda environment [dask]"

  # Dataproc 2.0 ships mamba 0.23.x which hangs indefinitely resolving current
  # conda-forge/rapidsai repodata. Use standalone micromamba when mamba < 1.0.
  local mamba_major=""
  if [[ -x "${mamba}" ]]; then
    mamba_major="$("${mamba}" --version 2>/dev/null | awk '/^mamba / {print $2; exit}' | cut -d. -f1)"
  fi
  if [[ -n "${mamba_major}" && "${mamba_major}" -lt 1 ]]; then
    local micromamba="${tmpdir}/micromamba"
    if [[ ! -x "${micromamba}" ]]; then
      execute_with_retries "curl -fsSL https://micro.mamba.pm/api/micromamba/linux-64/latest | tar -xj -C '${tmpdir}' --strip-components=1 bin/micromamba"
    fi
    if [[ -x "${micromamba}" ]]; then
      ( set +e
        test -d "${DASK_CONDA_ENV}" || \
          time "${micromamba}" create -r /opt/conda/miniconda3 -n 'dask-rapids' -y \
          --channel-priority disabled -c 'conda-forge' -c 'nvidia' -c 'rapidsai' \
          ${CONDA_PACKAGES[*]} \
          "${python_spec}" \
          > "${install_log}" 2>&1 && retval=$? || { retval=$? ; cat "${install_log}" ; }
        sync
        if [[ "$retval" == "0" ]] ; then
          exit 0
        fi
        exit 1
      ) && {
        if [[ -d /usr/local/cuda ]] && ! grep -q '^CUDA_PATH=' /etc/environment 2>/dev/null; then
          echo 'CUDA_PATH=/usr/local/cuda' >> /etc/environment
        fi
        return 0
      } || {
        echo "failed to install dask-rapids with micromamba"
        return 1
      }
    fi
  fi

  ( set +e
  local is_installed="0"
  for installer in "${mamba}" "${conda}" ; do
    test -d "${DASK_CONDA_ENV}" || \
      time "${installer}" "create" -m -n 'dask-rapids' -y --no-channel-priority \
      -c 'conda-forge' -c 'nvidia' -c 'rapidsai'  \
      ${CONDA_PACKAGES[*]} \
      "${python_spec}" \
      > "${install_log}" 2>&1 && retval=$? || { retval=$? ; cat "${install_log}" ; }
    sync
    if [[ "$retval" == "0" ]] ; then
      is_installed="1"
      break
    fi
    "${conda}" config --set channel_priority flexible
  done
  if [[ "${is_installed}" == "0" ]]; then
    echo "failed to install dask"
    return 1
  fi
  )

  # Ensure CUDA_PATH is set for non-interactive SSH sessions (e.g., CuPy NVRTC
  # header lookup on Dataproc 2.1).
  if [[ -d /usr/local/cuda ]] && ! grep -q '^CUDA_PATH=' /etc/environment 2>/dev/null; then
    echo 'CUDA_PATH=/usr/local/cuda' >> /etc/environment
  fi
}

function main() {
  # Stage/generate mutual TLS certificates early on the primary -m node before
  # Conda installation so workers do not block waiting on the bundle.
  if [[ "${DASK_RUNTIME}" != "yarn" && "$(hostname -s)" == "${MASTER}" ]]; then
    configure_dask_tls
  fi

  # Install Dask with RAPIDS
  install_dask_rapids

  # In "standalone" mode, Dask relies on a systemd unit to launch.
  # In "yarn" mode, it relies a config.yaml file.
  if [[ "${DASK_RUNTIME}" == "yarn" ]]; then
    # Create Dask YARN config file
    configure_dask_yarn
  else
    if [[ "$(hostname -s)" != "${MASTER}" ]]; then
      configure_dask_tls
    fi
    # Create Dask service
    install_systemd_dask_service

    if [[ "$(hostname -s)" == "${MASTER}" ]]; then
      systemctl start "${DASK_SCHEDULER_SERVICE}"
      systemctl status "${DASK_SCHEDULER_SERVICE}"
    fi

    echo "Starting Dask 'standalone' cluster..."
    if [[ "${enable_worker_service}" == "1" ]]; then
      systemctl start "${DASK_WORKER_SERVICE}"
      systemctl status "${DASK_WORKER_SERVICE}"
    fi

    configure_knox_for_dask

    local DASK_CLOUD_LOGGING="$(get_metadata_attribute dask-cloud-logging 'false')"
    if [[ "${DASK_CLOUD_LOGGING}" == "true" ]]; then
      configure_fluentd_for_dask
    fi
  fi

  echo "Dask RAPIDS for ${DASK_RUNTIME} successfully initialized."
  if [[ "${ROLE}" == "Master" ]]; then
    systemctl restart hadoop-yarn-resourcemanager.service
    # Restart NodeManager on Master as well if this is a single-node-cluster.
    if systemctl list-units | grep hadoop-yarn-nodemanager; then
      systemctl restart hadoop-yarn-nodemanager.service
    fi
  else
    systemctl restart hadoop-yarn-nodemanager.service
  fi
}

function exit_handler() (
  set +e
  echo "Exit handler invoked"

  # Free conda cache
  /opt/conda/miniconda3/bin/conda clean -a > /dev/null 2>&1

  # Clear pip cache
  pip cache purge || echo "unable to purge pip cache"

  # remove the tmpfs conda pkgs_dirs
  if [[ -d /mnt/shm ]] ; then /opt/conda/miniconda3/bin/conda config --remove pkgs_dirs /mnt/shm ; fi

  # Clean up shared memory mounts
  for shmdir in /var/cache/apt/archives /var/cache/dnf /mnt/shm ; do
    if grep -q "^tmpfs ${shmdir}" /proc/mounts ; then
      rm -rf ${shmdir}/*
      umount -f ${shmdir}
    fi
  done

  # Clean up OS package cache ; re-hold systemd package
  if is_debuntu ; then
    apt-get -y -qq clean
    apt-get -y -qq autoremove
  else
    dnf clean all
  fi

  # print disk usage statistics
  if is_debuntu ; then
    # Rocky doesn't have sort -h and fails when the argument is passed
    du --max-depth 3 -hx / | sort -h | tail -10
  fi

  # Process disk usage logs from installation period
  rm -f "${tmpdir}/keep-running-df"
  sleep 6s
  # compute maximum size of disk during installation
  # Log file contains logs like the following (minus the preceeding #):
#Filesystem      Size  Used Avail Use% Mounted on
#/dev/vda2       6.8G  2.5G  4.0G  39% /
  df -h / | tee -a "${tmpdir}/disk-usage.log"
  perl -e '$max=( sort
                   map { (split)[2] =~ /^(\d+)/ }
                  grep { m:^/: } <STDIN> )[-1];
print( "maximum-disk-used: $max", $/ );' < "${tmpdir}/disk-usage.log"

  echo "exit_handler has completed"

  # zero free disk space
  if [[ -n "$(get_metadata_attribute creating-image)" ]]; then
    dd if=/dev/zero of=/zero ; sync ; rm -f /zero
  fi

  return 0
)

function prepare_to_install(){
  readonly DEFAULT_CUDA_VERSION="12.4"
  CUDA_VERSION=$(get_metadata_attribute 'cuda-version' ${DEFAULT_CUDA_VERSION})
  readonly CUDA_VERSION

  readonly ROLE=$(get_metadata_attribute dataproc-role)
  readonly MASTER=$(get_metadata_attribute dataproc-master)

  # RAPIDS config
  RAPIDS_RUNTIME=$(get_metadata_attribute 'rapids-runtime' 'DASK')
  readonly RAPIDS_RUNTIME

  readonly DEFAULT_DASK_RAPIDS_VERSION="24.08"
  readonly RAPIDS_VERSION=$(get_metadata_attribute 'rapids-version' ${DEFAULT_DASK_RAPIDS_VERSION})

  # Dask config
  DASK_RUNTIME="$(get_metadata_attribute dask-runtime 'standalone')"
  readonly DASK_RUNTIME
  readonly DASK_SERVICE=dask-cluster
  readonly DASK_WORKER_SERVICE=dask-worker
  readonly DASK_SCHEDULER_SERVICE=dask-scheduler
  readonly DASK_CONDA_ENV="/opt/conda/miniconda3/envs/dask-rapids"
  readonly DASK_TLS_DIR="/etc/dask/tls"

  # Knox config
  readonly KNOX_HOME=/usr/lib/knox
  readonly KNOX_DASK_DIR="${KNOX_HOME}/data/services/dask/0.1.0"
  readonly KNOX_DASKWS_DIR="${KNOX_HOME}/data/services/daskws/0.1.0"
  enable_worker_service="0"

  free_mem="$(awk '/^MemFree/ {print $2}' /proc/meminfo)"
  # Write to a ramdisk instead of churning the persistent disk
  if [[ ${free_mem} -ge 5250000 ]]; then
    tmpdir=/mnt/shm
    mkdir -p /mnt/shm
    mount -t tmpfs tmpfs /mnt/shm

    # Download conda packages to tmpfs
    /opt/conda/miniconda3/bin/conda config --add pkgs_dirs /mnt/shm
    mount -t tmpfs tmpfs /mnt/shm

    # Download pip packages to tmpfs
    pip config set global.cache-dir /mnt/shm || echo "unable to set global.cache-dir"

    # Download OS packages to tmpfs
    if is_debuntu ; then
      mount -t tmpfs tmpfs /var/cache/apt/archives
    else
      mount -t tmpfs tmpfs /var/cache/dnf
    fi
  else
    tmpdir=/tmp
  fi
  install_log="${tmpdir}/install.log"
  trap exit_handler EXIT

  # Monitor disk usage in a screen session
  if is_debuntu ; then
      apt-get install -y -qq screen
  else
      dnf -y -q install screen
  fi
  df -h / | tee "${tmpdir}/disk-usage.log"
  touch "${tmpdir}/keep-running-df"
  screen -d -m -US keep-running-df \
    bash -c "while [[ -f ${tmpdir}/keep-running-df ]] ; do df -h / | tee -a ${tmpdir}/disk-usage.log ; sleep 5s ; done"
}

prepare_to_install

main
