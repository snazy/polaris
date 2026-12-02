#!/bin/bash
#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
#

# Helpers for container image SBOMs. They read registries with skopeo and need jq and openssl.

# Red Hat release key 3, which signs the SBOM attestations of Red Hat container images.
# The SHA-256 fingerprint is published at https://access.redhat.com/security/team/key
REDHAT_RELEASE3_KEY_URL="https://security.access.redhat.com/data/63405576.txt"
REDHAT_RELEASE3_KEY_SHA256="ba9d26350d78893a20f337e2153a113108bfcf064085afaee60d446e63405576"

# Prints the digest of the manifest for one platform of an image index
# Args:
#   $1: image index, as repository:tag or repository@digest
#   $2: platform, as os/arch
#   $3...: additional skopeo inspect options
function platform_manifest_digest {
  skopeo inspect "${@:3}" --raw "docker://${1}" | jq -er --arg os "${2%/*}" --arg arch "${2#*/}" '
    [.manifests[]? | select(.platform.os == $os and .platform.architecture == $arch)]
    | if length == 1 then .[0].digest else error("expected one \($os)/\($arch) manifest") end'
}

# Downloads Red Hat release key 3 as PEM and checks its fingerprint
# Args:
#   $1: output file
function fetch_redhat_release3_key {
  local output="$1"
  curl -sSfL "${REDHAT_RELEASE3_KEY_URL}" | sed -n '/BEGIN PUBLIC KEY/,/END PUBLIC KEY/p' > "${output}"
  local actual
  actual="$(openssl pkey -pubin -in "${output}" -outform DER | sha256sum | cut -d' ' -f1)"
  if [[ "${actual}" != "${REDHAT_RELEASE3_KEY_SHA256}" ]]; then
    echo "ERROR: Unexpected Red Hat release key 3 fingerprint: ${actual}"
    return 1
  fi
}

# Writes the CycloneDX SBOM attested for an image manifest, after verifying the attestation.
# The attestation is a DSSE envelope, stored by cosign as tag sha256-HEX.att. It must be signed
# with the given key and its statement subject must be the given manifest.
# Args:
#   $1: image manifest, as repository@sha256:hex
#   $2: PEM public key
#   $3: output file
function fetch_verified_sbom_attestation {
  local reference="$1" key="$2" output="$3"
  local repository="${reference%@*}" digest="${reference#*@}"
  local work_dir
  work_dir="$(mktemp -d)"
  skopeo copy -q "docker://${repository}:${digest/:/-}.att" "dir:${work_dir}/att" || return 1

  local found=0 layer envelope payload_type
  for layer in $(jq -r '.layers[] | select(.mediaType == "application/vnd.dsse.envelope.v1+json")
                        | .digest | sub("^sha256:"; "")' "${work_dir}/att/manifest.json"); do
    envelope="${work_dir}/att/${layer}"
    payload_type="$(jq -r .payloadType "${envelope}")"
    jq -r .payload "${envelope}" | base64 -d > "${work_dir}/payload"
    # DSSE pre-authentication encoding, which is what is signed
    { printf 'DSSEv1 %d %s %d ' "${#payload_type}" "${payload_type}" "$(stat -c %s "${work_dir}/payload")"
      cat "${work_dir}/payload"; } > "${work_dir}/pae"
    jq -r '.signatures[0].sig' "${envelope}" | base64 -d > "${work_dir}/sig"
    openssl dgst -sha256 -verify "${key}" -signature "${work_dir}/sig" "${work_dir}/pae" > /dev/null || continue
    jq -e --arg hex "${digest#sha256:}" '.subject | any(.digest.sha256 == $hex)' "${work_dir}/payload" > /dev/null || continue
    jq -r '.predicate.Data // empty' "${work_dir}/payload" > "${work_dir}/sbom"
    jq -e '.bomFormat == "CycloneDX"' "${work_dir}/sbom" > /dev/null 2>&1 || continue
    found=$((found + 1))
    cp "${work_dir}/sbom" "${output}"
  done
  rm -rf "${work_dir}"
  if [[ ${found} -ne 1 ]]; then
    echo "ERROR: Expected one verified CycloneDX SBOM attestation for ${reference}, found ${found}"
    return 1
  fi
}
