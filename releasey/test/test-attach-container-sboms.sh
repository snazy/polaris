#!/usr/bin/env bash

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
# Tests attach-container-sboms.sh for the server image against a local registry.
#
# A small multi-platform Red Hat image stands in for the pushed server image: the
# script resolves its platform manifests, but does not read the image contents.
# The base image SBOMs are fetched from Red Hat and verified as in a release.
#
# Requires docker, skopeo, jq, openssl, curl and ORAS (see attach-container-sboms.sh),
# and the server build outputs; build them with
#   ./gradlew :polaris-server:quarkusBuild
#

set -euo pipefail

# registry:2.8.3, which serves referrers through the tag schema fallback
REGISTRY_IMAGE="docker.io/library/registry@sha256:a3d8aaa63ed8681a604f1dea0aa03f100d5895b6a58ace528858a7b332415373"
# ubi9/ubi-micro:9.9-1794478307, multi-platform and a few MB per platform
STAND_IN_IMAGE="registry.access.redhat.com/ubi9/ubi-micro@sha256:dbd325b96bcd432dd42816d31412bdf1dc0fb973b79ed310344bc23c76c068db"
SBOM_TYPE="application/vnd.cyclonedx+json"

cd "$(dirname "${BASH_SOURCE[0]}")/../.."
source releasey/libs/_container_sbom.sh
oras="${ORAS:-oras}"

for file in runtime/server/build/quarkus-app/quarkus-run.jar runtime/server/build/quarkus-run-cyclonedx.json; do
  if [[ ! -f "${file}" ]]; then
    echo "ERROR: ${file} is missing, run ./gradlew :polaris-server:quarkusBuild first"
    exit 1
  fi
done

work_dir="$(mktemp -d)"
container="polaris-sbom-test-$$"
trap 'docker rm -f "${container}" > /dev/null 2>&1 || true; rm -rf "${work_dir}"' EXIT

docker run -d --rm --name "${container}" -p 127.0.0.1::5000 "${REGISTRY_IMAGE}" > /dev/null
registry="127.0.0.1:$(docker port "${container}" 5000/tcp | head -1 | sed 's/.*://')"
for _ in $(seq 30); do
  curl -sf "http://${registry}/v2/" > /dev/null && break
  sleep 1
done

image="${registry}/apache/polaris"
skopeo copy -q --all --dest-tls-verify=false "docker://${STAND_IN_IMAGE}" "docker://${image}:test"

IMAGE_PREFIX="${registry}/apache" PROJECTS=polaris-server PLAIN_HTTP=1 \
  releasey/bin/attach-container-sboms.sh test

for platform in linux/amd64 linux/arm64; do
  arch="${platform#*/}"
  digest="$(platform_manifest_digest "${image}:test" "${platform}" --tls-verify=false)"
  referrers="$("${oras}" discover --plain-http --platform "${platform}" --artifact-type "${SBOM_TYPE}" \
    --format json "${image}:test" | jq -r '.referrers[].digest')"
  if [[ "$(wc -w <<< "${referrers}")" -ne 1 ]]; then
    echo "ERROR: Expected one SBOM referrer for ${platform}, found: ${referrers}"
    exit 1
  fi
  "${oras}" pull --plain-http --output "${work_dir}/${arch}" "${image}@${referrers}"
  # The SBOM describes the platform manifest, the application and the base image packages, with the
  # RHEL release of Red Hat's redhat-release package as the OS and in the RPMs' distro qualifier.
  jq -e --arg hex "${digest#sha256:}" --arg arch "${arch}" '
    .metadata.component as $image
    | .components as $all
    | ($all[] | select(.type == "container") | .["bom-ref"]) as $base_ref
    | [$all[] | select(any(.properties[]?; .name == "distribution:contained-in" and .value == $base_ref))] as $base
    | ($base[] | select(.type == "operating-system")) as $os
    | [$base[] | .purl | select(. != null and startswith("pkg:rpm/"))] as $rpms
    | $image.hashes == [{"alg": "SHA-256", "content": $hex}]
    and ($image.purl | contains("arch=" + $arch))
    and ([$all[] | select(.name == "polaris-server")] | length == 1)
    and ($rpms | length > 0)
    and all($rpms[]; startswith("pkg:rpm/redhat/") and contains("distro=rhel-" + $os.version))
    and ([$base[] | select(.name == "redhat-release") | .properties[]
          | select(.name == "distribution:base-image:purl") | .value
          | capture("^pkg:rpm/redhat-release@(?<v>[0-9.]+)-").v] == [$os.version])' \
    "${work_dir}/${arch}/polaris-server-linux-${arch}.cdx.json" > /dev/null \
    || { echo "ERROR: Unexpected SBOM for ${platform}"; exit 1; }
  echo "SBOM for ${platform} verified"
done
