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
# Attaches a CycloneDX SBOM to the linux/amd64 and linux/arm64 manifests of the
# published server and admin tool Docker images, as OCI referrers.
#
# Used by the release-4 workflow and by release managers doing a manual release.
# Run it from the root of the release checkout, after the images were pushed
# from that checkout, so that the Quarkus build outputs match the images.
#
# For each image and platform, it
# 1. resolves the pushed platform manifest digest and the base image platform
#    manifest digest, from the index digest pinned in Dockerfile.jvm;
# 2. fetches the SBOM attestation Red Hat publishes for the base image manifest
#    and verifies its signature with Red Hat release key 3 and its subject;
# 3. generates the image SBOM with the containerImageSbom Gradle task;
# 4. attaches it to the pushed platform manifest with ORAS.
#
# The attached SBOMs are not signed.
#
# Requires skopeo, jq, openssl, curl and ORAS.
#
# Usage: attach-container-sboms.sh <version>
#   <version>: the published image tag, for example 1.4.0
#
# Environment:
#   ORAS: the ORAS executable, default `oras` on the PATH
#   IMAGE_PREFIX: the repository prefix of the images, default docker.io/apache
#   PROJECTS: the images to attach SBOMs to, default "polaris-server polaris-admin"
#   PLAIN_HTTP: 1 to access the Polaris images over plain HTTP, for tests with a local registry
#

set -euo pipefail

if [[ $# -ne 1 ]]; then
  echo "Usage: $0 <version>"
  exit 1
fi
version="$1"
oras="${ORAS:-oras}"
image_prefix="${IMAGE_PREFIX:-docker.io/apache}"
projects="${PROJECTS:-polaris-server polaris-admin}"
skopeo_options=()
oras_options=()
if [[ "${PLAIN_HTTP:-0}" == 1 ]]; then
  skopeo_options=(--tls-verify=false)
  oras_options=(--plain-http)
fi

for tool in skopeo jq openssl curl "${oras}"; do
  if ! command -v "${tool}" > /dev/null; then
    echo "ERROR: ${tool} is required"
    exit 1
  fi
done

source "$(cd "$(dirname "${BASH_SOURCE[0]}")/../libs" && pwd)/_container_sbom.sh"

work_dir="$(mktemp -d)"
trap 'rm -rf "${work_dir}"' EXIT

fetch_redhat_release3_key "${work_dir}/redhat-release3.pem"

for project in ${projects}; do
  case "${project}" in
    polaris-server) image="${image_prefix}/polaris"; project_dir=runtime/server ;;
    polaris-admin) image="${image_prefix}/polaris-admin-tool"; project_dir=runtime/admin ;;
    *) echo "ERROR: Unknown project: ${project}"; exit 1 ;;
  esac
  # The base image is pinned by its index digest: REPOSITORY:TAG@sha256:HEX
  base_image="$(sed -n 's/^FROM //p' "${project_dir}/src/main/docker/Dockerfile.jvm")"
  base_repository="${base_image%@*}"
  base_repository="${base_repository%:*}"

  for platform in linux/amd64 linux/arm64; do
    echo "Attaching the SBOM of ${image}:${version} for ${platform}"
    image_digest="$(platform_manifest_digest "${image}:${version}" "${platform}" "${skopeo_options[@]}")"
    base_digest="$(platform_manifest_digest "${base_repository}@${base_image#*@}" "${platform}")"
    base_sbom="${work_dir}/base-${platform//\//-}.cdx.json"
    fetch_verified_sbom_attestation "${base_repository}@${base_digest}" \
      "${work_dir}/redhat-release3.pem" "${base_sbom}"

    ./gradlew ":${project}:containerImageSbom" \
      -PcontainerImage="${image}@${image_digest}" \
      -PcontainerPlatform="${platform}" \
      -PbaseImage="${base_repository}@${base_digest}" \
      -PbaseImageSbom="${base_sbom}"

    # ORAS names the layer after the given path, so attach from the output directory.
    sbom_file="${project}-${platform//\//-}.cdx.json"
    (cd "${project_dir}/build/container-image-sbom" && "${oras}" attach "${oras_options[@]}" \
      --artifact-type application/vnd.cyclonedx+json \
      "${image}@${image_digest}" "${sbom_file}:application/vnd.cyclonedx+json")
  done
done
