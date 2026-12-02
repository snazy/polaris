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

# ORAS release used by the release and CI workflows.
# Renovate updates the version and the SHA-256 of the linux_amd64 archive together.
ORAS_VERSION="v1.3.6"
ORAS_SHA256="66fb0ad7206f3f6fa77ed5b552049d364ccf4b50b1684554f731f76302b52ca0"

# Downloads the linux_amd64 ORAS release, checks its SHA-256 and extracts the oras executable
# Args:
#   $1: output directory
function install_oras {
  local output="$1"
  local archive="${output}/oras.tar.gz"
  curl -sSfL -o "${archive}" \
    "https://github.com/oras-project/oras/releases/download/${ORAS_VERSION}/oras_${ORAS_VERSION#v}_linux_amd64.tar.gz"
  echo "${ORAS_SHA256}  ${archive}" | sha256sum -c -
  tar -xzf "${archive}" -C "${output}" oras
  rm "${archive}"
}
