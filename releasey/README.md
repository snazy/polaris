<!--
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License.
-->

# Releasey Scripts

## Important Notice

⚠️ **These scripts are designed for automation and should only be used by GitHub workflows.**

The scripts in this directory are:
- Optimized for the GitHub Actions environment
- Designed to work with specific workflow contexts and environment variables
- Not intended for manual execution by release managers

The exception is `bin/attach-container-sboms.sh`, which release managers also run for a manual release, as described in the manual release guide.
`test/test-attach-container-sboms.sh` tests it against a local registry; the CI workflow runs it, and it also runs locally after `./gradlew :polaris-server:quarkusBuild`.

## Release Process Overview

The Polaris release automation follows a structured workflow as illustrated in the flowchart below. The process involves both automated GitHub workflows and manual steps performed by release managers.

![Release Process Flowchart](release-process-flowchart.png)

## GitHub Workflows

The release automation is implemented through the following GitHub workflows:

1. **[Create Release Branch](../.github/workflows/release-1-create-release-branch.yml)** - Creates a new release branch from a specified Git SHA
2. **[Update Release Candidate](../.github/workflows/release-2-update-release-candidate.yml)** - Updates version files, finalizes changelog, and creates RC tags
3. **[Build and Publish Artifacts](../.github/workflows/release-3-build-and-publish-artifacts.yml)** - Consolidated workflow that:
   - Performs prerequisite checks (tag validation, version extraction)
   - Builds source/binary artifacts and publishes to Nexus staging
   - Builds Docker images for server and admin tool
   - Builds Helm charts and stages them to dist dev repository
4. **[Publish Release](../.github/workflows/release-4-publish-release.yml)** - Finalizes the release:
   - Creates a final release tag and GitHub release (artifacts downloaded from dist dev)
   - Publishes Docker images to Docker Hub
   - Attaches SBOMs to the published Docker images
   - Releases the candidate repository on Nexus
   - Note: moving artifacts from `dist dev` to `dist release` and cleaning up superseded
     versions in `dist release` are performed manually by a PMC member after this workflow,
     because the workflow credentials do not have write access to the release area. See the
     semi-automated release guide for the exact `svn` commands.

## Directory Structure

- `bin/` - Scripts that are run on their own
  - `attach-container-sboms.sh` - Attaches SBOMs to the published Docker images
  - `build-helm-index.sh` - Rebuilds the Helm repository index
- `libs/` - Shared library functions used across release scripts
  - `_constants.sh` - Common constants and configuration
  - `_container_sbom.sh` - Container image and base image SBOM functions
  - `_exec.sh` - Command execution utilities
  - `_github.sh` - GitHub API interaction functions
  - `_log.sh` - Logging utilities
  - `_oras.sh` - Pinned ORAS release and its installation
  - `_version.sh` - Version handling functions
- `test/` - Tests of the scripts
