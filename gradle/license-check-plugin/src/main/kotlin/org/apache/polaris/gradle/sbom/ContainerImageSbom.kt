/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.polaris.gradle.sbom

import com.fasterxml.jackson.databind.JsonNode
import com.github.packageurl.PackageURL
import com.github.packageurl.PackageURLBuilder.aPackageURL
import org.cyclonedx.model.Bom
import org.cyclonedx.model.BomReference
import org.cyclonedx.model.Component
import org.cyclonedx.model.Composition
import org.cyclonedx.model.Dependency
import org.cyclonedx.model.ExternalReference
import org.cyclonedx.model.Hash
import org.cyclonedx.model.Metadata
import org.cyclonedx.model.Property

/** An OCI image manifest, as `<repository>@sha256:<hex>`. */
internal data class OciImage(val repository: String, val digest: String) {
  init {
    require(repository.isNotEmpty() && '@' !in repository) { "Invalid repository: $repository" }
    require(digest.matches(Regex("sha256:[a-f0-9]{64}"))) { "Invalid digest: $digest" }
  }

  fun component(arch: String, tag: String?): Component {
    val purl =
      aPackageURL()
        .withType("oci")
        .withName(repository.substringAfterLast('/'))
        .withVersion(digest)
        .withQualifier("arch", arch)
        .withQualifier("repository_url", repository)
        .apply { tag?.let { withQualifier("tag", it) } }
        .build()
        .canonicalize()
    return Component().apply {
      type = Component.Type.CONTAINER
      name = repository
      version = tag ?: digest
      this.purl = purl
      bomRef = purl
      hashes = listOf(Hash(Hash.Algorithm.SHA_256, digest.removePrefix("sha256:")))
    }
  }

  companion object {
    fun parse(reference: String): OciImage {
      val parts = reference.split('@')
      require(parts.size == 2) { "Expected <repository>@sha256:<hex>: $reference" }
      return OciImage(parts[0], parts[1])
    }
  }
}

/**
 * One platform of a Polaris container image: the fast-JAR application, the base image with the
 * components from the SBOM its publisher attests, and the remaining files Polaris adds.
 */
internal object ContainerImageSbom {
  fun finalize(
    image: OciImage,
    tag: String,
    platform: String,
    applicationName: String,
    version: String,
    files: Map<String, String>,
    producer: Bom,
    packagedPath: (String) -> String,
    baseImage: OciImage,
    baseImageSbom: JsonNode,
  ): Bom {
    val (os, arch) =
      platform.split('/').also { require(it.size == 2) { "Expected <os>/<arch>: $platform" } }
    require(os == "linux") { "Unsupported platform: $platform" }
    val claimed = mutableSetOf<String>()
    val dependencies = mutableListOf<Dependency>()
    val application =
      ArchiveSbom.application(
        producer,
        applicationName,
        version,
        "urn:polaris:image:application",
        packagedPath,
        files,
        claimed,
        dependencies,
      )
    val packages = baseImageComponents(baseImageSbom)
    val baseOs = operatingSystem(packages)
    dependencies.add(
      Dependency(baseOs.bomRef).apply {
        packages
          .filter { it.purl.startsWith("pkg:rpm/") }
          .forEach { addDependency(Dependency(it.bomRef)) }
      },
    )
    val base =
      baseImage.component(arch, null).apply {
        components = listOf(baseOs) + packages.map { withDistro(it, baseOs.version) }
        addProperty(
          Property(
            "distribution:base-image:sbom",
            "components from the CycloneDX SBOM attested for ${baseImage.repository}@${baseImage.digest}",
          ),
        )
      }
    val root =
      image.component(arch, tag).apply {
        externalReferences =
          listOf(
            ExternalReference().apply {
              type = ExternalReference.Type.VCS
              url = "https://github.com/apache/polaris"
            },
          )
        components =
          listOf(application, base) +
            ArchiveSbom.unclaimedFiles(files, claimed, "urn:polaris:image:file:")
        addProperty(Property("distribution:subject:digest-kind", "OCI image manifest digest"))
      }
    return Bom().apply {
      metadata =
        Metadata().apply {
          component = root
          timestamp = null
        }
      this.dependencies = dependencies
      SbomCore.sortDependencies(this)
      compositions =
        listOf(
          Composition().apply {
            aggregate = Composition.Aggregate.UNKNOWN
            assemblies = listOf(BomReference(root.bomRef))
          },
        )
      SbomCore.flattenComponents(this)
      SbomCore.readBom(SbomCore.bomToJson(this).reader())
      SbomCore.checkBomReferences(this)
    }
  }

  /**
   * The base image's Red Hat Enterprise Linux release, as the version of its `redhat-release`
   * package. Scanners need the release to match the RPMs against Red Hat's advisories: Trivy reads
   * it from an `operating-system` component, Grype from the RPMs' `distro` qualifier.
   */
  private fun operatingSystem(packages: List<Component>): Component {
    val release =
      requireNotNull(
        packages.singleOrNull {
          it.purl.startsWith("pkg:rpm/") && PackageURL(it.purl).name == "redhat-release"
        },
      ) {
        "Expected one redhat-release package in the base image SBOM"
      }
    val version = PackageURL(release.purl).version.orEmpty().substringBefore('-')
    require(version.matches(Regex("\\d+(\\.\\d+)*"))) {
      "Unexpected redhat-release version: ${release.purl}"
    }
    return Component().apply {
      type = Component.Type.OPERATING_SYSTEM
      // The OS family as Trivy names it
      name = "redhat"
      this.version = version
      bomRef = "urn:polaris:image:base:os"
    }
  }

  /**
   * An RPM with the `redhat` namespace and the `distro` qualifier, as `pkg:rpm/redhat/NAME@VERSION?
   * arch=ARCH&distro=rhel-RELEASE`. Red Hat's advisories use the namespace, the purl specification
   * the qualifier. The package URL as published is kept in a property.
   */
  private fun withDistro(component: Component, release: String): Component {
    val purl = PackageURL(component.purl)
    if (purl.type != "rpm") return component
    require(purl.namespace == null || purl.namespace == "redhat") {
      "Unexpected RPM namespace: ${component.purl}"
    }
    val qualifiers = mapOf("distro" to "rhel-$release") + purl.qualifiers.orEmpty()
    component.purl =
      aPackageURL()
        .withType("rpm")
        .withNamespace("redhat")
        .withName(purl.name)
        .withVersion(purl.version)
        .apply { qualifiers.forEach { (key, value) -> withQualifier(key, value) } }
        .build()
        .canonicalize()
    if (component.purl != purl.canonicalize()) {
      component.addProperty(Property("distribution:base-image:purl", purl.canonicalize()))
    }
    return component
  }

  /**
   * The base image publisher's components, reduced to identity fields. Build-time-only components
   * are not in the image.
   */
  private fun baseImageComponents(sbom: JsonNode): List<Component> {
    require(sbom.path("bomFormat").asText() == "CycloneDX") { "Base image SBOM is not CycloneDX" }
    val components =
      sbom
        .path("components")
        .filter { !it.path("build_dependency").asBoolean(false) }
        .map { node ->
          fun field(name: String) =
            node.path(name).asText().also {
              require(it.isNotEmpty()) { "Base image component lacks $name" }
            }
          val typeName = field("type")
          Component().apply {
            type =
              requireNotNull(Component.Type.entries.singleOrNull { it.typeName == typeName }) {
                "Unknown base image component type: $typeName"
              }
            name = field("name")
            version = node.path("version").asText().ifEmpty { null }
            purl = field("purl")
            bomRef = "urn:polaris:image:base:$purl"
          }
        }
    require(components.isNotEmpty()) { "Empty base image SBOM" }
    require(components.map { it.bomRef }.toSet().size == components.size) {
      "Duplicate base image component"
    }
    return components.sortedBy { it.bomRef }
  }
}
