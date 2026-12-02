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
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.cyclonedx.model.Bom
import org.cyclonedx.model.Component
import org.cyclonedx.model.ExternalReference
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource

class ContainerImageSbomTest {
  private val hash = "a".repeat(64)
  private val imageDigest = "sha256:" + "1".repeat(64)
  private val baseDigest = "sha256:" + "2".repeat(64)

  private fun producer(): Bom =
    SbomCore.readBom(
      """
    {"bomFormat":"CycloneDX","specVersion":"1.6","version":1,
     "metadata":{"component":{"type":"application","name":"launcher","bom-ref":"launcher",
       "hashes":[{"alg":"SHA-256","content":"$hash"}],
       "evidence":{"occurrences":[{"location":"quarkus-run.jar"}]}}},
     "components":[{"type":"library","name":"lib","version":"1","bom-ref":"lib",
       "purl":"pkg:maven/g/lib@1?type=jar",
       "hashes":[{"alg":"SHA-256","content":"$hash"}],
       "evidence":{"occurrences":[{"location":"lib/main/g.lib-1.jar"}]}}],
     "dependencies":[{"ref":"launcher","dependsOn":["lib"]},{"ref":"lib","dependsOn":[]}]}
    """
        .reader(),
    )

  private fun baseImageSbom(releases: List<String> = listOf("9.9-1.0.el9")): JsonNode =
    SbomCore.mapper.readTree(
      """
    {"bomFormat":"CycloneDX","specVersion":"1.4","version":1,
     "properties":[{"name":"product","value":"Base product"}],
     "components":[
       {"build_dependency":false,"name":"zlib","purl":"pkg:rpm/zlib@1.2-1.el9?arch=x86_64",
        "type":"library","version":"1.2-1.el9"},
       {"build_dependency":false,"name":"bash","purl":"pkg:rpm/bash@5.1-1.el9?arch=x86_64&epoch=1",
        "type":"library","version":"5.1-1.el9"},
       {"build_dependency":true,"name":"gcc","purl":"pkg:rpm/gcc@11-1.el9?arch=x86_64",
        "type":"library","version":"11-1.el9"}
       ${releases.joinToString("") { release ->
         """,{"build_dependency":false,"name":"redhat-release",
                "purl":"pkg:rpm/redhat-release@$release?arch=x86_64","type":"library","version":"$release"}"""
       }}]}
    """,
    )

  private fun finalize(
    runnerJar: String = "/deployments/quarkus-run.jar",
    files: Map<String, String> =
      mapOf(
        runnerJar to hash,
        "/deployments/lib/main/g.lib-1.jar" to hash,
        "/deployments/LICENSE" to "b".repeat(64),
      ),
    baseImageSbom: JsonNode = baseImageSbom(),
  ): Bom =
    ContainerImageSbom.finalize(
      OciImage.parse("docker.io/apache/polaris@$imageDigest"),
      "1.0",
      "linux/amd64",
      "polaris-server",
      "1.0",
      files,
      producer(),
      { if (it == "quarkus-run.jar") runnerJar else "/deployments/$it" },
      OciImage.parse("registry.example/base/runtime@$baseDigest"),
      baseImageSbom,
    )

  private fun containedIn(component: Component): String? =
    component.properties.orEmpty().singleOrNull { it.name == "distribution:contained-in" }?.value

  private fun contents(bom: Bom, container: Component?): List<Component> =
    bom.components.filter { containedIn(it) == container?.bomRef }

  @Test
  fun identifiesPlatformManifestAndMergesApplicationAndBaseImage() {
    val result = finalize()

    assertThat(SbomCore.mapper.readTree(SbomCore.bomToJson(result))["metadata"].has("timestamp"))
      .isFalse()
    val root = result.metadata.component
    assertThat(root.type).isEqualTo(Component.Type.CONTAINER)
    assertThat(root.purl)
      .isEqualTo(
        "pkg:oci/polaris@sha256%3A${"1".repeat(64)}?arch=amd64" +
          "&repository_url=docker.io%2Fapache%2Fpolaris&tag=1.0",
      )
    assertThat(root.hashes.single().value).isEqualTo("1".repeat(64))
    assertThat(root.externalReferences.single().type).isEqualTo(ExternalReference.Type.VCS)
    assertThat(root.components).isNull()
    val top = contents(result, null)
    assertThat(top.map { it.name })
      .containsExactly("polaris-server", "registry.example/base/runtime", "/deployments/LICENSE")

    val application = contents(result, top[0])
    assertThat(application.map { it.name to it.type })
      .containsExactly("launcher" to Component.Type.FILE, "lib" to Component.Type.LIBRARY)
    assertThat(application.map { it.evidence.occurrences.single().location })
      .containsExactly("/deployments/quarkus-run.jar", "/deployments/lib/main/g.lib-1.jar")
    assertThat(result.dependencies.map { it.ref to it.dependencies.map { d -> d.ref } })
      .contains(
        "urn:polaris:image:application" to listOf("urn:polaris:image:application:lib"),
      )

    val base = top[1]
    assertThat(base.type).isEqualTo(Component.Type.CONTAINER)
    assertThat(base.purl).startsWith("pkg:oci/runtime@sha256%3A${"2".repeat(64)}?arch=amd64")
    assertThat(contents(result, base).map { it.purl })
      .containsExactly(
        null,
        "pkg:rpm/redhat/bash@5.1-1.el9?arch=x86_64&distro=rhel-9.9&epoch=1",
        "pkg:rpm/redhat/redhat-release@9.9-1.0.el9?arch=x86_64&distro=rhel-9.9",
        "pkg:rpm/redhat/zlib@1.2-1.el9?arch=x86_64&distro=rhel-9.9",
      )
    assertThat(
        contents(result, base)[1]
          .properties
          .single { it.name == "distribution:base-image:purl" }
          .value,
      )
      .isEqualTo("pkg:rpm/bash@5.1-1.el9?arch=x86_64&epoch=1")
    assertThat(base.properties.single().value).contains("registry.example/base/runtime@$baseDigest")
  }

  @Test
  fun identifiesBaseImageOperatingSystem() {
    val result = finalize()

    val packages = contents(result, contents(result, null)[1])
    val os = packages[0]
    assertThat(listOf(os.type, os.name, os.version))
      .containsExactly(Component.Type.OPERATING_SYSTEM, "redhat", "9.9")
    assertThat(result.dependencies.single { it.ref == os.bomRef }.dependencies.map { it.ref })
      .containsExactlyInAnyOrderElementsOf(packages.drop(1).map { it.bomRef })
  }

  @ParameterizedTest
  @ValueSource(strings = ["", "9.9-1.0.el9,9.8-1.0.el9", "rhel-1.0.el9"])
  fun rejectsBaseImageWithoutSingleRhelRelease(releases: String) {
    assertThatThrownBy {
        finalize(baseImageSbom = baseImageSbom(releases.split(',').filter { it.isNotEmpty() }))
      }
      .isInstanceOf(IllegalArgumentException::class.java)
      .hasMessageContaining("redhat-release")
  }

  @Test
  fun claimsRenamedRunnerJar() {
    val result = finalize(runnerJar = "/deployments/polaris-admin-tool.jar")

    val application = contents(result, null)[0]
    assertThat(contents(result, application).first().evidence.occurrences.single().location)
      .isEqualTo("/deployments/polaris-admin-tool.jar")
    assertThat(result.components.map { it.name })
      .doesNotContain("/deployments/polaris-admin-tool.jar")
  }

  @Test
  fun rejectsApplicationBytesNotInImage() {
    assertThatThrownBy {
        finalize(files = mapOf("/deployments/quarkus-run.jar" to "c".repeat(64)))
      }
      .hasMessageContaining("Packaged bytes differ or are missing: /deployments/quarkus-run.jar")
  }

  @Test
  fun rejectsBaseImageSbomWithoutComponents() {
    assertThatThrownBy {
        finalize(baseImageSbom = SbomCore.mapper.readTree("""{"bomFormat":"CycloneDX"}"""))
      }
      .hasMessage("Empty base image SBOM")
  }

  @ParameterizedTest
  @ValueSource(
    strings =
      [
        "docker.io/apache/polaris:1.0",
        "docker.io/apache/polaris@sha256:abc",
        "docker.io/apache/polaris@sha512:1",
        "@sha256:1111111111111111111111111111111111111111111111111111111111111111",
      ],
  )
  fun rejectsImageReferencesWithoutDigest(reference: String) {
    assertThatThrownBy { OciImage.parse(reference) }
      .isInstanceOf(IllegalArgumentException::class.java)
  }
}
