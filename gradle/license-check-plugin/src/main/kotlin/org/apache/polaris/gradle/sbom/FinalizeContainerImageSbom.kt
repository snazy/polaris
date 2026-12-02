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

import org.gradle.api.DefaultTask
import org.gradle.api.file.ConfigurableFileCollection
import org.gradle.api.file.DirectoryProperty
import org.gradle.api.file.RegularFileProperty
import org.gradle.api.provider.Property
import org.gradle.api.tasks.Input
import org.gradle.api.tasks.InputDirectory
import org.gradle.api.tasks.InputFile
import org.gradle.api.tasks.InputFiles
import org.gradle.api.tasks.OutputFile
import org.gradle.api.tasks.PathSensitive
import org.gradle.api.tasks.PathSensitivity
import org.gradle.api.tasks.TaskAction

/**
 * Writes the SBOM of one platform of a pushed container image. The image contents are the fast-JAR
 * application and [attribution] files, laid out as the `COPY` instructions of
 * `src/main/docker/Dockerfile.jvm` do.
 */
abstract class FinalizeContainerImageSbom : DefaultTask() {
  @get:InputFile @get:PathSensitive(PathSensitivity.NONE) abstract val producer: RegularFileProperty
  @get:InputDirectory
  @get:PathSensitive(PathSensitivity.RELATIVE)
  abstract val quarkusApp: DirectoryProperty
  /** Image path of `quarkus-run.jar`. */
  @get:Input abstract val runnerJar: Property<String>
  /** Files copied into `/deployments`. */
  @get:InputFiles
  @get:PathSensitive(PathSensitivity.NAME_ONLY)
  abstract val attribution: ConfigurableFileCollection
  @get:Input abstract val applicationName: Property<String>
  @get:Input abstract val version: Property<String>
  /** The pushed platform manifest, as `<repository>@sha256:<hex>`. */
  @get:Input abstract val image: Property<String>
  @get:Input abstract val tag: Property<String>
  /** The platform of [image], as `linux/<arch>`. */
  @get:Input abstract val platform: Property<String>
  /** The base image platform manifest, as `<repository>@sha256:<hex>`. */
  @get:Input abstract val baseImage: Property<String>
  /** The verified CycloneDX SBOM that the base image publisher attests for [baseImage]. */
  @get:InputFile
  @get:PathSensitive(PathSensitivity.NONE)
  abstract val baseImageSbom: RegularFileProperty
  @get:OutputFile abstract val document: RegularFileProperty

  @TaskAction
  fun finalizeDocument() {
    val app = quarkusApp.get().asFile
    val runner = runnerJar.get()
    fun packagedPath(location: String) =
      if (location == "quarkus-run.jar") runner else "/deployments/$location"
    require(
      app.listFiles().orEmpty().filter { it.name.endsWith(".jar") }.map { it.name } ==
        listOf("quarkus-run.jar"),
    ) {
      "Expected quarkus-run.jar as the only top-level JAR in $app"
    }
    val files = sortedMapOf(runner to SbomCore.hash(app.resolve("quarkus-run.jar")))
    app
      .walk()
      .filter { it.isFile }
      .forEach { file ->
        val location = file.relativeTo(app).invariantSeparatorsPath
        if (location.substringBefore('/') in setOf("lib", "app", "quarkus")) {
          files[packagedPath(location)] = SbomCore.hash(file)
        }
      }
    attribution.forEach { file ->
      require(files.put("/deployments/${file.name}", SbomCore.hash(file)) == null) {
        "Duplicate image file: ${file.name}"
      }
    }
    val result =
      ContainerImageSbom.finalize(
        OciImage.parse(image.get()),
        tag.get(),
        platform.get(),
        applicationName.get(),
        version.get(),
        files,
        SbomCore.readBom(producer.get().asFile).also { QuarkusInputs.bind(it, app) },
        ::packagedPath,
        OciImage.parse(baseImage.get()),
        SbomCore.mapper.readTree(baseImageSbom.get().asFile),
      )
    SbomCore.writeBomFile(document.get().asFile, result)
  }
}
