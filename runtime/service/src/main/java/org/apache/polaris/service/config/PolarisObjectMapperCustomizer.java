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
package org.apache.polaris.service.config;

import com.fasterxml.jackson.core.StreamReadConstraints;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.module.SimpleModule;
import io.quarkus.runtime.configuration.MemorySize;
import jakarta.enterprise.inject.Produces;
import jakarta.inject.Inject;
import jakarta.inject.Singleton;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.rest.RESTSerializers;
import org.apache.polaris.service.http.IcebergJsonProvider;
import org.eclipse.microprofile.config.inject.ConfigProperty;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Configures the {@link ObjectMapper} shared by everything except the Iceberg REST messages, which
 * have their own in {@link IcebergJsonProvider}.
 *
 * <p>TODO Quarkus 4: implement {@code JsonMapperBuilderCustomizer} with Jackson 3 (de)serializers.
 * Until then, nothing here applies to the {@code JsonMapper} that Quarkus uses for the REST APIs.
 */
@Singleton
public class PolarisObjectMapperCustomizer {

  private static final Logger LOGGER = LoggerFactory.getLogger(PolarisObjectMapperCustomizer.class);

  private final long maxBodySize;

  @Inject
  public PolarisObjectMapperCustomizer(
      @ConfigProperty(name = "quarkus.http.limits.max-body-size") String maxBodySize) {
    this.maxBodySize = MemorySize.of(maxBodySize).asLongValue();
  }

  /**
   * TODO Quarkus 4: remove once nothing injects a Jackson 2 {@link ObjectMapper} anymore. Quarkus
   * only provides a Jackson 3 one.
   */
  @Produces
  @Singleton
  ObjectMapper jackson2ObjectMapper() {
    ObjectMapper objectMapper = new ObjectMapper();
    customize(objectMapper);
    return objectMapper;
  }

  public void customize(ObjectMapper objectMapper) {
    objectMapper.configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);
    // Responses of the generic table and policy APIs contain these two Iceberg types.
    objectMapper.registerModule(
        new SimpleModule()
            .addSerializer(Namespace.class, new RESTSerializers.NamespaceSerializer())
            .addDeserializer(Namespace.class, new RESTSerializers.NamespaceDeserializer())
            .addSerializer(TableIdentifier.class, new RESTSerializers.TableIdentifierSerializer())
            .addDeserializer(
                TableIdentifier.class, new RESTSerializers.TableIdentifierDeserializer()));
    Serializers.registerSerializers(objectMapper);
    objectMapper
        .getFactory()
        .setStreamReadConstraints(
            StreamReadConstraints.builder().maxDocumentLength(maxBodySize).build());
    LOGGER.info("Limiting request body size to {} bytes", maxBodySize);
  }
}
