/*
 * Copyright 2026 Ratchet Contributors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package run.ratchet.quarkus.deployment;

import io.quarkus.bootstrap.classloading.QuarkusClassLoader;
import io.quarkus.bootstrap.json.Json;
import io.quarkus.deployment.annotations.BuildProducer;
import io.quarkus.deployment.annotations.BuildStep;
import io.quarkus.deployment.builditem.ApplicationIndexBuildItem;
import io.quarkus.deployment.builditem.CombinedIndexBuildItem;
import io.quarkus.deployment.builditem.GeneratedResourceBuildItem;
import io.quarkus.deployment.builditem.nativeimage.LambdaReflectionBuildItem;
import io.quarkus.deployment.builditem.nativeimage.NativeImageResourceBuildItem;
import io.quarkus.deployment.pkg.steps.NativeOrNativeSourcesBuild;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.TreeSet;

class RatchetNativeLambdaProcessor {

  static final String INITIALIZER_LAMBDAS_CONFIG =
      "META-INF/native-image/run.ratchet/ratchet-quarkus4-initializers/serialization-config.json";

  @BuildStep(onlyIf = NativeOrNativeSourcesBuild.class)
  void lambdaMetadata(
      ApplicationIndexBuildItem applicationIndex,
      CombinedIndexBuildItem combinedIndex,
      BuildProducer<LambdaReflectionBuildItem> lambdas,
      BuildProducer<NativeImageResourceBuildItem> resources,
      BuildProducer<GeneratedResourceBuildItem> generatedResources)
      throws IOException {
    var initializerOwners = new TreeSet<String>();
    for (var candidate : RatchetLambdaCapturingClasses.find(applicationIndex, combinedIndex)) {
      var resourceName = candidate.name().toString('/') + ".class";
      resources.produce(new NativeImageResourceBuildItem(resourceName));
      for (var element : QuarkusClassLoader.getElements(resourceName, false)) {
        if (!element.isRuntime()) {
          continue;
        }
        var resource = element.getResource(resourceName);
        if (resource != null) {
          var scan = RatchetLambdaMetadata.scan(resource.getData());
          scan.methods().forEach(lambdas::produce);
          if (scan.initializerLambda()) {
            initializerOwners.add(candidate.name().toString());
          }
          break;
        }
      }
    }
    if (!initializerOwners.isEmpty()) {
      // Unlike method reflection metadata, Native Image's serialization configuration scans
      // constructors and class initializers for actual lambda proxies.
      var owners = Json.array();
      initializerOwners.forEach(owner -> owners.add(Json.object().put("name", owner)));
      var json = new StringBuilder();
      Json.object(false)
          .put("types", Json.array())
          .put("lambdaCapturingTypes", owners)
          .appendTo(json);
      generatedResources.produce(
          new GeneratedResourceBuildItem(
              INITIALIZER_LAMBDAS_CONFIG, json.toString().getBytes(StandardCharsets.UTF_8)));
    }
  }
}
