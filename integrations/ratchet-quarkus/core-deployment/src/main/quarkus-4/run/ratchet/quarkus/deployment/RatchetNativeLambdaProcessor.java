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
import io.quarkus.deployment.annotations.BuildProducer;
import io.quarkus.deployment.annotations.BuildStep;
import io.quarkus.deployment.builditem.ApplicationIndexBuildItem;
import io.quarkus.deployment.builditem.CombinedIndexBuildItem;
import io.quarkus.deployment.builditem.nativeimage.LambdaReflectionBuildItem;
import io.quarkus.deployment.builditem.nativeimage.NativeImageResourceBuildItem;
import io.quarkus.deployment.pkg.steps.NativeOrNativeSourcesBuild;

class RatchetNativeLambdaProcessor {

  @BuildStep(onlyIf = NativeOrNativeSourcesBuild.class)
  void lambdaMetadata(
      ApplicationIndexBuildItem applicationIndex,
      CombinedIndexBuildItem combinedIndex,
      BuildProducer<LambdaReflectionBuildItem> lambdas,
      BuildProducer<NativeImageResourceBuildItem> resources) {
    for (var candidate : RatchetLambdaCapturingClasses.find(applicationIndex, combinedIndex)) {
      var resourceName = candidate.name().toString('/') + ".class";
      resources.produce(new NativeImageResourceBuildItem(resourceName));
      for (var element : QuarkusClassLoader.getElements(resourceName, false)) {
        if (!element.isRuntime()) {
          continue;
        }
        var resource = element.getResource(resourceName);
        if (resource != null) {
          RatchetLambdaMetadata.scan(resource.getData()).forEach(lambdas::produce);
          break;
        }
      }
    }
  }
}
