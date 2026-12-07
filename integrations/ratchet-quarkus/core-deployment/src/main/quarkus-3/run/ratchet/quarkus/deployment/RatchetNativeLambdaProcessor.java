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

import io.quarkus.deployment.annotations.BuildProducer;
import io.quarkus.deployment.annotations.BuildStep;
import io.quarkus.deployment.builditem.ApplicationIndexBuildItem;
import io.quarkus.deployment.builditem.CombinedIndexBuildItem;
import io.quarkus.deployment.builditem.nativeimage.LambdaCapturingTypeBuildItem;
import io.quarkus.deployment.builditem.nativeimage.NativeImageResourceBuildItem;
import org.jboss.jandex.ClassInfo;

class RatchetNativeLambdaProcessor {

  /**
   * Register serialization metadata and class resources together for all application classes.
   * Lambda ownership follows the lexical class, not necessarily the injection site. Preserve
   * dependency discovery and explicit opt-in without including every dependency class resource.
   */
  @BuildStep
  void lambdaCapturingTypes(
      ApplicationIndexBuildItem applicationIndex,
      CombinedIndexBuildItem index,
      BuildProducer<LambdaCapturingTypeBuildItem> lambdas,
      BuildProducer<NativeImageResourceBuildItem> resources) {
    for (ClassInfo candidate : RatchetLambdaCapturingClasses.find(applicationIndex, index)) {
      String name = candidate.name().toString();
      lambdas.produce(new LambdaCapturingTypeBuildItem(name));
      resources.produce(new NativeImageResourceBuildItem(name.replace('.', '/') + ".class"));
    }
  }
}
