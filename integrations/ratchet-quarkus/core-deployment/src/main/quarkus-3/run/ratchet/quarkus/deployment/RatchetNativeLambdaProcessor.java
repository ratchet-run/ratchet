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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.jboss.jandex.AnnotationInstance;
import org.jboss.jandex.AnnotationTarget;
import org.jboss.jandex.ClassInfo;
import org.jboss.jandex.DotName;
import org.jboss.jandex.FieldInfo;
import org.jboss.jandex.MethodInfo;
import org.jboss.jandex.Type;
import run.ratchet.api.JobSchedulerService;
import run.ratchet.quarkus.runtime.RegisterJobSubmitter;

class RatchetNativeLambdaProcessor {

  private static final DotName JOB_SCHEDULER_SERVICE =
      DotName.createSimple(JobSchedulerService.class.getName());
  private static final DotName REGISTER_JOB_SUBMITTER =
      DotName.createSimple(RegisterJobSubmitter.class.getName());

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
    for (ClassInfo candidate : lambdaCapturingClasses(applicationIndex, index)) {
      String name = candidate.name().toString();
      lambdas.produce(new LambdaCapturingTypeBuildItem(name));
      resources.produce(new NativeImageResourceBuildItem(name.replace('.', '/') + ".class"));
    }
  }

  /**
   * All application classes, plus indexed dependencies declaring a {@link JobSchedulerService}
   * injection type or opting in with {@link RegisterJobSubmitter}.
   */
  private static List<ClassInfo> lambdaCapturingClasses(
      ApplicationIndexBuildItem applicationIndex, CombinedIndexBuildItem index) {
    Map<DotName, ClassInfo> selected = new LinkedHashMap<>();
    for (ClassInfo candidate : applicationIndex.getIndex().getKnownClasses()) {
      selected.put(candidate.name(), candidate);
    }
    for (ClassInfo candidate : index.getIndex().getKnownClasses()) {
      if (!selected.containsKey(candidate.name()) && injectsJobScheduler(candidate)) {
        selected.put(candidate.name(), candidate);
      }
    }
    for (AnnotationInstance annotation : index.getIndex().getAnnotations(REGISTER_JOB_SUBMITTER)) {
      if (annotation.target().kind() == AnnotationTarget.Kind.CLASS) {
        ClassInfo annotated = annotation.target().asClass();
        selected.put(annotated.name(), annotated);
      }
    }
    return selected.values().stream().sorted((a, b) -> a.name().compareTo(b.name())).toList();
  }

  private static boolean schedulerType(Type type) {
    if (type.name().equals(JOB_SCHEDULER_SERVICE)) {
      return true;
    }
    if (type.kind() != Type.Kind.PARAMETERIZED_TYPE) {
      return false;
    }
    String wrapper = type.name().toString();
    return (wrapper.equals("jakarta.enterprise.inject.Instance")
            || wrapper.equals("jakarta.inject.Provider"))
        && type.asParameterizedType().arguments().stream()
            .anyMatch(RatchetNativeLambdaProcessor::schedulerType);
  }

  private static boolean injectsJobScheduler(ClassInfo candidate) {
    for (FieldInfo field : candidate.fields()) {
      if (schedulerType(field.type())) {
        return true;
      }
    }
    for (MethodInfo method : candidate.methods()) {
      for (Type parameter : method.parameterTypes()) {
        if (schedulerType(parameter)) {
          return true;
        }
      }
    }
    return false;
  }
}
