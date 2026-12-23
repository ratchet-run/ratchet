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
package run.ratchet.ri.cdi;

import java.util.ArrayList;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;
import run.ratchet.api.RatchetOptions.EncryptionOptions;
import run.ratchet.api.exception.EncryptionConfigurationException;

/** The options and CDI bean classes a module expects the shared payload converters to use. */
public record PayloadSecuritySettings(
    EncryptionOptions encryption,
    Set<Class<?>> engines,
    Class<?> keyProvider,
    Class<?> maskingPolicy) {
  public static final PayloadSecuritySettings NONE =
      new PayloadSecuritySettings(new EncryptionOptions(false, null), Set.of(), null, null);

  public PayloadSecuritySettings {
    engines = Set.copyOf(engines);
  }

  public void requireMatch(PayloadSecuritySettings owner) {
    if (equals(owner)) return;

    var differences = new ArrayList<String>();
    if (encryption.enabled() != owner.encryption.enabled()) {
      differences.add(
          difference("Encryption enabled", owner.encryption.enabled(), encryption.enabled()));
    }
    if (!Objects.equals(encryption.writeAlgorithm(), owner.encryption.writeAlgorithm())) {
      differences.add(
          difference(
              "Write algorithm", owner.encryption.writeAlgorithm(), encryption.writeAlgorithm()));
    }
    if (!engines.equals(owner.engines)) {
      differences.add(difference("PayloadEncryption beans", names(owner.engines), names(engines)));
    }
    if (keyProvider != owner.keyProvider) {
      differences.add(difference("KeyProvider", name(owner.keyProvider), name(keyProvider)));
    }
    boolean encryptionDiffers = !differences.isEmpty();
    if (maskingPolicy != owner.maskingPolicy) {
      differences.add(
          difference("PayloadMaskingPolicy", name(owner.maskingPolicy), name(maskingPolicy)));
    }

    String message =
        """
        This web module cannot share the Ratchet engine because its payload security settings differ. \
        %s Make the RatchetOptions producer return the same settings in every web module and \
        keep the PayloadEncryption, KeyProvider and PayloadMaskingPolicy beans in the EAR's lib \
        folder, or give the application one CDI container: on Payara, deploy the EAR with \
        fish.payara.ear-combined-cdi-deployment=true or add an EJB module.\
        """
            .formatted(String.join(" ", differences));
    if (encryptionDiffers) throw new EncryptionConfigurationException(message);
    throw new IllegalStateException(message);
  }

  private static String difference(String setting, Object owner, Object local) {
    String detail = Objects.equals(owner, local) ? " (loaded by different class loaders)" : "";
    return "%s (owner: %s, this module: %s)%s."
        .formatted(
            setting, Objects.toString(owner, "none"), Objects.toString(local, "none"), detail);
  }

  private static String name(Class<?> type) {
    return type == null ? "none" : type.getName();
  }

  private static String names(Set<Class<?>> types) {
    if (types.isEmpty()) return "none";
    return types.stream().map(Class::getName).sorted().collect(Collectors.joining(", "));
  }
}
