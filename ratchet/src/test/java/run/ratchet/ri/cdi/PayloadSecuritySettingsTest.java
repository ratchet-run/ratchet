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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import jakarta.enterprise.inject.Instance;
import jakarta.enterprise.inject.Instance.Handle;
import jakarta.enterprise.inject.spi.Bean;
import java.io.IOException;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import run.ratchet.api.RatchetOptions;
import run.ratchet.api.RatchetOptions.EncryptionOptions;
import run.ratchet.api.exception.EncryptionConfigurationException;
import run.ratchet.encryption.AesGcmPayloadEncryption;
import run.ratchet.encryption.SecretKeyProvider;
import run.ratchet.encryption.XChaCha20Poly1305PayloadEncryption;
import run.ratchet.spi.KeyProvider;
import run.ratchet.spi.PayloadEncryption;
import run.ratchet.spi.PayloadMaskingPolicy;
import run.ratchet.spi.ProtectedSurface;
import run.ratchet.store.util.DefaultPayloadMaskingPolicy;
import run.ratchet.store.util.EncryptionIntegrity;

@ExtendWith(MockitoExtension.class)
class PayloadSecuritySettingsTest {
  @Mock private Instance<PayloadEncryption> engines;
  @Mock private Instance<KeyProvider> keys;
  @Mock private Instance<PayloadMaskingPolicy> policies;

  @SuppressWarnings("unchecked")
  private static <T> Handle<T> handle(Class<? extends T> type) {
    Handle<T> handle = mock(Handle.class);
    Bean<T> bean = mock(Bean.class);
    when(handle.getBean()).thenReturn(bean);
    doReturn(type).when(bean).getBeanClass();
    return handle;
  }

  @Test
  void readsOnlyBeanMetadataEvenWhenCreatingAProviderWouldFail() {
    var options =
        RatchetOptions.builder().encryption(e -> e.enabled(true).writeAlgorithm("aes")).build();
    Handle<PayloadEncryption> aes = handle(AesGcmPayloadEncryption.class);
    Handle<PayloadEncryption> other = handle(XChaCha20Poly1305PayloadEncryption.class);
    Handle<KeyProvider> provider = handle(SecretKeyProvider.class);
    Handle<PayloadMaskingPolicy> policy = handle(DefaultPayloadMaskingPolicy.class);
    doReturn(List.of(aes, other, aes)).when(engines).handles();
    when(keys.isResolvable()).thenReturn(true);
    when(keys.getHandle()).thenReturn(provider);
    var creationFailure = new AssertionError("The key service is unavailable");
    lenient().when(keys.get()).thenThrow(creationFailure);
    lenient().when(provider.get()).thenThrow(creationFailure);
    when(policies.isResolvable()).thenReturn(true);
    when(policies.getHandle()).thenReturn(policy);
    var encryption = new EncryptionInstaller(engines, keys, null, null, options);
    var masking = new PayloadMaskingPolicyInstaller(policies);
    var expected =
        new PayloadSecuritySettings(
            new EncryptionOptions(true, "aes"),
            Set.of(XChaCha20Poly1305PayloadEncryption.class, AesGcmPayloadEncryption.class),
            SecretKeyProvider.class,
            DefaultPayloadMaskingPolicy.class);

    assertEquals(expected, encryption.settings(masking.beanClass()));
    verify(engines, never()).stream();
    verify(keys, never()).get();
    verify(policies, never()).get();
    verify(aes, never()).get();
    verify(other, never()).get();
    verify(provider, never()).get();
    verify(policy, never()).get();
  }

  @Test
  void absentOptionsAndBeansUseTheDefaultsAndLeaveTheOwnersListenerInstalled() {
    doReturn(List.of()).when(engines).handles();
    var installer = new EncryptionInstaller(engines, keys, null, null, mock(RatchetOptions.class));
    installer.runtimeInstallation = mock(CdiRuntimeContextInstallation.class);
    var listener = mock(EncryptionIntegrity.Listener.class);
    EncryptionIntegrity.setListener(listener);
    try {
      var masking = new PayloadMaskingPolicyInstaller(policies);
      assertEquals(PayloadSecuritySettings.NONE, installer.settings(masking.beanClass()));
      installer.onShutdown();
      var id = UUID.randomUUID();
      EncryptionIntegrity.flaggedButUnframed(id, ProtectedSurface.RESULT);
      verify(listener).onFlaggedButUnframed(id, ProtectedSurface.RESULT);
    } finally {
      EncryptionIntegrity.clearListener();
    }
  }

  @Test
  void engineOrderAndLaterChangesToTheInputSetDoNotMatter() {
    var classes = new HashSet<Class<?>>();
    classes.add(AesGcmPayloadEncryption.class);
    classes.add(XChaCha20Poly1305PayloadEncryption.class);
    var options = new EncryptionOptions(true, "aes");
    var owner = new PayloadSecuritySettings(options, classes, SecretKeyProvider.class, null);
    classes.clear();
    var local =
        new PayloadSecuritySettings(
            options,
            Set.of(XChaCha20Poly1305PayloadEncryption.class, AesGcmPayloadEncryption.class),
            SecretKeyProvider.class,
            null);
    assertEquals(owner, local);
    local.requireMatch(owner);
    assertThrows(UnsupportedOperationException.class, () -> owner.engines().clear());
  }

  @Test
  void classesWithTheSameNameInSeparateWebModulesDiffer() throws IOException {
    Class<?> shared = DefaultPayloadMaskingPolicy.class;
    class WebModule extends ClassLoader {
      Class<?> localPolicy() throws IOException {
        try (var input = shared.getResourceAsStream(shared.getSimpleName() + ".class")) {
          byte[] bytes = input.readAllBytes();
          return defineClass(shared.getName(), bytes, 0, bytes.length);
        }
      }
    }
    var options = new EncryptionOptions(false, null);
    var owner = new PayloadSecuritySettings(options, Set.of(), null, shared);
    var local = new PayloadSecuritySettings(options, Set.of(), null, new WebModule().localPolicy());
    assertNotEquals(owner, local);
    var error = assertThrows(IllegalStateException.class, () -> local.requireMatch(owner));
    assertTrue(error.getMessage().contains("different class loaders"));
  }

  @Test
  void reportsEveryDifferenceAndGivesEncryptionFailuresPrecedence() {
    var owner =
        new PayloadSecuritySettings(
            new EncryptionOptions(false, "old"),
            Set.of(AesGcmPayloadEncryption.class),
            SecretKeyProvider.class,
            null);
    var local =
        new PayloadSecuritySettings(
            new EncryptionOptions(true, "new"),
            Set.of(XChaCha20Poly1305PayloadEncryption.class),
            null,
            DefaultPayloadMaskingPolicy.class);
    var error =
        assertThrows(EncryptionConfigurationException.class, () -> local.requireMatch(owner));
    assertEquals(
        """
        This web module cannot share the Ratchet engine because its payload security settings differ. \
        Encryption enabled (owner: false, this module: true). Write algorithm (owner: old, this module: new). \
        PayloadEncryption beans (owner: %s, this module: %s). KeyProvider (owner: %s, this module: none). \
        PayloadMaskingPolicy (owner: none, this module: %s). \
        Make the RatchetOptions producer return the same settings in every web module and keep the \
        PayloadEncryption, KeyProvider and PayloadMaskingPolicy beans in the EAR's lib folder, or give \
        the application one CDI container: on Payara, deploy the EAR with \
        fish.payara.ear-combined-cdi-deployment=true or add an EJB module.\
        """
            .formatted(
                AesGcmPayloadEncryption.class.getName(),
                XChaCha20Poly1305PayloadEncryption.class.getName(),
                SecretKeyProvider.class.getName(),
                DefaultPayloadMaskingPolicy.class.getName()),
        error.getMessage());
  }
}
