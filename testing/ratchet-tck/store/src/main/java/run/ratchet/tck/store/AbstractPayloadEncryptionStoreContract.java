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
package run.ratchet.tck.store;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.SecureRandom;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import javax.crypto.Cipher;
import javax.crypto.SecretKey;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import run.ratchet.api.BackoffPolicy;
import run.ratchet.api.JobStatus;
import run.ratchet.api.RecurringMisfirePolicy;
import run.ratchet.api.RecurringOverlapPolicy;
import run.ratchet.api.exception.KeyNotFoundException;
import run.ratchet.api.exception.PayloadDecryptionException;
import run.ratchet.api.exception.PayloadEncryptionException;
import run.ratchet.spi.EncryptionContext;
import run.ratchet.spi.EncryptionKey;
import run.ratchet.spi.KeyProvider;
import run.ratchet.spi.LocalEncryptionKey;
import run.ratchet.spi.PayloadEncryption;
import run.ratchet.spi.ProtectedSurface;
import run.ratchet.spi.WrappedKeyProvider;
import run.ratchet.store.converter.EncryptionHolder;
import run.ratchet.store.converter.PayloadSerializerHolder;
import run.ratchet.store.dto.JobCompletionPlan;
import run.ratchet.store.dto.JobCompletionPlan.DependencyTransition;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobPayload;
import run.ratchet.store.spi.RecurringJobDefinition;
import run.ratchet.store.util.EncryptionTarget;
import run.ratchet.store.util.JobEncryption;
import run.ratchet.store.util.PayloadEncryptor;
import run.ratchet.store.util.StoredDataFailure;

/**
 * Portability contract: every store MUST route payload arguments and parameter values through the
 * {@link PayloadEncryption} seam on write, and reverse it on read. This catches a store that wires
 * encryption into only some of its persistence paths — the JPA stores share the row mappers, but
 * MongoDB has its own document mapper, and any future store must opt in.
 *
 * <p>The contract installs a recording AES-GCM engine and a static key provider into the static
 * {@link EncryptionHolder} (the same seam the framework's installer uses at startup, here with the
 * global switch on so every job is encrypted) and asserts both that values survive a {@code
 * save}/{@code findById} round-trip and that the engine was actually invoked on the write path. It
 * verifies write-side encryption portably, without reading raw columns: the engine records the
 * plaintext it was handed, so we can prove the sensitive data was encrypted before it reached the
 * database, and that routing metadata ({@code target}) was not.
 *
 * <p>Result and signal payloads are encrypted in the reference implementation, not the store, so
 * they are out of scope here and covered by an RI integration test instead. Crypto negative paths
 * (tamper, wrong key, relocation) are unit-tested against the encryptor in store-core.
 */
public abstract class AbstractPayloadEncryptionStoreContract implements JobStoreContractFixture {

  private RecordingEngine engine;

  @BeforeEach
  void installEngine() {
    cleanupStore();
    engine = new RecordingEngine();
    EncryptionHolder.install(
        List.of(engine), RecordingEngine.ALGORITHM_ID, new SingleKeyProvider(), true);
  }

  @AfterEach
  void clearEngine() {
    EncryptionHolder.disable();
    cleanupStore();
  }

  @Test
  void payloadArgsAndParamValues_roundTripThroughTheEncryptionSeam() {
    JobEntity job = newPendingJob();
    job.setPayload(
        new JobPayload(
            "com.example.Svc",
            "charge",
            "(Ljava/lang/String;)V",
            true,
            List.of("4111-secret-pan"),
            null));
    job.setParams(Map.of("apiKey", "super-secret-value"));

    JobEntity saved = persist(job);
    JobEntity reloaded = store().findById(saved.getId()).orElseThrow();

    // 1. Transparent round-trip: what goes in comes back out.
    assertEquals(List.of("4111-secret-pan"), reloaded.getPayload().args());
    assertEquals("super-secret-value", reloaded.getParams().get("apiKey"));

    // 2. The engine was actually invoked on the write path — proves the store routes payload args
    // and param values through the seam (not that the value merely survived a plaintext
    // round-trip).
    assertTrue(
        engine.encryptedPlaintexts.stream().anyMatch(p -> p.contains("4111-secret-pan")),
        "payload args were not handed to the engine before storage");
    assertTrue(
        engine.encryptedPlaintexts.contains("super-secret-value"),
        "param value was not handed to the engine before storage");
    assertTrue(engine.decryptCount.get() > 0, "read path did not invoke the engine");

    // 3. Routing metadata stays cleartext (never handed to the engine), so the indexed generated
    // columns derived from the payload structure keep working.
    assertEquals("com.example.Svc", reloaded.getPayload().target());
    assertFalse(
        engine.encryptedPlaintexts.contains("com.example.Svc"),
        "routing metadata must not be encrypted");
  }

  @Test
  void completionDependencyPayload_roundTripsThroughTheEncryptionSeam() {
    JobEntity parent = persist(newPendingJob());
    JobEntity child = store().findById(persist(newPendingJob()).getId()).orElseThrow();
    assertTrue(
        store().compareAndSwapStatus(parent.getId(), JobStatus.PENDING, JobStatus.RUNNING, null));
    JobPayload bound =
        new JobPayload(
            "com.example.BatchCallback",
            "accept",
            "(Ljava/lang/String;)V",
            true,
            List.of("combined-batch-secret"),
            null);
    // The reference implementation encrypts the bound callback payload under the callback's own
    // id before the store writes it; the store must keep it in the shape its readers decrypt.
    String stored =
        PayloadEncryptor.encryptArgs(
            PayloadSerializerHolder.get().serialize(bound),
            true,
            EncryptionTarget.rowBound(ProtectedSurface.PAYLOAD_ARGS, child.getId()));
    Instant now = Instant.now();
    var transition =
        new DependencyTransition(
            child.getId(),
            child.getStatus(),
            child.getVersion(),
            child.getScheduledTime(),
            JobStatus.PENDING,
            child.getScheduledTime(),
            child.getJobType(),
            stored,
            JobEncryption.keyId(true),
            null);
    var plan =
        new JobCompletionPlan(
            parent.getId(),
            JobStatus.RUNNING,
            JobStatus.SUCCEEDED,
            null,
            null,
            null,
            1,
            now,
            now,
            0L,
            0L,
            null,
            null,
            List.of(transition),
            null,
            null,
            List.of(),
            null,
            null);

    assertTrue(store().commitCompletion(plan).committed());

    JobEntity reloaded = store().findById(child.getId()).orElseThrow();
    assertEquals(List.of("combined-batch-secret"), reloaded.getPayload().args());
    assertEquals("com.example.BatchCallback", reloaded.getPayload().target());
    assertAll(
        () -> assertEquals(bound.target(), reloaded.getTargetClass(), "routing target class"),
        () -> assertEquals(bound.method(), reloaded.getMethodName(), "routing method name"));
  }

  @Test
  void recurringMasterTemplate_roundTripsThroughTheEncryptionSeam() {
    UUID id = UUID.randomUUID();
    RecurringJobDefinition master =
        new RecurringJobDefinition(
            id,
            "0 * * * * ?",
            "UTC",
            Instant.now().plusSeconds(3600),
            false,
            null,
            2,
            0,
            BackoffPolicy.NONE,
            0,
            0,
            new JobPayload(
                "com.example.Svc",
                "charge",
                "(Ljava/lang/String;)V",
                true,
                List.of("4111-recurring-secret"),
                null),
            null,
            null,
            null,
            null,
            null,
            Instant.now(),
            null,
            true,
            RecurringMisfirePolicy.defaults(),
            RecurringOverlapPolicy.ALLOW);

    recurringStore().createRecurring(master, List.of());
    RecurringJobDefinition reloaded = recurringStore().getRecurring(id).orElseThrow();

    // 1. Transparent round-trip: the template args survive encrypt + decrypt.
    assertEquals(List.of("4111-recurring-secret"), reloaded.payload().args());
    assertTrue(reloaded.encryptedPayload(), "recurring master should report its encryption flag");

    // 2. The engine actually saw the template plaintext on the write path — proves the recurring
    // store routes its payload template through the seam, not just the live-job path.
    assertTrue(
        engine.encryptedPlaintexts.stream().anyMatch(p -> p.contains("4111-recurring-secret")),
        "recurring template args were not handed to the engine before storage");

    // 3. Routing metadata stays cleartext so the generated target/method columns keep working.
    assertEquals("com.example.Svc", reloaded.payload().target());
  }

  @Test
  void wrappedKeyEnvelope_roundTripsThroughTheStore() {
    // Envelope encryption (KMS-style WrappedKeyProvider): the per-write wrapped DEK is persisted in
    // the frame and must survive the store round-trip so the read path can unwrap it. Proven
    // without
    // reading raw columns: if unwrapKey fires on read, the store persisted and returned the wrapped
    // field intact.
    WrappingKeyProvider wrappingProvider = new WrappingKeyProvider();
    EncryptionHolder.install(List.of(engine), RecordingEngine.ALGORITHM_ID, wrappingProvider, true);

    JobEntity job = newPendingJob();
    job.setPayload(
        new JobPayload(
            "com.example.Svc",
            "charge",
            "(Ljava/lang/String;)V",
            true,
            List.of("4111-wrapped-secret"),
            null));

    JobEntity saved = persist(job);
    JobEntity reloaded = store().findById(saved.getId()).orElseThrow();

    assertEquals(List.of("4111-wrapped-secret"), reloaded.getPayload().args());
    assertTrue(
        wrappingProvider.unwrapCount.get() > 0,
        "the store did not persist + recover the wrapped DEK (unwrapKey never invoked on read)");
  }

  /** Real AES-256-GCM engine that records every plaintext it was asked to encrypt. */
  static final class RecordingEngine implements PayloadEncryption {

    static final String ALGORITHM_ID = "TCK-AES-256-GCM";
    private static final int NONCE_LENGTH = 12;
    private static final int TAG_BITS = 128;

    final List<String> encryptedPlaintexts = new CopyOnWriteArrayList<>();
    final AtomicInteger decryptCount = new AtomicInteger();
    private final SecureRandom random = new SecureRandom();

    @Override
    public String algorithmId() {
      return ALGORITHM_ID;
    }

    @Override
    public byte[] encrypt(byte[] plaintext, EncryptionContext ctx) {
      encryptedPlaintexts.add(new String(plaintext, StandardCharsets.UTF_8));
      try {
        byte[] nonce = new byte[NONCE_LENGTH];
        random.nextBytes(nonce);
        Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
        cipher.init(Cipher.ENCRYPT_MODE, key(ctx), new GCMParameterSpec(TAG_BITS, nonce));
        cipher.updateAAD(ctx.additionalAuthenticatedData());
        byte[] ct = cipher.doFinal(plaintext);
        byte[] out = new byte[NONCE_LENGTH + ct.length];
        System.arraycopy(nonce, 0, out, 0, NONCE_LENGTH);
        System.arraycopy(ct, 0, out, NONCE_LENGTH, ct.length);
        return out;
      } catch (GeneralSecurityException e) {
        throw new PayloadEncryptionException("encrypt failed", e);
      }
    }

    @Override
    public byte[] decrypt(byte[] ciphertext, EncryptionContext ctx) {
      decryptCount.incrementAndGet();
      try {
        byte[] nonce = Arrays.copyOfRange(ciphertext, 0, NONCE_LENGTH);
        Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
        cipher.init(Cipher.DECRYPT_MODE, key(ctx), new GCMParameterSpec(TAG_BITS, nonce));
        cipher.updateAAD(ctx.additionalAuthenticatedData());
        return cipher.doFinal(ciphertext, NONCE_LENGTH, ciphertext.length - NONCE_LENGTH);
      } catch (GeneralSecurityException e) {
        throw new PayloadDecryptionException("authentication failed", e);
      }
    }

    private static SecretKey key(EncryptionContext ctx) {
      return ((LocalEncryptionKey) ctx.key()).material();
    }
  }

  /** Gives each protected value its own key id so a read can fail each lookup independently. */
  static final class RankingKeys implements KeyProvider {
    private record Key(String keyId, SecretKey material) implements LocalEncryptionKey {}

    private final SecretKey material = SingleKeyProvider.deterministicKey();
    private final AtomicInteger next = new AtomicInteger();
    final Set<String> requested = ConcurrentHashMap.newKeySet();
    private volatile Function<String, RuntimeException> failure = keyId -> null;

    @Override
    public EncryptionKey currentKey() {
      return new Key("rank-" + next.getAndIncrement(), material);
    }

    @Override
    public EncryptionKey keyById(String keyId) {
      requested.add(keyId);
      RuntimeException problem = failure.apply(keyId);
      if (problem != null) throw problem;
      return new Key(keyId, material);
    }

    void fail(
        String selected,
        Function<String, RuntimeException> selectedFailure,
        Function<String, RuntimeException> otherFailure) {
      failure = keyId -> (selected.equals(keyId) ? selectedFailure : otherFailure).apply(keyId);
    }
  }

  record FailingKeys(RuntimeException failure) implements KeyProvider {
    @Override
    public EncryptionKey currentKey() {
      return new SingleKeyProvider().currentKey();
    }

    @Override
    public EncryptionKey keyById(String keyId) {
      throw failure;
    }
  }

  static final class RemovedKey implements KeyProvider {
    @Override
    public EncryptionKey currentKey() {
      return new SingleKeyProvider().currentKey();
    }

    @Override
    public EncryptionKey keyById(String keyId) {
      throw new KeyNotFoundException(keyId);
    }
  }

  static void installKeys(KeyProvider provider) {
    EncryptionHolder.install(
        List.of(new RecordingEngine()), RecordingEngine.ALGORITHM_ID, provider, false);
  }

  static JobEntity encryptedJob(JobStoreContractFixture fixture, String... tags) {
    JobEntity job = fixture.newPendingJob(tags);
    job.setEncryptedPayload(true);
    job.setPayload(
        new JobPayload(
            "com.example.Svc", "charge", "(Ljava/lang/String;)V", true, List.of("secret"), null));
    return job;
  }

  static UUID persistUnreadable(JobStoreContractFixture fixture, String... tags) {
    installKeys(new SingleKeyProvider());
    UUID id = fixture.persist(encryptedJob(fixture, tags)).getId();
    installKeys(new RemovedKey());
    var failure = assertThrows(RuntimeException.class, () -> fixture.store().findById(id));
    assertEquals(StoredDataFailure.UNREADABLE, StoredDataFailure.classify(failure));
    return id;
  }

  /** A single deterministic AES-256 key. */
  static final class SingleKeyProvider implements KeyProvider {

    private final LocalEncryptionKey key =
        new LocalEncryptionKey() {
          private final SecretKey material = deterministicKey();

          @Override
          public String keyId() {
            return "tck-key-1";
          }

          @Override
          public SecretKey material() {
            return material;
          }
        };

    @Override
    public EncryptionKey currentKey() {
      return key;
    }

    @Override
    public EncryptionKey keyById(String keyId) {
      return key;
    }

    private static SecretKey deterministicKey() {
      byte[] raw = new byte[32];
      for (int i = 0; i < raw.length; i++) {
        raw[i] = (byte) (i * 7 + 1);
      }
      return new SecretKeySpec(raw, "AES");
    }
  }

  /**
   * A KMS-style provider that wraps a fresh per-write DEK under a master key (AES-256-GCM) and
   * records unwrap calls, so a test can prove a wrapped frame round-trips through the store.
   */
  static final class WrappingKeyProvider implements WrappedKeyProvider {

    static final String MASTER_KEY_ID = "tck-master-1";
    private static final int NONCE_LENGTH = 12;
    private static final int TAG_BITS = 128;

    final AtomicInteger unwrapCount = new AtomicInteger();
    private final SecretKey masterKey;
    private final SecureRandom random = new SecureRandom();

    WrappingKeyProvider() {
      byte[] raw = new byte[32];
      for (int i = 0; i < raw.length; i++) {
        raw[i] = (byte) (i * 13 + 5);
      }
      this.masterKey = new SecretKeySpec(raw, "AES");
    }

    @Override
    public WrappedKey currentWrappedKey() {
      byte[] dek = new byte[32];
      random.nextBytes(dek);
      return new WrappedKey(
          localKey(new SecretKeySpec(dek, "AES")), transform(Cipher.ENCRYPT_MODE, dek, null));
    }

    @Override
    public EncryptionKey unwrapKey(String keyId, byte[] wrappedKey) {
      unwrapCount.incrementAndGet();
      return localKey(new SecretKeySpec(transform(Cipher.DECRYPT_MODE, null, wrappedKey), "AES"));
    }

    @Override
    public EncryptionKey currentKey() {
      throw new UnsupportedOperationException("envelope encryption; use currentWrappedKey()");
    }

    @Override
    public EncryptionKey keyById(String keyId) {
      throw new UnsupportedOperationException("envelope encryption; use unwrapKey()");
    }

    private LocalEncryptionKey localKey(SecretKey dek) {
      return new LocalEncryptionKey() {
        @Override
        public String keyId() {
          return MASTER_KEY_ID;
        }

        @Override
        public SecretKey material() {
          return dek;
        }
      };
    }

    private byte[] transform(int mode, byte[] dek, byte[] wrapped) {
      try {
        Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
        if (mode == Cipher.ENCRYPT_MODE) {
          byte[] nonce = new byte[NONCE_LENGTH];
          random.nextBytes(nonce);
          cipher.init(mode, masterKey, new GCMParameterSpec(TAG_BITS, nonce));
          byte[] ct = cipher.doFinal(dek);
          byte[] out = new byte[NONCE_LENGTH + ct.length];
          System.arraycopy(nonce, 0, out, 0, NONCE_LENGTH);
          System.arraycopy(ct, 0, out, NONCE_LENGTH, ct.length);
          return out;
        }
        byte[] nonce = Arrays.copyOfRange(wrapped, 0, NONCE_LENGTH);
        cipher.init(mode, masterKey, new GCMParameterSpec(TAG_BITS, nonce));
        return cipher.doFinal(wrapped, NONCE_LENGTH, wrapped.length - NONCE_LENGTH);
      } catch (GeneralSecurityException e) {
        throw new PayloadEncryptionException("TCK wrap/unwrap failed", e);
      }
    }
  }
}
