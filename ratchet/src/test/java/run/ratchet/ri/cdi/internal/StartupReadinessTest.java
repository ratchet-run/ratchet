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
package run.ratchet.ri.cdi.internal;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import jakarta.annotation.Resource;
import jakarta.ejb.EJB;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.context.Dependent;
import jakarta.enterprise.context.spi.CreationalContext;
import jakarta.enterprise.inject.AmbiguousResolutionException;
import jakarta.enterprise.inject.Any;
import jakarta.enterprise.inject.Produces;
import jakarta.enterprise.inject.spi.Bean;
import jakarta.enterprise.inject.spi.BeanManager;
import jakarta.inject.Inject;
import jakarta.persistence.EntityManager;
import jakarta.persistence.EntityManagerFactory;
import jakarta.persistence.PersistenceContext;
import jakarta.persistence.PersistenceUnit;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import run.ratchet.store.spi.RatchetEntityManagerProvider;

class StartupReadinessTest {
  private final BeanManager manager = mock(BeanManager.class);
  private final StartupReadiness readiness = new StartupReadiness();
  private final RatchetEntityManagerProvider provider = mock(RatchetEntityManagerProvider.class);

  @SuppressWarnings("unchecked")
  private final Bean<RatchetEntityManagerProvider> bean = mock(Bean.class);

  @SuppressWarnings("unchecked")
  private final CreationalContext<RatchetEntityManagerProvider> context =
      mock(CreationalContext.class);

  private final EntityManager em = mock(EntityManager.class);

  StartupReadinessTest() {
    readiness.beanManager = manager;
  }

  private void resolve(Class<?> type) {
    Set<Bean<?>> candidates = Set.of(bean);
    when(manager.getBeans(RatchetEntityManagerProvider.class)).thenReturn(candidates);
    doReturn(bean).when(manager).resolve(candidates);
    doReturn(type).when(bean).getBeanClass();
    doReturn(type.isAnnotationPresent(Dependent.class) ? Dependent.class : ApplicationScoped.class)
        .when(bean)
        .getScope();
    when(manager.createCreationalContext(bean)).thenReturn(context);
    when(bean.create(context)).thenReturn(provider);
  }

  @Test
  void noProviderNeedsNoCheck() {
    assertTrue(readiness.isReady());
    verify(manager).getBeans(RatchetEntityManagerProvider.class);
    verify(manager).resolve(Set.of());
    verifyNoMoreInteractions(manager);
  }

  @Test
  void letsTheStoreReportAmbiguity() {
    when(manager.resolve(any())).thenThrow(new AmbiguousResolutionException());
    assertTrue(readiness.isReady());
    verify(manager, never()).createCreationalContext(any());
  }

  @ParameterizedTest
  @ValueSource(classes = {Helper.class, SelfBuilding.class})
  void skipsSyntheticBeansAndProvidersThatBuildTheirOwnFactory(Class<?> type) {
    resolve(type);
    assertTrue(readiness.isReady());
    verify(manager, never()).createCreationalContext(any());
    verify(bean, never()).create(any());
    verifyNoInteractions(provider);
  }

  @Test
  void dependentProducerWaitsForItsDeclaringBeansPersistenceContext() {
    resolve(Producer.class);
    var declaring = declaringBean(Producer.class);
    var producer = new Producer();
    var instance = producer.provider();
    when(bean.create(context)).thenReturn(instance);

    assertFalse(readiness.isReady());
    verify(bean).destroy(instance, context);
    verify(declaring, never()).create(any());

    producer.em = em;
    assertTrue(readiness.isReady());
    verify(em).getEntityManagerFactory();
    verify(bean, times(2)).destroy(instance, context);
  }

  @Test
  void skipsAnInstanceProducerThatWouldCreateAnApplicationScopedBean() {
    resolve(SharedProducer.class);
    doReturn(Dependent.class).when(bean).getScope();
    var declaring = declaringBean(SharedProducer.class);

    assertTrue(readiness.isReady());
    verify(declaring).getScope();
    verify(declaring, never()).create(any());
    verify(bean, never()).create(any());
    verify(manager, never()).createCreationalContext(any());
  }

  @Test
  void probesAStaticProducerWithoutResolvingTheDeclaringBean() {
    resolve(StaticProducer.class);
    doReturn(Dependent.class).when(bean).getScope();

    assertFalse(readiness.isReady());
    verify(manager, never()).getBeans(StaticProducer.class, Any.Literal.INSTANCE);
    verify(bean).destroy(provider, context);
  }

  @Test
  void skipsANonDependentProductEvenForAStaticProducer() {
    resolve(StaticProducer.class);
    assertTrue(readiness.isReady());
    verify(bean, never()).create(any());
  }

  private Bean<?> declaringBean(Class<?> type) {
    Bean<?> declaring = mock(Bean.class);
    Set<Bean<?>> candidates = Set.of(declaring);
    when(manager.getBeans(type, Any.Literal.INSTANCE)).thenReturn(candidates);
    doReturn(declaring).when(manager).resolve(candidates);
    doReturn(type.isAnnotationPresent(Dependent.class) ? Dependent.class : ApplicationScoped.class)
        .when(declaring)
        .getScope();
    return declaring;
  }

  @Test
  void dependentProviderWaitsForItsHelpersPersistenceContext() {
    resolve(DelegatingProvider.class);
    var helper = new Helper();
    var instance = new DelegatingProvider(helper);
    when(bean.create(context)).thenReturn(instance);

    assertFalse(readiness.isReady());
    verify(bean).destroy(instance, context);

    helper.em = em;
    assertTrue(readiness.isReady());
    verify(em).getEntityManagerFactory();
    verify(bean, times(2)).destroy(instance, context);
  }

  @ParameterizedTest
  @ValueSource(
      classes = {Managed.class, Inherited.class, Unit.class, ResourceMethod.class, EjbMethod.class})
  void checksAThrowawayInstanceWithoutUsingAContextOrConnection(Class<?> type) {
    resolve(type);
    when(provider.getEntityManager()).thenReturn(em);
    when(em.getEntityManagerFactory()).thenReturn(mock(EntityManagerFactory.class));
    assertTrue(readiness.isReady());
    verify(manager).getBeans(RatchetEntityManagerProvider.class);
    verify(manager).resolve(Set.of(bean));
    verify(manager).createCreationalContext(bean);
    verifyNoMoreInteractions(manager);
    verify(bean).create(context);
    verify(provider).getEntityManager();
    verify(em).getEntityManagerFactory();
    verifyNoMoreInteractions(em);
    verify(bean).destroy(provider, context);
    verifyNoInteractions(context);
  }

  @Test
  void nullEntityManagerIsUnavailable() {
    resolve(Managed.class);
    assertFalse(readiness.isReady());
    verify(bean).destroy(provider, context);
  }

  @Test
  void failedCreationReleasesOnlyTheCreationalContext() {
    resolve(Managed.class);
    when(bean.create(context)).thenThrow(new IllegalStateException("no component"));
    assertFalse(readiness.isReady());
    verify(context).release();
    verify(bean, never()).destroy(any(), any());
    verifyNoInteractions(provider);
  }

  @Test
  void failedLookupDestroysTheProvider() {
    resolve(Managed.class);
    when(provider.getEntityManager()).thenThrow(new IllegalStateException("not injected"));
    assertFalse(readiness.isReady());
    verify(bean).destroy(provider, context);
  }

  @Test
  void unusableWrapperIsUnavailableAndDestroyed() {
    resolve(Managed.class);
    when(provider.getEntityManager()).thenReturn(em);
    when(em.getEntityManagerFactory()).thenThrow(new ClassCastException("no web module"));
    assertFalse(readiness.isReady());
    verify(bean).destroy(provider, context);
  }

  @Test
  void aWebSubmitCanSucceedImmediatelyAfterAnUnavailableLibraryEvent() {
    resolve(Managed.class);
    when(provider.getEntityManager()).thenReturn(null, em);
    assertFalse(readiness.isReady());
    assertTrue(readiness.isReadyForSubmission());
    verify(bean, times(2)).destroy(provider, context);
  }

  @Test
  void simultaneousSubmitsShareOneCheckAndTryAgainAfterOneSecond() throws Exception {
    resolve(Managed.class);
    var entered = new CountDownLatch(1);
    var release = new CountDownLatch(1);
    when(provider.getEntityManager())
        .thenAnswer(
            call -> {
              entered.countDown();
              assertTrue(release.await(5, SECONDS));
              return null;
            })
        .thenReturn(em);
    var pool = Executors.newFixedThreadPool(2);
    try {
      var first = pool.submit(readiness::isReadyForSubmission);
      assertTrue(entered.await(5, SECONDS));
      var secondEntered = new CountDownLatch(1);
      var second =
          pool.submit(
              () -> {
                secondEntered.countDown();
                return readiness.isReadyForSubmission();
              });
      assertTrue(secondEntered.await(5, SECONDS));
      assertFalse(second.isDone());
      release.countDown();
      assertFalse(first.get(5, SECONDS));
      assertFalse(second.get(5, SECONDS));
      assertFalse(readiness.isReadyForSubmission());
      verify(bean).create(context);
      await().atMost(4, SECONDS).until(readiness::isReadyForSubmission);
      verify(bean, times(2)).destroy(provider, context);
    } finally {
      release.countDown();
      pool.shutdownNow();
    }
  }

  @Dependent
  static class Helper {
    @PersistenceContext EntityManager em;
  }

  @Dependent
  static class DelegatingProvider implements RatchetEntityManagerProvider {
    private final Helper helper;

    @Inject
    DelegatingProvider(Helper helper) {
      this.helper = helper;
    }

    @Override
    public EntityManager getEntityManager() {
      return helper.em;
    }
  }

  @Dependent
  static class Producer {
    @PersistenceContext EntityManager em;

    @Produces
    RatchetEntityManagerProvider provider() {
      return () -> em;
    }
  }

  @ApplicationScoped
  static class SharedProducer {
    @Produces RatchetEntityManagerProvider provider;
  }

  @ApplicationScoped
  static class StaticProducer {
    @Produces static RatchetEntityManagerProvider provider;
  }

  @ApplicationScoped
  abstract static class SelfBuilding implements RatchetEntityManagerProvider {}

  @ApplicationScoped
  abstract static class Managed implements RatchetEntityManagerProvider {
    @PersistenceContext EntityManager em;
  }

  abstract static class Inherited extends Managed {}

  abstract static class Unit implements RatchetEntityManagerProvider {
    @PersistenceUnit EntityManagerFactory factory;
  }

  abstract static class ResourceMethod implements RatchetEntityManagerProvider {
    @Resource
    abstract void setResource(Object resource);
  }

  abstract static class EjbMethod implements RatchetEntityManagerProvider {
    @EJB
    abstract void setBean(Object bean);
  }
}
