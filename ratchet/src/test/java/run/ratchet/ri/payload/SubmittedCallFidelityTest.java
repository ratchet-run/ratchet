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
package run.ratchet.ri.payload;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import jakarta.json.bind.annotation.JsonbSubtype;
import jakarta.json.bind.annotation.JsonbTypeInfo;
import java.io.Serializable;
import java.math.BigInteger;
import java.sql.Timestamp;
import java.time.Clock;
import java.time.Duration;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.function.Function;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import run.ratchet.api.JobPriority;
import run.ratchet.api.SerializableCheckedRunnable;
import run.ratchet.ri.core.BatchService;
import run.ratchet.ri.core.DefaultJobCreationService;
import run.ratchet.ri.core.DefaultJobSchedulerService;
import run.ratchet.ri.core.RecurringScheduler;
import run.ratchet.ri.core.internal.JakartaAfterCommitRegistrar;
import run.ratchet.ri.core.internal.JobPayloadInvoker;
import run.ratchet.ri.core.internal.JobWakeupService;
import run.ratchet.ri.security.JobPayloadInputValidator;
import run.ratchet.ri.testutil.JsonbTestPayloadSerializer;
import run.ratchet.spi.BeanResolver;
import run.ratchet.spi.ClassPolicy;
import run.ratchet.store.converter.JobPayloadConverter;
import run.ratchet.store.converter.PayloadSerializerHolder;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.entity.JobPayload;
import run.ratchet.store.spi.BatchStore;
import run.ratchet.store.spi.JobBulkStore;
import run.ratchet.store.spi.JobCrudStore;
import run.ratchet.store.spi.RecurringJobStore;
import run.ratchet.store.spi.TagStore;
import run.ratchet.store.spi.WorkflowConditionStore;

/**
 * Each job goes through submit, storage as JSON, and execution. Submit refuses a call whose stored
 * arguments do not come back as the types that the method declares, and accepts every other call.
 */
public class SubmittedCallFidelityTest {
  private final JsonbTestPayloadSerializer serializer = new JsonbTestPayloadSerializer();
  private final JobCrudStore store = mock(JobCrudStore.class);
  private ClassPolicy policy = name -> true;
  private BeanResolver beans = noBeans();
  private boolean argumentResolver;
  private JobPayload stored;
  private static Object received;

  public static class Mailer {
    static int constructions;
    private final String domain;

    public Mailer() {
      this("bean");
    }

    public Mailer(String domain) {
      constructions++;
      this.domain = domain;
    }

    public void send() {
      received = domain;
    }
  }

  public interface Shape {}

  public record Circle(double radius) implements Shape {}

  public record Drawing(Shape shape) {}

  @JsonbTypeInfo(@JsonbSubtype(alias = "square", type = Square.class))
  public interface TypedShape {}

  public static class Square implements TypedShape {
    public double side;
  }

  public static class Label {
    private final String text;

    public Label(String text) {
      this.text = text;
    }

    public String getText() {
      return text;
    }
  }

  public static class Animal {
    public String name;
  }

  public static class Dog extends Animal {
    public String breed;
  }

  public static class Handler<T> {
    public void handle(T value) {
      received = value;
    }
  }

  public static class CircleHandler extends Handler<Circle> {}

  public static class AnyHandler extends Handler<Object> {}

  public static class ListHandler<E> extends Handler<List<E>> {}

  public static class CirclesHandler extends ListHandler<Circle> {}

  public enum Mode {
    FAST,
    SLOW {
      @Override
      public String toString() {
        return "slow";
      }
    }
  }

  public static class Orders<T> {
    public void handleAll(List<T> values) {
      received = values;
    }
  }

  public static class CircleOrders extends Orders<Circle> {}

  public static void shape(Shape value) {
    received = value;
  }

  public static void shapes(List<Shape> value) {
    received = value;
  }

  public static void drawing(Drawing value) {
    received = value;
  }

  public static void typedShape(TypedShape value) {
    received = value;
  }

  public static void label(Label value) {
    received = value;
  }

  public static void animal(Animal value) {
    received = value;
  }

  public static void circle(Circle value) {
    received = value;
  }

  public static <T> void handle(T value) {
    received = value;
  }

  public static void number(Number value) {
    received = value;
  }

  public static void names(Set<String> value) {
    received = value;
  }

  public static void named(String name, Shape value) {
    received = value;
  }

  public static void shapesByName(Map<String, List<Shape>> value) {
    received = value;
  }

  public static void shapesByFlag(Map<Boolean, String> value) {
    received = value;
  }

  public static void circles(List<? extends Circle> value) {
    received = value;
  }

  public static <T extends Circle> void bounded(List<T> value) {
    received = value;
  }

  public static <T extends Serializable> void handleSerializable(T value) {
    received = value;
  }

  public static <T> void handleAll(List<T> value) {
    received = value;
  }

  public static void numbers(List<? extends Number> value) {
    received = value;
  }

  public static void objects(List<Object> value) {
    received = value;
  }

  public static void namesById(Map<UUID, String> value) {
    received = value;
  }

  public static void object(Object value) {
    received = value;
  }

  public static void date(Date value) {
    received = value;
  }

  public static void bigInteger(BigInteger value) {
    received = value;
  }

  public static void mode(Mode value) {
    received = value;
  }

  @BeforeEach
  void setup() {
    received = null;
    PayloadSerializerHolder.set(serializer);
    when(store.create(any(JobEntity.class)))
        .thenAnswer(
            call -> {
              JobEntity job = call.getArgument(0);
              job.setId(UUID.randomUUID());
              JobPayloadConverter converter = new JobPayloadConverter();
              stored =
                  converter.convertToEntityAttribute(
                      converter.convertToDatabaseColumn(job.getPayload()));
              return job;
            });
  }

  @AfterEach
  void cleanup() {
    PayloadSerializerHolder.set(null);
  }

  @Test
  void methodOnAnObjectBuiltInTheLambdaIsRefused() {
    String message = refusal(() -> new Mailer("acme.com").send());
    assertTrue(message.contains(Mailer.class.getName() + ".send"), message);
    assertFalse(message.contains("acme.com"), message);
    refusal(
        () -> {
          Mailer mailer = new Mailer("acme.com");
          mailer.send();
        });
  }

  @Test
  void methodOnAnObjectBuiltInTheLambdaIsRefusedWhenItsClassIsABean() {
    beans = bean(new Mailer());
    refusal(() -> new Mailer("acme.com").send());
  }

  @Test
  void aRefusedReceiverIsNeverConstructed() {
    Mailer.constructions = 0;
    refusal(() -> new Mailer("acme.com").send());
    assertEquals(0, Mailer.constructions);
  }

  @Test
  void methodOnABeanStaysAccepted() {
    Mailer mailer = new Mailer("acme.com");
    beans = bean(mailer);
    assertRuns("acme.com", value -> value, () -> mailer.send());
    assertRuns("acme.com", value -> value, mailer::send);
    // A container proxy is a subclass of the bean class.
    Mailer proxy = new Mailer("unused") {};
    assertRuns("acme.com", value -> value, () -> proxy.send());
    assertRuns("acme.com", value -> value, proxy::send);
  }

  @Test
  void methodOnACapturedObjectRunsOnTheBeanWithoutTheStateOfTheObject() {
    Mailer captured = new Mailer("acme.com");
    beans = bean(new Mailer("bean"));
    assertRuns("bean", value -> value, () -> captured.send());
    assertRuns("bean", value -> value, captured::send);
  }

  @Test
  void methodOnACapturedObjectWithoutABeanIsAcceptedAndFailsOnTheWorker() {
    Mailer captured = new Mailer("acme.com");
    for (SerializableCheckedRunnable task :
        List.<SerializableCheckedRunnable>of(
            () -> captured.send(), captured::send, new Mailer("acme.com")::send)) {
      Outcome outcome = submitAndRun(task);
      assertNull(outcome.refusal());
      String message = outcome.failure().getMessage();
      assertTrue(
          message.contains("no usable bean of class " + Mailer.class.getName() + "."), message);
      assertFalse(message.contains("acme.com"), message);
    }
  }

  @Test
  void valuePassedToAnInterfaceParameterIsRefused() {
    Shape circle = new Circle(271828);
    String message = refusal(() -> named("secret-name", circle));
    assertTrue(message.contains("Argument 2"), message);
    assertTrue(message.contains(Shape.class.getName()), message);
    assertTrue(message.contains("named"), message);
    assertFalse(message.contains("secret-name"), message);
    assertFalse(message.contains("271828"), message);
  }

  @Test
  void refusalCarriesNoCauseThatCouldHoldAValue() {
    Shape circle = new Circle(271828);
    Outcome outcome = submitAndRun(() -> shape(circle));
    assertInstanceOf(IllegalArgumentException.class, outcome.refusal());
    assertNull(outcome.refusal().getCause());
  }

  @Test
  void argumentsTheWorkerCannotRestoreAreRefused() {
    Drawing drawing = new Drawing(new Circle(2));
    refusal(() -> drawing(drawing));
    Label label = new Label("a");
    refusal(() -> label(label));
  }

  @Test
  void argumentWhoseClassThePolicyDeniesIsRefused() {
    policy = name -> !name.equals(Circle.class.getName());
    Circle circle = new Circle(2);
    Outcome outcome = submitAndRun(() -> circle(circle));
    assertInstanceOf(SecurityException.class, outcome.refusal(), outcome::toString);
    String message = outcome.refusal().getMessage();
    assertTrue(message.contains("Argument 1"), message);
    assertTrue(message.contains(Circle.class.getName()), message);
  }

  @Test
  void bigIntegerFollowsTheSamePolicyAsOnTheWorker() {
    BigInteger value = BigInteger.TEN;
    assertRuns(value, read -> read, () -> bigInteger(value));
    policy = name -> !name.equals(BigInteger.class.getName());
    assertInstanceOf(SecurityException.class, submitAndRun(() -> bigInteger(value)).refusal());
  }

  @Test
  void elementsThatLoseTheirDeclaredTypeAreRefused() {
    Circle circle = new Circle(2);
    List<Shape> shapes = List.of(circle);
    String message = refusal(() -> shapes(shapes));
    assertTrue(message.contains("java.util.HashMap instead of " + Shape.class.getName()), message);
    Map<String, List<Shape>> byName = Map.of("secret-key", shapes);
    assertFalse(refusal(() -> shapesByName(byName)).contains("secret-key"));
    Map<Boolean, String> byFlag = Map.of(true, "a");
    refusal(() -> shapesByFlag(byFlag));
    List<Circle> circles = List.of(circle);
    refusal(() -> circles(circles));
    refusal(() -> bounded(circles));
  }

  @Test
  void uuidPassedToATypeVariableIsRefused() {
    UUID id = UUID.randomUUID();
    String message = refusal(() -> handle(id));
    assertTrue(message.contains("java.lang.String instead of java.util.UUID"), message);
    assertFalse(message.contains(id.toString()), message);
    refusal(() -> handleSerializable(id));
  }

  @Test
  void valuePassedToATypeVariableThatTheTargetClassBindsIsRefused() {
    Circle circle = new Circle(2);
    CircleHandler handler = new CircleHandler();
    beans = bean(handler);
    refusal(() -> handler.handle(circle));
    CircleOrders orders = new CircleOrders();
    beans = bean(orders);
    List<Circle> circles = List.of(circle);
    refusal(() -> orders.handleAll(circles));
    CirclesHandler nested = new CirclesHandler();
    beans = bean(nested);
    refusal(() -> nested.handle(circles));
  }

  @Test
  void typeVariableThatTheTargetClassBindsToObjectIsAccepted() {
    AnyHandler handler = new AnyHandler();
    beans = bean(handler);
    UUID id = UUID.randomUUID();
    assertRuns(id.toString(), value -> value, () -> handler.handle(id));
  }

  @Test
  void valueThatStaysReadableThroughATypeVariableIsAccepted() {
    // The call may have chosen Object for the type, so a map can be what the method expects.
    Circle circle = new Circle(2);
    assertRuns(2, value -> number(((Map<?, ?>) value).get("radius")), () -> handle(circle));
    int[] ids = {1, 2};
    assertRuns(2, value -> ((List<?>) value).size(), () -> handle(ids));
    List<String> list = List.of("a");
    assertRuns(list, value -> value, () -> handle(list));
    String text = "a";
    assertRuns(text, value -> value, () -> handle(text));
    Integer five = 5;
    assertRuns(5, SubmittedCallFidelityTest::number, () -> handle(five));
    List<Circle> circles = List.of(circle);
    assertRuns(1, value -> ((List<?>) value).size(), () -> handleAll(circles));
  }

  @Test
  void subclassPassedToASuperclassParameterIsAccepted() {
    Dog dog = new Dog();
    dog.name = "Lassie";
    dog.breed = "collie";
    assertRuns("Lassie", value -> ((Animal) value).name, () -> animal(dog));
    Timestamp timestamp = new Timestamp(5);
    assertRuns(5L, value -> ((Date) value).getTime(), () -> date(timestamp));
  }

  @Test
  void restorableArgumentsStayAccepted() {
    Square square = new Square();
    square.side = 2;
    assertRuns(2.0, value -> ((Square) value).side, () -> typedShape(square));
    Integer five = 5;
    assertRuns(5, SubmittedCallFidelityTest::number, () -> number(five));
    Set<String> names = Set.of("a");
    assertRuns(names, value -> value, () -> names(names));
    Mode slow = Mode.SLOW;
    assertRuns(slow, value -> value, () -> mode(slow));
    List<Long> numbers = List.of(5L);
    assertRuns(5, value -> number(((List<?>) value).get(0)), () -> numbers(numbers));
    List<Object> objects = List.of(new Circle(2));
    assertRuns(1, value -> ((List<?>) value).size(), () -> objects(objects));
    Map<UUID, String> namesById = Map.of(UUID.randomUUID(), "a");
    assertRuns(namesById, value -> value, () -> namesById(namesById));
    UUID id = UUID.randomUUID();
    assertRuns(id.toString(), value -> value, () -> object(id));
    assertRuns(null, value -> value, () -> shape(null));
    List<Shape> none = List.of();
    assertRuns(none, value -> value, () -> shapes(none));
  }

  @Test
  void argumentsAreNotCheckedWhenAResolverMayRepairThem() {
    Shape circle = new Circle(2);
    argumentResolver = true;
    assertNull(submitAndRun(() -> shape(circle)).refusal());
    refusal(() -> new Mailer("acme.com").send());
  }

  private record Outcome(Throwable refusal, Throwable failure, Object value) {}

  private static int number(Object value) {
    return ((Number) value).intValue();
  }

  private String refusal(SerializableCheckedRunnable task) {
    Outcome outcome = submitAndRun(task);
    assertInstanceOf(IllegalArgumentException.class, outcome.refusal(), outcome::toString);
    return outcome.refusal().getMessage();
  }

  private void assertRuns(
      Object expected, Function<Object, Object> read, SerializableCheckedRunnable task) {
    Outcome outcome = submitAndRun(task);
    assertTrue(outcome.refusal() == null && outcome.failure() == null, outcome::toString);
    assertEquals(expected, read.apply(outcome.value()));
  }

  private Outcome submitAndRun(SerializableCheckedRunnable task) {
    stored = null;
    received = null;
    DefaultJobCreationService service = service();
    try {
      service.submit(scheduler(service).enqueue(task));
    } catch (RuntimeException refusal) {
      return new Outcome(refusal, null, null);
    }
    try {
      JobPayloadInvoker invoker = new JobPayloadInvoker(beans, policy);
      invoker.invoke(invoker.materializeArguments(stored, serializer));
      return new Outcome(null, null, received);
    } catch (Exception failure) {
      return new Outcome(null, failure, null);
    }
  }

  private static BeanResolver noBeans() {
    return new BeanResolver() {
      @Override
      public <T> T resolve(Class<T> type) {
        throw new IllegalStateException("No CDI bean found for type: " + type.getName());
      }
    };
  }

  private static BeanResolver bean(Object bean) {
    return new BeanResolver() {
      @Override
      public <T> T resolve(Class<T> type) {
        return type.cast(bean);
      }
    };
  }

  private DefaultJobSchedulerService scheduler(DefaultJobCreationService service) {
    return new DefaultJobSchedulerService(
        null,
        null,
        null,
        null,
        null,
        store,
        null,
        null,
        null,
        null,
        null,
        null,
        null,
        new DefaultJobInvocationResolver(),
        service,
        null,
        null,
        null,
        serializer,
        null,
        Clock.systemUTC(),
        null,
        new JakartaAfterCommitRegistrar(),
        mock(BatchService.class),
        null,
        null);
  }

  private DefaultJobCreationService service() {
    DefaultJobCreationService service =
        new DefaultJobCreationService(
            mock(BatchService.class),
            store,
            mock(JobBulkStore.class),
            mock(BatchStore.class),
            mock(TagStore.class),
            mock(WorkflowConditionStore.class),
            mock(RecurringJobStore.class),
            new NoopWakeup(),
            mock(RecurringScheduler.class),
            new DefaultJobInvocationResolver(),
            new JobPayloadInputValidator(),
            null,
            null,
            null,
            policy,
            null,
            null,
            Clock.systemUTC(),
            true,
            null,
            null,
            new JakartaAfterCommitRegistrar(),
            null);
    service.configureArgumentResolver(() -> argumentResolver);
    return service;
  }

  private static final class NoopWakeup extends JobWakeupService {
    @Override
    public void notify(JobPriority priority, boolean immediate, String target) {}

    @Override
    public void notifyIfNeeded(
        JobExecutionType type, JobPriority priority, Duration delay, String target) {}
  }
}
