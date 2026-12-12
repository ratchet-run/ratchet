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
package example.runtime.sql;

import static org.assertj.core.api.Assertions.*;

import example.ratchet.ConsumerApplication;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.config.ConfigurableListableBeanFactory;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.init.ScriptUtils;
import run.ratchet.api.JobSchedulerService;
import run.ratchet.api.JobStatus;
import run.ratchet.consumer.sql.SqlDatabase;
import run.ratchet.store.migration.SchemaMigrator;
import run.ratchet.store.postgresql.PostgresqlSchemaMigrationDialect;

class ExternalMigrationsRuntimeIT {
  private static final String OWNER = "00000000-0000-0000-0000-000000000001";
  private static final String INSERT_TAG =
      "insert into scheduler_job_tag (job_id, tag) values (?::uuid, ?)";
  @TempDir Path directory;

  @ParameterizedTest
  @ValueSource(strings = {"flyway", "liquibase", "sql"})
  @ResourceLock(Resources.SYSTEM_PROPERTIES)
  void externalToolRunsBeforeRatchetValidationAndWorkers(String tool) throws Exception {
    String property = "ratchet.migration.confirm-tag-routing";
    String original = System.getProperty(property);
    System.setProperty(property, "true");
    try (var database = SqlDatabase.start()) {
      var arguments = migrationArguments(database, tool, false, false);
      for (int startup = 0; startup < 2; startup++) {
        var startupArguments = new ArrayList<>(List.of(arguments));
        // Plain SQL scripts have no migration ledger; provision once, then only validate.
        if (tool.equals("sql") && startup > 0) {
          startupArguments.replaceAll(
              argument ->
                  argument.startsWith("--spring.sql.init.mode=")
                      ? "--spring.sql.init.mode=never"
                      : argument);
        }
        try (var context = application(database).run(startupArguments.toArray(String[]::new))) {
          var jdbc = context.getBean(JdbcTemplate.class);
          assertThat(
                  jdbc.queryForObject(
                      "select value_text from external_migration_proof", String.class))
              .isEqualTo("ready");
          assertThat(
                  jdbc.queryForObject(
                      "select count(*) from information_schema.tables where table_name ="
                          + " 'ratchet_schema_version'",
                      Integer.class))
              .isZero();
          RuntimeSupport.status(
              context,
              context.getBean(JobSchedulerService.class).enqueue(RuntimeSupport::noop).submit(),
              JobStatus.SUCCEEDED);
          assertThat(
                  jdbc.queryForObject(
                      "select completed from ratchet_upgrade_check where check_name ="
                          + " 'normalize-job-tags-v2'",
                      Integer.class))
              .isOne();
          if (!tool.equals("sql")) {
            assertThat(
                    jdbc.queryForList(
                        "select tag from scheduler_job_tag where job_id = ?::uuid",
                        String.class,
                        OWNER))
                .containsExactlyInAnyOrder("gpu", "blue");
            assertThat(completedTagMigrations(jdbc, tool)).isEqualTo(2);
          }
        }
      }
    } finally {
      if (original == null) System.clearProperty(property);
      else System.setProperty(property, original);
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"flyway", "liquibase", "sql"})
  void migrationFailurePreventsWorkerStartupAndReleasesRuntime(String tool) throws Exception {
    try (var database = SqlDatabase.start()) {
      var arguments = migrationArguments(database, tool, true, false);
      assertThatThrownBy(() -> application(database).run(arguments))
          .hasStackTraceContaining("runtime_intentional_migration_failure");
      var jdbc = new JdbcTemplate(RuntimeSupport.dataSource(database));
      assertThat(
              jdbc.queryForObject(
                  "select count(*) from information_schema.tables where table_name in"
                      + " ('scheduler_node', 'scheduler_job')",
                  Integer.class))
          .isZero();
      try (var recovered = RuntimeSupport.start(database)) {
        RuntimeSupport.status(
            recovered,
            recovered.getBean(JobSchedulerService.class).enqueue(RuntimeSupport::noop).submit(),
            JobStatus.SUCCEEDED);
      }
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"flyway", "liquibase"})
  void failedTagMigrationRollsBackEarlierOwnersAndDoesNotAdvanceLedger(String tool)
      throws Exception {
    try (var database = SqlDatabase.start()) {
      var arguments = migrationArguments(database, tool, false, true);
      assertThatThrownBy(() -> application(database).run(arguments))
          .hasStackTraceContaining("Cannot persist normalized tags");
      var jdbc = new JdbcTemplate(RuntimeSupport.dataSource(database));
      assertThat(
              jdbc.queryForList(
                  "select tag from scheduler_job_tag where job_id = ?::uuid order by tag",
                  String.class,
                  OWNER))
          .containsExactlyInAnyOrder(" GPU ", "gpu");
      assertThat(completedTagMigrations(jdbc, tool)).isZero();
      assertThat(
              jdbc.queryForObject(
                  "select to_regclass('external_migration_proof')::text", String.class))
          .isNull();
    }
  }

  private static Integer completedTagMigrations(JdbcTemplate jdbc, String tool) {
    String query =
        tool.equals("flyway")
            ? "select count(*) from flyway_schema_history where version::int in (20, 24) and"
                  + " success"
            : "select count(*) from databasechangelog where id in ('020', '024')";
    return jdbc.queryForObject(query, Integer.class);
  }

  @Test
  void rawSqlCannotAdvanceAPopulatedTagMigration() throws Exception {
    try (var database = SqlDatabase.start()) {
      var jdbc = new JdbcTemplate(RuntimeSupport.dataSource(database));
      jdbc.execute(
          "create table scheduler_job_tag (job_id uuid, tag varchar(64), primary key (job_id,"
              + " tag))");
      jdbc.update(INSERT_TAG, OWNER, " GPU ");
      jdbc.execute("create table consumer_schema_history (version int primary key)");
      Files.writeString(
          directory.resolve("external.sql"),
          resource("ddl/migrations/postgresql/V020__normalize_job_tags.sql")
              + "\ninsert into consumer_schema_history values (20);");
      assertThatThrownBy(
              () ->
                  application(database)
                      .run(
                          "--ratchet.schema.auto-migrate=false",
                          "--spring.sql.init.mode=always",
                          "--spring.sql.init.schema-locations=file:"
                              + directory.resolve("external.sql"),
                          "--spring.sql.init.separator=" + ScriptUtils.EOF_STATEMENT_SEPARATOR))
          .hasStackTraceContaining("Run JobTagMigration.migrate(connection)");
      assertThat(jdbc.queryForList("select tag from scheduler_job_tag", String.class))
          .containsExactly(" GPU ");
      assertThat(jdbc.queryForObject("select count(*) from consumer_schema_history", Integer.class))
          .isZero();
    }
  }

  private static String resource(String name) throws Exception {
    return new ClassPathResource(name).getContentAsString(StandardCharsets.UTF_8);
  }

  private String[] migrationArguments(
      SqlDatabase database, String tool, boolean broken, boolean invalidTags) throws Exception {
    StringBuilder before = new StringBuilder();
    StringBuilder between = new StringBuilder();
    StringBuilder after = new StringBuilder();
    if (broken) {
      before.append("select * from runtime_intentional_migration_failure;\n");
      between.append("select 1;\n");
    } else if (tool.equals("sql")) {
      before.append(resource("ddl/postgresql-schema.sql"));
    } else {
      var migrations =
          new SchemaMigrator(
                  RuntimeSupport.dataSource(database), new PostgresqlSchemaMigrationDialect())
              .discoverMigrations();
      for (var migration : migrations) {
        int version = Integer.parseInt(migration.version());
        if (version < 20) before.append(migration.sql()).append("\n");
        if (version > 20 && version < 24) between.append(migration.sql()).append("\n");
        if (version > 24) after.append(migration.sql()).append("\n");
      }
      before.append(
          "insert into scheduler_job_tag values ('"
              + OWNER
              + "', ' GPU '), ('"
              + OWNER
              + "', 'gpu');\n");
      if (!invalidTags) {
        before.append(
            "insert into scheduler_recurring_job (id, cron_expr, next_fire, payload, created_at)"
                + " values ('"
                + OWNER
                + "', '0 0 0 * * ?', current_timestamp + interval '7 days', '{}',"
                + " current_timestamp);\n"
                + "insert into scheduler_job_tag values ('"
                + OWNER
                + "', '\u3000BLUE\u3000');\n");
      }
      if (invalidTags)
        before.append(
            "insert into scheduler_job_tag values ('00000000-0000-0000-0000-000000000002',"
                + " repeat('İ',64));\n");
    }
    after.append(
        "drop table ratchet_schema_version;\n"
            + "create table consumer_record (id varchar(80) primary key, state varchar(40));\n"
            + "create table consumer_uuid_record (id uuid primary key, label varchar(80) not null,"
            + " occurred_at timestamp(6) with time zone not null);\n"
            + "create table external_migration_proof (value_text varchar(20));\n"
            + "insert into external_migration_proof values ('ready');\n");
    var settings = new LinkedHashMap<String, String>();
    settings.put("ratchet.schema.auto-migrate", "false");
    if (!broken && !tool.equals("sql"))
      settings.put("spring.jpa.defer-datasource-initialization", "true");
    if (tool.equals("flyway")) {
      settings.put("spring.flyway.enabled", "true");
      Files.writeString(directory.resolve("V019__preceding_schema.sql"), before);
      Files.writeString(directory.resolve("V023__intervening_schema.sql"), between);
      Files.writeString(directory.resolve("V999__consumer.sql"), after);
      settings.put(
          "spring.flyway.locations",
          "filesystem:" + directory + ",classpath:example/runtime/sql/flyway");
    } else if (tool.equals("liquibase")) {
      Files.writeString(directory.resolve("before.sql"), before);
      Files.writeString(directory.resolve("between.sql"), between);
      Files.writeString(directory.resolve("after.sql"), after);
      Path changeLog = directory.resolve("external.xml");
      Files.writeString(
          changeLog,
          """
          <databaseChangeLog xmlns="http://www.liquibase.org/xml/ns/dbchangelog"
              xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
              xsi:schemaLocation="http://www.liquibase.org/xml/ns/dbchangelog http://www.liquibase.org/xml/ns/dbchangelog/dbchangelog-latest.xsd">
            <changeSet id="019" author="consumer"><sqlFile path="before.sql" relativeToChangelogFile="true" splitStatements="false"/></changeSet>
            <changeSet id="020" author="consumer"><customChange class="example.runtime.sql.liquibase.NormalizeJobTags"/></changeSet>
            <changeSet id="023" author="consumer"><sqlFile path="between.sql" relativeToChangelogFile="true" splitStatements="false"/></changeSet>
            <changeSet id="024" author="consumer"><customChange class="example.runtime.sql.liquibase.StripJobTags"/></changeSet>
            <changeSet id="999" author="consumer"><sqlFile path="after.sql" relativeToChangelogFile="true" splitStatements="false"/></changeSet>
          </databaseChangeLog>
          """);
      settings.put("spring.liquibase.enabled", "true");
      settings.put("spring.liquibase.change-log", "file:" + changeLog);
    } else {
      Path script = directory.resolve("external.sql");
      Files.writeString(script, before.append(after));
      settings.put("spring.sql.init.mode", "always");
      settings.put(
          "spring.sql.init.schema-locations",
          "file:" + script + ",classpath:schema-postgresql.sql");
      settings.put("spring.sql.init.separator", ScriptUtils.EOF_STATEMENT_SEPARATOR);
    }
    return settings.entrySet().stream()
        .map(e -> "--" + e.getKey() + "=" + e.getValue())
        .toArray(String[]::new);
  }

  private static SpringApplicationBuilder application(SqlDatabase database) {
    return new SpringApplicationBuilder(ConsumerApplication.class)
        .contextFactory(
            type ->
                new AnnotationConfigApplicationContext() {
                  @Override
                  protected void finishBeanFactoryInitialization(
                      ConfigurableListableBeanFactory beanFactory) {
                    // After dependency post-processing, demand validation before the JPA factory
                    // or another singleton can trigger external schema initialization first.
                    beanFactory.getBean("ratchetJpaSchemaInitializer");
                    super.finishBeanFactoryInitialization(beanFactory);
                  }
                })
        .properties(RuntimeSupport.properties(database));
  }
}
