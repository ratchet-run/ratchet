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
package run.ratchet.store.migration;

import java.io.IOException;
import java.io.InputStream;
import java.net.JarURLConnection;
import java.net.URISyntaxException;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Enumeration;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.jar.JarEntry;
import java.util.jar.JarFile;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.sql.DataSource;
import org.jboss.logging.Logger;
import run.ratchet.store.schema.Index;
import run.ratchet.store.schema.RatchetSchemaCatalog;
import run.ratchet.store.schema.Table;

/**
 * Optional classpath SQL migrator for Ratchet-managed schemas.
 *
 * <p>Scripts are read from {@code ddl/migrations/<dialect id>} unless a prefix is given.
 *
 * <p>Ratchet intentionally does not depend on Flyway or Liquibase. Applications that want a small
 * built-in bootstrap step can call this utility from a {@code SchedulerLifecycleHook#beforeStart}
 * implementation, before the poller and recurring scheduler are initialized.
 */
public final class SchemaMigrator {

  private static final Logger log = Logger.getLogger(SchemaMigrator.class);

  private static final String SINGLE_STATEMENT_DIRECTIVE = "-- ratchet:single-statement";
  private static final String MIGRATION_INDEX_FILE = "index.txt";
  private static final String VERSION_TABLE = "ratchet_schema_version";

  private static final Pattern SCRIPT_NAME = Pattern.compile("V(\\d+)__(.+)\\.sql");

  private final DataSource dataSource;
  private final SchemaMigrationDialect dialect;
  private final String classpathPrefix;
  private final ClassLoader classLoader;

  public SchemaMigrator(DataSource dataSource, SchemaMigrationDialect dialect) {
    this(dataSource, dialect, null);
  }

  public SchemaMigrator(
      DataSource dataSource, SchemaMigrationDialect dialect, String classpathPrefix) {
    this(dataSource, dialect, classpathPrefix, defaultClassLoader());
  }

  SchemaMigrator(
      DataSource dataSource,
      SchemaMigrationDialect dialect,
      String classpathPrefix,
      ClassLoader classLoader) {
    this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
    this.dialect = Objects.requireNonNull(dialect, "dialect");
    this.classpathPrefix = normalizePrefix(classpathPrefix);
    this.classLoader = Objects.requireNonNull(classLoader, "classLoader");
  }

  /** Returns the bundled migration script prefix for the dialect. */
  public static String defaultMigrationPrefix(SchemaMigrationDialect dialect) {
    return "ddl/migrations/" + dialect.id();
  }

  /** Returns the resolved classpath prefix for migration scripts. */
  public String classpathPrefix() {
    return classpathPrefix;
  }

  private static ClassLoader defaultClassLoader() {
    ClassLoader contextClassLoader = Thread.currentThread().getContextClassLoader();
    return contextClassLoader != null ? contextClassLoader : SchemaMigrator.class.getClassLoader();
  }

  private String normalizePrefix(String prefix) {
    String normalized =
        prefix == null || prefix.isBlank() ? defaultMigrationPrefix(dialect) : prefix.trim();
    while (normalized.startsWith("/")) {
      normalized = normalized.substring(1);
    }
    while (normalized.endsWith("/")) {
      normalized = normalized.substring(0, normalized.length() - 1);
    }
    return normalized;
  }

  private static String sha256(String value) {
    try {
      MessageDigest digest = MessageDigest.getInstance("SHA-256");
      return HexFormat.of().formatHex(digest.digest(value.getBytes(StandardCharsets.UTF_8)));
    } catch (NoSuchAlgorithmException e) {
      throw new SchemaMigrationException("SHA-256 digest is not available", e);
    }
  }

  private static List<String> splitStatements(String sql) {
    String stripped = sql.stripLeading();
    if (stripped.startsWith(SINGLE_STATEMENT_DIRECTIVE)) {
      int directiveEnd = stripped.indexOf('\n');
      if (directiveEnd < 0) {
        throw new SchemaMigrationException(
            "Single-statement migration directive must be followed by SQL");
      }
      String statement = stripped.substring(directiveEnd + 1).strip();
      if (statement.isEmpty()) {
        throw new SchemaMigrationException(
            "Single-statement migration directive must be followed by SQL");
      }
      return List.of(statement);
    }

    List<String> statements = new ArrayList<>();
    StringBuilder current = new StringBuilder();
    boolean singleQuoted = false;
    boolean doubleQuoted = false;
    boolean lineComment = false;
    boolean blockComment = false;

    for (int i = 0; i < sql.length(); i++) {
      char c = sql.charAt(i);
      char next = i + 1 < sql.length() ? sql.charAt(i + 1) : '\0';

      if (lineComment) {
        current.append(c);
        if (c == '\n') {
          lineComment = false;
        }
        continue;
      }
      if (blockComment) {
        current.append(c);
        if (c == '*' && next == '/') {
          current.append(next);
          i++;
          blockComment = false;
        }
        continue;
      }
      if (singleQuoted) {
        current.append(c);
        if (c == '\'' && next == '\'') {
          current.append(next);
          i++;
        } else if (c == '\'') {
          singleQuoted = false;
        }
        continue;
      }
      if (doubleQuoted) {
        current.append(c);
        if (c == '"' && next == '"') {
          current.append(next);
          i++;
        } else if (c == '"') {
          doubleQuoted = false;
        }
        continue;
      }

      if (c == '-' && next == '-') {
        current.append(c).append(next);
        i++;
        lineComment = true;
      } else if (c == '/' && next == '*') {
        current.append(c).append(next);
        i++;
        blockComment = true;
      } else if (c == '\'') {
        current.append(c);
        singleQuoted = true;
      } else if (c == '"') {
        current.append(c);
        doubleQuoted = true;
      } else if (c == ';') {
        addStatement(statements, current);
      } else {
        current.append(c);
      }
    }

    addStatement(statements, current);
    return statements;
  }

  private static void addStatement(List<String> statements, StringBuilder current) {
    String statement = current.toString().trim();
    if (!statement.isEmpty()) {
      statements.add(statement);
    }
    current.setLength(0);
  }

  /**
   * Applies pending migrations in ascending version order. Before running any script, it refuses a
   * schema that records a migration this runtime does not bundle.
   *
   * @return result containing the applied and skipped scripts
   * @throws IOException if classpath resources cannot be read
   * @throws SQLException if a database operation fails
   */
  public MigrationResult migrate() throws IOException, SQLException {
    List<MigrationScript> scripts = discoverMigrations();
    requireMigrationScripts(scripts);
    List<MigrationScript> applied = new ArrayList<>();
    List<MigrationScript> skipped = new ArrayList<>();

    try (Connection connection = dataSource.getConnection()) {
      // Most dialects hold a session-level advisory lock on the migration connection itself; a
      // dialect whose DDL auto-commits asks for a dedicated lock connection instead so the lock
      // survives the per-script commits.
      Connection lockConnection =
          dialect.usesDedicatedLockConnection() ? openLockConnection() : connection;
      try {
        dialect.acquireLock(lockConnection);
        Throwable migrationFailure = null;
        try {
          if (!connection.getAutoCommit()) {
            // Under REPEATABLE READ, the wait for the lock may have fixed this transaction's
            // snapshot. Start a new one to read what the previous lock holder committed.
            connection.commit();
          }
          ensureSchemaVersionTable(connection);
          Set<String> recordedVersions = verifyRecordedMigrations(connection, scripts);
          for (MigrationScript script : scripts) {
            if (recordedVersions.contains(script.version())) {
              skipped.add(script);
              continue;
            }
            applyMigration(connection, script);
            applied.add(script);
          }
        } catch (SQLException | RuntimeException | Error e) {
          migrationFailure = e;
          throw e;
        } finally {
          releaseLock(lockConnection, migrationFailure);
        }
      } finally {
        if (lockConnection != connection) {
          lockConnection.close();
        }
      }
    }

    return new MigrationResult(applied, skipped);
  }

  /**
   * Verifies that a live database contains the required Ratchet tables and columns without changing
   * the database.
   *
   * <p>The check validates migration discovery, then reads JDBC metadata against the canonical
   * Ratchet schema catalog for tables, columns, primary keys, and required unique indexes. A {@code
   * ratchet_schema_version} table is optional so that schemas managed by Flyway, Liquibase, or an
   * application-owned consolidated script remain supported. When that table is present, it must
   * record exactly the bundled migrations with matching checksums. The check does not take a
   * migration lock, create a table, execute DDL, or write version metadata.
   *
   * @return result containing every recorded migration whose checksum was verified
   * @throws IOException if classpath resources cannot be read
   * @throws SQLException if JDBC metadata or migration history cannot be read
   */
  public ValidationResult validate() throws IOException, SQLException {
    List<MigrationScript> scripts = discoverMigrations();
    requireMigrationScripts(scripts);

    try (Connection connection = dataSource.getConnection()) {
      DatabaseMetaData metadata = connection.getMetaData();
      String catalog = connection.getCatalog();
      String schema = connection.getSchema();
      Set<String> tables = tableNames(metadata, catalog, schema);
      validateRequiredTablesAndColumns(metadata, catalog, schema, tables);
      List<MigrationScript> validated = validateRecordedMigrations(connection, tables, scripts);
      dialect.validateAdditionalSchema(connection);
      return new ValidationResult(validated);
    }
  }

  private Set<String> tableNames(DatabaseMetaData metadata, String catalog, String schema)
      throws SQLException {
    Set<String> tables = new HashSet<>();
    try (ResultSet resultSet = metadata.getTables(catalog, schema, "%", null)) {
      while (resultSet.next()) {
        String tableName = resultSet.getString("TABLE_NAME");
        if (tableName != null && matchesNamespace(metadata, resultSet, catalog, schema)) {
          tables.add(normalizeIdentifier(tableName));
        }
      }
    }
    return tables;
  }

  private void validateRequiredTablesAndColumns(
      DatabaseMetaData metadata, String catalog, String schema, Set<String> tables)
      throws SQLException {
    for (Table table : RatchetSchemaCatalog.CURRENT.tables()) {
      if (!tables.contains(normalizeIdentifier(table.name()))) {
        throw new SchemaMigrationException(
            "Ratchet schema is missing required table " + table.name());
      }
      Set<String> columns = columnNames(metadata, catalog, schema, table.name());
      for (var column : table.columns()) {
        if (!columns.contains(normalizeIdentifier(column.name()))) {
          throw new SchemaMigrationException(
              "Ratchet schema table "
                  + table.name()
                  + " is missing required column "
                  + column.name());
        }
      }
      validatePrimaryKey(metadata, catalog, schema, table);
      validateUniqueIndexes(metadata, catalog, schema, table);
    }
  }

  private void validatePrimaryKey(
      DatabaseMetaData metadata, String catalog, String schema, Table table) throws SQLException {
    TreeMap<Short, String> primaryKey = new TreeMap<>();
    String metadataTableName = metadataIdentifier(metadata, table.name());
    try (ResultSet resultSet = metadata.getPrimaryKeys(catalog, schema, metadataTableName)) {
      while (resultSet.next()) {
        String column = resultSet.getString("COLUMN_NAME");
        if (column != null) {
          primaryKey.put(resultSet.getShort("KEY_SEQ"), normalizeIdentifier(column));
        }
      }
    }

    List<String> expected = normalizeIdentifiers(table.primaryKey());
    List<String> actual = List.copyOf(primaryKey.values());
    if (!expected.equals(actual)) {
      throw new SchemaMigrationException(
          "Ratchet schema table "
              + table.name()
              + " has incorrect primary key; expected "
              + expected
              + " but found "
              + actual);
    }
  }

  private void validateUniqueIndexes(
      DatabaseMetaData metadata, String catalog, String schema, Table table) throws SQLException {
    List<Index> required = table.indexes().stream().filter(Index::unique).toList();
    if (required.isEmpty()) {
      return;
    }
    Map<String, MetadataIndex> indexes = new HashMap<>();
    String metadataTableName = metadataIdentifier(metadata, table.name());
    try (ResultSet resultSet =
        metadata.getIndexInfo(catalog, schema, metadataTableName, true, true)) {
      while (resultSet.next()) {
        String name = resultSet.getString("INDEX_NAME");
        String column = resultSet.getString("COLUMN_NAME");
        if (name == null || name.isBlank() || column == null || column.isBlank()) {
          continue;
        }
        String normalizedName = normalizeIdentifier(name);
        MetadataIndex index =
            indexes.computeIfAbsent(normalizedName, ignored -> new MetadataIndex());
        index.addColumn(resultSet.getShort("ORDINAL_POSITION"), normalizeIdentifier(column));
        String filterCondition = resultSet.getString("FILTER_CONDITION");
        if (filterCondition != null && !filterCondition.isBlank()) {
          index.markFiltered();
        }
      }
    }

    for (Index expected : required) {
      MetadataIndex actual = indexes.get(normalizeIdentifier(expected.name()));
      List<String> expectedColumns = normalizeIdentifiers(expected.columns());
      if (actual == null || actual.filtered() || !expectedColumns.equals(actual.columns())) {
        throw new SchemaMigrationException(
            "Ratchet schema table "
                + table.name()
                + " is missing required unique index "
                + expected.name()
                + " on "
                + expectedColumns);
      }
    }
  }

  private Set<String> columnNames(
      DatabaseMetaData metadata, String catalog, String schema, String table) throws SQLException {
    Set<String> columns = new HashSet<>();
    String metadataTableName = metadataIdentifier(metadata, table);
    try (ResultSet resultSet = metadata.getColumns(catalog, schema, metadataTableName, "%")) {
      while (resultSet.next()) {
        String columnName = resultSet.getString("COLUMN_NAME");
        if (columnName != null
            && matchesNamespace(metadata, resultSet, catalog, schema)
            && normalizeIdentifier(metadataTableName)
                .equals(normalizeIdentifier(resultSet.getString("TABLE_NAME")))) {
          columns.add(normalizeIdentifier(columnName));
        }
      }
    }
    return columns;
  }

  private static boolean matchesNamespace(
      DatabaseMetaData metadata, ResultSet resultSet, String catalog, String schema)
      throws SQLException {
    return matchesIdentifier(metadata, catalog, resultSet.getString("TABLE_CAT"))
        && matchesIdentifier(metadata, schema, resultSet.getString("TABLE_SCHEM"));
  }

  private static boolean matchesIdentifier(
      DatabaseMetaData metadata, String expected, String actual) throws SQLException {
    if (expected == null) {
      return true;
    }
    if (!metadata.supportsMixedCaseIdentifiers()
        && (metadata.storesLowerCaseIdentifiers()
            || metadata.storesUpperCaseIdentifiers()
            || metadata.storesMixedCaseIdentifiers())) {
      return expected.equalsIgnoreCase(actual);
    }
    return expected.equals(actual);
  }

  private static List<String> normalizeIdentifiers(List<String> identifiers) {
    return identifiers.stream().map(SchemaMigrator::normalizeIdentifier).toList();
  }

  private static final class MetadataIndex {
    private final TreeMap<Short, String> columns = new TreeMap<>();
    private boolean filtered;

    private MetadataIndex() {}

    private void addColumn(short position, String column) {
      columns.put(position, column);
    }

    private List<String> columns() {
      return List.copyOf(columns.values());
    }

    private void markFiltered() {
      filtered = true;
    }

    private boolean filtered() {
      return filtered;
    }
  }

  private List<MigrationScript> validateRecordedMigrations(
      Connection connection, Set<String> tables, List<MigrationScript> scripts)
      throws SQLException {
    if (!tables.contains(VERSION_TABLE)) {
      return List.of();
    }

    Set<String> recordedVersions = verifyRecordedMigrations(connection, scripts);
    for (MigrationScript script : scripts) {
      if (!recordedVersions.contains(script.version())) {
        throw new SchemaMigrationException(
            "Ratchet schema is missing recorded migration " + script.version());
      }
    }
    return scripts;
  }

  /**
   * Checks every recorded migration against the bundled scripts and returns the recorded versions.
   * A bundled script without a row is not an error here, because {@link #migrate()} has yet to run
   * it.
   */
  private Set<String> verifyRecordedMigrations(Connection connection, List<MigrationScript> scripts)
      throws SQLException {
    Map<String, String> recorded = new HashMap<>();
    try (PreparedStatement statement =
            connection.prepareStatement("SELECT version, checksum FROM " + VERSION_TABLE);
        ResultSet resultSet = statement.executeQuery()) {
      while (resultSet.next()) {
        recorded.put(resultSet.getString(1), resultSet.getString(2));
      }
    }

    Set<String> unknown = new HashSet<>(recorded.keySet());
    for (MigrationScript script : scripts) {
      unknown.remove(script.version());
    }
    if (!unknown.isEmpty()) {
      Comparator<String> byVersion = Comparator.comparingInt(SchemaMigrator::numericVersion);
      String highestRecorded = recorded.keySet().stream().max(byVersion).orElseThrow();
      String highestBundled = scripts.get(scripts.size() - 1).version();
      String reason =
          numericVersion(highestRecorded) > numericVersion(highestBundled)
              ? "Ratchet schema is newer than this runtime supports"
              : "Ratchet schema records migrations that this runtime does not bundle "
                  + unknown.stream().sorted(byVersion).toList();
      throw new SchemaMigrationException(
          reason
              + ": the database records migration "
              + highestRecorded
              + ", and this runtime supports migrations up to "
              + highestBundled
              + ". Upgrade this node, or restore the database backup that matches its version.");
    }

    for (MigrationScript script : scripts) {
      String version = script.version();
      if (!recorded.containsKey(version)) {
        continue;
      }
      String checksum = recorded.get(version);
      if (checksum == null || checksum.isBlank()) {
        throw new SchemaMigrationException(
            "Ratchet schema migration " + version + " is already recorded without a checksum");
      }
      if (!checksum.equals(script.checksum())) {
        throw new SchemaMigrationException(
            "Checksum mismatch for Ratchet schema migration "
                + version
                + " ("
                + script.resourceName()
                + ")");
      }
    }
    return recorded.keySet();
  }

  private static int numericVersion(String version) {
    try {
      return Integer.parseInt(version);
    } catch (NumberFormatException e) {
      throw new SchemaMigrationException("Invalid Ratchet schema migration version " + version, e);
    }
  }

  private static String metadataIdentifier(DatabaseMetaData metadata, String identifier)
      throws SQLException {
    if (metadata.storesUpperCaseIdentifiers()) {
      return identifier.toUpperCase(Locale.ROOT);
    }
    if (metadata.storesLowerCaseIdentifiers()) {
      return identifier.toLowerCase(Locale.ROOT);
    }
    return identifier;
  }

  private static String normalizeIdentifier(String identifier) {
    return identifier.toLowerCase(Locale.ROOT);
  }

  private void requireMigrationScripts(List<MigrationScript> scripts) {
    if (scripts.isEmpty()) {
      throw new SchemaMigrationException(
          "No Ratchet schema migration scripts were discovered under classpath prefix '"
              + classpathPrefix
              + "'. Ensure the selected SQL store migration resources and "
              + migrationIndexResourceName()
              + " are on the runtime classpath.");
    }
  }

  /**
   * Returns migration scripts under the configured classpath prefix, sorted by numeric version.
   *
   * <p>An {@code index.txt} alongside the scripts is authoritative when present, so native images
   * can discover scripts through exact resource lookup without enumerating a classpath directory.
   * File and JAR directories remain enumerable on the JVM and are used to validate the index, or as
   * the discovery source when a custom migration directory has no index.
   *
   * @throws IOException if classpath resources cannot be read
   */
  public List<MigrationScript> discoverMigrations() throws IOException {
    Map<String, MigrationScript> scripts = new HashMap<>();
    Set<String> indexedResources = new HashSet<>();
    boolean migrationIndexPresent = readMigrationIndexes(indexedResources);
    Set<String> enumeratedResources = new HashSet<>();
    Enumeration<URL> roots = classLoader.getResources(classpathPrefix);
    boolean rootFound = false;
    boolean directoryEnumerationComplete = true;
    while (roots.hasMoreElements()) {
      URL root = roots.nextElement();
      rootFound = true;
      if (!root.getProtocol().equals("file") && !root.getProtocol().equals("jar")) {
        directoryEnumerationComplete = false;
      }
      enumeratedResources.addAll(resourceNames(root));
    }

    if (migrationIndexPresent && rootFound && directoryEnumerationComplete) {
      validateMigrationIndex(indexedResources, enumeratedResources);
    }

    Set<String> discoveredResources =
        migrationIndexPresent ? indexedResources : enumeratedResources;
    for (String resourceName : discoveredResources) {
      MigrationScript script = readScript(resourceName);
      MigrationScript previous = scripts.putIfAbsent(script.version(), script);
      if (previous != null) {
        throw new SchemaMigrationException(
            "Duplicate Ratchet schema migration version "
                + script.version()
                + ": "
                + previous.resourceName()
                + " and "
                + script.resourceName());
      }
    }

    return scripts.values().stream()
        .sorted(Comparator.comparingInt(MigrationScript::numericVersion))
        .toList();
  }

  private boolean readMigrationIndexes(Set<String> resourceNames) throws IOException {
    String indexResourceName = migrationIndexResourceName();
    Enumeration<URL> indexes = classLoader.getResources(indexResourceName);
    boolean indexPresent = false;
    while (indexes.hasMoreElements()) {
      indexPresent = true;
      URL index = indexes.nextElement();
      try (InputStream inputStream = index.openStream()) {
        String contents = new String(inputStream.readAllBytes(), StandardCharsets.UTF_8);
        int lineNumber = 0;
        for (String line : contents.lines().toList()) {
          lineNumber++;
          String entry = line.strip();
          if (lineNumber == 1 && entry.startsWith("\uFEFF")) {
            entry = entry.substring(1).stripLeading();
          }
          if (entry.isEmpty() || entry.startsWith("#")) {
            continue;
          }
          if (entry.contains("/") || entry.contains("\\") || !isMigrationResource(entry)) {
            throw new SchemaMigrationException(
                "Invalid Ratchet schema migration index entry '"
                    + entry
                    + "' at "
                    + index
                    + ":"
                    + lineNumber
                    + "; entries must be migration file names such as V001__initial_schema.sql");
          }
          resourceNames.add(classpathPrefix + "/" + entry);
        }
      }
    }
    return indexPresent;
  }

  private String migrationIndexResourceName() {
    return classpathPrefix + "/" + MIGRATION_INDEX_FILE;
  }

  private void validateMigrationIndex(
      Set<String> indexedResources, Set<String> enumeratedResources) {
    if (indexedResources.equals(enumeratedResources)) {
      return;
    }

    Set<String> missingFromIndex = new TreeSet<>(enumeratedResources);
    missingFromIndex.removeAll(indexedResources);
    Set<String> missingFromDirectory = new TreeSet<>(indexedResources);
    missingFromDirectory.removeAll(enumeratedResources);
    throw new SchemaMigrationException(
        "Ratchet schema migration index "
            + migrationIndexResourceName()
            + " does not match the migration directory"
            + " (missing from index="
            + missingFromIndex
            + ", missing from directory="
            + missingFromDirectory
            + ")");
  }

  private Connection openLockConnection() throws SQLException {
    try {
      return dataSource.getConnection();
    } catch (SQLException e) {
      throw new SchemaMigrationException(
          "This dialect holds its migration lock on a dedicated JDBC connection, but the DataSource"
              + " could not supply a second one. Configure a connection pool maximum of at least 2"
              + " (one connection runs the migration, the other holds the lock).",
          e);
    }
  }

  private void releaseLock(Connection connection, Throwable primaryFailure) throws SQLException {
    try {
      dialect.releaseLock(connection);
    } catch (SQLException e) {
      if (primaryFailure != null) {
        primaryFailure.addSuppressed(e);
        return;
      }
      throw e;
    }
  }

  private void ensureSchemaVersionTable(Connection connection) throws SQLException {
    try (Statement statement = connection.createStatement()) {
      statement.execute(dialect.createVersionTableSql());
    }
  }

  private void applyMigration(Connection connection, MigrationScript script) throws SQLException {
    boolean originalAutoCommit = connection.getAutoCommit();
    // The bundled migrator owns this connection while applying one script. Container-managed
    // callers should provide an unmanaged migration connection.
    connection.setAutoCommit(false);
    try {
      boolean batch = dialect.executesMigrationAsBatch();
      List<String> statements;
      String directive = script.sql().lines().findFirst().orElse("");
      if (directive.equals(JobTagMigration.DIRECTIVE)) {
        JobTagMigration.migrate(connection);
        statements = List.of();
      } else if (directive.equals(JobTagMigration.STRIP_DIRECTIVE)) {
        JobTagMigration.migrateV2(connection);
        statements = List.of();
      } else {
        String sql = dialect.migrationExecutionSql(connection, script);
        statements = batch ? List.of(sql) : splitStatements(sql);
      }
      for (String sql : statements) {
        try (Statement statement = connection.createStatement()) {
          boolean hasResults = statement.execute(sql);
          if (batch) {
            // Drivers can surface an error only after earlier results/update counts have been
            // consumed. Drain the batch before recording its checksum or committing it.
            while (hasResults || statement.getUpdateCount() != -1) {
              hasResults = statement.getMoreResults(Statement.CLOSE_CURRENT_RESULT);
            }
          }
        }
      }
      // Upsert so the bundled migrator authoritatively owns the schema-version metadata. If a
      // script self-recorded an older description/checksum, a managed run rewrites both values to
      // match the bundled script.
      try (PreparedStatement statement = connection.prepareStatement(dialect.recordVersionSql())) {
        statement.setString(1, script.version());
        statement.setString(2, script.description());
        statement.setString(3, script.checksum());
        statement.executeUpdate();
      }
      connection.commit();
    } catch (SQLException | RuntimeException e) {
      try {
        connection.rollback();
      } catch (SQLException rollbackException) {
        e.addSuppressed(rollbackException);
      }
      throw e;
    } finally {
      connection.setAutoCommit(originalAutoCommit);
    }
  }

  private List<String> resourceNames(URL root) throws IOException {
    try {
      return switch (root.getProtocol()) {
        case "file" -> fileResourceNames(root);
        case "jar" -> jarResourceNames(root);
        default -> {
          log.warnf(
              "Cannot enumerate Ratchet schema migration resources for URL protocol '%s' at %s;"
                  + " using explicit migration index %s when available.",
              root.getProtocol(), root, migrationIndexResourceName());
          yield List.of();
        }
      };
    } catch (URISyntaxException e) {
      throw new IOException("Could not read Ratchet migration resources under " + root, e);
    }
  }

  private List<String> fileResourceNames(URL root) throws IOException, URISyntaxException {
    Path directory = Path.of(root.toURI());
    if (!Files.isDirectory(directory)) {
      return List.of();
    }
    try (var files = Files.list(directory)) {
      return files
          .filter(Files::isRegularFile)
          .map(path -> classpathPrefix + "/" + path.getFileName())
          .filter(this::isMigrationResource)
          .toList();
    }
  }

  @SuppressWarnings(
      "resource") // JarFile is a JVM-cached handle; closing it breaks concurrent callers (see
  // comment)
  private List<String> jarResourceNames(URL root) throws IOException {
    // Do NOT close the JarFile returned by JarURLConnection — it is a process-wide cached handle
    // (see JarURLConnection.getJarFile()), and closing it sabotages concurrent callers reading the
    // same JAR (e.g., two parallel SchemaMigrator instances during clustered startup).
    JarURLConnection connection = (JarURLConnection) root.openConnection();
    JarFile jarFile = connection.getJarFile();
    List<String> names = new ArrayList<>();
    Enumeration<JarEntry> entries = jarFile.entries();
    while (entries.hasMoreElements()) {
      JarEntry entry = entries.nextElement();
      String name = entry.getName();
      if (entry.isDirectory()
          || !name.startsWith(classpathPrefix + "/")
          || name.substring(classpathPrefix.length() + 1).contains("/")
          || !isMigrationResource(name)) {
        continue;
      }
      names.add(name);
    }
    return names;
  }

  private boolean isMigrationResource(String resourceName) {
    String fileName = resourceName.substring(resourceName.lastIndexOf('/') + 1);
    return SCRIPT_NAME.matcher(fileName).matches();
  }

  private MigrationScript readScript(String resourceName) throws IOException {
    String fileName = resourceName.substring(resourceName.lastIndexOf('/') + 1);
    Matcher matcher = SCRIPT_NAME.matcher(fileName);
    if (!matcher.matches()) {
      throw new SchemaMigrationException("Invalid Ratchet schema migration name: " + resourceName);
    }

    try (InputStream inputStream = classLoader.getResourceAsStream(resourceName)) {
      if (inputStream == null) {
        throw new IOException("Could not open Ratchet schema migration " + resourceName);
      }
      String sql = new String(inputStream.readAllBytes(), StandardCharsets.UTF_8);
      return new MigrationScript(
          matcher.group(1), matcher.group(2).replace('_', ' '), resourceName, sha256(sql), sql);
    }
  }

  public record MigrationResult(List<MigrationScript> applied, List<MigrationScript> skipped) {

    public MigrationResult {
      applied = List.copyOf(applied);
      skipped = List.copyOf(skipped);
    }

    public int appliedCount() {
      return applied.size();
    }

    public int skippedCount() {
      return skipped.size();
    }
  }

  /** Result of a read-only migration validation. */
  public record ValidationResult(List<MigrationScript> validated) {

    public ValidationResult {
      validated = List.copyOf(validated);
    }
  }

  public record MigrationScript(
      String version, String description, String resourceName, String checksum, String sql) {

    private int numericVersion() {
      return Integer.parseInt(version);
    }
  }
}
