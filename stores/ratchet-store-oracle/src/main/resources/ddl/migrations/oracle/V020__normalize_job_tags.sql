-- ratchet:normalize-job-tags-v1
-- Java data migration. The bundled SchemaMigrator executes JobTagMigration.migrate(connection).
-- External migration tools must invoke that method inside a transaction with Ratchet writers stopped.
-- Java trim() and Locale.ROOT lowercase are required for identical Unicode tag routing on all stores.
BEGIN
    RAISE_APPLICATION_ERROR(-20020, 'Run JobTagMigration.migrate(connection) in a transaction using the Ratchet 0.6.0 store-core JAR');
END;
