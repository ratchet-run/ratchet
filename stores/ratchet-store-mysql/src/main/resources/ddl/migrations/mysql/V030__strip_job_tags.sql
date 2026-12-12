-- ratchet:normalize-job-tags-v2
-- Java data migration. The bundled SchemaMigrator executes JobTagMigration.migrateV2(connection).
-- External migration tools must invoke that method inside a transaction with Ratchet writers stopped.
-- Java strip() and Locale.ROOT lowercase are required for identical Unicode tag routing on all stores.
SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'Run JobTagMigration.migrateV2(connection) in a transaction using the Ratchet 0.7.0 store-core JAR';
