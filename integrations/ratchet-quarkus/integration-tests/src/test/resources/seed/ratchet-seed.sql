CREATE TABLE IF NOT EXISTS seed_audit (id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, origin varchar(32) NOT NULL);
INSERT INTO seed_audit (origin) VALUES ('named-ratchet');
