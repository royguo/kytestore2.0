-- Run with one MySQL 8.4 connection and a selected scratch database.
-- All fixture tables are session-local. EXPLAIN ANALYZE executes each read.
SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED;
SELECT VERSION(), @@session.transaction_isolation, @@innodb_page_size;
CREATE TEMPORARY TABLE probe_numbers (n INT UNSIGNED PRIMARY KEY) ENGINE=InnoDB;
SET SESSION cte_max_recursion_depth=65537;
INSERT INTO probe_numbers
WITH RECURSIVE seq(n) AS (SELECT 0 UNION ALL SELECT n + 1 FROM seq WHERE n < 65535)
SELECT n FROM seq;

-- One cluster namespace per database. The unique secondary index contains blob_seq.
CREATE TEMPORARY TABLE probe_blobs (
  blob_seq BIGINT UNSIGNED PRIMARY KEY, blob_name VARBINARY(255) NULL,
  tombstoned BOOLEAN NOT NULL DEFAULT FALSE,
  UNIQUE KEY by_name (blob_name),
  CHECK ((tombstoned = TRUE AND blob_name IS NULL) OR
         (tombstoned = FALSE AND blob_name IS NOT NULL AND OCTET_LENGTH(blob_name) > 0 AND LOCATE(X'00', blob_name) = 0))
) ENGINE=InnoDB;
INSERT INTO probe_blobs(blob_seq,blob_name) SELECT n+1, CONCAT('logs/', n) FROM probe_numbers;
ANALYZE TABLE probe_blobs;
EXPLAIN FORMAT=TRADITIONAL SELECT blob_seq FROM probe_blobs WHERE blob_name = _binary'logs/4242';
SELECT blob_seq FROM probe_blobs WHERE blob_name = _binary'logs/4242';

CREATE TEMPORARY TABLE probe_chunks (
  chunk_id BIGINT UNSIGNED PRIMARY KEY, blob_seq BIGINT UNSIGNED NOT NULL,
  writer_epoch BIGINT UNSIGNED NOT NULL, planned_start BIGINT UNSIGNED NOT NULL,
  published_start BIGINT UNSIGNED NULL,
  UNIQUE KEY published (blob_seq, published_start),
  UNIQUE KEY plan (blob_seq, writer_epoch, planned_start)
) ENGINE=InnoDB;
INSERT INTO probe_chunks
SELECT n+1, (n DIV 256)+1, 1, (MOD(n,256) DIV 2)*201326592 + MOD(n,2)*134217728,
       IF(MOD(n,256)=255, NULL, (MOD(n,256) DIV 2)*201326592 + MOD(n,2)*134217728)
FROM probe_numbers;

CREATE TEMPORARY TABLE probe_slots (slot TINYINT UNSIGNED PRIMARY KEY) ENGINE=InnoDB;
INSERT INTO probe_slots VALUES (0),(1),(2);
CREATE TEMPORARY TABLE probe_replicas (
  chunk_id BIGINT UNSIGNED NOT NULL, slot TINYINT UNSIGNED NOT NULL, disk_id BINARY(16) NOT NULL,
  PRIMARY KEY (chunk_id,slot), UNIQUE KEY by_disk (disk_id,chunk_id)
) ENGINE=InnoDB;
INSERT INTO probe_replicas
SELECT n+1, slot, UNHEX(LPAD(HEX(MOD(n+slot,256)),32,'0'))
FROM probe_numbers CROSS JOIN probe_slots;

CREATE TEMPORARY TABLE probe_batches (
  blob_seq BIGINT UNSIGNED NOT NULL, writer_epoch BIGINT UNSIGNED NOT NULL,
  first_sn BIGINT UNSIGNED NOT NULL, call_count SMALLINT UNSIGNED NOT NULL,
  expires_at DATETIME(6) NOT NULL, receipts VARBINARY(1024) NOT NULL,
  PRIMARY KEY (blob_seq,writer_epoch,first_sn), KEY expiry (expires_at)
) ENGINE=InnoDB;
INSERT INTO probe_batches
SELECT (n DIV 256)+1, 1, MOD(n,256)*32+1, 32,
       TIMESTAMPADD(SECOND,n,'2026-01-01 00:00:00'), REPEAT('x',640)
FROM probe_numbers;

CREATE TEMPORARY TABLE probe_trim (
  chunk_id BIGINT UNSIGNED NOT NULL, first_page INT UNSIGNED NOT NULL, end_page INT UNSIGNED NOT NULL,
  PRIMARY KEY (chunk_id,first_page)
) ENGINE=InnoDB;
INSERT INTO probe_trim SELECT n+1,slot*16,slot*16+8 FROM probe_numbers CROSS JOIN probe_slots;

CREATE TEMPORARY TABLE probe_work (
  task_id BIGINT UNSIGNED PRIMARY KEY, available_at DATETIME(6) NOT NULL,
  KEY due (available_at,task_id)
) ENGINE=InnoDB;
INSERT INTO probe_work SELECT n+1, TIMESTAMPADD(SECOND,MOD(n,128),'2026-01-01 00:00:00') FROM probe_numbers;
ANALYZE TABLE probe_chunks,probe_replicas,probe_batches,probe_trim,probe_work;

-- Interior offset in a short-segment Blob, then the next page of segments.
EXPLAIN ANALYZE SELECT chunk_id,published_start FROM probe_chunks
 WHERE blob_seq=128 AND published_start <= 18119397480 ORDER BY published_start DESC LIMIT 1;
EXPLAIN ANALYZE SELECT chunk_id,published_start FROM probe_chunks
 WHERE blob_seq=128 AND published_start > 18119393280 ORDER BY published_start LIMIT 16;
-- Replica inventory for one disk after the last acknowledged Chunk.
EXPLAIN ANALYZE SELECT chunk_id,slot FROM probe_replicas
 WHERE disk_id=UNHEX(LPAD('20',32,'0')) AND chunk_id>20000 ORDER BY chunk_id LIMIT 16;
-- The reader checks that SN 4099 is within the returned batch.
EXPLAIN ANALYZE SELECT first_sn,call_count,receipts FROM probe_batches
 WHERE blob_seq=128 AND writer_epoch=1 AND first_sn<=4099 ORDER BY first_sn DESC LIMIT 1;
EXPLAIN ANALYZE SELECT blob_seq,writer_epoch,first_sn FROM probe_batches
 WHERE expires_at<'2026-01-01 01:00:00' ORDER BY expires_at,blob_seq,writer_epoch,first_sn LIMIT 16;
EXPLAIN ANALYZE SELECT first_page,end_page FROM probe_trim WHERE chunk_id=2024 ORDER BY first_page LIMIT 1025;
START TRANSACTION;
EXPLAIN ANALYZE SELECT task_id FROM probe_work WHERE available_at<='2026-01-01 00:01:00'
 ORDER BY available_at,task_id LIMIT 16 FOR UPDATE SKIP LOCKED;
ROLLBACK;

-- Frozen Blob API. Several byte-exact names can bind the same object.
CREATE TEMPORARY TABLE probe_names (
  blob_name VARBINARY(255) PRIMARY KEY, blob_seq BIGINT UNSIGNED NOT NULL,
  INDEX by_blob (blob_seq,blob_name)
) ENGINE=InnoDB;
INSERT INTO probe_names
SELECT CONCAT('logs/', (n DIV 256)+1, '/', LPAD(MOD(n,256),3,'0')), (n DIV 256)+1
FROM probe_numbers;
ANALYZE TABLE probe_names;
EXPLAIN ANALYZE SELECT blob_seq FROM probe_names WHERE blob_name=_binary'logs/128/063';
EXPLAIN ANALYZE SELECT blob_name FROM probe_names
 WHERE blob_seq=128 AND blob_name>_binary'logs/128/063' ORDER BY blob_name LIMIT 17;
-- A 16-name page takes one extra entry to detect a continuation.
SELECT MIN(blob_name),MAX(blob_name),COUNT(*) FROM
 (SELECT blob_name FROM probe_names WHERE blob_seq=128 AND blob_name>_binary'logs/128/063'
  ORDER BY blob_name LIMIT 17) AS page;

-- Locate both the target and the preceding mapped segment above the retained start.
SET @retained_start = 88 * 201326592, @before_offset = 90 * 201326592 + 4096;
EXPLAIN ANALYZE SELECT chunk_id,published_start FROM probe_chunks
 WHERE blob_seq=128 AND published_start BETWEEN @retained_start AND @before_offset
 ORDER BY published_start DESC LIMIT 2;
SELECT chunk_id,published_start FROM probe_chunks
 WHERE blob_seq=128 AND published_start BETWEEN @retained_start AND @before_offset
 ORDER BY published_start DESC LIMIT 2;
