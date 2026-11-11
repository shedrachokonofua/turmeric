CREATE TABLE IF NOT EXISTS t1.g (project_id String, `release` String, `groups` Map(String,String), uuid UUID, ts DateTime64(3,'UTC')) ENGINE=MergeTree ORDER BY project_id;
DROP USER IF EXISTS u4;
CREATE USER u4 SETTINGS readonly = 1;
GRANT SELECT(`project_id`, `uuid`, `ts`) ON t1.g TO u4;
