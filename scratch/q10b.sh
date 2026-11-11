echo '--- backticked column grant accepted?'
clickhouse client --query "GRANT SELECT(\`project_id\`, \`release\`, \`groups\`) ON t1.g TO u4" && echo GRANT-OK
echo '--- view with typed nulls:'
clickhouse client --query "CREATE OR REPLACE VIEW t1.vg AS SELECT project_id, CAST(NULL AS Nullable(String)) AS rel_null, NULL AS groups_null, uuid, CAST(NULL AS Nullable(DateTime64(3, 'UTC'))) AS ts_null FROM t1.g"
clickhouse client --query "CREATE TABLE t1.vg_cols (name String, type String) ENGINE=Memory" 2>/dev/null || true
clickhouse client --query "DESCRIBE t1.vg FORMAT TSVRaw"
echo '--- revoke system.* and explicit table:'
clickhouse client --query "REVOKE SELECT ON system.* FROM u4" && echo SYSREVOKE-OK
clickhouse client --query "GRANT SELECT ON t1.g TO u4" && clickhouse client --query "REVOKE SELECT ON t1.g FROM u4" && echo TABLEREVOKE-OK
echo '--- CREATE OR REPLACE DICTIONARY:'
clickhouse client --query "CREATE OR REPLACE DICTIONARY t1.dr (k String, v UInt8) PRIMARY KEY k SOURCE(CLICKHOUSE(QUERY 'SELECT toString(1) AS k, toUInt8(1) AS v')) LIFETIME(MIN 5 MAX 15) LAYOUT(COMPLEX_KEY_HASHED())" && echo DICT-OK
clickhouse client --query "SYSTEM RELOAD DICTIONARY t1.dr" && echo RELOAD-OK
echo '--- row_policies columns:'
clickhouse client --query "DESCRIBE TABLE system.row_policies FORMAT TSVRaw" | head -20
echo '--- quota show create:'
clickhouse client --query "SHOW CREATE QUOTA shared_q" 2>&1 | head -2
