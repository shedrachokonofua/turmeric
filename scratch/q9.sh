clickhouse client --query "DROP ROW POLICY IF EXISTS pol_u2 ON t1.ev"
clickhouse client --query "CREATE ROW POLICY pol_u2 ON t1.ev FOR SELECT USING project_id = 'p1' TO u2"
clickhouse client --query "DROP QUOTA IF EXISTS shared_q2"
clickhouse client --query "CREATE QUOTA shared_q2 FOR INTERVAL 3600 SECOND MAX query_selects = 2"
clickhouse client --query "ALTER QUOTA shared_q2 TO u2, u3"
clickhouse client --query "GRANT SELECT ON t1.v_ev TO u3"
clickhouse client --query "GRANT SELECT(project_id, uuid, ts, s_props, person_properties) ON t1.ev TO u3"
clickhouse client --query "CREATE ROW POLICY IF NOT EXISTS pol_u3 ON t1.ev FOR SELECT USING project_id = 'p1' TO u3"
clickhouse client --query "SYSTEM RELOAD DICTIONARY t1.d_ident2"
echo '--- u2 (1):'
clickhouse client --user u2 --query "SELECT count() AS n FROM t1.v_ev" || echo Q1-QUOTA
echo '--- u3 (2):'
clickhouse client --user u3 --query "SELECT count() AS n FROM t1.v_ev" || echo Q2-QUOTA
echo '--- u2 (3):'
clickhouse client --user u2 --query "SELECT count() AS n FROM t1.v_ev" || echo Q3-QUOTA
echo '--- quota usage:'
clickhouse client --query "SELECT * FROM system.quota_usage FORMAT TSVWithNames" 2>&1 | head -8
