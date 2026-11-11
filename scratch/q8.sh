clickhouse client --query "DROP QUOTA IF EXISTS shared_q2"
clickhouse client --query "CREATE QUOTA shared_q2 FOR INTERVAL 3600 SECOND MAX query_selects = 2"
clickhouse client --query "ALTER QUOTA shared_q2 TO u2, u3"
echo '--- select from view as u2 (1):'
clickhouse client --user u2 --query "SELECT count() AS n FROM t1.v_ev" || echo Q1-QUOTA
echo '--- select from view as u3 (2; u3 has no view grant, expect ACCESS_DENIED not quota):'
clickhouse client --user u3 --query "SELECT count() AS n FROM t1.v_ev" 2>&1 | head -1
echo '--- check quota usage:'
clickhouse client --query "SELECT user_name, interval_seconds, query_selects FROM system.quota_usage FORMAT TSVWithNames"
