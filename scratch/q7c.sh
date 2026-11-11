echo '--- R1: policy dictGet without user grant; set person_key=d1 (alice) on the surviving row already; expect 1'
clickhouse client --user u2 --query "SELECT count() AS n FROM t1.v_ev"
echo '--- now make the only visible-env row belong to bob (d2): expect 0'
clickhouse client --query "ALTER TABLE t1.ev UPDATE person_key = 'd2' WHERE ts = toDateTime64('2026-01-01 00:00:00', 3, 'UTC')"
sleep 1
clickhouse client --query "SYSTEM RELOAD DICTIONARY t1.d_ident2" 2>/dev/null || true
clickhouse client --user u2 --query "SELECT count() AS n FROM t1.v_ev"
echo '--- R6: shared quota without key'
clickhouse client --query "CREATE QUOTA IF NOT EXISTS shared_q FOR INTERVAL 3600 SECOND MAX query_selects = 2"
clickhouse client --query "CREATE USER IF NOT EXISTS u3 SETTINGS readonly = 1"
clickhouse client --query "ALTER QUOTA shared_q TO u2, u3"
clickhouse client --user u2 --query "SELECT 1" >/dev/null && echo q1-ok
clickhouse client --user u3 --query "SELECT 1" >/dev/null && echo q2-ok
clickhouse client --user u3 --query "SELECT 1" >/dev/null && echo q3-ok || echo q3-QUOTA
clickhouse client --user u2 --query "SELECT 1" >/dev/null && echo q4-ok || echo q4-QUOTA
echo '--- R5: system.columns default_kind'
clickhouse client --query "SELECT name, default_kind, default_expression FROM system.columns WHERE database = 't1' AND table = 'ev' AND default_kind = 'MATERIALIZED'"
