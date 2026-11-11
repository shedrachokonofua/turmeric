echo '--- direct raw properties (expect DENIED):'
clickhouse client --user u2 --query "SELECT properties FROM t1.ev" && echo LEAK || echo DENIED
echo '--- direct release (expect DENIED):'
clickhouse client --user u2 --query "SELECT release FROM t1.ev" && echo LEAK || echo DENIED
echo '--- star on base (expect DENIED):'
clickhouse client --user u2 --query "SELECT * FROM t1.ev" && echo LEAK || echo DENIED
echo '--- base visible cols (expect 1 row p1 prod):'
clickhouse client --user u2 --query "SELECT project_id, ts, s_props FROM t1.ev"
echo '--- lease guard wrapper:'
clickhouse client --user u2 --query "WITH (SELECT throwIf(toUnixTimestamp64Milli(now64(3)) > 4102444800000, 'lease expired')) AS lease_guard SELECT count() AS n FROM (SELECT uuid FROM t1.v_ev) WHERE lease_guard = 0"
echo '--- lease guard expired:'
clickhouse client --user u2 --query "WITH (SELECT throwIf(toUnixTimestamp64Milli(now64(3)) > 0, 'lease expired')) AS lease_guard SELECT count() AS n FROM (SELECT uuid FROM t1.v_ev) WHERE lease_guard = 0" || echo REFUSED
