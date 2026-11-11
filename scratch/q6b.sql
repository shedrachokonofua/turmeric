SELECT 'restricted-view' AS t, count() AS n FROM t1.v_ev;
SELECT 'release-null' AS t, release, isNull(release) AS isnull FROM t1.v_ev LIMIT 1;
SELECT 'props' AS t, properties FROM t1.v_ev;
SELECT 'jsonextract-hidden' AS t, JSONExtractString(properties, 'email') AS email, JSONExtractKeys(properties) AS keys FROM t1.v_ev;
SELECT 'star-shape' AS t, * FROM t1.v_ev;
SELECT 'subquery-join' AS t, a.ts, b.person_properties FROM t1.v_ev a INNER JOIN t1.v_ev b ON a.uuid = b.uuid;
