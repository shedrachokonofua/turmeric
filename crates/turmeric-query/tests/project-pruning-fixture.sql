-- Fixture version 1 for project_pruning.rs.
--
-- One active part: 20 contiguous project ranges in one month, 10,000 rows
-- each (200,000 rows) so every project spans more than one 8192-row granule.
-- Keep the project, row and timestamp values in sync with the test constants:
-- the layout assertion fails if the part rows or marks drift.
INSERT INTO turmeric.events
    (project_id, uuid, event, distinct_id, session_id, ts, client_ts, sent_at, received_at, properties, expire_at)
SELECT
    concat('prune-', leftPad(toString(intDiv(number, 10000)), 2, '0')),
    reinterpretAsUUID(toUInt128(number + 1)),
    'visit',
    concat('d', toString(number)),
    concat('s', leftPad(toString(intDiv(number, 10000)), 2, '0')),
    toDateTime64('2026-03-15 12:00:00', 3, 'UTC'),
    toDateTime64('2026-03-15 12:00:00', 3, 'UTC'),
    toDateTime64('2026-03-15 12:00:00', 3, 'UTC'),
    toDateTime64('2026-03-15 12:00:00', 3, 'UTC'),
    '{}',
    toDateTime('2099-01-01 00:00:00', 'UTC')
FROM numbers(200000);
