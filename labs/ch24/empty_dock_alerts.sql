-- Chapter 24: Northlight's empty-dock alert as a continuous query. Every new dock status row with at most one
-- bike left (and the dock in service) becomes a Pub/Sub message for the vans; the dock id also goes in an
-- attribute, so a subscriber can filter without reading the body.
EXPORT DATA
  OPTIONS (format = 'CLOUD_PUBSUB',
           uri = 'https://pubsub.googleapis.com/projects/{project}/topics/{topic}')
AS (
  SELECT
    TO_JSON_STRING(STRUCT(dock_id, ts, bikes_available, ebikes_available, empty_docks,
                          'about to run empty' AS alert)) AS message,
    JSON_OBJECT('dock_id', CAST(dock_id AS STRING), 'kind', 'empty-dock') AS _ATTRIBUTES
  FROM APPENDS(TABLE `{project}.{scratch}.{table}`, CURRENT_TIMESTAMP() - INTERVAL 1 MINUTE)
  WHERE status = 'in_service'
    AND bikes_available + ebikes_available <= 1
);
