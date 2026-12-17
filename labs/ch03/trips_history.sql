-- Northlight's trip history: London's real cycle hire data, copied once from the public dataset.
-- Partitioned by the day a trip started and clustered by its start station, so that "these days, these docks"
-- reads only what it needs. The public table is neither partitioned nor clustered.
CREATE TABLE `{project}.{core}.trips_history`
PARTITION BY DATE(start_date)
CLUSTER BY start_station_id
OPTIONS (
  description = 'London cycle hire trips 2015-2023, copied from bigquery-public-data.london_bicycles.cycle_hire. Contains Transport for London cycle hire data. Powered by TfL Open Data.',
  labels = [('book', 'bigquery-in-production'), ('app', 'northlight'), ('source', 'london-cycle-hire')]
)
AS SELECT * FROM `bigquery-public-data.london_bicycles.cycle_hire`;
