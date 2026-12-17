-- Northlight's docks are London's cycle hire stations: a plain copy (800 rows).
CREATE TABLE `{project}.{core}.stations`
OPTIONS (
  description = 'London cycle hire stations, copied from bigquery-public-data.london_bicycles.cycle_stations. Powered by TfL Open Data.',
  labels = [('book', 'bigquery-in-production'), ('app', 'northlight'), ('source', 'london-cycle-hire')]
)
AS SELECT * FROM `bigquery-public-data.london_bicycles.cycle_stations`;
