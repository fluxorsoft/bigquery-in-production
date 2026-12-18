// Northlight's source tables, declared once so every model can ref() them.
// The generated trips (chapter 5), the docks (London's stations, chapter 3), the zones and the vans' jobs.
declare({ schema: "northlight", name: "trips" });
declare({ schema: "northlight", name: "stations" });
declare({ schema: "northlight", name: "zones" });
declare({ schema: "northlight_landing", name: "rebalancing_jobs" });
