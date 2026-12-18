-- Fails on purpose in the lab: members ride classic bikes free for the first 30 minutes, so this rule is wrong.
-- Severity warn, so a wrong rule warns and the run goes on (Dataform: a standalone assertion that fails)
{{ config(severity='warn') }}
SELECT rental_id, vehicle_type, is_member, price_pence
FROM {{ ref('stg_trips') }}
WHERE price_pence = 0
