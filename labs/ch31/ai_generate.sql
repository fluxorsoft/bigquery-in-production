-- Chapter 31: AI.GENERATE with an output schema: one structured answer per feedback row.
CREATE OR REPLACE TABLE `{project}.{scratch}.ch31_feedback_ai` AS
SELECT
  feedback_id, rating, text,
  AI.GENERATE(
    CONCAT('You read feedback from riders of a city bike share. ',
           'Give the topic (one of: brakes, chain, battery or motor, tyres, dock, app, payment, praise, other), ',
           'the sentiment (positive, neutral or negative), and the vehicle id if the text names one. Feedback: ',
           text),
    connection_id => '{connection}',
    endpoint => '{endpoint}',
    output_schema => 'topic STRING, sentiment STRING, vehicle_id INT64') AS ai
FROM `{project}.{scratch}.ch31_feedback`;
