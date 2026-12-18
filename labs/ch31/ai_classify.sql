-- Chapter 31: AI.CLASSIFY into fixed categories, compared with AI.GENERATE's free answer for the same rows.
CREATE OR REPLACE TABLE `{project}.{scratch}.ch31_feedback_class` AS
SELECT feedback_id, text,
  AI.CLASSIFY(text, ['brakes', 'chain', 'battery or motor', 'tyres', 'dock', 'app', 'payment', 'praise', 'other'],
              connection_id => '{connection}', endpoint => '{endpoint}') AS topic
FROM `{project}.{scratch}.ch31_feedback`;
