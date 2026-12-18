-- Chapter 31: AI.IF as a filter, then AI.SCORE to rank what it kept.
CREATE OR REPLACE TABLE `{project}.{scratch}.ch31_safety` AS
SELECT feedback_id, text,
  AI.SCORE(('From 1 to 10, how urgently should a mechanic look at this vehicle? Feedback: ', text),
           connection_id => '{connection}', endpoint => '{endpoint}') AS urgency
FROM `{project}.{scratch}.ch31_feedback`
WHERE AI.IF(('The rider describes something that could make the vehicle unsafe to ride. Feedback: ', text),
            connection_id => '{connection}', endpoint => '{endpoint}');
