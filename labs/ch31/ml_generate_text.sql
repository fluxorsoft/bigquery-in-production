-- Chapter 31: the older form, a remote model and ML.GENERATE_TEXT (still GA; AI.GENERATE_TEXT is its newer name).
CREATE OR REPLACE MODEL `{project}.{scratch}.ch31_gemini`
  REMOTE WITH CONNECTION `{connection}`
  OPTIONS (ENDPOINT = '{endpoint}');

SELECT feedback_id, text, ml_generate_text_llm_result AS reply, ml_generate_text_status AS status
FROM ML.GENERATE_TEXT(
  MODEL `{project}.{scratch}.ch31_gemini`,
  (SELECT feedback_id, text,
          CONCAT('Write a one-sentence, polite reply to this rider. Feedback: ', text) AS prompt
   FROM `{project}.{scratch}.ch31_feedback` WHERE rating <= 2 ORDER BY feedback_id LIMIT 5),
  STRUCT(0.2 AS temperature, 80 AS max_output_tokens, TRUE AS flatten_json_output))
ORDER BY feedback_id;
