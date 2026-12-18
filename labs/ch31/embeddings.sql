-- Chapter 31: embeddings for every feedback row through a remote embedding model (ML.GENERATE_EMBEDDING).
CREATE OR REPLACE MODEL `{project}.{scratch}.ch31_embedder`
  REMOTE WITH CONNECTION `{connection}`
  OPTIONS (ENDPOINT = '{embed_endpoint}');

CREATE OR REPLACE TABLE `{project}.{scratch}.ch31_feedback_emb` AS
SELECT feedback_id, rating, content AS text, ml_generate_embedding_result AS embedding,
       ml_generate_embedding_status AS status
FROM ML.GENERATE_EMBEDDING(
  MODEL `{project}.{scratch}.ch31_embedder`,
  (SELECT feedback_id, rating, text AS content FROM `{project}.{scratch}.ch31_feedback`),
  STRUCT(TRUE AS flatten_json_output, 'RETRIEVAL_DOCUMENT' AS task_type));
