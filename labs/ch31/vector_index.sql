-- Chapter 31: a vector index on 300 rows. BigQuery accepts the statement; whether it builds is the lesson.
CREATE OR REPLACE VECTOR INDEX ch31_feedback_idx
ON `{project}.{scratch}.ch31_feedback_emb`(embedding)
OPTIONS (index_type = 'IVF', distance_type = 'COSINE');
