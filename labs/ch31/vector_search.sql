-- Chapter 31: find the complaints closest in meaning to a question (AI.EMBED for the question, VECTOR_SEARCH).
SELECT base.feedback_id, base.rating, base.text, ROUND(distance, 4) AS distance
FROM VECTOR_SEARCH(
  TABLE `{project}.{scratch}.ch31_feedback_emb`, 'embedding',
  (SELECT AI.EMBED('{question}', endpoint => '{embed_endpoint}', connection_id => '{connection}',
                   task_type => 'RETRIEVAL_QUERY').result AS embedding),
  top_k => 5, distance_type => 'COSINE')
ORDER BY distance;
