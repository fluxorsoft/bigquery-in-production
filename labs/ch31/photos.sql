-- Chapter 31: damage photos from the raw bucket, read as ObjectRef values and asked about with AI.GENERATE.
SELECT
  uri,
  AI.GENERATE(
    ('This is a photo a rider took of a shared bike. Is the brake cable cut or missing? Is a tyre flat? ',
     'Is anything else damaged? Answer from the picture only.',
     OBJ.MAKE_REF(uri, '{connection}')),
    connection_id => '{connection}',
    endpoint => '{endpoint}',
    output_schema => 'brake_cable_cut BOOL, tyre_flat BOOL, other_damage STRING') AS ai
FROM UNNEST({uris}) AS uri
ORDER BY uri;
