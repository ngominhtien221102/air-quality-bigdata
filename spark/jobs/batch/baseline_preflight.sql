\set ON_ERROR_STOP on
BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
SET LOCAL TIME ZONE 'UTC';
SELECT json_build_object(
  'columns', (SELECT json_object_agg(column_name,
                       CASE WHEN data_type='character varying'
                            THEN data_type || '(' || coalesce(character_maximum_length::text,'') || ')'
                            ELSE data_type END)
              FROM information_schema.columns
              WHERE table_schema='public' AND table_name='station_baseline'),
  'primary_key', (SELECT array_agg(a.attname ORDER BY k.pos)
                  FROM pg_constraint c
                  CROSS JOIN LATERAL unnest(c.conkey) WITH ORDINALITY k(num,pos)
                  JOIN pg_attribute a ON a.attrelid=c.conrelid AND a.attnum=k.num
                  WHERE c.conrelid=to_regclass('public.station_baseline') AND c.contype='p'));
SELECT to_regclass('public.station_baseline') IS NOT NULL AS present \gset
\if :present
SELECT json_build_object('row_count',count(*),'rows',coalesce(json_agg(json_build_array(
    r->>'station_id',r->>'hour_of_day',r->>'sample_count',r->>'updated_at')), '[]'::json))
FROM (SELECT to_jsonb(b) r FROM public.station_baseline b) AS baseline;
\endif
ROLLBACK;
