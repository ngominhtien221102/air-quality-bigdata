\set ON_ERROR_STOP on
BEGIN;
SET LOCAL TIME ZONE 'UTC';
LOCK TABLE public.station_baseline IN SHARE ROW EXCLUSIVE MODE;
CREATE TEMP TABLE scope_stage (
    first_day date NOT NULL, end_exclusive date NOT NULL CHECK (end_exclusive > first_day),
    prior_start date, prior_end date
) ON COMMIT DROP;
\copy scope_stage FROM 'scope.csv' WITH (FORMAT csv)
CREATE TEMP TABLE baseline_stage (
    LIKE public.station_baseline INCLUDING CONSTRAINTS INCLUDING INDEXES,
    CHECK (sample_count > 0 AND std_pm25 >= 0 AND updated_at IS NOT NULL)
) ON COMMIT DROP;
\copy baseline_stage (station_id,hour_of_day,mean_pm25,std_pm25,p95_pm25,sample_count,updated_at) FROM 'baseline.csv' WITH (FORMAT csv, HEADER true)
CREATE TEMP TABLE prior_stage (LIKE baseline_stage INCLUDING ALL) ON COMMIT DROP;
\copy prior_stage (station_id,hour_of_day,mean_pm25,std_pm25,p95_pm25,sample_count,updated_at) FROM 'previous.csv' WITH (FORMAT csv, HEADER true)
DO $$
BEGIN
    IF (SELECT count(*) FROM scope_stage) <> 1 OR NOT EXISTS (SELECT FROM baseline_stage)
       OR (EXISTS (SELECT FROM public.station_baseline)
           AND NOT EXISTS (SELECT FROM scope_stage WHERE first_day <= prior_start
                           AND prior_start < prior_end AND prior_end <= end_exclusive))
       OR EXISTS (SELECT FROM public.station_baseline a FULL JOIN prior_stage p
                  USING (station_id, hour_of_day)
                  WHERE a.station_id IS NULL OR p.station_id IS NULL OR
                    (a.mean_pm25,a.std_pm25,a.p95_pm25,a.sample_count,a.updated_at)
                    IS DISTINCT FROM (p.mean_pm25,p.std_pm25,p.p95_pm25,p.sample_count,p.updated_at))
       OR EXISTS (SELECT FROM public.station_baseline a LEFT JOIN baseline_stage b
                  USING (station_id, hour_of_day)
                  WHERE b.station_id IS NULL OR b.sample_count < a.sample_count
                     OR b.updated_at < a.updated_at
                     OR (b.updated_at = a.updated_at AND
                         (b.mean_pm25,b.std_pm25,b.p95_pm25,b.sample_count) IS DISTINCT FROM
                         (a.mean_pm25,a.std_pm25,a.p95_pm25,a.sample_count))) THEN
        RAISE EXCEPTION 'Missing, stale or reduced baseline coverage';
    END IF;
END $$;
INSERT INTO public.station_baseline AS current_row
    (station_id, hour_of_day, mean_pm25, std_pm25, p95_pm25, sample_count, updated_at)
SELECT station_id, hour_of_day, mean_pm25, std_pm25, p95_pm25, sample_count, updated_at
FROM baseline_stage
ORDER BY station_id, hour_of_day
ON CONFLICT (station_id, hour_of_day) DO UPDATE SET
    mean_pm25 = EXCLUDED.mean_pm25,
    std_pm25 = EXCLUDED.std_pm25,
    p95_pm25 = EXCLUDED.p95_pm25,
    sample_count = EXCLUDED.sample_count,
    updated_at = EXCLUDED.updated_at
WHERE current_row.updated_at IS NULL OR EXCLUDED.updated_at > current_row.updated_at;
COMMIT;
