-- M2.0: READ-ONLY examples; run individual statements, not a benchmark driver.
-- M2.0: примеры ТОЛЬКО ДЛЯ ЧТЕНИЯ; выполняйте отдельные запросы.
-- Historical measurements are in docs/performance/clickhouse-optimization*.md.
-- Исторические результаты — в docs/performance/clickhouse-optimization*.md.

-- Q1: Inspect keys/partitions, not table records. / Ключи и партиции таблиц.
SELECT version() AS clickhouse_version;

SELECT name, engine, partition_key, sorting_key, primary_key
FROM system.tables
WHERE database = 'mobility_dbt'
    AND name IN (
        'fct_yellow_taxi_trips', 'agg_yellow_taxi_daily',
        'agg_yellow_taxi_zone', 'm20_silver_may_experiment'
    )
ORDER BY name;

SELECT table, `partition`, count() AS active_parts, sum(`rows`) AS stored_rows,
    sum(marks) AS stored_marks, sum(bytes_on_disk) AS total_bytes_on_disk
FROM system.parts
WHERE active AND database = 'mobility_dbt'
    AND table IN ('fct_yellow_taxi_trips', 'm20_silver_may_experiment')
GROUP BY table, `partition`
ORDER BY table, `partition`;
-- Stored marks may include a final empty mark. / Возможна конечная пустая отметка.

-- Q2: Equivalent May Silver/Gold business totals. / Сопоставимые итоги за май.
SELECT count() AS business_trips, sum(total_amount) AS trip_amount_usd
FROM mobility_dbt.fct_yellow_taxi_trips
WHERE source_month = toDate('2024-05-01')
    AND NOT (
        is_invalid_duration OR is_zero_distance OR is_extreme_distance
        OR is_suspicious_speed OR is_negative_fare OR is_negative_total
        OR is_pickup_outside_source_month
    )
SETTINGS use_query_cache = 0;

SELECT sum(trip_count) AS business_trips, sum(total_revenue) AS trip_amount_usd
FROM mobility_dbt.agg_yellow_taxi_daily
WHERE source_month = toDate('2024-05-01')
SETTINGS use_query_cache = 0;

-- Q3: Equivalent full-year totals. / Сопоставимые итоги полного года.
SELECT count() AS business_trips, sum(total_amount) AS trip_amount_usd
FROM mobility_dbt.fct_yellow_taxi_trips
WHERE source_month >= toDate('2024-01-01') AND source_month < toDate('2025-01-01')
    AND NOT (
        is_invalid_duration OR is_zero_distance OR is_extreme_distance
        OR is_suspicious_speed OR is_negative_fare OR is_negative_total
        OR is_pickup_outside_source_month
    )
SETTINGS use_query_cache = 0;

SELECT sum(trip_count) AS business_trips, sum(total_revenue) AS trip_amount_usd
FROM mobility_dbt.agg_yellow_taxi_daily
WHERE source_month >= toDate('2024-01-01') AND source_month < toDate('2025-01-01')
SETTINGS use_query_cache = 0;

-- Q4: May JFK Silver/Gold pair. / JFK в мае: Silver и Gold.
SELECT count() AS business_trips, sum(total_amount) AS trip_amount_usd
FROM mobility_dbt.fct_yellow_taxi_trips
WHERE source_month = toDate('2024-05-01') AND PULocationID = 132
    AND NOT (
        is_invalid_duration OR is_zero_distance OR is_extreme_distance
        OR is_suspicious_speed OR is_negative_fare OR is_negative_total
        OR is_pickup_outside_source_month
    )
SETTINGS use_query_cache = 0;

SELECT sum(trip_count) AS business_trips, sum(total_revenue) AS trip_amount_usd
FROM mobility_dbt.agg_yellow_taxi_zone
WHERE source_month = toDate('2024-05-01') AND pickup_location_id = 132
SETTINGS use_query_cache = 0;

-- Q5: All JFK trips, before business exclusions. / Все поездки JFK, до исключений.
SELECT count() AS silver_rows, countIf(PULocationID = 132) AS all_jfk_trips,
    round(100.0 * all_jfk_trips / silver_rows, 2) AS jfk_share_pct,
    uniqExact(PULocationID) AS distinct_pickup_zones
FROM mobility_dbt.fct_yellow_taxi_trips
WHERE source_month = toDate('2024-05-01');

-- Q6: Actual mark boundaries, including adaptive granularity; no /8192 estimate.
-- Q6: Реальные границы гранул, включая адаптивные; без приближения через /8192.
-- Idle table required: concurrent merges can change part names and offsets.
-- Нужна стабильная таблица: слияния могут менять имена частей и смещения.
WITH granules AS (
    SELECT part_name, mark_number,
        sum(rows_in_granule) OVER (
            PARTITION BY part_name ORDER BY mark_number
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ) - rows_in_granule AS start_offset
    FROM mergeTreeIndex('mobility_dbt', 'fct_yellow_taxi_trips')
    WHERE rows_in_granule > 0
)
SELECT count() AS granules_investigated,
    countIf(has_jfk) AS granules_with_jfk,
    round(100.0 * granules_with_jfk / granules_investigated, 2) AS coverage_pct
FROM (
    SELECT trips.part_name, marks.mark_number,
        max(trips.PULocationID = 132) AS has_jfk
    FROM (
        SELECT _part AS part_name, _part_offset AS row_offset, PULocationID
        FROM mobility_dbt.fct_yellow_taxi_trips
        WHERE source_month = toDate('2024-05-01')
    ) AS trips
    ASOF INNER JOIN (
        SELECT part_name, mark_number, start_offset
        FROM granules ORDER BY part_name, start_offset
    ) AS marks
        ON trips.part_name = marks.part_name AND trips.row_offset >= marks.start_offset
    GROUP BY trips.part_name, marks.mark_number
) AS coverage
SETTINGS optimize_use_projections = 0;

-- Q7: Plan only; no query execution. / Только план, без выполнения агрегации.
-- Before/after materialization: compare this same plan. / Сравните до/после.
EXPLAIN indexes = 1
SELECT count() AS business_trips, sum(total_amount) AS trip_amount_usd
FROM mobility_dbt.m20_silver_may_experiment
WHERE source_month = toDate('2024-05-01') AND PULocationID = 132
    AND NOT (
        is_invalid_duration OR is_zero_distance OR is_extreme_distance
        OR is_suspicious_speed OR is_negative_fare OR is_negative_total
        OR is_pickup_outside_source_month
    )
SETTINGS optimize_use_projections = 1, use_query_condition_cache = 0,
    use_skip_indexes_on_data_read = 0;

-- Q8: Run three times BEFORE projection creation, with suffixes -1/-2/-3.
-- Q8: Выполнить три раза ДО создания проекции, с суффиксами -1/-2/-3.
-- Use a fresh session prefix for each experiment. / Для опыта нужен новый префикс.
SELECT count() AS business_trips, sum(total_amount) AS trip_amount_usd
FROM mobility_dbt.m20_silver_may_experiment
WHERE source_month = toDate('2024-05-01') AND PULocationID = 132
    AND NOT (
        is_invalid_duration OR is_zero_distance OR is_extreme_distance
        OR is_suspicious_speed OR is_negative_fare OR is_negative_total
        OR is_pickup_outside_source_month
    )
SETTINGS use_query_cache = 0, optimize_use_projections = 1,
    log_comment = 'm20-jfk-before-1';

-- Q9: Same SQL AFTER materialization; only the measurement label changes.
-- Q9: Тот же SQL ПОСЛЕ материализации; меняется только метка измерения.
SELECT count() AS business_trips, sum(total_amount) AS trip_amount_usd
FROM mobility_dbt.m20_silver_may_experiment
WHERE source_month = toDate('2024-05-01') AND PULocationID = 132
    AND NOT (
        is_invalid_duration OR is_zero_distance OR is_extreme_distance
        OR is_suspicious_speed OR is_negative_fare OR is_negative_total
        OR is_pickup_outside_source_month
    )
SETTINGS use_query_cache = 0, optimize_use_projections = 1,
    log_comment = 'm20-jfk-after-1';

-- Q10: Existing log only; allow its normal asynchronous flush, do not flush it.
-- Q10: Чтение существующего журнала после обычного сброса буфера, без SYSTEM FLUSH.
-- Inspect six QueryFinish rows first; exceptions/missing runs invalidate medians.
-- Сначала проверьте шесть QueryFinish; ошибки/пропуски делают медианы непригодными.
SELECT event_time, query_id, log_comment, query_duration_ms, read_rows,
    read_bytes, memory_usage, ProfileEvents['SelectedMarks'] AS selected_marks,
    projections
FROM system.query_log
WHERE type = 'QueryFinish' AND is_initial_query
    AND match(log_comment, '^m20-jfk-(before|after)-[123]$')
    AND event_date >= today() - 1
ORDER BY event_time, query_id;

SELECT replaceRegexpOne(log_comment, '-[123]$', '') AS phase,
    count() AS executions, uniqExact(log_comment) AS distinct_run_labels,
    medianExact(query_duration_ms) AS median_ms,
    medianExact(read_rows) AS median_rows_read,
    medianExact(read_bytes) / 1048576.0 AS median_read_mib,
    medianExact(memory_usage) / 1048576.0 AS median_peak_memory_mib,
    medianExact(ProfileEvents['SelectedMarks']) AS median_selected_marks
FROM system.query_log
WHERE type = 'QueryFinish' AND is_initial_query
    AND match(log_comment, '^m20-jfk-(before|after)-[123]$')
    AND event_date >= today() - 1
GROUP BY phase ORDER BY phase;

-- Q11: Storage: parent bytes already include projections; avoid double counting.
-- Q11: Размер родительских частей включает проекции; не складывайте его повторно.
SELECT name, sum(bytes_on_disk) AS projection_bytes
FROM system.projection_parts
WHERE active AND database = 'mobility_dbt' AND table = 'm20_silver_may_experiment'
GROUP BY name ORDER BY name;

SELECT parent.total_bytes - projections.projection_bytes AS base_bytes,
    projections.projection_bytes, parent.total_bytes,
    round(100.0 * projections.projection_bytes / nullIf(base_bytes, 0), 2)
        AS projection_overhead_pct
FROM (
    SELECT sum(bytes_on_disk) AS total_bytes
    FROM system.parts
    WHERE active AND database = 'mobility_dbt' AND table = 'm20_silver_may_experiment'
) AS parent
CROSS JOIN (
    SELECT sum(bytes_on_disk) AS projection_bytes
    FROM system.projection_parts
    WHERE active AND database = 'mobility_dbt' AND table = 'm20_silver_may_experiment'
) AS projections;

-- Q12: Production reference versus optimized isolated copy, at cent precision.
-- Q12: Рабочий источник против оптимизированной копии, с точностью до цента.
WITH original AS (
    SELECT count() AS business_trips, sum(total_amount) AS trip_amount_usd
    FROM mobility_dbt.fct_yellow_taxi_trips
    WHERE source_month = toDate('2024-05-01') AND PULocationID = 132
        AND NOT (
            is_invalid_duration OR is_zero_distance OR is_extreme_distance
            OR is_suspicious_speed OR is_negative_fare OR is_negative_total
            OR is_pickup_outside_source_month
        )
), optimized AS (
    SELECT count() AS business_trips, sum(total_amount) AS trip_amount_usd
    FROM mobility_dbt.m20_silver_may_experiment
    WHERE source_month = toDate('2024-05-01') AND PULocationID = 132
        AND NOT (
            is_invalid_duration OR is_zero_distance OR is_extreme_distance
            OR is_suspicious_speed OR is_negative_fare OR is_negative_total
            OR is_pickup_outside_source_month
        )
)
SELECT o.business_trips AS original_trips, p.business_trips AS optimized_trips,
    round(o.trip_amount_usd, 2) AS original_amount_usd,
    round(p.trip_amount_usd, 2) AS optimized_amount_usd,
    if(o.business_trips = p.business_trips AND p.business_trips = 157805,
        'PASS', 'FAIL') AS trip_count_check,
    if(abs(o.trip_amount_usd - p.trip_amount_usd) < 0.01
        AND round(o.trip_amount_usd, 2) = 13105197.18
        AND round(p.trip_amount_usd, 2) = 13105197.18,
        'PASS', 'FAIL') AS amount_check
FROM original AS o CROSS JOIN optimized AS p
SETTINGS optimize_use_projections = 1, use_query_cache = 0;
