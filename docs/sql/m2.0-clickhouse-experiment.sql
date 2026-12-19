-- DOCUMENTATION ONLY. DDL/DATA WRITES: do not run this file as a batch.
-- ТОЛЬКО ДОКУМЕНТАЦИЯ. DDL/ЗАПИСЬ ДАННЫХ: не запускайте файл целиком.
-- Execute individual phases only after separate experimental-write approval.
-- Отдельные этапы выполняются только после согласования экспериментальных записей.
-- Never target production fct_yellow_taxi_trips. No writes were run for M2.0 docs.
-- Не изменять рабочую fct_yellow_taxi_trips. При подготовке отчёта записей не было.

-- W1: CREATES AND POPULATES an isolated table; original Silver is read only.
-- W1: СОЗДАЁТ И ЗАПОЛНЯЕТ отдельную таблицу; исходный Silver только читается.
-- No IF NOT EXISTS: a repeated execution fails instead of appending duplicates.
-- Без IF NOT EXISTS: повторный запуск завершится ошибкой, а не добавлением дублей.
-- If this name exists (as in the completed experiment), STOP and inspect it.
-- Если имя уже существует (как в завершённом опыте), ОСТАНОВИТЕСЬ и проверьте таблицу.
CREATE TABLE mobility_dbt.m20_silver_may_experiment
ENGINE = MergeTree()
PARTITION BY toYYYYMM(source_month)
ORDER BY (source_month, trip_row_id)
AS SELECT *
FROM mobility_dbt.fct_yellow_taxi_trips
WHERE source_month = toDate('2024-05-01');

-- READ ONLY: expect 3,723,833 rows, unique IDs, only May. STOP on any mismatch.
-- ТОЛЬКО ЧТЕНИЕ: 3 723 833 строки, уникальные ID, только май. Иначе ОСТАНОВИТЕСЬ.
SELECT count() AS copied_rows, uniqExact(trip_row_id) AS unique_trip_ids,
    min(source_month) AS first_month, max(source_month) AS last_month
FROM mobility_dbt.m20_silver_may_experiment;

-- PAUSE: record the baseline using Q7/Q8/Q10 from the read-only SQL file first.
-- ПАУЗА: сначала запишите базовый результат по Q7/Q8/Q10 из файла запросов чтения.

-- W2: SCHEMA WRITE, isolated table only. All predicate/input columns are covered.
-- W2: ИЗМЕНЕНИЕ СХЕМЫ только копии. Включены все столбцы условий и расчёта.
ALTER TABLE mobility_dbt.m20_silver_may_experiment
ADD PROJECTION prj_pickup_zone (
    SELECT source_month, PULocationID, total_amount,
        is_invalid_duration, is_zero_distance, is_extreme_distance,
        is_suspicious_speed, is_negative_fare, is_negative_total,
        is_pickup_outside_source_month
    ORDER BY (source_month, PULocationID)
);

-- W3: DATA WRITE/MUTATION on the isolated copy; wait for completion.
-- W3: ЗАПИСЬ ДАННЫХ/МУТАЦИЯ отдельной копии; дождаться завершения.
ALTER TABLE mobility_dbt.m20_silver_may_experiment
MATERIALIZE PROJECTION prj_pickup_zone
SETTINGS mutations_sync = 1;

-- PAUSE: use Q7/Q9/Q10/Q11/Q12; check plan, three runs, storage and reconciliation.
-- ПАУЗА: Q7/Q9/Q10/Q11/Q12 — план, три запуска, размер и сверка результатов.

-- W4 OPTIONAL DESTRUCTIVE CLEANUP: separate explicit approval required.
-- W4 НЕОБЯЗАТЕЛЬНОЕ УДАЛЕНИЕ: требуется отдельное явное согласование.
-- Deletes only the isolated table and its projection; never use a production name.
-- Удаляет только экспериментальную таблицу с проекцией; не подставлять рабочее имя.
-- DROP TABLE mobility_dbt.m20_silver_may_experiment;
