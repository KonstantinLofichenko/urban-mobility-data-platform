{% macro m14_require_silver_preflight(processing_month) %}
    {% if execute %}
        {% if processing_month is not string
              or not modules.re.fullmatch('[0-9]{4}-(0[1-9]|1[0-2])-01', processing_month)
              or processing_month < '1970-01-01' or processing_month > '2149-06-01' %}
            {{ exceptions.raise_compiler_error('processing_month must be a quoted YYYY-MM-01 date within ClickHouse Date bounds') }}
        {% endif %}
        {% if flags.FULL_REFRESH %}
            {{ exceptions.raise_compiler_error('Full refresh is disabled for main Silver; use the reviewed recovery procedure') }}
        {% endif %}
        {% set marker = fromjson(env_var('M14_SILVER_PREFLIGHT', '{}'), {}) %}
        {% if marker is not mapping
              or marker.get('month') != processing_month
              or marker.get('schema') != this.schema
              or marker.get('raw_digest') is not string
              or not modules.re.fullmatch('[0-9a-f]{64}', marker.get('raw_digest', ''))
              or marker.get('nonce') is not string
              or not modules.re.fullmatch('[0-9a-f]{32}', marker.get('nonce', ''))
              or marker.get('issued_at') is not number
              or marker.get('issued_at') is boolean %}
            {{ exceptions.raise_compiler_error('Missing or invalid per-run preflight marker; use python -m src.run_silver') }}
        {% endif %}
        {% set age = modules.datetime.datetime.now(modules.pytz.utc).timestamp() - marker['issued_at'] %}
        {% if not (age >= 0 and age <= 300) %}
            {{ exceptions.raise_compiler_error('Preflight marker expired; rerun the guarded launcher') }}
        {% endif %}
        {% set month_rows = run_query(
            "SELECT count() FROM " ~ ref('int_yellow_taxi_quality')
            ~ " WHERE source_month=toDate('" ~ processing_month ~ "')"
        ) %}
        {% if month_rows.rows[0][0] == 0 %}
            {{ exceptions.raise_compiler_error('Source month is empty; refusing insert_overwrite') }}
        {% endif %}
    {% endif %}
{% endmacro %}
