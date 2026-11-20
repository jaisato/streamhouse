{#
  Diferencias de dialecto entre DuckDB y Databricks (ADR-0009): fechas, horas y series.

  Cada macro despacha a duckdb__ (targets prod y ci) o databricks__ (Unity Catalog). Todo en UTC,
  independientemente de la zona de la sesión: DuckDB pasa el TIMESTAMP WITH TIME ZONE a UTC con
  timezone('UTC', ...); Databricks, con convert_timezone('UTC', ...).

  date_key y time_key esperan un instante, TIMESTAMP WITH TIME ZONE (TIMESTAMPTZ), como las columnas
  de las fuentes Delta. Con un TIMESTAMP sin zona, DuckDB lo interpretaría en la zona de la sesión
  antes de pasarlo a UTC: los perfiles fijan TimeZone UTC, pero la clave dependería de ese ajuste.
#}

{#
  date_key(ts): la clave de fecha yyyymmdd (INTEGER) del instante ts en UTC; -1 (miembro
  desconocido) si ts es NULL.
#}
{% macro date_key(ts) -%}
  {{ return(adapter.dispatch('date_key', 'streamhouse')(ts)) }}
{%- endmacro %}

{% macro duckdb__date_key(ts) -%}
  coalesce(cast(strftime(timezone('UTC', {{ ts }}), '%Y%m%d') as integer), -1)
{%- endmacro %}

{% macro databricks__date_key(ts) -%}
  coalesce(cast(date_format(convert_timezone('UTC', {{ ts }}), 'yyyyMMdd') as int), -1)
{%- endmacro %}

{#
  time_key(ts): la clave de hora hhmm (INTEGER, 0 a 2359) del instante ts en UTC; -1 si ts es NULL.
#}
{% macro time_key(ts) -%}
  {{ return(adapter.dispatch('time_key', 'streamhouse')(ts)) }}
{%- endmacro %}

{% macro duckdb__time_key(ts) -%}
  coalesce(cast(strftime(timezone('UTC', {{ ts }}), '%H%M') as integer), -1)
{%- endmacro %}

{% macro databricks__time_key(ts) -%}
  coalesce(cast(date_format(convert_timezone('UTC', {{ ts }}), 'HHmm') as int), -1)
{%- endmacro %}

{#
  minutes_between(start, end): minutos (DOUBLE, con fracción) de start a end; NULL si falta uno.
#}
{% macro minutes_between(start, end) -%}
  {{ return(adapter.dispatch('minutes_between', 'streamhouse')(start, end)) }}
{%- endmacro %}

{% macro duckdb__minutes_between(start, end) -%}
  ((epoch({{ end }}) - epoch({{ start }})) / 60.0)
{%- endmacro %}

{% macro databricks__minutes_between(start, end) -%}
  ((unix_micros(cast({{ end }} as timestamp)) - unix_micros(cast({{ start }} as timestamp))) / 60000000.0)
{%- endmacro %}

{#
  date_spine(start_date, end_date): una consulta con una fila por día, columna date_day (DATE), de
  start_date a end_date ambos incluidos. Los extremos pueden ser expresiones o subconsultas
  escalares: se usa como subconsulta, select ... from ({{ date_spine(...) }}) as spine.
#}
{% macro date_spine(start_date, end_date) -%}
  {{ return(adapter.dispatch('date_spine', 'streamhouse')(start_date, end_date)) }}
{%- endmacro %}

{% macro duckdb__date_spine(start_date, end_date) -%}
  select cast(unnest(generate_series(
    cast({{ start_date }} as timestamp), cast({{ end_date }} as timestamp), interval 1 day
  )) as date) as date_day
{%- endmacro %}

{% macro databricks__date_spine(start_date, end_date) -%}
  select explode(sequence(
    cast({{ start_date }} as date), cast({{ end_date }} as date), interval 1 day
  )) as date_day
{%- endmacro %}

{#
  utc_date(ts): la fecha (DATE) del instante ts en UTC; NULL si ts es NULL. Como date_key, espera
  un TIMESTAMPTZ.
#}
{% macro utc_date(ts) -%}
  {{ return(adapter.dispatch('utc_date', 'streamhouse')(ts)) }}
{%- endmacro %}

{% macro duckdb__utc_date(ts) -%}
  cast(timezone('UTC', {{ ts }}) as date)
{%- endmacro %}

{% macro databricks__utc_date(ts) -%}
  to_date(convert_timezone('UTC', {{ ts }}))
{%- endmacro %}

{#
  iso_day_of_week(d): el día de la semana ISO 8601 (INTEGER) de la fecha d, de 1 (lunes) a 7
  (domingo). dayofweek no sirve: DuckDB cuenta el domingo como 0 y Databricks como 1.
#}
{% macro iso_day_of_week(d) -%}
  {{ return(adapter.dispatch('iso_day_of_week', 'streamhouse')(d)) }}
{%- endmacro %}

{% macro duckdb__iso_day_of_week(d) -%}
  cast(isodow({{ d }}) as integer)
{%- endmacro %}

{% macro databricks__iso_day_of_week(d) -%}
  cast(extract(DAYOFWEEK_ISO from {{ d }}) as int)
{%- endmacro %}
