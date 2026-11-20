{#
  Claves suplentes de las dimensiones y los hechos (ADR-0009): md5 de la clave natural.

  Cada macro despacha a su implementación por adaptador: duckdb__ (targets prod y ci) y
  databricks__ (Unity Catalog). Los modelos llaman solo al despachador: streamhouse.surrogate_key(...).
#}

{#
  surrogate_key(columns): md5 hexadecimal (VARCHAR de 32) de las columnas, en orden, unidas por
  '|'. Un NULL se sustituye por '__null__' antes de unir, de modo que ('a', NULL) y (NULL, 'a')
  no coinciden (concat_ws se salta los NULL). Una sola columna no nula da md5(columna).
#}
{% macro surrogate_key(columns) -%}
  {{ return(adapter.dispatch('surrogate_key', 'streamhouse')(columns)) }}
{%- endmacro %}

{% macro duckdb__surrogate_key(columns) -%}
  md5(concat_ws('|'
  {%- for column in columns -%}
    , coalesce(cast({{ column }} as varchar), '__null__')
  {%- endfor -%}
  ))
{%- endmacro %}

{% macro databricks__surrogate_key(columns) -%}
  md5(concat_ws('|'
  {%- for column in columns -%}
    , coalesce(cast({{ column }} as string), '__null__')
  {%- endfor -%}
  ))
{%- endmacro %}

{#
  unknown_key(): la clave del miembro desconocido de cada dimensión, la suplente de
  '__unknown__' (igual a surrogate_key(["'__unknown__'"])).
#}
{% macro unknown_key() -%}
  {{ return(adapter.dispatch('unknown_key', 'streamhouse')()) }}
{%- endmacro %}

{% macro duckdb__unknown_key() -%}
  md5('__unknown__')
{%- endmacro %}

{% macro databricks__unknown_key() -%}
  md5('__unknown__')
{%- endmacro %}
