{# Fase 9 (D4) — bloquea dbt run --full-refresh en modelos críticos. #}
{% macro guard_full_refresh() %}
  {%- if flags.FULL_REFRESH -%}
    {% do exceptions.raise_compiler_error(
        'Fase 9: dbt run --full-refresh está prohibido en modelos incrementales. '
        ~ 'Usar reconstrucción por ventana con var("rebuild_from").') %}
  {%- endif -%}
  {{ return('SELECT 1 /* guard_full_refresh: OK */') }}
{% endmacro %}
