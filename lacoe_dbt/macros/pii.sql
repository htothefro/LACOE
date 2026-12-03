{#
  Post-hook: tag columns marked `meta: {pii: true}` in model YAML with Unity Catalog tags.
  Off by default (var apply_pii_tags). Enable in test/prod:
      dbt build --vars '{apply_pii_tags: true}'
  Notes:
  - Tables and incremental models only (views cannot carry column tags).
  - Verify the ALTER ... SET TAGS syntax against your Databricks runtime / dbt-databricks version.
  - Column masks are a separate step: attach masks from tags in a governed UC setup script,
    not per model run.
#}
{% macro apply_pii_tags() %}
    {% if execute and var('apply_pii_tags', false) and model.config.materialized in ['table', 'incremental'] %}
        {% for col_name, col in model.columns.items() %}
            {% if col.meta.get('pii', false) %}
                {% set classification = col.meta.get('classification', 'ferpa') %}
                {% do run_query(
                    "alter table " ~ this ~ " alter column " ~ adapter.quote(col_name)
                    ~ " set tags ('pii' = 'true', 'classification' = '" ~ classification ~ "')"
                ) %}
            {% endif %}
        {% endfor %}
    {% endif %}
    {{ return('') }}
{% endmacro %}
