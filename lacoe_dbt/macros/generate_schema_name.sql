{#
  Schema routing.
  - test / prod: use the layer name exactly (silver, gold) inside the environment catalog.
  - dev: prefix with the developer schema so people never overwrite each other
         (e.g. dbt_alice_silver, dbt_alice_gold).
#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- set default_schema = target.schema -%}
    {%- if custom_schema_name is none -%}
        {{ default_schema }}
    {%- elif target.name in ['test', 'prod'] -%}
        {{ custom_schema_name | trim }}
    {%- else -%}
        {{ default_schema }}_{{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
