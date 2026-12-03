{#
  Generic test: row count of the tested model must be within tolerance_pct of compare_model.
  Catches silent row loss (inner-join drops, bad filters).
  Usage in YAML:
      data_tests:
        - row_count_reconciles:
            compare_model: ref('stg_sis__enrollment')
            tolerance_pct: 0.5
            config: {severity: warn}
#}
{% test row_count_reconciles(model, compare_model, tolerance_pct=1.0) %}

with a as (select count(*) as model_rows from {{ model }}),
b as (select count(*) as compare_rows from {{ compare_model }})

select model_rows, compare_rows
from a
cross join b
where abs(model_rows - compare_rows) > greatest(compare_rows, 1) * {{ tolerance_pct }} / 100.0

{% endtest %}
