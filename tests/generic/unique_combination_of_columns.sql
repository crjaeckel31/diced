{#-
  Fails if any combination of the given columns appears more than once.
  Guards the grain of a model: e.g. fct_crash_factors must be one row per (crash, factor).
-#}
{% test unique_combination_of_columns(model, combination_of_columns) %}
select {{ combination_of_columns | join(', ') }}, count(*) as n_rows
from {{ model }}
group by {{ combination_of_columns | join(', ') }}
having count(*) > 1
{% endtest %}
