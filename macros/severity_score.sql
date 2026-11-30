{#-
  Two-tier crash severity: killed and injured persons, weighted. Null counts are treated as 0.
  NYC crash data has no KABCO injury tiers, so this is an approximation.
  Weights are project vars (killed_weight, injured_weight) in dbt_project.yml.
-#}
{% macro severity_score(killed, injured) -%}
    (coalesce({{ killed }}, 0) * {{ var('killed_weight') }}) + (coalesce({{ injured }}, 0) * {{ var('injured_weight') }})
{%- endmacro %}
