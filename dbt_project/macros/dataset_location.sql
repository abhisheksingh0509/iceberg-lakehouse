{% macro dataset_location(layer) %}
  '{{ env_var("DBT_EXTERNAL_ROOT", "../data") }}/{{ layer }}/{{ model.fqn[1] }}/{{ this.name }}.parquet'
{% endmacro %}
