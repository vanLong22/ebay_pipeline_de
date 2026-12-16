{% test json_key_not_null(model, column_name, key) %}
    select *
    from {{ model }}
    where {{ column_name }}:{{ key }} is null
       or trim({{ column_name }}:{{ key }}::string) = ''
{% endtest %}
