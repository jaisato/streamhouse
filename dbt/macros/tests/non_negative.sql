{#
  non_negative: falla con las filas en que la columna es negativa. NULL pasa (la ausencia de un
  valor la vigilan not_null y los tests singulares). SQL portable: sin despacho por dialecto.
#}
{% test non_negative(model, column_name) %}
select {{ column_name }}
from {{ model }}
where {{ column_name }} < 0
{% endtest %}
