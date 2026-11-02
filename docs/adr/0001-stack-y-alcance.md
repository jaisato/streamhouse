# 0001. Stack y alcance

- Estado: aceptado
- Fecha: 2026-11-02

## Contexto

streamhouse implementa el «Proyecto 2» de un informe sobre el mercado laboral tecnológico de 2026: una plataforma de
streaming en tiempo real con lakehouse y una API de portabilidad del EU Data Act. Es un proyecto de portfolio para
puestos de Senior Data Engineer, Analytics Engineer y Distributed Systems Engineer.

Tiene que demostrar Kafka, Spark Structured Streaming, un formato de tabla compatible con Databricks, orquestación,
modelado dimensional con dbt, calidad de datos, CI/CD y operación real en producción. Todo ello con el coste mensual
de un único servidor pequeño.

## Decisión

- Python 3.12 gestionado con uv y un único paquete `streamhouse` con CLI.
- Apache Kafka 4.4 en modo KRaft, sin ZooKeeper.
- Spark 4.1 Structured Streaming con Delta Lake 4.4 sobre un almacén compatible con S3.
- Apache Airflow 3 para orquestar el mantenimiento del lakehouse, el modelado, la calidad y las exportaciones.
- dbt con DuckDB para la capa Gold en estrella y Great Expectations para la calidad de datos.
- FastAPI para la API de portabilidad y Streamlit para el cuadro de mando.
- Producción en un único servidor Hetzner Cloud CX43 (8 vCPU, 16 GB) con Docker Compose y Caddy.
- Datos sintéticos de una red de carga de vehículos eléctricos con eventos inspirados en OCPP 1.6.

## Alternativas consideradas

- **Apache Iceberg en lugar de Delta Lake.** Iceberg necesita un catálogo (REST, Hive o JDBC) como servicio adicional.
  Delta es el formato nativo de Databricks y DuckDB lo lee directamente con su extensión `delta`.
- **Prefect en lugar de Airflow.** Es más ligero y comparte imagen con el resto de la aplicación, pero Airflow es el
  orquestador que más aparece en las ofertas de Data Engineer.
- **Apache Flink en lugar de Spark.** El objetivo explícito es demostrar Spark Structured Streaming y la compatibilidad
  con Databricks.
- **Redpanda en lugar de Kafka.** Habla el mismo protocolo, pero el objetivo es Apache Kafka.
- **Kubernetes (K3s) en lugar de Compose.** En un solo nodo añade operación sin aportar disponibilidad; otro proyecto
  del portfolio se dedica a K3s.
- **Datos reales.** No existe un conjunto abierto de telemetría OCPP con sesiones y pagos. Los datos sintéticos permiten
  inyectar defectos controlados y evitan tratar datos personales.

## Consecuencias

- Los 16 GB del servidor obligan a fijar límites de memoria por servicio y a ejecutar las tareas de Airflow de una en
  una.
- Sin DynamoDB y sin escrituras condicionales en el log de Delta, cada tabla admite un único escritor; lo desarrolla
  un ADR posterior.
- La compatibilidad con Databricks se demuestra con el formato Delta y con un bundle que ejecuta parte del pipeline en
  Databricks Free Edition.
