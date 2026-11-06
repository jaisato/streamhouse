# 0005. Un solo escritor Delta y un driver único de streaming

- Estado: aceptado
- Fecha: 2026-11-06

## Contexto

La fase 2 lleva los eventos de Kafka al lakehouse con Spark Structured Streaming: primero Bronze (los registros tal
cual), después Silver (validado y deduplicado) y las agregaciones. Todo corre en una sola máquina (12 núcleos y unos
47 GB en el equipo de desarrollo; bastante menos en un runner de CI) sobre SeaweedFS como almacén S3
([ADR-0003](0003-seaweedfs-como-almacen-s3.md)), y las tablas las leen después DuckDB y la API, que no llevan Spark.

Había cuatro preguntas abiertas:

1. **Cuántos escritores puede tener una tabla Delta.** Delta confirma cada versión creando el fichero
   `_delta_log/<versión>.json`, y dos escritores que crean la misma versión a la vez solo se excluyen si el almacén
   ofrece una escritura «crear si no existe» atómica. Sobre S3, Delta usa por defecto `S3SingleDriverLogStore`, que
   resuelve la exclusión dentro de una JVM y no entre procesos. Las alternativas multiescritor (`S3DynamoDBLogStore`,
   las escrituras condicionales de S3) piden DynamoDB o una semántica `If-None-Match` que SeaweedFS no garantiza.
2. **Cuántos drivers.** Lo habitual es un job por query (Bronze, Silver, cada agregación), cada uno con su JVM y su
   memoria. En una máquina, eso multiplica el coste fijo de cada JVM (cientos de MB por driver) y reparte los núcleos
   a ciegas entre procesos que no se ven. Además, la fase de operación necesita un plano de control (pausar una query,
   lanzar un backfill, consultar el estado) que hable con todas las queries.
3. **Qué imagen.** La imagen oficial `apache/spark` trae Java 21 y Spark 4.1.4, pero no Python; las de terceros con
   PySpark llevan versiones de Python y de jars que no controlamos. El código del job vive en el paquete `streamhouse`
   (Python 3.12) y necesita los jars de Kafka, S3A y Delta.
4. **Cuántas veces se lee Kafka.** Silver podría leer Kafka directamente, en paralelo a Bronze, o leer Bronze.

## Decisión

**Un solo escritor por tabla, con `S3SingleDriverLogStore`.** Cada tabla Delta la escribe una única query de streaming,
y todas las queries viven en un único driver. Es el caso para el que el `LogStore` por defecto es seguro, sin
DynamoDB ni escrituras condicionales. Los demás procesos (DuckDB, `streamhouse lakehouse show`, la API) solo leen.
Operaciones de mantenimiento que escriben (retención, `OPTIMIZE`, `VACUUM`) se lanzan desde el mismo driver, no desde
otro proceso.

**Un driver único con todas las queries y un plano de control.** `streamhouse streaming run --queries bronze[,…]`
arranca una sesión de Spark y en ella todas las queries de la lista, cada una en su pool del planificador `FAIR`; un
latido común (`/tmp/heartbeat`) solo se renueva si todas progresan. El driver se conecta en modo cliente a un clúster
standalone de un master y un worker (servicios `spark-master` y `spark-worker`) y lleva `STREAMHOUSE_STREAMING_CONTROL_TOKEN`
desde ya, aunque el plano de control HTTP (puerto 8090) llega en una fase posterior: así la variable obligatoria no
cambia de una versión a otra.

**Una imagen propia con Python 3.12 y los jars horneados.** `docker/spark/Dockerfile` parte de
`apache/spark:4.1.4-scala2.13-java21-ubuntu` (etiqueta en `docker/versions.env`, cuya fuente es
`streamhouse.streaming.versions`), instala Python 3.12 con uv en `/opt/python` y crea `/app/.venv` desde `uv.lock` con el
extra `streaming` pero **sin** el paquete `pyspark`: PySpark sale de la propia distribución (`pyspark.zip` y el zip de
py4j, que el entrypoint pone en `PYTHONPATH`), de modo que el lado Python y los jars son siempre la misma versión. Los
jars de `SPARK_PACKAGES` se resuelven con Ivy al construir y se copian a `/opt/spark/jars` solo los artefactos que la
distribución no trae ya (comparando el nombre sin la versión), para no tener dos versiones de `hadoop-client-runtime`,
`jackson-databind` o `parquet-*` en el classpath. En ejecución no hay Ivy ni hace falta red para arrancar Spark. La
misma imagen hace de master, de worker y de driver según el primer argumento, y corre con el usuario `spark` (uid 185)
de la imagen base.

**Kafka se lee una sola vez; Bronze es el búfer de reproceso.** Solo la query Bronze lee Kafka (`failOnDataLoss=true`)
y guarda cada registro sin decodificar, con su topic, partición y offset. Las capas siguientes leen Bronze como flujo
Delta. Reprocesar (un cambio en las reglas de Silver, un fallo) se hace desde Bronze, que retiene 30 días, sin depender
de la retención de Kafka ni de volver a consumir los topics.

## Alternativas consideradas

- **Un job por query.** Aísla los fallos, pero cada driver cuesta su JVM, el reparto de núcleos queda en manos de
  cada proceso y el plano de control tendría que hablar con varios procesos. Con un único escritor por tabla no aporta
  nada que el pool por query no dé ya.
- **`S3DynamoDBLogStore` o escrituras condicionales.** Permitirían varios escritores, pero añaden DynamoDB (o un
  emulador) a la plataforma local o dependen de una garantía que SeaweedFS no da. Si algún día hiciera falta un
  segundo escritor, este ADR se sustituye.
- **`pip install pyspark` en la imagen o una imagen de terceros.** Duplica PySpark (el de la distribución y el del
  entorno virtual) con el riesgo de que diverjan, o renuncia a fijar Python y los jars.
- **Resolver los jars en ejecución (`spark.jars.packages`).** Cada arranque necesitaría red y una caché de Ivy
  escribible, incompatible con un contenedor de solo lectura y frágil en CI. Copiar todo lo que resuelve Ivy sin
  filtrar duplicaría jars que la distribución ya trae.
- **Silver leyendo Kafka.** Dos consumidores de cada topic y ningún sitio desde el que reprocesar sin Kafka.

## Consecuencias

- Un fallo en una query tumba el driver entero (sale con 1 y compose lo reinicia); todas las queries se reanudan desde
  sus checkpoints. Es el precio de compartir JVM.
- No se puede escalar `streaming` a varias réplicas, ni ejecutar otro proceso que escriba en las tablas mientras corre.
  Las escrituras de mantenimiento pasan por el driver (o se hacen con el servicio parado).
- La imagen de Spark ocupa unos 3,3 GB en disco (1,35 GB comprimida): la distribución, el bundle del SDK de AWS
  (640 MB) y Python. Construirla tarda unos 2 minutos con red, sobre todo por la descarga de Ivy.
- Cambiar de versión de Spark, Delta, Hadoop o el SDK de AWS es tocar `streamhouse.streaming.versions`, repetirlo en
  `docker/versions.env` (un test exige que coincidan) y reconstruir la imagen (`make docker-build-spark`); el CI
  la construye en `integration.yml` y comprueba `driver --version` y `spark-submit --version` dentro.
- Bronze crece con cada evento y su retención es la que manda en la capacidad de reproceso, no la de Kafka.
