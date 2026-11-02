# 0003. SeaweedFS como almacén S3

- Estado: aceptado
- Fecha: 2026-11-02

## Contexto

El lakehouse Delta (`lakehouse`), las exportaciones con URL firmada (`exports`) y los informes de calidad (`quality`)
viven en un almacén compatible con S3 que tiene que ser el mismo en local y en el servidor de producción, poder
alojarse uno mismo y no costar nada.

MinIO era la opción habitual, pero ya no lo es. El 2026-11-02 se comprobó que el repositorio `minio/minio` está
archivado en GitHub (solo lectura, bajo AGPL-3.0; último commit en `master` el 2026-02-12 y último push, en una rama de
Dependabot, el 2026-04-24), que su README empieza con
«THIS REPOSITORY IS NO LONGER MAINTAINED» y que `minio/minio` devuelve 404 en Docker Hub:
`docker manifest inspect minio/minio:latest` responde `denied` y `quay.io/minio/minio:latest` no tiene manifiesto.
MinIO lo confirma en su entrada «MinIO AIStor vs MinIO OSS: Technical Comparison»
(<https://www.min.io/blog/minio-aistor-vs-minio-oss-technical-comparison>): «As of late 2025, MinIO Open Source
Community Edition is no longer maintained», sin nuevas funciones ni correcciones de errores y con el desarrollo
congelado.

El almacén tiene que funcionar con tres clientes concretos: Spark 4.1 con Delta 4.4 a través de S3A (hadoop-aws 3.4.2,
que trae el AWS SDK v2), DuckDB 1.5 con su extensión `delta` y boto3 para las URL firmadas. La especificación
(sección 13) recoge como riesgo que SeaweedFS falle con alguno de ellos y pide una prueba de concepto antes de
construir encima.

## Decisión

- SeaweedFS 4.51 (`chrislusf/seaweedfs:4.51`, Apache-2.0) es el servicio `objectstore`: un único contenedor
  `weed server -s3` (master, servidor de volúmenes, filer y pasarela S3) con una sola identidad S3, que
  `deploy/seaweedfs/entrypoint.sh` genera al arrancar a partir de `STREAMHOUSE_S3_ACCESS_KEY` y
  `STREAMHOUSE_S3_SECRET_KEY`. `objectstore-init` crea los buckets.
- Los clientes solo conocen `STREAMHOUSE_S3_ENDPOINT`, con acceso por ruta y firma SigV4: cambiar de almacén no toca
  código. RustFS 1.0.4 queda de reserva tras esa misma variable.
- La prueba de concepto se queda en el repositorio como regresión: `make s3-compat`
  (`scripts/poc/s3_compat_check.py`) la ejecuta contra el almacén de `.env`, y hay que repetirla al subir la versión
  de SeaweedFS, de Spark, de Delta o de DuckDB.

Resultado de `make s3-compat` contra SeaweedFS 4.51; en régimen estable (cachés llenas) tarda 19–25 s en total:

| Comprobación | Resultado | Medido |
|---|---|---|
| Spark 4.1.4 y Delta 4.4.1 por S3A | OK, 19,2 s | Tabla particionada por fecha con `delta.enableDeletionVectors=false`, `delta.columnMapping.mode=none` y `delta.checkpointPolicy=classic`. El `CREATE TABLE` y 12 appends dan 13 versiones y un checkpoint en la versión 10; 3 000 filas en 24 ficheros; protocolo lector 1 y escritor 2. |
| DuckDB 1.5.5 con `delta_scan` | OK, 0,1 s | Lee el checkpoint y el log con un secreto S3 de acceso por ruta (`URL_STYLE 'path'`, `USE_SSL false`) y obtiene las mismas 3 000 filas, la misma suma de `energy_wh` y los mismos 3 días que Spark. |
| URL firmada de boto3 | OK, 23 ms | `GetObject` firmado (SigV4, 60 s de validez) sobre el bucket `exports` y descargado con `urllib`: 67 bytes idénticos. |
| Limpieza | OK, 93 ms | Borra los 53 objetos de `lakehouse`, el de `exports` y todos los prefijos vacíos: el almacén queda como estaba. |

La primera ejecución tarda más: 110 s en total, 97 s de ellos en la comprobación de Spark, que resuelve y descarga
37 jars de Maven (unos 700 MB de descarga, 1,4 GB en disco), además de la descarga de las extensiones de DuckDB. A eso
se suman, una sola vez y fuera de esos 110 s, los 90 s que uv necesita para construir PySpark a partir de su sdist.

## Alternativas consideradas

- **RustFS 1.0.4.** Apache-2.0, escrito en Rust y con imagen en Docker Hub (`rustfs/rustfs:1.0.4`, publicada el
  2026-10-25). Es la reserva: si SeaweedFS fallara con S3A, Delta o DuckDB bastaría con cambiar la imagen y
  `STREAMHOUSE_S3_ENDPOINT` y repetir `make s3-compat`. No se ha ejecutado contra RustFS porque SeaweedFS pasó las tres
  comprobaciones.
- **Garage.** Almacén ligero pensado para clústeres pequeños y repartidos, con licencia AGPL-3.0. Implementa un
  subconjunto de la API S3 (sin políticas ni ACL: tiene su propio sistema de permisos por clave y bucket), hay que
  definir el layout del clúster antes de usarlo y no se ha probado con S3A, Delta ni DuckDB.
- **Compilar MinIO desde el código archivado.** El código sigue disponible bajo AGPL-3.0, pero nadie lo mantiene: no
  habría correcciones ni parches de seguridad, y el proyecto tendría que compilar, publicar y vigilar su propia imagen.
  En cuanto la parcheara, la AGPL le obligaría a ofrecer el código modificado a quienes usen el servicio por red. Se
  cambiaría una dependencia retirada por otra que mantendría el proyecto.
- **MinIO AIStor Free.** Es la salida que propone MinIO: una edición comercial con un nivel gratuito para un solo
  nodo. Ataría el almacén del proyecto a un producto y a un proveedor con condiciones que el proyecto no controla, y
  ese proveedor ha retirado la edición abierta, mientras que hay dos opciones con licencia Apache-2.0.
- **LocalStack (S3).** Emula servicios de AWS para desarrollo y tests, pero no está pensado para guardar datos de
  producción. Valdría en local y obligaría a usar otro almacén en el servidor, con lo que se perdería la paridad entre
  entornos y la prueba de concepto no probaría lo que se despliega.

## Consecuencias

- **Hay que esperar al master antes de escribir.** SeaweedFS no acepta la primera escritura hasta que su master es
  líder y reparte ids de volumen. En un arranque en frío el master es líder a los 2,2 s y `/healthz` contesta a los
  2,7 s, pero la primera escritura de un objeto tarda 12,7 s (el log del master dice
  `deferring volume id allocation for 9.6s`); la de los demás buckets, 0,2 s. Tras un reinicio con los volúmenes
  puestos, `/healthz` contesta a los 2,8 s y el master no es líder hasta los 15-23 s, y aun entonces la primera
  escritura tardó 22 s. Sin ninguna medida, el primer cliente real heredaba esa espera: el chequeo S3 del primer
  `make smoke` daba 6,4-7,2 s tras un arranque en frío y 26,5-27,6 s tras un reinicio (o fallaba), con un
  `read_timeout` de 30 s en `make_s3_client`.
- **Readiness y calentamiento.** El healthcheck de `objectstore` exige `"IsLeader":true` en el `/cluster/status` del
  master y `/healthz` en la pasarela S3. `objectstore-init` crea los buckets (200 creado, 409 ya existía) y escribe y
  borra `_init/warmup` en cada uno (60 s por petición, 3 intentos). `scripts/wait-for-stack.sh` espera a que ese
  trabajo termine con código 0, no solo a que los servicios estén sanos. `make up` pasa a tardar 20 s en frío (antes
  8-11 s) y 32-46 s tras un reinicio (antes 8 s), pero el primer cliente real ya no espera: el chequeo S3 del primer
  `make smoke` baja a 19-24 ms en los dos casos.
- **Reiniciar solo el almacén.** Si únicamente se reinicia `objectstore` (una caída o el reinicio del demonio de
  Docker), `objectstore-init` no se vuelve a ejecutar y las primeras escrituras pueden bloquearse 20 s o más, cerca de
  los 30 s del `read_timeout`. Este ADR no lo mitiga: los clientes que escriban (Spark, la API) tendrán que tolerar esa
  espera o reintentar.
- **URL firmadas detrás de un proxy.** SigV4 incluye la cabecera `Host` en la firma, así que si el `Host` que llega a
  SeaweedFS no es el que firmó el cliente, rechaza la petición: una URL firmada para `api.example.test:8333` y recibida
  con otro `Host` dio 403, y con `-s3.externalUrl=http://api.example.test:8333` dio 200. En producción, con Caddy
  delante, hay que arrancar SeaweedFS con `-s3.externalUrl=<URL pública>` (o la variable `S3_EXTERNAL_URL`), que usa
  primero para comprobar las firmas, y firmar con el host público.
- **Directorios vacíos.** SeaweedFS conserva los «directorios» de las claves borradas y los lista como prefijos
  (`CommonPrefixes`) hasta que los elimina por su cuenta, unos 2 minutos después (medido: entre 130 y 135 s; el
  `_smoke/` de `make smoke` se queda así ese tiempo); un directorio vacío tampoco aparece al listar por su nombre sin
  la barra final. La prueba de concepto los borra con la clave terminada en `/`, del más profundo al más superficial;
  en S3 esa operación no hace nada. Habrá que hacer lo mismo con cualquier proceso que necesite que un prefijo
  desaparezca al instante.
- **Un solo nodo.** Un contenedor con un volumen de Docker y replicación `000`, comprobada en la topología del master:
  si se pierde el disco se pierde el lakehouse. En producción lo protegen los backups de Hetzner y el volcado nocturno
  del lakehouse que prevé el diseño (sección 9).
- **Lo que la prueba no cubre.** No ejercita escrituras concurrentes (se mantiene el único escritor Delta de la
  especificación, sección 3), ni los checkpoints de Structured Streaming, ni OPTIMIZE o VACUUM sobre S3A. Se validarán
  con la fase de streaming y `make s3-compat` crecerá con ellos si hace falta.
