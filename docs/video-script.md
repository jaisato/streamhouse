# Guion del vídeo de demostración

Guion de una demostración grabada de **3 min 30 s (± 30 s)** en castellano, diseñada para mostrar en vivo el problema,
la arquitectura, el cuadro de mando, la portabilidad regulada, las garantías ante fallos, la paridad con Databricks y el
coste real en producción.

## Preparación previa a la grabación

- **Datos suficientes**: el entorno en vivo debe llevar al menos 24 h generando datos a `50 ev/s`, con Gold reconstruido
  (`silver_to_gold_dbt`), una validación diaria de Great Expectations y un informe del Art. 10 publicados.
- **Pestañas preabiertas en orden**:
  1. `README.md` en GitHub (centrado en el diagrama de arquitectura).
  2. `https://streamhouse.jasato.com` (cuadro de mando: Red, Sesiones, Calidad y Salud).
  3. `https://api.streamhouse.jasato.com/docs` (Swagger UI) con una clave `holder` de demostración recién creada o
     rotada en el portapapeles (nunca escrita en pantalla si se puede pegar directamente en el diálogo *Authorize*, o
     revocada justo al terminar la grabación).
  4. `docs/runbook.md` / `docs/performance.md` (sección de caos y reconciliación estricta `0/0`).
  5. `docs/databricks.md` (diagrama del bundle y tabla de paridad de las 11 tablas).
  6. `docs/costs.md` (coste actual en `CX53` y tabla de proyección a ×10).
- **Legibilidad**: resolución `1920 × 1080`, zoom del navegador al `115–125 %`, notificaciones del sistema silenciadas y
  barra de marcadores oculta.

## Escaleta (3 min 30 s)

| Tiempo | Pantalla | Qué se dice | Qué se ve |
|---|---|---|---|
| `0:00 – 0:20` | `README.md` (cabecera) | «Un operador de carga de vehículos eléctricos recibe miles de eventos OCPP por minuto con duplicados, cortes y mensajes corruptos, y además el EU Data Act le obliga a entregar sus datos a cada conductor o a un tercero con auditoría verificable. `streamhouse` resuelve todo el ciclo de principio a fin en estándares abiertos.» | Título, propuesta de valor y resumen del problema en `README.md`. |
| `0:20 – 0:50` | `README.md` (diagrama Mermaid) | «Los eventos entran por Kafka a un único driver de Spark Structured Streaming que escribe Bronze, valida con el mismo contrato Pydantic en Silver, envía lo corrupto a cuarentena y DLQ, y calcula agregados Delta. Airflow orquesta el backfill horario, la compactación, los ocho marts Gold con dbt y DuckDB, Great Expectations y el informe del Art. 10 del AI Act. Todo detrás de Caddy, sin puertos internos expuestos.» | Recorrido con el cursor por el diagrama Mermaid de izquierda a derecha hasta Caddy, Dashboard, API y Databricks. |
| `0:50 – 1:40` | `https://streamhouse.jasato.com` | «En el cuadro de mando público vemos la red en seis regiones y los KPIs servidos desde Gold. En Sesiones filtramos por fecha y región con histogramas de energía y duración. En Calidad aparecen las suites diarias de Great Expectations y el informe de sesgos del Art. 10, con enlace directo a las Data Docs. Y en Salud vemos las cinco queries de Spark en vivo, el retraso de Kafka, la memoria del driver y las alertas activas refrescándose solas cada diez segundos.» | Navegación fluida por Red → Sesiones → Calidad (clic breve en Data Docs) → Salud (mostrando un refresco en vivo). |
| `1:40 – 2:20` | `https://api.streamhouse.jasato.com/docs` | «En la API de portabilidad probamos el acceso del titular desde Swagger. Con una clave de demostración pedimos `/me/sessions` y recibimos las sesiones del conductor en JSON con cursor firmado y `Cache-Control: no-store`; también sirve NDJSON, CSV y Parquet. Luego pedimos una exportación asíncrona con `POST /me/exports`, consultamos su estado y obtenemos el manifiesto con SHA-256 y enlaces prefirmados de quince minutos servidos por una identidad S3 de solo lectura. Cada llamada queda encadenada con SHA-256 en `audit_log`.» | Autorización en Swagger, ejecución de `GET /me/sessions`, petición `POST /me/exports` y respuesta `GET /me/exports/{id}` con enlaces firmados. |
| `2:20 – 2:50` | `docs/runbook.md` y `docs/performance.md` | «¿Qué pasa cuando algo se rompe? `make chaos` tumba con `SIGKILL` el worker de Spark, el driver y el broker de Kafka bajo carga sostenida de doscientos eventos por segundo, y `make chaos-store` detiene el almacén S3 un minuto entero. Al terminar el backfill, la reconciliación estricta comprueba evento a evento el manifiesto contra Silver: cero perdidos y cero duplicados en más de sesenta y ocho mil eventos.» | Tabla de resultados de caos (`0` perdidos, `0` duplicados, tiempos de recuperación) y cifras de latencia plana de `docs/performance.md`. |
| `2:50 – 3:15` | `docs/databricks.md` | «Para demostrar portabilidad real sin reescribir código, el mismo paquete Python y los mismos modelos dbt corren en Databricks Free Edition mediante un bundle declarativo sobre Unity Catalog. Exportamos una muestra determinista con manifiesto SHA-256, ejecutamos las cuatro tareas serverless y comparamos las once tablas contra el oráculo local: once de once en `ok` sobre noventa y dos métricas.» | Diagrama del job de cuatro tareas y tabla de paridad con las once filas en `ok`. |
| `3:15 – 3:35` | `docs/costs.md` y `README.md` | «Todo el despliegue de producción sin swap, con noventa días de historia y copias nocturnas verificadas, cuesta treinta y cinco con ochenta y nueve euros al mes sin IVA en un Hetzner CX53, más cero euros en Databricks Free Edition. En `docs/costs.md` está también la proyección razonada para escalar a veinte mil eventos por segundo por ciento cincuenta y tres euros al mes. Tenéis el código, los veinte ADR y cada cifra enlazada a su medición en el repositorio.» | Tabla de coste mensual (`35,89 €/mes`), tabla ×10 (`153,67 €/mes`) y cierre en la cabecera del repositorio. |

## Qué no se enseña nunca

- El fichero `.env`, `~/.config/streamhouse/prod.env`, `~/.databrickscfg` ni ninguna clave o token real en terminal.
- La consola de facturación de Hetzner, direcciones IP privadas, claves SSH o ajustes de DNS con tokens.
- Las credenciales administrativas de Airflow (`admin`) ni el token completo del plano de control de Spark.
- Una clave de demostración sin rotarla o revocarla tras la grabación si apareció en pantalla.
