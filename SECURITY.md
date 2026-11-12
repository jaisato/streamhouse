# Política de seguridad

## Versiones con soporte

Solo reciben correcciones la rama `main` y la última versión publicada.

## Cómo informar de una vulnerabilidad

No abras un issue público. Escribe al propietario del repositorio por un canal privado y describe el problema, el
impacto y cómo reproducirlo. La respuesta llega en un plazo de 72 horas.

## Medidas en vigor

- Los secretos solo viven en `.env`, ignorado por git, y en los secretos de GitHub. Nunca tienen valor por defecto en
  el código: si falta uno, la aplicación no arranca y la CLI indica qué variable de entorno falta.
- Los errores de validación de la configuración nunca incluyen los valores leídos del entorno ni de `.env`.
- gitleaks revisa cada commit en los clones que tienen instalados los ganchos de pre-commit, y el CI lo repite sobre
  todo el historial en cada PR (el CI no corre al fusionar en `main`: la protección exige que la PR esté al día con
  `main` y en verde).
- Las dependencias están fijadas en `uv.lock`; el CI las contrasta con la base de avisos de PyPI (pip-audit) en cada
  ejecución y Dependabot propone actualizaciones agrupadas cada mes.
- Las acciones de GitHub van fijadas por SHA y los workflows parten de `permissions: {}`.
- La salida de `streamhouse config show` enmascara los secretos.
- Seudonimización en el simulador: el identificador de cada conductor (`id_tag`) se sustituye por un HMAC-SHA256 con
  un *pepper* secreto (`STREAMHOUSE_PRODUCER_PEPPER`, de al menos 16 caracteres) antes de salir del productor. El
  `id_tag` en claro nunca sale del productor: no va en ningún evento, log ni manifiesto.
- El pepper es un secreto que vive fuera del lakehouse (en `.env` y en el entorno del contenedor), nunca junto a los
  datos que seudonimiza, y no aparece en logs, mensajes de error ni en la representación de la configuración.
- Cada `SessionStarted` lleva `pepper_version`, la versión del pepper con que se calcularon sus seudónimos.
- Rotar el pepper cambia todos los seudónimos: el mismo conductor pasa a ser otro en los datos nuevos y ya no se puede
  cruzar con lo emitido antes.
- Streaming (fase 2): las claves S3 se fijan en la sesión de Spark ya creada, nunca como propiedades del builder, así
  que no aparecen en la línea de órdenes de la JVM (un test lo comprueba en `/proc`); DuckDB recibe las suyas como
  parámetros preparados de un secreto temporal y sus errores nunca repiten el texto de ese paso. La UI del driver va
  apagada por defecto (y, encendida, solo en `127.0.0.1`), y el contenedor `streaming` es de solo lectura salvo `/tmp`.
- `STREAMHOUSE_STREAMING_CONTROL_TOKEN` es el secreto del plano de control del job: sin valor por defecto (sin él el
  driver no arranca), guardado como `SecretStr` (su representación lo enmascara) y nunca escrito en un log.
- `STREAMHOUSE_STREAMING_CONTROL_READ_TOKEN`, opcional y distinto del anterior, solo vale para `GET /health` y
  `GET /queries`: con él, una operación responde 403 sin ejecutarse. Es el único que recibe el cuadro de mando. Los
  dos se comparan en tiempo constante y su forma (ASCII imprimible, sin espacios alrededor) se valida al cargar los
  ajustes, sin enseñar el valor ([streaming.md](docs/streaming.md#el-token-de-solo-lectura)).

### API de portabilidad (fase 4)

Detalle en [docs/api.md](docs/api.md) y en el [ADR-0011](docs/adr/0011-api-fastapi-postgres-y-auditoria-encadenada.md).

- **Claves**: `shk_<key_id>_<secreto>`, con 256 bits de secreto que se muestra una vez y no se guarda. En la base solo
  queda su HMAC-SHA256 con una subclave de `STREAMHOUSE_API_KEY_PEPPER` (obligatorio, sin valor por defecto, solo en el
  contenedor `api`), comparado en tiempo constante. Perder o cambiar el pepper invalida todas las claves. Ninguna clave
  aparece en logs, errores ni en el OpenAPI, y los errores de SQL ocultan sus parámetros.
- **Auditoría encadenada**: cada 403, cada alta y baja de clave y, desde la PR 14, cada acceso a datos se registran en
  una tabla de solo inserción encadenada con SHA-256, antes de responder; si no se puede registrar, no se sirve (503).
  La cadena delata una fila editada o borrada, pero no el recorte de las últimas filas ni una reescritura de quien sea
  dueño de la tabla: eso solo lo delatan el recuento y la cabeza guardados fuera de la base (`streamhouse api audit
  verify` los da siempre).
- **Sin clave**: `/health`, `/ready`, `/docs` y `/openapi.json`. `/ready` dice qué dependencia falla, nunca el texto del
  error. `/docs` carga Swagger UI de un CDN sin versión exacta ni SRI.
- **Límite de peticiones** por clave (120 por minuto, ráfaga de 30), en la memoria del único proceso; solo gasta una
  clave autenticada. No cubre las rutas sin clave.
- **Pendiente del proxy de producción (PR 18)**: TLS, `forwarded_allow_ips`, la CSP de `/docs` (o apagarlo) y un límite
  para las rutas sin clave. Los 401 hoy solo quedan en el log; su rastro llega en la PR 17.

### Cuadro de mando (fase 4)

Detalle en [docs/dashboard.md](docs/dashboard.md) y en el [ADR-0014](docs/adr/0014-cuadro-de-mando-streamlit-sobre-gold.md).

- **Sin autenticación propia**: el host solo lo ve en `127.0.0.1:8501`, pero en compose escucha en todas las
  interfaces de su contenedor, y cualquier contenedor de la red del proyecto llega a `dashboard:8501` sin credencial.
  Su exposición (TLS, identidad, cabeceras, rechazo de los WebSocket de otro origen) queda para el proxy de producción
  (PR 18).
- **Solo agregados de Gold y de calidad**, leídos con DuckDB: ninguna consulta devuelve columnas del conductor. Lo
  personal solo sale de la API, con la clave de un titular de demostración (`STREAMHOUSE_DASHBOARD_DEMO_API_KEY`), y
  queda en su auditoría.
- **Secretos**: el servicio recibe el token de solo lectura del plano de control y la clave de demostración, nunca el
  token completo, el pepper de la API ni la contraseña de la base. La clave y el token no aparecen en la página (el
  `curl` lleva la clave enmascarada), ni en el log, ni en los errores: cada página enseña un texto fijo, sin traza ni
  ubicaciones, y Salud, del estado de cada query, solo la frase con que Spark lo empieza (lo que va detrás puede
  nombrar una ubicación del almacén o citar un error). Las claves S3 son todavía las de todos los servicios, con
  escritura; una identidad de solo lectura llega con producción.
- **Nada sale de la máquina, con una excepción**: sin estadísticas de uso de Streamlit, sin la consulta de la IP pública
  en el arranque y sin favicon ni iconos de terceros; pero ante un WebSocket de otro origen, Streamlit consulta una
  dirección externa (`checkip.amazonaws.com`) para conocer su IP pública. Lo cerrará el proxy de producción (PR 18).

Esta página se amplía en cada fase con las medidas que esa fase introduce: datos sintéticos y seudonimización con el
simulador, y el modelo de amenazas de producción con la infraestructura de despliegue.
