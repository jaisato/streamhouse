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

Esta página se amplía en cada fase con las medidas que esa fase introduce: datos sintéticos y seudonimización con el
simulador, y el modelo de amenazas de producción con la infraestructura de despliegue.
