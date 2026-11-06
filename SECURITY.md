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
  todo el historial en cada PR y en cada push a `main`.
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

Esta página se amplía en cada fase con las medidas que esa fase introduce: datos sintéticos y seudonimización con el
simulador, y el modelo de amenazas de producción con la infraestructura de despliegue.
