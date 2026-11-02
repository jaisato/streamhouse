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

Esta página se amplía en cada fase con las medidas que esa fase introduce: datos sintéticos y seudonimización con el
simulador, y el modelo de amenazas de producción con la infraestructura de despliegue.
