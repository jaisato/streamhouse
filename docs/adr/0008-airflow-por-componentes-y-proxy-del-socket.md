# 0008. Airflow por componentes, tareas del plano de control y proxy del socket de Docker

- Estado: aceptado
- Fecha: 2026-11-08

## Contexto

Hasta la PR 10 nada programaba el mantenimiento ni el backfill: se lanzaban a mano con `make optimize`, `make backfill`
y compañía. La fase 3 necesita un orquestador que los lance a su hora, que más adelante encadene dbt y la calidad, y
que se pueda enseñar en una demo sin dar a nadie permiso para cambiar nada. Varias restricciones condicionan cómo:

- **Un solo escritor Delta** ([ADR-0005](0005-un-solo-escritor-delta-y-driver-unico.md)). El mantenimiento y el
  backfill tienen que correr dentro del driver de streaming, detrás de su plano de control HTTP
  ([ADR-0007](0007-ventanas-sesiones-y-backfill.md)): el orquestador no puede compactar ni rellenar tablas por su
  cuenta. Esa API hace una operación a la vez y responde 409 `busy` a la segunda.
- **Las tareas que no son del plano de control** (la reconciliación de una ejecución del simulador, más adelante dbt)
  necesitan la imagen de la aplicación, con DuckDB y la configuración S3, que no cabe en la de Airflow: la imagen de
  Airflow solo lleva el paquete `streamhouse.orchestration`, que es de la biblioteca estándar.
- **Lanzar un contenedor desde Airflow pide la API de Docker**, y el socket de Docker es root en el host.
- **Memoria.** El stack de streaming ya pide unos 8 GiB de límites; el orquestador tiene que caber al lado en un
  portátil.

## Decisión

**Airflow 3.3.2 por componentes**, en el perfil de compose `orchestration`: `airflow-apiserver` (UI y API, en
`127.0.0.1:8088` solo en local), `airflow-scheduler` (`LocalExecutor`, `AIRFLOW__CORE__PARALLELISM=4`),
`airflow-dag-processor` y el trabajo de un solo uso `airflow-init` (`airflow db migrate`, el fichero de contraseñas y
los pools). Sin triggerer: ninguna tarea es diferible y los sensores usan `mode="reschedule"`, que libera el hueco
entre comprobaciones. Los metadatos van al Postgres que ya existe, base y rol `airflow`. La imagen
(`docker/airflow/Dockerfile`) parte de `apache/airflow:slim-3.3.2-python3.12`, instala los providers de Docker
(4.6.1) y Postgres (7.0.2) con las restricciones oficiales de 3.3.2 y hornea los DAG: no se montan desde el host.

**Autenticación con `SimpleAuthManager`**, el que trae Airflow 3, con dos usuarios:
`AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_USERS=admin:admin,demo:viewer`. `airflow-init` escribe sus contraseñas
(`AIRFLOW_ADMIN_PASSWORD` y `AIRFLOW_DEMO_PASSWORD` de `.env`) en un fichero con permisos 600 del volumen
`airflow-auth`, sin pasarlas nunca por la línea de comandos ni por los logs. `demo` es el usuario de la demo: ve los
DAG, sus ejecuciones y sus logs, y la API le responde 403 si intenta lanzar, despausar o cambiar algo. Airflow lo da
por un gestor de desarrollo: guarda las contraseñas en claro (aquí, el fichero del volumen `airflow-auth`) y, con una
base que no es SQLite, `_looks_like_production()` hace que el api-server avise en cada arranque de que la instalación
parece de producción. Basta para la demo local y el lector `demo`; se vuelve a decidir (FAB, Keycloak u otro gestor)
antes de exponer `airflow.streamhouse.jasato.com` en la fase 5, como pide el fallo B.2 («confirmar antes de la
PR 18»).

**Las tareas del plano de control son `@task` de Python** con `ControlClient`
(`streamhouse.orchestration.control_client`, biblioteca estándar, sin provider HTTP). El token y la URL llegan por el
entorno del scheduler (`STREAMHOUSE_STREAMING_CONTROL_TOKEN`, `STREAMHOUSE_ORCHESTRATION_CONTROL_URL`), nunca por
Variables ni Connections de Airflow, que viven en la base y se gestionan desde la UI. El cliente se construye dentro
de la tarea, nunca al importar el DAG, así que el dag-processor no necesita el token.

**Pools.** `control_plane` (1 hueco): Airflow nunca solapa dos operaciones del plano de control, así que un 409 solo
puede venir de fuera (un `make optimize` a mano). `docker_tasks` (1 hueco): un contenedor de tarea a la vez.

**Horarios** (UTC, `catchup=False`, `max_active_runs=1`, `src/streamhouse/orchestration/schedules.py`):

| DAG | Horario | Qué llama |
|---|---|---|
| `streaming_health` | `*/15 * * * *` | `GET /health` |
| `streaming_backfill` | `10 * * * *` | `POST /backfill?hours=2` (la marca de agua es 1 h; el solape es inocuo porque el backfill es idempotente); emite el asset `silver` |
| `lakehouse_maintenance_daily` | `30 2 * * *` | `POST /maintenance/retention` y después `POST /maintenance/optimize` |
| `lakehouse_vacuum_weekly` | `30 3 * * 0` | `POST /maintenance/vacuum?retain_hours=168` |
| `orchestration_smoke` | manual | contenedor de la imagen de la aplicación con `--version` |
| `lakehouse_reconcile` | manual | contenedor con `lakehouse reconcile --run-id … --json` |

**Reintentos y plazos.** Las operaciones tienen `retries=4` y `retry_delay=10 min`: un 409 hace fallar el intento y
el siguiente llega cuando la otra operación ya suele haber acabado. `execution_timeout` es de 60 min para OPTIMIZE y
VACUUM y de 30 min para la retención y el backfill, con el plazo de lectura HTTP 5 min por debajo para que el error
sea del cliente y no un corte de Airflow. Antes de cada operación, el sensor `wait_for_driver` comprueba `GET /health`
(`poke_interval=60`, `timeout=900`, `mode="reschedule"`); un 401 no es «todavía no», es un fallo, y lo levanta al
momento. El DAG de salud tiene 2 reintentos a 2 min y un plazo de 1 min.

**`StreamhouseDockerOperator`**, una subclase de `DockerOperator` con lista blanca de argumentos: fija la imagen
(`STREAMHOUSE_APP_IMAGE`, nunca la descarga), `docker_url` (`tcp://docker-socket-proxy:2375`), la red (`streamhouse`),
`user="10001"`, `mem_limit="1536m"`, sin montajes, sin privilegios ni capacidades, `mount_tmp_dir=False`,
`auto_remove="force"`, `timeout=900` y el pool `docker_tasks`. Rechaza (`TypeError`) cualquier otro argumento de
`DockerOperator`, y un test falla si una versión nueva del provider añade uno que la lista no clasifique. Los ajustes
S3 del scheduler pasan al contenedor en `private_environment` dentro de `execute()`, así que nunca se serializan ni se
renderizan en la UI; el token del plano de control no pasa nunca. `do_xcom_push` está apagado salvo en las dos tareas
que lo piden.

**Proxy del socket** (`tecnativa/docker-socket-proxy:v0.5.0`): el único servicio que monta `/var/run/docker.sock`, de
solo lectura, en la red interna `docker-api` (`internal: true`), a la que solo llega el scheduler. Deja pasar
`CONTAINERS=1`, `IMAGES=1`, `POST=1`, `ALLOW_START=1`, `ALLOW_STOP=1` y apaga `EVENTS`; el resto de la API (`/exec`,
`/info`, volúmenes, redes, construcción, swarm…) queda en su valor por defecto, denegado con 403. Crear un exec
(`POST /containers/<id>/exec`) cae bajo `CONTAINERS` y responde 201, pero arrancarlo (`POST /exec/<id>/start`) es 403:
no se puede ejecutar nada dentro de un contenedor que ya existe.

**DAG en pausa al nacer en local** (`AIRFLOW_DAGS_PAUSED=true` por defecto): un `make up` no lanza mantenimiento sin
que nadie lo pida. Producción lo pone a `false`.

## Riesgo residual

El proxy filtra por método y ruta, no por el cuerpo de la petición. Con `POST=1` y `CONTAINERS=1`, quien llegue al
proxy puede hacer `POST /containers/create` con `Privileged: true` o con `/` del host montado, y arrancarlo: eso es root
en el host. El proxy reduce la superficie (no arranca un exec en un contenedor existente, ni da `/info`, volúmenes ni
redes),
pero **no es la frontera de seguridad**. La frontera real es:

1. la lista blanca de `StreamhouseDockerOperator`, que no deja a un DAG pedir montajes, privilegios, otra imagen ni otra
   red;
2. la red interna `docker-api`, a la que solo está conectado el scheduler;
3. un scheduler sin puertos publicados, cuyos DAG vienen horneados en la imagen (nadie los sube por la UI).

Un scheduler comprometido, o un DAG malicioso que llegue a la imagen, sería root en el host. Endurecerlo de verdad
(Docker rootless, gVisor, un daemon dedicado o un ejecutor sin Docker, como Kubernetes) queda fuera del alcance de la
fase 3.

## Alternativas consideradas

- **Airflow `standalone` en un solo contenedor.** Más sencillo, pero mezcla componentes, usa SQLite o pide igualmente
  Postgres y no se parece a un despliegue real; tampoco deja medir ni limitar la memoria de cada componente.
- **CeleryExecutor con Redis.** Dos servicios más (broker y worker) para una carga de unas pocas tareas por hora;
  `LocalExecutor` con `PARALLELISM=4` sobra.
- **FAB auth manager con usuarios y roles en la base.** Pide el provider FAB y su modelo de permisos; para dos usuarios
  fijos (admin y un lector) en local `SimpleAuthManager` basta. Es la candidata cuando la UI salga a Internet (fase 5).
- **El provider HTTP (`HttpOperator`) con una Connection.** Pondría el token en una Connection de la base, gestionada
  desde la UI, y su manejo de un 409 es el mismo fallo genérico; `ControlClient` ya existía (lo usa la CLI) y
  distingue 409, 503 y 401.
- **Montar el socket en el scheduler** sin proxy: toda la API de Docker para el scheduler. El proxy no cierra el riesgo
  residual, pero sí la mitad de la API que no hace falta.
- **`KubernetesPodOperator` o un daemon de Docker dedicado (DinD).** Aíslan de verdad, pero piden un clúster o un
  contenedor privilegiado más; se reconsideran con el despliegue de producción (fase 5).
- **`BashOperator` con `docker run`.** Las mismas capacidades sin lista blanca y con una línea de comandos que se
  renderiza en la UI.
- **Airflow 3.4.0**, publicado el 06-11: demasiado reciente para fijar sus restricciones; se reevalúa en una PR de
  actualización.

## Consecuencias

- El mantenimiento y el backfill se programan solos con el perfil `orchestration` y los DAG despausados; sin él, siguen
  los objetivos de `make` de siempre, que hablan con el mismo plano de control.
- Un `make optimize` a mano mientras corre una tarea de Airflow le cuesta a esa tarea un intento y 10 minutos, no un
  fallo.
- `make install` y el CI instalan el grupo `airflow` y `make ci` ejecuta `make test-dags` (integridad, horarios, pools,
  lista blanca del operador).
- Los cuatro servicios de larga duración del perfil añaden 2,8 GiB de límites de memoria (más los 512 MiB del trabajo
  de inicialización, que termina); lo medido está en [docs/orchestration.md](../orchestration.md#memoria-y-arranque).
- Una tarea nueva que necesite Docker usa `StreamhouseDockerOperator` o amplía su lista blanca con un test; nunca
  `DockerOperator` a secas.
