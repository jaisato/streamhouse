# 0013. Concesiones, exportaciones, barrido y memoria de la API

- Estado: aceptado
- Fecha: 2026-11-12

## Contexto

La PR 15 termina la API de portabilidad ([especificación, §7](../design/2026-11-02-streamhouse-design.md#7-servicio))
sobre lo que dejaron la base ([ADR-0011](0011-api-fastapi-postgres-y-auditoria-encadenada.md)) y el acceso del titular
([ADR-0012](0012-acceso-del-titular-fuentes-frescura-y-formatos.md)). Le faltaban cuatro cosas:

- **Compartir con un tercero**: el usuario del Data Act pide que sus datos lleguen a otra organización (Art. 5), que
  solo los use para lo acordado (Art. 6), y puede retirar su permiso cuando quiera (RGPD, Art. 7(3)).
- **Llevarse una copia**: la portabilidad del RGPD (Art. 20(1)) en ficheros completos, no página a página.
- **Lo que vence con el tiempo**: concesiones caducadas, exportaciones que deben desaparecer a su plazo y trabajos que
  se quedan a medias.
- **Una prueba fuera de la base** de que nadie recortó el final de la cadena de auditoría, que la cadena sola no ve.

Las condiciones son las de las PR anteriores:

- un solo proceso de uvicorn;
- auditar antes de responder;
- datos personales solo para su titular o para el tercero con una concesión vigente;
- un solo escritor Delta ([ADR-0005](0005-un-solo-escritor-delta-y-driver-unico.md));
- 16 GB en producción para todo.

La API todavía no está desplegada, así que su contrato puede cambiar.

La verificación en un stack real encontró además que el contenedor `api` no cabía en sus 1 024 MiB con el trabajador de
exportaciones. La causa y el arreglo son la última decisión de este ADR.

## Decisión

### Concesiones

- **Una concesión** (tabla `grants`, revisión `0002`) la crea el titular para una organización (`grantee`, el sujeto de
  sus claves `third_party`), con:
  - **alcance**: tipos de registro y, con `sessions`, las sesiones;
  - **finalidad**: de 10 a 500 caracteres, sin caracteres de control, separadores de línea ni controles de dirección,
    porque queda para siempre en la auditoría al crear la concesión y se enseña al titular (y cada lectura lleva el id
    de la concesión);
  - **`data_since`** opcional;
  - **caducidad** de 90 días como mucho (30 por defecto).
- **La caducidad se cuenta en horas absolutas**: Python lo valida y Postgres lo repite con un `CHECK` de 2 160 horas,
  que no depende de la zona de la sesión ni de un cambio de hora.
- **La revocación vale desde que se confirma**:
  - cada petición del tercero vuelve a leer la concesión, sin caché, y otra vez justo antes de entregar la página;
  - vigente es `revoked_at IS NULL AND now < expires_at`;
  - una concesión termina una sola vez, revocada o caducada.
- **404 que no distingue el motivo**: ajena, revocada, caducada o inexistente dan la misma respuesta y no se auditan. Un
  tipo fuera del alcance de una concesión vigente es 403 `out_of_scope`, auditado.
- **Ninguna búsqueda sin dueño**: el almacén busca una concesión para su titular (en cualquier estado) o para su tercero
  (solo si es suya y está vigente), nunca por id a secas.
- **El cursor queda atado a su vía**: las rutas del titular o una concesión concreta. Uno presentado en otra vía es 400.
- **El tercero lee con las mismas rutas de datos** bajo `/grants/{grant_id}/…`, con `data_since` aplicado en todas las
  páginas.

### Exportaciones

- **Asíncronas y solo del titular**: `POST /me/exports` encola, y un trabajador escribe un fichero por tipo (Parquet con
  zstd o CSV) más un `manifest.json` con las filas y el SHA-256 de cada objeto, releído del almacén. El tercero no
  exporta: ya lee de forma continua con su concesión.
- **El trabajador vive en el proceso de la API**, en un hilo, y no en Airflow:
  - una exportación termina en segundos (4,8–5,5 s en el stack, casi todo la espera del sondeo), no al siguiente tic
    de un DAG;
  - no compite por el único hueco del pool `docker_tasks` con `silver_to_gold_dbt`, que puede durar 45 minutos;
  - reutiliza la misma fábrica de conexiones y las mismas consultas que las rutas, así que el fichero trae lo que darían
    las páginas (en CSV, el mismo texto, byte a byte).
  - El precio: comparte la memoria del contenedor de la API (abajo), y un trabajo en curso cuando el proceso se para
    queda `running` hasta que el barrido lo devuelve a la cola.
- **Su propia instancia de DuckDB**, de 256 MB, salida de la misma fábrica que la de las consultas: los plazos cortos de
  httpfs, sin derrame a disco y con subidas en partes de unos 5 MiB, cuatro a la vez. No derrama porque el único sitio
  escribible del contenedor, el tmpfs de `/tmp`, es memoria del mismo contenedor. Lo que no cabe falla limpio
  (`ExportTooLarge`).
- **Un directorio por intento** (`holders/<titular>/<trabajo>/<intento>/`), para que dos intentos nunca escriban los
  mismos objetos; la limpieza borra el del trabajo entero.
- **Las URL firmadas**:
  - valen 15 minutos y nunca más que la exportación;
  - se auditan antes de firmarse (`export.url_issued`): sin auditoría no hay enlaces;
  - no se guardan en ningún sitio.
- **El tope de exportaciones abiertas** (3 por titular) es atómico: un cerrojo consultivo por titular dentro de la
  transacción. Limita la concurrencia, no el volumen: no hay cuota en el tiempo (abajo, en lo que hereda la PR 18).
- **Con el almacén caído** el trabajador no reclama (antes de reclamar pregunta a la base si hay pendientes y al
  almacén si responde), y las exportaciones esperan en la cola sin gastar intentos.
- **Un final que no se puede anotar** (la base o el cerrojo de la cadena no responden) se reintenta tres veces y, si
  sigue sin poder, el trabajo queda en curso con sus ficheros para la recuperación de los abandonados. No se marca
  fallido, porque fallar es definitivo.
- **El límite de tamaño, medido**: 300 000 filas de un tipo en Parquet y 350 000 en CSV salen; 350 000 y 400 000
  fallan limpias. Levantarlo pide un volumen de disco propio para el derrame y medirlo de nuevo (PR 18).

### Barrido y ancla diaria

`streamhouse api sweep`, cada hora desde el DAG `portability_sweep`, da cinco pasos, en este orden, y un paso que
falla no impide los siguientes:

1. audita `grant.expired` de cada concesión caducada;
2. devuelve a la cola las exportaciones de más de 30 minutos en curso (fallidas en su tercer intento);
3. marca caducadas las que pasaron su plazo de 7 días;
4. borra el directorio entero de cada caducada y de cada fallida pasados 30 minutos, y **solo después** anota el
   borrado en la fila del trabajo (`files_deleted_at`, sin auditar; si el borrado falla, el trabajo vuelve a salir en
   el barrido siguiente);
5. escribe el ancla.

El ancla diaria (`audit/anchors/<AAAA-MM-DD>.json` en el bucket de calidad) guarda las filas de la cadena y el
`row_hash` de su última fila:

- **Qué compara**: `audit verify` y `POST /admin/audit/verify` comparan la cadena con el ancla más reciente
  (`anchor_mismatch`, `anchor_unreadable`).
- **Las anclas solo avanzan**: el barrido no escribe una nueva sobre una cadena que incumple la anterior. Falla y sale
  con 1, así que el barrido de cada hora delata un recorte aunque nadie lance `audit verify`.
- **Sus límites**:
  - solo delata el recorte de quien puede escribir en la base y no en `audit/anchors/`;
  - entre dos anclas queda la cola sin anclar, que crece mientras el paso del ancla falla;
  - dos barridos a la vez pueden dejar el ancla del día unas filas por detrás.

  Hoy `api` y el barrido comparten la identidad del almacén, y el contenedor `api` lleva a la vez la contraseña de la
  base y la clave del almacén: en el stack local el ancla no separa nada. Que separe pide identidades distintas y, si el
  almacén lo admite, versionado del prefijo: es trabajo del despliegue de producción.

Con esto, **la API y sus comandos escriben en tres sitios**: Postgres, el bucket de exportaciones y el prefijo
`audit/anchors/` del bucket de calidad. Nunca escriben en el lakehouse.

### Memoria: la página atada al Top-N de DuckDB, el asignador y 1 536 MiB

La verificación de esta PR encontró que `api` no cabía con el trabajador, por dos causas medidas
([docs/api.md](../api.md#memoria-y-límites-de-las-concesiones-y-las-exportaciones-pr-15)):

- **Con más de 5 000 filas pedidas, DuckDB 1.5.6 ordena todas las del titular** en vez de guardar solo las de la página
  (Top-N). Con el máximo de entonces, 10 000, la memoria de una página crecía con el titular. Desde unas 250 000
  lecturas, cuatro páginas a la vez llenaban los 256 MB de su DuckDB, que intentaba derramar a un disco de solo lectura:
  503. Con 100 000 lecturas, la carga de referencia ya pedía 1 044–1 051 MiB.
- **Los asignadores no devolvían lo que DuckDB soltaba**: unos 455 MiB del jemalloc de DuckDB, 147 de las arenas de
  glibc y 61 del jemalloc de Arrow en un pico de 1 024. Y, tras una exportación de 300 000 filas, 129 MiB más de
  memoria anónima que no bajaron en 180 s (296 en un proceso aparte, con solo la conexión del trabajador, a los 60 s).

Lo decidido:

- **El máximo de una página es de 4 000 filas.** El ajuste no admite más de 4 999, porque la consulta pide una fila de
  más y hasta 5 000 pedidas DuckDB usa siempre Top-N, estime lo que estime. Un test saca el plan de una página del
  tamaño máximo y exige `TOP_N`. Cambia el contrato: `limit` hasta 4 000.
- **El asignador de DuckDB, en dos piezas que no son lo mismo**:
  - `DUCKDB_JE_MALLOC_CONF=narenas:4` en el entorno de `api`: cuatro arenas en vez de una por CPU de la máquina, menos
    memoria retenida en el pico. Esa variable no arranca el hilo de purga: en DuckDB 1.5.6, `background_thread:true` en
    ella lo deja apagado.
  - El ajuste de DuckDB `allocator_background_threads`, fijado al montar cada instancia de DuckDB del servicio, que sí
    arranca el hilo de purga. El hilo es del proceso y lo decide la última instancia que se abre o se cierra, así que
    cerrar una de las dos mientras la otra sigue abierta lo apaga (hoy ningún camino vivo lo hace). Un test lee su
    estado real.
- **El límite de `api` pasa de 1 024 a 1 536 MiB.** 1 024 se dimensionó en la PR 14 para una sola instancia de DuckDB;
  con dos, un contenedor que ya ha trabajado se queda en 490–650 MiB entre tandas y, con una tanda de páginas y una
  exportación a la vez, pidió 1 211–1 218 MiB. Medido con 1 536: 1 174–1 203 MiB de pico (76–78 %), sin eventos `max` ni
  swap. Esa medida, la del contenedor ya usado, es la de referencia: la de un contenedor recién creado (789 MiB) se
  queda corta.

### Migraciones y lo que entra en el hash

La revisión `0002` sigue la política de vuelta atrás de la nota del ADR-0011:

- solo añade: tablas, índices y un `CHECK` en una función propia;
- tiene su instantánea congelada;
- **no cambia lo que la cadena de auditoría hashea**. Los índices nuevos de `audit_log` (`actor_key_id`, `holder` y
  `grant_id` con `action`) no entran en `canonical_json`. El último lleva la acción porque el barrido busca, en cada
  pasada, el `grant.expired` de cada concesión caducada, y una concesión deja una fila por cada lectura.

### Qué audita y qué no

- **Se audita en la misma transacción que el cambio**: crear y revocar una concesión y pedir una exportación, con el
  `request_id` de la petición; terminarla, fallarla o caducarla, sin él, porque esas filas las escriben el trabajador y
  el barrido, sin petición.
- **Cada página del tercero** (`grant.data.read`) y del titular lleva las cotas de lo entregado: `since` y `until`
  efectivos y la clave de la primera y la última fila. Así se puede reconstruir qué recibió cada uno sin guardar los
  datos.
- **La negativa por alcance** se audita como `access.denied` con el tipo, el titular y la concesión.
- **No se auditan**:
  - las listas (`GET /me/grants`, `GET /grants`, `GET /me/exports`), como `/me`, y la consulta de una exportación que
    aún no tiene enlaces;
  - los 404 de una concesión o una exportación que no vale, el 409 `too_many_exports` (la petición no escribe nada) y
    el 410 `export_expired`;
  - el reclamo de un trabajo y su vuelta a la cola;
  - la anotación del borrado de los ficheros (`files_deleted_at`, en la fila del trabajo): la caducidad o el fallo se
    auditan, el borrado no, así que la única constancia de que se borraron datos personales está fuera de la cadena;
  - la lectura de la auditoría por un operador.
- **`audit_log` no se borra en esta fase** y guarda seudónimos sin plazo. Fijar un plazo y un recorte verificable es una
  decisión pendiente del operador.

## Alternativas consideradas

- **Exportaciones en un DAG de Airflow** (`portability_exports` cada 5 minutos, dentro del presupuesto de la tarea en
  curso). Era el plan inicial.
  - Contras: añadía hasta 5 minutos de espera y competía por el hueco de `docker_tasks` con tareas de 45 minutos;
    además, montaba otra vez la conexión y las consultas en otro contenedor.
  - Lo que tenía a favor (no tocar la memoria de `api`) resultó medible y se resolvió con el límite (abajo).
- **Una caché de concesiones.** Ahorraría una consulta por página, pero una revocación dejaría de valer «desde que se
  confirma».
- **403 para una concesión revocada o caducada.** Diría a un tercero que la concesión existe; el 404 igual en los cuatro
  casos no.
- **Guardar las URL firmadas** para devolver la misma en cada consulta. Una URL guardada es un secreto más en la base;
  firmarlas al consultar, tras auditar, no guarda nada.
- **Exportaciones también para el tercero.** Duplicaría el acceso que ya tiene con su concesión, y sacaría ficheros
  fuera de la revocación inmediata.
- **Derramar a disco en `/tmp`.** Es un tmpfs, memoria del mismo contenedor: solo movería la memoria fuera del límite de
  DuckDB. El derrame pide un volumen propio (PR 18).
- **El ancla en la propia base.** Quien recorta la cadena puede recortar también el ancla. Fuera, en el almacén, la
  separación depende de las identidades, que son de producción.
- **Para la memoria**, medidas en el mismo stack (cifras en
  [docs/api.md](../api.md#memoria-y-límites-de-las-concesiones-y-las-exportaciones-pr-15)):

  | Alternativa | Medido | Por qué no |
  |---|---|---|
  | Subir el límite sin cambiar la página | Con páginas de 10 000, un titular de 500 000 pidió 1 837 MiB y dio 196 de 200 páginas en 503 | La memoria seguía creciendo con el titular; el límite solo lo aplazaba |
  | Páginas de 5 000 | 1 022 MiB frente a 1 039 con 10 000 | Piden 5 001 filas: ya es ordenación completa |
  | `MALLOC_ARENA_MAX=2` en 1 024 MiB | El contenedor ya usado, al 88 % (897 MiB) | Por encima del 85 % de margen, y un 18–45 % más de latencia en las páginas |
  | El DuckDB del trabajador con 128 MB | 1 004 MiB con el contenedor ya usado | Fallan todas las exportaciones desde 300 000 filas, y el pico apenas baja |
  | 3 huecos en vez de 4 | 948 y 1 085 MiB, sin y con exportación | Casi no baja |
  | 1 hilo de DuckDB | 1 069 y 1 246 MiB | Peor, y la exportación tarda casi el doble |
  | Purga inmediata del jemalloc de DuckDB | 560 y 609 MiB | Un 30 % más de latencia, exportaciones hasta 3 veces más lentas, y el titular de 250 000 seguía con 154 páginas en 503 |
  | Que el trabajador comparta el semáforo de las consultas | Sin medir | Es código; queda como posibilidad |

## Consecuencias

- **El tercero ve la revocación al momento**: medido, la lectura siguiente a la revocación fue 404 a los 4 ms. Cada
  página cuesta dos lecturas de la concesión.
- **Las exportaciones comparten el proceso de la API**: un reinicio con un trabajo en curso lo deja `running` hasta que
  el barrido lo devuelve a la cola (30 minutos), y su memoria entra en el presupuesto de `api`.
- **Un titular con más de unas 300 000 lecturas de un tipo** no puede exportarlo en Parquet (350 000 en CSV) hasta que
  haya derrame a disco; un conductor que carga a diario genera del orden de 40 000 al año.
- **Un enlace firmado lo usa quien lo tenga mientras vale** (15 minutos como mucho): reenviarlo es reenviar los datos.
- **El barrido de cada hora es un detector de recortes**: tras un recorte, una base restaurada o una base recreada con
  el bucket intacto, el DAG queda en rojo hora tras hora hasta que un operador aparta las anclas a sabiendas
  ([runbook](../api.md#apartar-anclas)). No hay verificación programada de la cadena entera.
- **El barrido puede llegar tarde**: el pool `docker_tasks` tiene un hueco, y el borrado de lo caducado y el ancla
  esperan detrás de las tareas largas.
- **El log del almacén** (SeaweedFS) registra la ruta de cada directorio de exportación que vacía, con el seudónimo del
  titular. Es un log fuera del control de la API.
- **El máximo de página y el asignador son los de DuckDB 1.5.6**: una subida de versión obliga a repetir las medidas de
  memoria (los tests del plan y del hilo de purga avisan de los cambios más gruesos, no de todos).
- **`api` usa 1 536 MiB de los 16 GB de producción**, y el contenedor puede usar swap si no se le prohíbe: la política
  de swap de los servicios es de la infraestructura de producción (PR 18).
- **La PR 18 hereda**: las identidades del almacén que harían útil el ancla, el derrame de las exportaciones en un
  volumen propio, el tope de conexiones por clave, la política de swap, el DAG `portability_sweep` despausado sobre una
  base ya migrada (sin él no se barre: [docs/api.md](../api.md#el-barrido)) y una cuota de exportaciones por titular en
  el tiempo. Esta última es condición para exponer la API: el tope de 3 abiertas limita la concurrencia, no el volumen,
  y cada exportación es una copia completa de los datos del titular que se guarda 7 días en un almacén que comparte
  disco con el lakehouse.
