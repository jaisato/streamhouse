# Cumplimiento del Data Act y del RGPD

> **Sin valor de asesoramiento legal.** Este documento relaciona lo que hace la API con los artículos que la motivan.
> No certifica nada, no interpreta el Reglamento (UE) 2023/2854 ni el RGPD para ningún caso concreto y no sustituye a
> quien tenga que valorar el cumplimiento. Los resúmenes de los artículos son propios, no literales: el texto que vale
> es el del Diario Oficial.

Cubre la API de portabilidad entera: el acceso del titular a sus datos (PR 14) y, desde la PR 15, el reparto con
terceros por concesión, las exportaciones del titular y el registro de auditoría con su ancla fuera de la base. Cómo se
usa la API y lo medido están en [api.md](api.md); por qué está hecha así, en el
[ADR-0012](adr/0012-acceso-del-titular-fuentes-frescura-y-formatos.md) (el acceso) y el
[ADR-0013](adr/0013-concesiones-exportaciones-y-barrido.md) (concesiones, exportaciones y barrido).

## Alcance y vocabulario

Todos los datos son de un simulador: una red de puntos de carga de vehículos eléctricos en seis regiones de España
([local-dev.md](local-dev.md#simulador-perfil-streaming)). Es una demostración técnica sobre datos ficticios.

- **Titular**, en la API y en este documento, es el rol `holder`: el conductor que carga, identificado por su
  `driver_pseudo_id`. En el Data Act es el **usuario**: quien es propietario del producto conectado, tiene derechos de
  uso sobre él por contrato o recibe sus servicios relacionados (Art. 2(12)). En el RGPD es el **interesado**.
- **El titular de datos del Data Act** (Art. 2(13)) es el operador de la red, que trata los datos. No hay que
  confundirlo con el rol `holder`.
- Que el conductor sea «usuario» de un punto de carga que no es suyo, por recibir el servicio de carga, es una lectura
  del proyecto, no una conclusión jurídica: depende de los contratos y de a quién pertenece cada punto.
- `driver_pseudo_id` es un seudónimo (HMAC del identificador del conductor con un pepper). Un dato seudonimizado sigue
  siendo dato personal (RGPD, Art. 4(5) y considerando 26), así que se trata como tal.
- **Tercero**, en la API y en este documento, es una organización con claves del rol `third_party`, identificada por su
  sujeto (`acme-fleet`, por ejemplo). Es a quien el usuario pide que se pongan sus datos a disposición (Data Act, Art.
  5) y otro responsable del tratamiento para el RGPD (Art. 20(2)). Que la organización sea quien dice ser lo garantiza
  quien le entrega la clave, no la API.

## Fechas

El Reglamento (UE) 2023/2854 (Data Act) se publicó en el DOUE el 22-12-2023 y entró en vigor a los veinte días, el
11-01-2024. Según su Art. 50, consultado en EUR-Lex (CELEX 32023R2854) el 11-11-2026 (los Art. 5 y 6 se cotejaron allí
el 12-11-2026, y los Art. 7(3) y 20 del RGPD, CELEX 32016R0679, el mismo día):

- **Se aplica desde el 12-09-2025.** Desde esa fecha valen, entre otros, el acceso del usuario (Art. 4) y el derecho a
  compartir con terceros (Art. 5).
- **La obligación de diseño del Art. 3(1)** (que el producto conectado y sus servicios hagan los datos accesibles por
  defecto) solo alcanza a los productos y servicios puestos en el mercado **después del 12-09-2026**.

**Corrección a la especificación.** La [especificación](design/2026-11-02-streamhouse-design.md#1-problema-y-objetivo)
dice «desde septiembre de 2026 el EU Data Act les obliga» a dar acceso. Es inexacto: el acceso del Art. 4 se aplica
desde el 12-09-2025, y septiembre de 2026 es solo la fecha del Art. 3(1).

## Qué son «sus datos»

**Son del titular** exactamente:

- las filas de las cuatro tablas de Silver con su `driver_pseudo_id`, que son los tipos de `/me/data`:
  - `meter_values`: las lecturas del contador;
  - `session_started`;
  - `session_ended`;
  - `payment_receipts`;
- sus sesiones: las filas de `aggregates/charging_sessions` con su `driver_pseudo_id`, en `/me/sessions`.

**No son suyos**:

| Qué | Por qué |
|---|---|
| `silver_status_notifications` y `silver_heartbeats` | Describen el punto de carga, sin conductor. |
| Las lecturas sin `driver_pseudo_id` | Un conector en reposo: no son de nadie. |
| Bronze y la cuarentena | Son el registro crudo de Kafka, sin validar o rechazado, sin una columna `driver_pseudo_id` fiable por la que filtrar. |
| Los agregados por minuto, sitio o región | No son personales. |
| Gold | La API no lo lee (ver abajo). |

**Columnas.** Cada registro lleva todas las columnas de su tabla menos las coordenadas de Kafka y las horas del
proceso (`topic`, `partition`, `offset`, `kafka_timestamp`, `ingested_at`, `processed_at` y `produced_at`). Lleva,
además, `region` y `event_date` del lakehouse, y `schema_version`.

**Decisiones que lo concretan** (las razones y las alternativas están en el ADR-0012):

- **Una sola forma de sesión**: `/me/sessions` da las columnas del agregado más `is_complete`, y lee siempre
  `aggregates/charging_sessions`, en los dos modos de frescura. La API no lee Gold.
- **Las sesiones con `started_at` nulo** (el recibo llegó antes que el inicio) son del titular. Salen al final con
  cualquier corte, y con `since` o `until`, que son cotas sobre el inicio, quedan fuera; también bajo una concesión con
  `data_since`.
- **Sin columnas derivadas en el dato bruto**: `meter_values` lleva `driver_pseudo_id` sin `pepper_version`. La
  versión del pepper viaja en `session_started` y en las sesiones, y cada lectura enlaza con ellas por `session_id`.
- **Horas en UTC**: toda hora sale con `Z` y seis decimales.
- **Frescura**: `settled` (por defecto) corta en «ahora − 2 h»; `live` llega hasta ahora y marca `partial` y
  `complete_until`. El corte es estricto. En las sesiones acota el inicio, y cada sesión sale con su estado actual
  (final, energía, recibo); `is_complete` dice si todavía puede cambiar.

## Artículo, operación y evidencia

### El acceso del titular

| Artículo | Qué pide (resumen propio) | Dónde | Evidencia |
|---|---|---|---|
| Data Act, Art. 4(1) | Que el titular de datos ponga a disposición del usuario los datos fácilmente disponibles **sin demora indebida** | `GET /me/data`, `GET /me/sessions`; las exportaciones | Las páginas responden en la misma petición. Medido con el almacén sano: una página `live` de 1 000 lecturas, p50 de 66 ms; 200 páginas a 10 por segundo, sin ningún `lakehouse_unavailable` (con 1 020 ficheros del día sin compactar, 73 recibieron `busy`) ([api.md](api.md#memoria-y-rendimiento-del-acceso-a-los-datos-pr-14)). Una exportación pasa a terminada en 4,8–5,5 s ([api.md](api.md#las-exportaciones)). |
| Data Act, Art. 4(1) | **De la misma calidad** que la que tiene el titular de datos | Silver | Silver es la tabla validada que usa el resto de la plataforma, con todas sus columnas salvo las del proceso. |
| Data Act, Art. 4(1) | **Fácilmente y de forma segura** | Clave `Bearer` por rol y proxy TLS | El titular sale siempre de su clave: ningún parámetro ni cursor lo cambia, y el cursor va firmado. Toda respuesta con datos personales lleva `Cache-Control: no-store`. En producción (`compose.prod.yaml`), Caddy termina TLS y envía HSTS en los cuatro nombres públicos. |
| Data Act, Art. 4(1) | **Gratuitamente** | Todas | Sin coste. Los límites por clave (120 peticiones/min con ráfaga de 30 y 2 peticiones en vuelo a la vez) y por titular (10 exportaciones y 20 concesiones cada 24 horas) son cotas técnicas de disponibilidad, no un precio. |
| Data Act, Art. 4(1) | En un formato **completo, estructurado, de uso común y legible por máquina** | `format=json`, `ndjson`, `csv` o `parquet`, o la cabecera `Accept`; exportaciones en Parquet o CSV | Los cuatro formatos dan los mismos valores: abiertos con DuckDB, las mismas filas en los cuatro (262 en una ronda y 395 en otra) ([api.md](api.md#lo-verificado-en-el-acceso-a-los-datos-pr-14)). Una exportación trae un fichero por tipo, completo hasta su corte, con su manifiesto. |
| Data Act, Art. 4(1) | Con los **metadatos necesarios para interpretar y usar** los datos | `GET /me/data/schema`; el manifiesto de cada exportación | El JSON Schema (Draft 2020-12) de cada tipo, con un `$id` versionado, y la columna `schema_version` en cada registro. El manifiesto de una exportación da su `as_of`, su `schema_version` y las filas y el SHA-256 de cada fichero. |
| Data Act, Art. 4(1) | **De forma continua y en tiempo real**, cuando sea pertinente y técnicamente viable | `freshness=live` | Medido: la última lectura de una sesión en curso llega con 15–28 s de retraso en una ronda y 1,5–17 s en otra, con 12 muestras cada una ([api.md](api.md#lo-verificado-en-el-acceso-a-los-datos-pr-14)). Excepción: el simulador deja de emitir 270 s cada 10 minutos, y durante ese corte `live` va hasta 4,5 minutos por detrás. |
| Data Act, Art. 4(1) | **Por una solicitud sencilla y por medios electrónicos** | Una petición HTTP con la clave | Las claves las crea el operador con la CLI. La verificación de la identidad del conductor queda fuera del proyecto. |
| RGPD, Art. 15(1) | Derecho de acceso del interesado a sus datos personales | `GET /me/data`, `GET /me/sessions`; `GET /me` para el sujeto de la propia clave; `GET /me/grants` | `GET /me/grants` dice a qué organizaciones dio acceso el titular, con qué alcance, para qué y hasta cuándo. El resto de la información del Art. 15(1)(a)–(h) (fines, plazos…) no la da la API. |
| RGPD, Art. 20(1) | Recibir sus datos en un formato estructurado, de uso común y de lectura mecánica, cuando el tratamiento se basa en el consentimiento o en un contrato y se efectúa por medios automatizados | Las exportaciones (`POST /me/exports`) y los cuatro formatos de las páginas | Una exportación de los cinco tipos en Parquet o CSV: en el stack, los 30 ficheros de seis exportaciones dieron el SHA-256 y las filas de su manifiesto ([api.md](api.md#lo-verificado-en-las-concesiones-y-las-exportaciones-pr-15)). Que el tratamiento se basa en el contrato del servicio de carga y que los datos observados al usarlo cuentan como «facilitados» por el interesado son lecturas del proyecto. |

### El reparto con terceros

| Artículo | Qué pide (resumen propio) | Dónde | Evidencia |
|---|---|---|---|
| Data Act, Art. 5(1) | A petición del usuario, que el titular de datos ponga a disposición de un tercero los datos fácilmente disponibles y sus metadatos, sin demora indebida, con la misma calidad, con facilidad y seguridad, gratis para el usuario, en un formato completo, estructurado, de uso común y legible por máquina y, cuando proceda, de forma continua y en tiempo real | `POST /me/grants` (la petición del usuario); `GET /grants/{grant_id}/data` y `/sessions` (el acceso del tercero) | El tercero lee con las mismas rutas, formatos, esquemas y frescuras que el titular, mientras dura la concesión y desde su `data_since`. En el stack, el tercero leyó en la misma petición (páginas de 10 lecturas en 50–80 ms) y solo filas del titular de su concesión ([api.md](api.md#lo-verificado-en-las-concesiones-y-las-exportaciones-pr-15)). Las condiciones entre el titular de datos y el tercero (Art. 8 y 9: compensación, condiciones justas) no las cubre la API. |
| Data Act, Art. 6(1) | Que el tercero trate los datos solo para la finalidad y en las condiciones acordadas con el usuario, y los suprima cuando ya no sean necesarios para esa finalidad | La finalidad (`purpose`) y el alcance de cada concesión; `grant.created` y `grant.data.read` en la auditoría | La finalidad queda escrita en la concesión y en su fila `grant.created`, y cada página que lee el tercero queda en la cadena (`grant.data.read`) con la concesión, el tipo, las filas y las cotas de lo entregado: se puede reconstruir qué recibió y bajo qué finalidad. Lo que haga el tercero después, y que suprima los datos, no lo puede ver ni impedir el sistema: es su obligación y del contrato con el usuario. |
| Data Act, Art. 6(2) | Lo que el tercero no puede hacer: dificultar las decisiones del usuario, elaborar perfiles, a menos que sea necesario para prestar el servicio solicitado por el usuario, pasar los datos a otro tercero (salvo por contrato con el usuario) o a un guardián de acceso, desarrollar con ellos un producto competidor, perjudicar la seguridad del producto, saltarse las medidas sobre secretos comerciales o impedir que un consumidor los comparta | Ninguna operación: es contractual | La API acota lo que llega al tercero (alcance, `data_since`, caducidad, revocación inmediata) y deja constancia de lo entregado, pero no puede impedir ninguna de esas conductas una vez entregados los datos. |
| RGPD, Art. 7(3) | Retirar el consentimiento en cualquier momento, sin afectar a la licitud de lo anterior, y que sea tan fácil retirarlo como darlo | `DELETE /me/grants/{grant_id}` | Revocar es una petición, como conceder. Vale desde que se confirma: medido, la lectura siguiente del tercero dio 404 a los 4 ms de la revocación ([api.md](api.md#las-concesiones)). Lo leído antes sigue en la auditoría. Que la base del tratamiento del tercero sea el consentimiento es una lectura del proyecto: puede ser otra. |
| RGPD, Art. 20(2) | Que los datos se transmitan directamente de un responsable a otro, cuando sea técnicamente posible | El acceso del tercero con su concesión | El tercero lee directamente de la API, sin pasar por el titular. Las exportaciones con enlace firmado son solo para el titular: no son una transmisión entre responsables. |

### La responsabilidad proactiva y la conservación

| Artículo | Qué pide (resumen propio) | Dónde | Evidencia |
|---|---|---|---|
| RGPD, Art. 5(1)(e) | Limitación del plazo de conservación: no mantener los datos más tiempo del necesario | `STREAMHOUSE_STREAMING_SILVER_RETENTION_DAYS`, caducidad de concesiones y exportaciones, y `VACUUM` semanal | En producción (`compose.prod.yaml`), la operación diaria `retention` fija 90 días para Silver, los agregados en streaming y `charging_sessions` (`0` en local, donde no caducan por defecto), 30 días en Bronze y 90 en la cuarentena; el `VACUUM` semanal elimina físicamente los ficheros pasados 7 días ([streaming.md](streaming.md#retención)). Las concesiones duran como máximo 90 días y los ficheros de una exportación terminada se borran a los 7 días (`STREAMHOUSE_API_EXPORT_RETENTION_DAYS`). |
| RGPD, Art. 5(2) | Responsabilidad proactiva: poder demostrar el cumplimiento | La auditoría encadenada, `GET /admin/audit`, `audit verify` y el ancla diaria | Cada página (del titular o del tercero), cada concesión y su revocación, cada exportación pedida y cada entrega de enlaces quedan en la cadena antes de responder, y si no se pueden auditar no se hacen (503); la caducidad de una concesión o de una exportación, cuando el barrido la recoge (la de la concesión trae su `expires_at`), y el final de cada exportación, cuando el trabajador lo anota. La cadena delata una fila editada o borrada, y el ancla diaria, fuera de la base, un recorte del final ([Lo que demuestra el registro](#lo-que-demuestra-el-registro-de-auditoría)). |

### La base legal en el OpenAPI

Toda operación que trata un identificador personal lleva su base legal en `x-legal-basis` (`docs/openapi.json`) y
la marca `x-personal-data`, y responde con `Cache-Control: no-store`. Declarar una base legal no es responder con
datos personales: `/me/data/schema` declara la suya, pero es un esquema estático sin datos personales, así que va sin
`x-personal-data` ni `no-store`. Un test pone cada operación en exactamente una de las tres clases.

| Operación | `x-legal-basis` | Datos personales (`x-personal-data`, `no-store`) |
|---|---|---|
| `GET /me/data`, `GET /me/sessions` | `Data Act Art. 4(1)`, `GDPR Art. 15`, `GDPR Art. 20(1)` | Sí |
| `GET /me` | `GDPR Art. 15(1)` | Sí |
| `GET /admin/audit` | `GDPR Art. 5(2)` | Sí |
| `GET /me/data/schema` | `Data Act Art. 4(1) (metadatos necesarios para interpretar los datos)` | No |
| `POST /me/grants` | `Data Act Art. 5(1)`, `GDPR Art. 7(3)` | Sí |
| `DELETE /me/grants/{grant_id}` | `Data Act Art. 5(1)`, `GDPR Art. 7(3)` | No: responde 204 sin cuerpo |
| `GET /me/grants` | `GDPR Art. 15(1)` | Sí |
| `GET /grants` | `Data Act Art. 5(1)` | Sí |
| `GET /grants/{grant_id}/data`, `GET /grants/{grant_id}/sessions` | `Data Act Art. 5(1)`, `Data Act Art. 6(1)`, `GDPR Art. 20(2)` | Sí |
| `POST /me/exports`, `GET /me/exports`, `GET /me/exports/{export_id}` | `Data Act Art. 4(1)`, `GDPR Art. 20(1)` | Sí |

`/health`, `/ready` y `POST /admin/audit/verify` no tratan datos personales ni declaran base legal: no llevan
ninguna de las tres cosas.

## Lo que demuestra el registro de auditoría

- **Qué guarda**: una fila por acción, encadenada con SHA-256 con la anterior. Cada página entregada (`data.read`,
  `sessions.read`, `grant.data.read`) lleva el tipo, el formato, la frescura, el número exacto de filas, el corte y las
  cotas de lo entregado: `since` y `until` efectivos y la clave de la primera y la última fila. Las concesiones, sus
  revocaciones y caducidades, las exportaciones y cada entrega de enlaces firmados tienen su fila
  ([api.md](api.md#auditoría-encadenada)).
- **Qué no guarda**: los datos entregados, las URL firmadas, las listas de concesiones y exportaciones, la consulta de
  una exportación que aún no tiene enlaces, los 404 de una concesión o una exportación que no vale, el 409 de una
  exportación de más ni el 410 de una caducada, el reclamo de un trabajo de exportación por el trabajador y su vuelta a
  la cola, el borrado de los ficheros de una exportación (lo anota la columna `files_deleted_at` de su fila, fuera de
  la cadena), ni la lectura de la auditoría por un operador ([la lista entera](api.md#auditoría-encadenada)).
- **El ancla diaria**: el barrido guarda cada día, en el bucket de calidad, cuántas filas tiene la cadena y el hash de
  la última, y no escribe una nueva sobre una cadena que incumple la anterior. `audit verify` compara la cadena con la
  más reciente.
- **Comprobado en el stack**: con las dos últimas filas borradas saltándose los disparadores, `audit verify` dio
  `anchor_mismatch`, el barrido siguiente falló sin tocar el ancla, y un objeto que no es un ancla en su clave dio
  `anchor_unreadable` ([api.md](api.md#lo-verificado-en-las-concesiones-y-las-exportaciones-pr-15)).

## Límites conocidos

- **`settled` va dos horas por detrás**, y `live` puede completarse después: un registro tardío puede aparecer
  detrás del cursor de un recorrido ya hecho. En la verificación, DuckDB, consultado justo después de un recorrido
  `live`, contó una lectura más que el recorrido (677 frente a 676).
- **Las páginas de sesiones no son fijas**, ni con `settled`: el corte acota el inicio y cada sesión sale con su
  estado actual, y una sesión con `started_at` nulo, cuando recibe su inicio, pasa a su sitio en el orden, así que un
  recorrido en curso puede no verla. Un cliente que sincroniza vuelve a leer las sesiones con `is_complete` falso
  ([api.md](api.md#frescura-y-corte)).
- **El CSV no neutraliza fórmulas**: la portabilidad debe el valor exacto. Una hoja de cálculo puede leer como
  fórmula un texto que empiece por `=`.
- **La disponibilidad tiene límites medidos** ([api.md](api.md#memoria-y-rendimiento-del-acceso-a-los-datos-pr-14)):
  - el coste de una consulta crece con los ficheros sin compactar de la partición del día;
  - cuatro consultas a la vez: una quinta espera hueco hasta 2 s, y solo recibe 503 `busy` si ninguno se libera;
  - una página trae como mucho 4 000 filas, y un recorrido largo pide más páginas
    ([por qué](api.md#memoria-y-límites-de-las-concesiones-y-las-exportaciones-pr-15));
  - un almacén que cae después de la pregunta previa retiene un hueco cerca de un minuto;
  - de vez en cuando, bajo carga, la auditoría no consigue a tiempo su bloqueo (503 `audit_unavailable`);
  - un cliente lento queda acotado a `STREAMHOUSE_API_MAX_IN_FLIGHT_PER_KEY` (2 peticiones en vuelo por clave, liberadas
    al terminar de enviar el cuerpo) y todo el proceso a `STREAMHOUSE_API_LIMIT_CONCURRENCY` (48).
- **Una exportación derrama a disco dentro de un tope**: el DuckDB del trabajador usa el volumen propio `api-spill`
  (`max_temp_directory_size` de 8 GB por defecto) para ordenar titulares grandes que no caben en sus 256 MB de RAM, y
  toca `heartbeat_at` cada 60 s mientras escribe; si supera los 8 GB de derrame falla con un texto claro
  ([api.md](api.md#las-exportaciones)). Además, cada titular tiene un tope de 3 abiertas y 10 pedidas cada 24 horas
  (`STREAMHOUSE_API_MAX_EXPORTS_PER_DAY`), y de 20 concesiones creadas cada 24 horas
  (`STREAMHOUSE_API_MAX_GRANTS_PER_DAY`).
- **La prueba del borrado de una exportación no está en la cadena.** La cadena guarda su caducidad (`export.expired`) o
  su fallo, pero que sus ficheros se borraron solo lo dice la columna `files_deleted_at` de su fila, que se puede editar
  fuera de la cadena: el sistema no puede demostrar con la cadena que borró a su plazo ([api.md](api.md#el-barrido)).
- **Un enlace firmado lo puede usar quien lo tenga mientras vale** (15 minutos como mucho, y nunca más que la
  exportación), firmado en producción con una identidad exclusiva (`signer`) que solo puede leer el bucket `exports`:
  reenviarlo es reenviar ese objeto. La API audita cada entrega de enlaces, no cada descarga.
- **La cola de la cadena entre dos anclas no la cubre ninguna**: hasta una hora con el barrido de cada hora, y más si el
  barrido espera su turno en Airflow o si el paso del ancla falla. En desarrollo local una única identidad de almacén y
  el rol dueño de Postgres sirven a todos los contenedores; en producción (`compose.prod.yaml`), `api` corre con el rol
  de servicio `streamhouse_app` (sin `UPDATE`, `DELETE`, `TRUNCATE` ni permiso para quitar disparadores en `audit_log`)
  y con su propia identidad S3 sin escritura en `quality/audit/anchors/`, mientras que el barrido usa la identidad
  `tasks`. Nadie verifica la cadena entera de forma programada: `audit verify` se lanza a mano.
- **El pepper de los seudónimos puede rotarse** (`pepper_version`): el mismo conductor pasa a tener otro
  `driver_pseudo_id`. Sus claves, concesiones y exportaciones siguen atadas al anterior y no ven los datos nuevos, y la
  auditoría guarda los dos sin enlazarlos. La API no gestiona la rotación.
- **El log del almacén registra seudónimos.** Al borrar los ficheros de una exportación, SeaweedFS escribe en su propio
  log la ruta del directorio, con el seudónimo del titular. No es un log de la API: quien guarde los logs del almacén
  guarda seudónimos ([api.md](api.md#logs)).
- **La auditoría no tiene plazo de conservación**: a diferencia de Silver y las sesiones (90 días en producción), la
  cadena `audit_log` no se recorta y conserva seudónimos sin límite. Fijar un plazo y un recorte verificable sigue
  siendo una decisión pendiente del operador del servicio.
- **La finalidad es texto libre**: la API la guarda y la audita, pero no comprueba que el tercero la cumpla
  (Art. 6(1) y 6(2), arriba).
- **Sin verificación de identidad del conductor ni de la organización en la propia API.** Las claves se emiten por CLI;
  en local viajan en claro por loopback y en producción viajan cifradas tras Caddy (TLS con HSTS).
- **El Art. 15(1)(a)–(h)**, la información sobre el tratamiento, no lo cubre la API, salvo a quién dio acceso el propio
  titular (`GET /me/grants`).
