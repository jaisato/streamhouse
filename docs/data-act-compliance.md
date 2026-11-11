# Cumplimiento del Data Act y del RGPD: el acceso del titular

> **Sin valor de asesoramiento legal.** Este documento relaciona lo que hace la API con los artículos que la motivan.
> No certifica nada, no interpreta el Reglamento (UE) 2023/2854 ni el RGPD para ningún caso concreto y no sustituye a
> quien tenga que valorar el cumplimiento. Los resúmenes de los artículos son propios, no literales: el texto que vale
> es el del Diario Oficial.

Esta es la primera versión, la de la PR 14: el acceso del titular a sus datos. La PR 15 añade lo que falta para
compartirlos con terceros ([Pendiente](#pendiente-para-la-pr-15)). Cómo se usa la API y lo medido están en
[api.md](api.md); por qué está hecha así, en el [ADR-0012](adr/0012-acceso-del-titular-fuentes-frescura-y-formatos.md).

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

## Fechas

El Reglamento (UE) 2023/2854 (Data Act) se publicó en el DOUE el 22-12-2023 y entró en vigor a los veinte días, el
11-01-2024. Según su Art. 50, consultado en EUR-Lex (CELEX 32023R2854) el 11-11-2026:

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
- **Las sesiones sin inicio** (`started_at` nulo: el recibo llegó antes que el inicio) son del titular. Salen al
  final con cualquier corte, y con `since` o `until`, que son cotas sobre el inicio, quedan fuera.
- **Sin columnas derivadas en el dato bruto**: `meter_values` lleva `driver_pseudo_id` sin `pepper_version`. La
  versión del pepper viaja en `session_started` y en las sesiones, y cada lectura enlaza con ellas por `session_id`.
- **Horas en UTC**: toda hora sale con `Z` y seis decimales.
- **Frescura**: `settled` (por defecto) corta en «ahora − 2 h»; `live` llega hasta ahora y marca `partial` y
  `complete_until`. El corte es estricto. En las sesiones acota el inicio, y cada sesión sale con su estado actual
  (final, energía, recibo); `is_complete` dice si todavía puede cambiar.

## Artículo, operación y evidencia

| Artículo | Qué pide (resumen propio) | Dónde | Evidencia |
|---|---|---|---|
| Data Act, Art. 4(1) | Que el titular de datos ponga a disposición del usuario los datos fácilmente disponibles **sin demora indebida** | `GET /me/data`, `GET /me/sessions` | Responden en la misma petición. Medido con el almacén sano: una página `live` de 1 000 lecturas, p50 de 66 ms; 200 páginas a 10 por segundo, sin ningún `lakehouse_unavailable` (con 1 020 ficheros del día sin compactar, 73 recibieron `busy`) ([api.md](api.md#memoria-y-rendimiento-del-acceso-a-los-datos-pr-14)). |
| Data Act, Art. 4(1) | **De la misma calidad** que la que tiene el titular de datos | Silver | Silver es la tabla validada que usa el resto de la plataforma, con todas sus columnas salvo las del proceso. |
| Data Act, Art. 4(1) | **Fácilmente y de forma segura** | Clave `Bearer` por rol | El titular sale siempre de su clave: ningún parámetro ni cursor lo cambia, y el cursor va firmado. Toda respuesta con datos personales lleva `Cache-Control: no-store`. TLS llega con el proxy de la PR 18. |
| Data Act, Art. 4(1) | **Gratuitamente** | Todas | Sin coste. El límite de 120 peticiones por minuto y clave (ráfaga de 30) es técnico, no un precio. |
| Data Act, Art. 4(1) | En un formato **completo, estructurado, de uso común y legible por máquina** | `format=json`, `ndjson`, `csv` o `parquet`, o la cabecera `Accept` | Los cuatro formatos dan los mismos valores: abiertos con DuckDB, las mismas filas en los cuatro (262 en una ronda y 395 en otra) ([api.md](api.md#lo-verificado-en-el-acceso-a-los-datos-pr-14)). |
| Data Act, Art. 4(1) | Con los **metadatos necesarios para interpretar y usar** los datos | `GET /me/data/schema` | El JSON Schema (Draft 2020-12) de cada tipo, con un `$id` versionado, y la columna `schema_version` en cada registro. |
| Data Act, Art. 4(1) | **De forma continua y en tiempo real**, cuando sea pertinente y técnicamente viable | `freshness=live` | Medido: la última lectura de una sesión en curso llega con 15–28 s de retraso en una ronda y 1,5–17 s en otra, con 12 muestras cada una ([api.md](api.md#lo-verificado-en-el-acceso-a-los-datos-pr-14)). Excepción: el simulador deja de emitir 270 s cada 10 minutos, y durante ese corte `live` va hasta 4,5 minutos por detrás. |
| Data Act, Art. 4(1) | **Por una solicitud sencilla y por medios electrónicos** | Una petición HTTP con la clave | Las claves las crea el operador con la CLI. La verificación de la identidad del conductor queda fuera del proyecto. |
| RGPD, Art. 15(1) | Derecho de acceso del interesado a sus datos personales | `GET /me/data`, `GET /me/sessions`; `GET /me` para el sujeto de la propia clave | La información del Art. 15(1)(a)–(h) (fines, destinatarios, plazos…) no la da la API. |
| RGPD, Art. 20(1) | Recibir sus datos en un formato estructurado, de uso común y de lectura mecánica, cuando el tratamiento se basa en el consentimiento o en un contrato y se efectúa por medios automatizados | Los mismos cuatro formatos | Son lecturas del proyecto que el tratamiento se basa en el contrato del servicio de carga y que los datos observados al usarlo cuentan como «facilitados» por el interesado. |
| RGPD, Art. 5(2) | Responsabilidad proactiva: poder demostrar el cumplimiento | La auditoría encadenada y `GET /admin/audit` | Cada página queda en la cadena antes de enviarse, con su número de filas. Si no se puede auditar, no se envía (503). |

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

`/health`, `/ready` y `POST /admin/audit/verify` no tratan datos personales ni declaran base legal: no llevan
ninguna de las tres cosas.

## Límites conocidos

- **`settled` va dos horas por detrás**, y `live` puede completarse después: un registro tardío puede aparecer
  detrás del cursor de un recorrido ya hecho. En la verificación, DuckDB, consultado justo después de un recorrido
  `live`, contó una lectura más que el recorrido (677 frente a 676).
- **Las páginas de sesiones no son fijas**, ni con `settled`: el corte acota el inicio y cada sesión sale con su
  estado actual, y una sesión sin inicio, cuando lo recibe, pasa a su sitio en el orden, así que un recorrido en curso
  puede no verla. Un cliente que sincroniza vuelve a leer las sesiones con `is_complete` falso
  ([api.md](api.md#frescura-y-corte)).
- **El CSV no neutraliza fórmulas**: la portabilidad debe el valor exacto. Una hoja de cálculo puede leer como
  fórmula un texto que empiece por `=`.
- **La disponibilidad tiene límites medidos** ([api.md](api.md#memoria-y-rendimiento-del-acceso-a-los-datos-pr-14)):
  - el coste de una consulta crece con los ficheros sin compactar de la partición del día;
  - cuatro consultas a la vez: una quinta espera hueco hasta 2 s, y solo recibe 503 `busy` si ninguno se libera;
  - un almacén que cae después de la pregunta previa retiene un hueco cerca de un minuto;
  - de vez en cuando, bajo carga, la auditoría no consigue a tiempo su bloqueo (503 `audit_unavailable`);
  - un cliente que no lee las respuestas retiene su memoria: el tope de conexiones y de peticiones en vuelo por clave
    es trabajo de la PR 18 (infraestructura de producción).
- **Sin TLS ni identidad del conductor.** Las claves se crean por CLI y viajan en claro en local; el proxy con TLS es
  de la PR 18.
- **El Art. 15(1)(a)–(h)**, la información sobre el tratamiento, no lo cubre la API.

## Pendiente para la PR 15

| Artículo | Qué pide (resumen propio) | Cómo lo cubrirá la PR 15 |
|---|---|---|
| Data Act, Art. 5 | Que el titular de datos ponga los datos a disposición de un tercero cuando el usuario lo pida | Concesiones del titular a una organización, con alcance, finalidad y caducidad, revocables; el tercero lee por `/grants/{grant_id}/…` |
| Data Act, Art. 6 | Que el tercero trate esos datos solo para los fines y en las condiciones acordados con el usuario | La finalidad de cada concesión, visible en la auditoría (`grant.data.read`), y su alcance por tipo |
| RGPD, Art. 20(2) | Que los datos se transmitan directamente de un responsable a otro cuando sea técnicamente posible | El acceso del tercero con su concesión. Las exportaciones con URL firmada de la PR 15 son solo para el titular: no son una transmisión entre responsables |

Además, la PR 15 trae el ancla diaria de la cadena de auditoría, fuera de la base.
