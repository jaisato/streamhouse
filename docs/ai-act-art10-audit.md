# Auditoría del Art. 10 del Reglamento de IA

> **Sin valor de asesoramiento legal.** Este documento es la metodología técnica del proyecto para un informe que se
> escribe solo. No certifica nada, no interpreta el Reglamento (UE) 2024/1689 para ningún caso concreto y no sustituye
> a quien tenga que valorar el cumplimiento.

Cada día, el DAG `art10_bias_report` (04:30 UTC) y el objetivo `make art10-report DATE=<día>` escriben un informe sobre
el día anterior frente a la semana previa, en `s3://quality/art10/date=<D>/report.json` y `report.md`. Este documento
explica qué mira, cómo y qué no puede decir. Las decisiones técnicas están en el
[ADR-0010](adr/0010-great-expectations-y-metodologia-del-art-10.md); la validación de datos fila a fila, en
[quality.md](quality.md).

## Alcance: qué datos son estos

El simulador genera todos los datos de este proyecto ([docs/local-dev.md](local-dev.md#simulador-perfil-streaming)):
una red de carga de vehículos eléctricos en seis regiones de España. El Art. 10 se refiere a los conjuntos de datos de
entrenamiento, validación y prueba de sistemas de IA de alto riesgo; este proyecto no entrena ningún modelo. Lo que el
informe audita es la tabla Gold de sesiones y de lecturas que un modelo así usaría como materia prima
(`fact_charging_session`, `fact_meter_reading_1min`), las fuentes de las que salen (Bronze, la cuarentena) y la
referencia de la red: **metodología aplicada a datos simulados**, útil como demostración. Sobre datos reales, las
conclusiones y los umbrales habría que revisarlos.

## Qué pide el Art. 10 sobre los conjuntos de datos

Resumen propio, no literal, del artículo 10 (gobernanza de los datos), consultado el 08-11-2026 en
[artificialintelligenceact.eu/article/10](https://artificialintelligenceact.eu/article/10/); esa fuente muestra el artículo
con modificaciones del Reglamento ómnibus digital, así que el texto en vigor y sus fechas de aplicación deben
comprobarse en el Diario Oficial. A grandes rasgos, para los sistemas de alto riesgo entrenados con datos:

- **Datos de entrenamiento, validación y prueba** sujetos a prácticas de gobernanza adecuadas (apartado 2): las
  decisiones de diseño, el origen y la recogida de los datos, la preparación (limpieza, agregación…), las hipótesis
  sobre lo que miden, la disponibilidad y suficiencia de los conjuntos y, en especial, el examen de posibles sesgos
  (letra f), las medidas para detectarlos y mitigarlos (letra g) y la identificación de lagunas o deficiencias que
  impidan cumplir (letra h).
- **Calidad** (apartado 3): pertinentes, suficientemente representativos y, en la medida de lo posible, sin errores y
  completos para la finalidad prevista, con las propiedades estadísticas adecuadas también respecto a las personas o
  grupos a los que se aplica el sistema; se puede cumplir a nivel de un conjunto o de una combinación de ellos.
- **Contexto** (apartado 4): las características del entorno geográfico, contextual, de comportamiento o funcional en el
  que se usará el sistema.

## Cómo lo aborda el informe

| Exigencia del artículo | Métrica del informe | Qué comprueba |
|---|---|---|
| Representatividad por grupo/ámbito geográfico (ap. 2 f y h, ap. 3 y 4) | `region_share_max_gap_pp` | La cuota de sesiones de cada región frente a su cuota de conectores en la red (`detail.gaps_pp`) |
| Estabilidad de las propiedades estadísticas (deriva) | `psi_energy_kwh`, `psi_duration_min`, `psi_price_total`, `psi_avg_power_w` | El PSI de cada variable contra los siete días anteriores |
| Ausencia de datos y lagunas (ap. 2 h, ap. 3) | `missing_energy_kwh`, `missing_price_total`, `unknown_site_key` | La proporción de sesiones del día sin energía, sin precio o con el sitio desconocido |
| Errores de origen (ap. 3) | `malformed_rate` | La tasa de registros en cuarentena sobre los ingeridos en Bronze, si supera el 1 % y el doble de la referencia |

El informe no examina sesgos sobre personas: no hay atributos protegidos en estos datos (los conductores solo tienen un
seudónimo) y la región es la única dimensión de grupo disponible. Eso es una limitación del simulador, no una conclusión.

## Metodología

**Día evaluado y referencia.** El día evaluado D es ayer (UTC); la referencia son los siete días anteriores (D−7 … D−1).
Un día «observado» en una fuente es un día con alguna fila: para sesiones, por `start_date_key`; para lecturas, por
`date_key`; para Bronze, por `ingest_date`. **Cada métrica mira su propia fuente** (las PSI de sesiones, las sesiones; la
de potencia, las lecturas; la tasa de malformados, Bronze): una fuente corta anula solo sus métricas, nunca las de las
demás. Un día cuenta como observado aunque tenga una sola sesión: es una simplificación aceptada, que puede dar por
completa una ventana muy pobre (el aviso está en los mínimos de filas de cada métrica).

**Sesiones del día.** Las que empiezan ese día (`start_date_key = D`), más las de inicio desconocido cuyo `updated_at`
cae ese día, igual que en la [validación](quality.md#las-ocho-suites).

**PSI (índice de estabilidad de la población).** Para cada variable, `Σ (a − e) · ln(a / e)` sobre 10 bins iguales en
frecuencia de la **referencia**, con `a` y `e` las proporciones actual y esperada, ambas con un suelo de ε = 1e-4.
Bins cerrados por la derecha con cortes en cuantiles *nearest-rank* (valores reales de la referencia, calculados con
aritmética entera, por eso un recálculo con la interpolación de pandas da bordes algo distintos). Un corte igual al
máximo se elimina, y una referencia constante da un solo bin. Un PSI mayor que 0,2 es `breach`. Sobre `ROW_SAMPLE_SIZE`
(200 000) filas, el reservorio con semilla 42 acota el coste; las filas que se comparan son la muestra.

**Cuota por región.** Por cada región, la cuota de las sesiones del día menos la cuota de los conectores de
`reference/charge_points`, en puntos porcentuales (redondeada a seis decimales antes de comparar con la tolerancia, para
que el ruido de coma flotante no marque un 10,000000000000004). La mayor diferencia absoluta es la métrica; un `breach` si
pasa de 10 pp. **Los conectores son el censo de la red, no una muestra**: el mínimo de 500 filas de referencia no se les
aplica, porque si no, una red pequeña nunca tendría veredicto. Una región con sesiones pero sin conectores cuenta contra 0 %:
por encima de la tolerancia es `breach`; por debajo, `insufficient_data` (la referencia no describe esa región), nunca
`pass`.

**Ausencias.** Proporción de las sesiones del día sin `energy_kwh`, sin `price_total` y con `site_key` desconocido.
`breach` por encima del 1 %.

**Tasa de malformados.** Cuarentena sobre Bronze por `ingest_date` del día. `breach` solo si supera el 1 % **y** el
doble de la tasa de la referencia. Necesita la historia de Bronze: en un backfill toda la historia entra en un solo día
de ingesta, así que sobre historia simulada esta métrica queda en `insufficient_data` (es lo correcto: la tasa de errores
de ese día se mide con el día en el que se ingirió). Las demás métricas no dependen de Bronze.

**Muestras pequeñas.** Con menos de 100 filas en D o de 500 en la referencia, una métrica es `insufficient_data` (nunca
`pass`, nunca un PSI infinito o NaN). Motivos en `detail.reason` y en el `Motivo` del Markdown: `too_few_current_rows`,
`too_few_reference_rows`, `incomplete_reference_window`, `no_connectors_in_reference`, `region_without_connectors`,
`rate_not_a_number` y `no_marts`. Este último distingue «Gold no existe» (se borró o se movió tras la primera
construcción) de «un día con cero sesiones»: todas las métricas de Gold (todas menos la tasa de malformados) quedan en
`insufficient_data` con `value=None` y el comando avisa por stderr de que no encontró Gold. Las filas de `detail`
(`current_rows`, `reference_rows`) del PSI son **conteos de la muestra**, con tope de 200 000 valores por serie, no de la
partición entera. Una sesión sin región se deja fuera de las cuotas por región y se cuenta en `detail.null_regions`.

El Markdown da las tasas como porcentajes (`2,63 %`), la brecha por región en `pp`, el PSI como número y una columna
`n` con las filas que usó la métrica (la muestra, en el PSI; `—` si no aplica).

| Métrica | Umbral | Severidad para la tarea |
|---|---|---|
| PSI (cada variable) | > 0,2 | `breach`: la tarea falla (salida 3) |
| Brecha de cuota por región | > 10 pp | `breach` |
| Ausencias | > 1 % | `breach` |
| Tasa de malformados | > 1 % y > 2 × referencia | `breach` |

La tarea es roja solo por `breach` (`--fail-on-breach`). El informe se escribe siempre y `insufficient_data` deja la tarea
en verde.

## Lo que el informe no puede decir (límites)

- **Es un simulador.** Los umbrales son valores por defecto documentados en el ADR-0010; sobre una red real habría que
  calibrarlos (sobre todo la tolerancia de 10 pp y el PSI de 0,2, que es la convención habitual, no una norma).
- **La referencia de la cuota por región es la red, no la demanda.** Compara las sesiones con la cantidad de conectores;
  una región con mucha más demanda por conector da una brecha real sin que haya ningún problema.
- **Un día contra una semana.** Un festivo o un fin de semana desplazan la distribución sin que nada vaya mal.
- **Una sola dimensión de grupo** (región), por lo dicho arriba.
- **Una ventana por fuente, con un día «observado» laxo.** Una fuente con una sola sesión un día ya cuenta para
  completar la ventana.
- **La muestra de 200 000 filas** cambia si la tabla se compacta: un PSI puede variar levemente entre dos ejecuciones sin
  que los datos hayan cambiado.
- **Bronze particiona por `ingest_date`.** En un backfill, la tasa de malformados no se puede comparar con los días
  anteriores: toda la historia queda en un solo día de ingesta.

## El informe sobre datos simulados

Medido el 08-11-2026 en un proyecto de compose aislado, con historia generada con `streamhouse produce --backfill-from
… --backfill-to …` y el tiempo de retención subido solo en ese proyecto ([local-dev.md](local-dev.md#backfill)): ocho
días a 5 ev/s (2026-10-31 a 2026-11-07, 3 494 940 eventos, 136 conectores en las seis
regiones) y, aparte, un día a 50 ev/s (2026-10-25, 4 379 576 eventos). Es una cantidad pequeña de días de un
simulador; las cifras muestran el comportamiento del informe, no el de una red real.

Informe de **2026-11-07** frente a 2026-10-31 … 2026-11-06, escrito por `art10_bias_report` (tarea en rojo por el
`breach`, salida 3):

| Métrica | Valor | Umbral | Veredicto |
|---|---:|---:|---|
| PSI de `energy_kwh` | 0,0058 | 0,2 | pasa |
| PSI de `duration_min` | 0,0049 | 0,2 | pasa |
| PSI de `price_total` | 0,0037 | 0,2 | pasa |
| PSI de `avg_power_w` | 0,0204 | 0,2 | pasa |
| Brecha de cuota por región | 1,77 pp | 10 pp | pasa (BCN +1,77; BIO −0,71; MAD −0,52; SVQ −0,92; VLC +0,78; ZAZ −0,41) |
| Sin `energy_kwh` | 2,63 % (50 de 1 899) | 1 % | **incumple** |
| Sin `price_total` | 2,63 % | 1 % | **incumple** |
| `site_key` desconocido | 0 % | 1 % | pasa |
| Malformados | — | 1 % y 2 × referencia | `insufficient_data` |

La `breach` no es un sesgo: 39 de las 50 sesiones sin datos empezaron en la última hora del día 2026-11-07 y se quedaron
abiertas porque la historia generada se corta a medianoche del 8, sin su `SessionEnded` ni su recibo. El resto, y el
2,30 % del 2026-11-06, no se han desglosado; el backfill horario, que recupera los eventos muy tardíos, no se pudo
ejecutar sobre esta historia (concentrada en 20 minutos de ingesta), porque agota la memoria del ejecutor de Spark. En
los demás días la tasa fue del 0,32 al 1,14 %.

Los malformados quedan en `insufficient_data`: toda la historia se ingirió el 2026-11-08, así que Bronze no tiene filas
para el día evaluado ni para la ventana (`too_few_current_rows`), como se explica arriba.

Informe de **2026-11-05** frente a 2026-10-30 … 2026-11-04 (`--reference-days 6`): ninguna métrica incumple, y el estado
es `insufficient_data` solo por los malformados. PSI 0,0043, 0,0033, 0,0041 y 0,0249; brecha 1,17 pp; ausencias 0,42 %.

### ¿Sigue la cuota de sesiones a la de conectores?

Por día y región, la diferencia en puntos porcentuales entre la cuota de sesiones y la de conectores, con
BCN 11,76 %, BIO 11,76 %, MAD 41,18 %, SVQ 11,76 %, VLC 17,65 % y ZAZ 5,88 % de los conectores:

| Día | BCN | BIO | MAD | SVQ | VLC | ZAZ | Sesiones |
|---|---:|---:|---:|---:|---:|---:|---:|
| 2026-10-31 | −0,03 | −0,46 | +0,68 | −1,12 | +1,11 | −0,18 | 1 823 |
| 2026-11-01 | −0,05 | −0,43 | −0,58 | +1,31 | +0,23 | −0,49 | 1 835 |
| 2026-11-02 | −0,34 | −0,92 | +0,60 | +0,13 | +0,76 | −0,22 | 1 891 |
| 2026-11-03 | +0,75 | −0,79 | −0,19 | +0,54 | +0,38 | −0,69 | 1 886 |
| 2026-11-04 | +1,07 | +0,19 | −1,32 | −0,48 | +1,09 | −0,55 | 1 932 |
| 2026-11-05 | +0,11 | −0,69 | +1,17 | −0,37 | +0,00 | −0,21 | 1 887 |
| 2026-11-06 | +0,97 | −0,07 | −1,20 | −0,18 | +0,25 | +0,22 | 1 916 |
| 2026-11-07 | +1,77 | −0,71 | −0,52 | −0,92 | +0,78 | −0,41 | 1 899 |
| **media** | +0,53 | −0,48 | −0,17 | −0,14 | +0,58 | −0,32 | |

No hay una brecha sistemática: las medias por región están entre −0,48 y +0,58 pp, el máximo diario es 1,77 pp (frente a
los 10 pp de tolerancia) y el signo cambia de un día a otro, lo que encaja con la variación de muestreo de unas 1 900
sesiones al día. La cuota de sesiones del simulador sigue la de conectores, así que la referencia se queda en la
cuota de conectores ([ADR-0010](adr/0010-great-expectations-y-metodologia-del-art-10.md)). Es una red pequeña de un simulador;
sobre una red real habría que repetir esta comparación antes de confiar en la tolerancia de 10 pp.

## Quién lo revisa y cada cuánto

En este proyecto de demostración lo revisa quien lo mantiene. En una organización real, una persona con responsabilidad
sobre la calidad de los datos (y, para Art. 10, sobre el sistema que los usa):

- **Cada día**: mirar el estado de `art10_bias_report` (rojo en `breach`, verde en lo demás) y, si hay un `breach`, leer
  `report.md` y `detail` en `report.json`.
- **Cada semana**: leer los informes de la semana; las métricas en `insufficient_data` repetidas también dicen algo
  (fuente que no llega, volumen demasiado bajo).
- **Cuando cambian los datos o el código**: un cambio en el simulador o en la tubería puede mover las métricas sin que
  el comportamiento real cambie; revisar antes de dar por buenos los umbrales.

Una tarea roja por un fallo puntual del almacén (código 2) se relanza a mano
([quality.md](quality.md#códigos-de-salida)): el informe de ese día se sobrescribe.
