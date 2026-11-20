# 0020. Demo pública, trazabilidad de cifras y comprobación automática de documentación

- Estado: aceptado
- Fecha: 2026-11-20

## Contexto

Al cerrar la plataforma con el despliegue de producción, la observabilidad y la paridad con Databricks, la documentación
de entrada (`README.md` y `docs/`) pasa a ser la carta de presentación técnica del proyecto. En proyectos de ingeniería
de datos es habitual que el `README.md` acumule enlaces rotos, afirmaciones de fases anteriores («en construcción»,
cifras «provisionales»), números desactualizados sin origen verificable, insignias de CI rotas cuando el repositorio es
privado o ejemplos con tokens pegados por descuido.

Además, el proyecto publica una demostración navegable (cuadro de mando, Swagger, Airflow de solo lectura y Data Docs)
y resume obligaciones del EU Data Act y del RGPD cuyas fechas de aplicación deben ser exactas y llevar un descargo
explícito.

## Decisión

1. **Trazabilidad obligatoria en `README.md` y comprobador automático en CI (`scripts/check_docs.py`):**
   - Cada fila de la tabla `## 📏 Cifras medidas` del `README.md` debe incluir en la columna `Fuente` al menos un enlace
     relativo que resuelva a una sección concreta (`docs/**/*.md#ancla`) o a un informe JSON versionado
     (`docs/perf/*.json`). Lo que no se ha medido no se escribe como cifra medida; las estimaciones van marcadas como
     proyección.
   - `scripts/check_docs.py` (solo biblioteca estándar, sin dependencias externas, ejecutado en `< 1 s`) comprueba en
     `make docs-check`, en `make repo-checks` y en el job `Repositorio` de `.github/workflows/ci.yml`:
     - existencia de todos los ficheros enlazados por ruta relativa y validez de sus anclas según las reglas de GitHub
       (incluidos acentos, símbolos eliminados como `×` y encabezados duplicados `-1`, `-2`);
     - presencia y resolución de la columna `Fuente` en `## 📏 Cifras medidas`;
     - ausencia de frases caducadas (`en construcción`, `provisional`, `qué hará`, `llegará en`, `pendiente de medir`,
       `TODO`, `TBD`) en `README.md` y `docs/*.md` (excluyendo `CHANGELOG.md`, `docs/adr/` y `docs/design/`);
     - ausencia de patrones de secretos (`dapi…`, `ghp_…`, `github_pat_…`, claves `sk_`/`pk_` y bloques de clave privada
       PEM) en toda la documentación Markdown.
   - El modo `--external` (comprobación HTTP `HEAD`/`GET` de URLs externas con plazo de 10 s) se ejecuta solo a mano y
     nunca en el CI, para no hacer los checks dependientes de la disponibilidad de sitios de terceros.
2. **Solo insignias verificables sin acceso privado:** `README.md` muestra únicamente licencia (`MIT`) y versión de
   Python (`3.12`), sin insignias de workflows de GitHub Actions que se rompen en un repositorio privado para visitantes
   sin permisos.
3. **Demo pública sin secretos en el repositorio:** no se versionan claves de API ni contraseñas en `README.md` ni en
   `docs/`. El acceso de solo lectura a Airflow (`demo`) documenta sus credenciales dentro de la interfaz del cuadro de
   mando desplegado, y la página de portabilidad usa una clave `holder` de demostración revocable y limitada por cuota
   inyectada por entorno (`STREAMHOUSE_DASHBOARD_DEMO_API_KEY`).
4. **Fechas exactas del EU Data Act y descargo legal:** tanto `README.md` como `docs/data-act-compliance.md` recogen la
   aplicabilidad general desde el **12-09-2025** (Art. 50) y acotan el **12-09-2026** exclusivamente a la obligación de
   diseño por defecto del Art. 3(1) para productos puestos en el mercado después de esa fecha, acompañados siempre de
   «sin valor de asesoramiento legal».
5. **Proyección de coste ×10 sobre precios verificados de Hetzner (`docs/costs.md`):** tanto el coste actual en
   producción (`CX53`, `35,89 €/mes` sin IVA) como la proyección a `20 000 ev/s` (`153,57 €/mes` sin IVA) citan URL y
   fecha de consulta de tarifas; las alternativas gestionadas en otras nubes se mencionan sin inventar precios.

## Alternativas consideradas

- **Usar una acción externa de revisión de enlaces (`lychee` / `markdown-link-check`) en el CI:** descartado porque añade
  una dependencia externa de terceros al workflow, no valida las reglas propias del proyecto (columna `Fuente` en
  `Cifras medidas`, frases caducadas en castellano sin falsos positivos sobre la palabra española «todo» y anclas de
  GitHub con acentos) y las comprobaciones externas provocan fallos intermitentes en CI.
- **Publicar una clave `holder` de demostración fija en el `README.md`:** descartado porque gitleaks y las políticas de
  higiene del repositorio prohíben cualquier credencial en git, incluso de demo; la clave se inyecta por configuración
  y se rota con `streamhouse api keys demo`.
- **Incluir insignias de CI y cobertura desde `shields.io`:** descartado mientras el repositorio permanezca privado
  porque devuelven error o imagen rota a cualquier lector externo.

## Consecuencias

- Ninguna PR futura puede dejar enlaces o anclas rotos, frases caducadas ni cifras del `README.md` sin origen verificado:
  tanto `tests/unit/test_check_docs.py` como `make repo-checks` y el job `Repositorio` del CI bloquean la fusión en
  menos de un segundo.
- Cualquier actualización de rendimiento o coste exige actualizar primero el documento o JSON fuente y después reflejar
  la cifra en `README.md`, manteniendo una única fuente de verdad.
- Si el propietario decide hacer público el repositorio tras publicar la versión, podrá añadir insignias de CI en una
  PR posterior sin cambiar el resto de reglas.
