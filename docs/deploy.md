# Despliegue en producción

Guía operativa de los pasos manuales que requieren credenciales externas, facturación en Hetzner Cloud, registros DNS o
configuración de GitHub. La arquitectura de red, identidades y volúmenes está en [architecture.md](architecture.md); el
flujo automático de publicación por etiqueta y vuelta atrás, en [release.md](release.md); la operación diaria, las
copias nocturnas, la restauración y la rotación de secretos, en el [runbook de producción](runbook.md#producción); y las
decisiones de diseño, en el [ADR-0017](adr/0017-infraestructura-de-produccion-en-un-servidor.md) y el
[ADR-0018](adr/0018-release-por-etiqueta-y-despliegue-por-digest.md).

## Decisiones previas del propietario

Antes del primer paso conviene confirmar estas elecciones de coste y alcance:

- **Tipo de servidor (`server_type`)**: por defecto `cx53` (16 vCPU x86, 32 GB de RAM, 320 GB NVMe), donde la suma de
  límites de larga duración (`22 976 MiB`) más una tarea efímera de Airflow (`1 536 MiB`) queda en `24 512 MiB`, dentro
  del tope de `29 696 MiB` (`32 GiB − 3 GiB` reservados al sistema). Coste orientativo en Hetzner Cloud: `29,99 €/mes`
  con IPv4 primaria + `5,90 €/mes` de copias automáticas del proveedor (20 % del servidor) = **35,89 €/mes sin IVA**
  (**43,43 €/mes con 21 % de IVA**). La alternativa `cx43` (8 vCPU, 16 GB, 160 GB, `19,69 €/mes` sin IVA con copias)
  exige rebajar antes los montones de Spark y volver a medir la carga sostenida; `cax31` es `arm64` y las imágenes se
  publican para `linux/amd64`.
- **Copia fuera del proveedor**: para datos sintéticos de demostración basta la copia nocturna local de 7 días en
  `/var/backups/streamhouse` (`rclone` + `pg_dump` + enlaces duros) combinada con Hetzner Backups del volumen del
  servidor. Si en el futuro se alojan datos que no sean de demostración, añade un destino externo en otro proveedor o
  cuenta (por ejemplo, Hetzner Storage Box o S3 externo).
- **Ensayo de compilación en Actions antes de `v0.1.0`**: recomendado (`rehearsal=true`, ~14–22 min facturados ≈
  `0,10 $`), porque comprueba el disco del runner, el escaneo de Trivy con la base del día y deja caliente la caché
  `:buildcache` en GHCR antes de lanzar la etiqueta real.
- **Visibilidad de los paquetes en GHCR y segunda versión**: los tres paquetes `ghcr.io/jaisato/streamhouse-*` nacen
  privados y enlazados al repositorio (recomendado mantenerlos privados, dado que incorporan el código de la
  aplicación). **No empujes a mano ninguna imagen `ghcr.io/jaisato/streamhouse-*` antes de la primera etiqueta**, pues
  un paquete creado fuera de Actions impide después que `GITHUB_TOKEN` publique sin conceder acceso manual. La vuelta
  atrás real se ensaya cuando salga la siguiente versión natural del proyecto.

## Lo que queda en manos del dueño

Ejecuta estos pasos en orden desde tu estación de trabajo:

1. **Proyecto y token de Hetzner**: en la consola de Hetzner Cloud → proyecto nuevo → *Security* → *API tokens* →
   permisos de lectura y escritura (`Read & Write`). En tu shell local:

   ```bash
   export HCLOUD_TOKEN=...   # nunca lo guardes en el repositorio ni lo pegues en logs
   ```

   **Qué se ve al acabar**: nada en salida; `test -n "$HCLOUD_TOKEN" && echo OK` imprime `OK`.

2. **Disponibilidad del tipo de servidor**: consola de Hetzner → *Add server* → ubicación `nbg1` (o, si no hay hueco,
   `hel1` o `fsn1`) y comprueba que el tipo elegido (`cx53` por defecto) aparece seleccionable sin la marca
   *unavailable*, cerrando el asistente sin crear nada.

   **Qué se ve al acabar**: el tipo `cx53` seleccionable en la ubicación elegida (no se crea ningún recurso manual).

3. **Pares de claves SSH**: genera una clave de administración (con frase de paso) y una clave dedicada al despliegue
   automatizado (sin frase, restringida en el servidor al guardián `/usr/local/lib/streamhouse/ssh-gate`):

   ```bash
   ssh-keygen -t ed25519 -f ~/.ssh/streamhouse_admin -C streamhouse-admin
   ssh-keygen -t ed25519 -N '' -f ~/.ssh/streamhouse_ci -C streamhouse-ci
   ```

   **Qué se ve al acabar**: los dos pares (`streamhouse_admin` / `.pub` y `streamhouse_ci` / `.pub`) en `~/.ssh/` con
   permisos `600` en las claves privadas.

4. **Variables de Terraform y plan**: copia la plantilla y rellena las rutas de claves, el tipo de servidor, la
   ubicación y, opcionalmente, los rangos CIDR desde los que permites entrar con la clave de administración:

   ```bash
   cp infra/terraform/terraform.tfvars.example infra/terraform/terraform.tfvars
   # Edita infra/terraform/terraform.tfvars:
   #   ssh_public_key_path    = "~/.ssh/streamhouse_admin.pub"
   #   ci_ssh_public_key_path = "~/.ssh/streamhouse_ci.pub"
   #   server_type            = "cx53"
   #   location               = "nbg1"
   #   ssh_allowed_cidrs      = ["<tu-ip-fija>/32"]   # opcional; por defecto 0.0.0.0/0 y ::/0
   make tf-init tf-plan
   ```

   **Qué se ve al acabar**: `Plan: 5 to add, 0 to change, 0 to destroy` (servidor, IPv4 primaria, IPv6 primaria,
   cortafuegos y asociación de llaves SSH).

5. **Crear el servidor (recurso de pago)**: aplica el plan y confirma con `yes`:

   ```bash
   make tf-apply
   ```

   **Qué se ve al acabar**: `Apply complete! Resources: 5 added, 0 changed, 0 destroyed.` seguido de las salidas
   `ipv4`, `ipv6`, `server_id` y el mapa `dns_records` con los cuatro nombres.

6. **Huella de la clave de host y comprobación del endurecimiento**: pasados ~5 minutos (cuando termina `cloud-init`),
   abre en la consola de Hetzner el servidor → pestaña *Console* (o el log de arranque), localiza el bloque
   `-----BEGIN SSH HOST KEY FINGERPRINTS-----`, conéctate con la clave de administración aceptando **únicamente** si la
   huella `ED25519` coincide y lanza la verificación remota:

   ```bash
   ssh-add ~/.ssh/streamhouse_admin   # pide la frase una vez; sin agente, antes: eval "$(ssh-agent -s)"
   ssh -i ~/.ssh/streamhouse_admin deploy@<ipv4> true
   SSH_OPTS="-i ~/.ssh/streamhouse_admin" make server-check DEPLOY_HOST=<ipv4>
   ```

   `server-check` entra con `BatchMode=yes`, que no puede pedir la frase: si la clave no está cargada en el agente,
   imprime `FALLA ssh deploy@<ipv4>: no se pudo entrar o la sesión se cortó (¿clave sin cargar? ssh-add <clave>)` y
   sale con `1` sin comprobar nada más (si la sesión se cortó a medias, antes enseña las líneas que llegaron).

   **Qué se ve al acabar**: nueve líneas `OK` y código de salida `0` (`ssh root@<ipv4> denegado`, `docker 29.9.3`,
   `swap 2.0G` reservado al anfitrión, `sudo denegado` para `deploy`, `PasswordAuthentication no` en `sshd`, `fail2ban
   active`, temporizador `streamhouse-backup.timer` habilitado, zona horaria `Etc/UTC` y `/opt/streamhouse` con
   `deploy:deploy 750`). El cortafuegos perimetral de Hetzner restringe la entrada externa a `22/80/443` TCP e ICMP.

7. **Registros DNS del dominio**: crea en tu proveedor DNS solo los registros `A` de los cuatro nombres que muestra
   `make tf-output` (`streamhouse.<dominio>`, `api.streamhouse.<dominio>`, `airflow.streamhouse.<dominio>` y
   `files.streamhouse.<dominio>`) apuntando a `ipv4`. No crees registros `AAAA`: `v0.1.0` se sirve solo por IPv4
   (la `ipv6` del servidor queda reservada, sin anunciar):

   ```bash
   make tf-output
   dig +short A streamhouse.jasato.com api.streamhouse.jasato.com \
     airflow.streamhouse.jasato.com files.streamhouse.jasato.com
   ```

   **Qué se ve al acabar**: las cuatro consultas `dig +short A` devuelven la `ipv4` del servidor, y
   `dig +short AAAA` con los mismos nombres no devuelve nada.

8. **Token de lectura de paquetes en GHCR**: en GitHub → *Settings* → *Developer settings* → *Personal access tokens
   (Tokens classic)* → genera un token con **solo** el permiso `read:packages` y caducidad de 90 días.

   **Qué se ve al acabar**: GitHub muestra el token una sola vez; guárdalo en tu gestor de contraseñas para el paso 10.

9. **Fichero `.env` de producción**: genera fuera del repositorio el `.env` con los secretos aleatorios de todas las
   identidades S3, contraseñas de Postgres y Airflow, tokens internos y peppers:

   ```bash
   mkdir -p ~/.config/streamhouse && chmod 700 ~/.config/streamhouse
   make env-prod PROD_ENV=~/.config/streamhouse/prod.env \
     DOMAIN=streamhouse.jasato.com ACME_EMAIL=<tu-correo>
   ```

   **Qué se ve al acabar**: `~/.config/streamhouse/prod.env creado con secretos aleatorios (permisos 600)`. Guarda una
   copia cifrada fuera de la máquina: perder `STREAMHOUSE_API_KEY_PEPPER` invalida todas las claves emitidas y cambiar
   `STREAMHOUSE_PRODUCER_PEPPER` cambia todos los seudónimos.

10. **Arranque inicial del servidor (`deploy-bootstrap`)**: autentica Docker contra `ghcr.io` en el servidor y sube el
    `.env` por la entrada estándar de SSH (sin pisar argumentos ni dejar rastro en `ps`):

    ```bash
    SSH_OPTS="-i ~/.ssh/streamhouse_admin" make deploy-bootstrap \
      DEPLOY_HOST=<ipv4> \
      PROD_ENV=~/.config/streamhouse/prod.env \
      GHCR_USER=jaisato
    ```

    El guion pide el token de GHCR sin eco en la terminal.

    **Qué se ve al acabar**: `Entorno subido a deploy@<ipv4>:/opt/streamhouse/.env (permisos 600)`, `Login Succeeded` de
    Docker contra `ghcr.io` y `Sesión iniciada en ghcr.io en deploy@<ipv4>`.

### Configuración en GitHub, primera etiqueta y verificación (pasos 11–25)

Antes de etiquetar en `main`, comprueba en local sobre el commit que vas a etiquetar: `make release-check TAG=v0.1.0`,
`make image-scan`, `make e2e`, `make chaos` y `make chaos-store` en verde.

| # | Paso | Orden exacta | Se ve al terminar | Cuesta | Si falla |
|---:|---|---|---|---|---|
| 11 | Huella del servidor para el CI | `ssh-keygen -F <ipv4> \| grep -v '^#' > ~/.config/streamhouse/known_hosts_ci` | `ssh-keygen -lf ~/.config/streamhouse/known_hosts_ci` da la huella ED25519 comprobada en la consola en el paso 6 | 0 | Sin salida: repetir el paso 6 (`ssh -i ~/.ssh/streamhouse_admin deploy@<ipv4> true` tras comprobar la huella) |
| 12 | Environment `production`, solo etiquetas `v*` | `gh api -X PUT repos/jaisato/streamhouse/environments/production --input - <<< '{"deployment_branch_policy":{"protected_branches":false,"custom_branch_policies":true}}'` y `gh api -X POST repos/jaisato/streamhouse/environments/production/deployment-branch-policies -f name='v*' -f type=tag` | `gh api repos/jaisato/streamhouse/environments/production/deployment-branch-policies --jq '.branch_policies[] \| "\(.name) \(.type)"'` devuelve `v* tag` | 0 | 404/422: crearlo en *Settings → Environments → New environment → Selected branches and tags* con regla de etiqueta `v*` |
| 13 | Secreto y variables del entorno | `gh secret set DEPLOY_SSH_KEY --env production --repo jaisato/streamhouse < ~/.ssh/streamhouse_ci`; `gh variable set DEPLOY_HOST --env production --repo jaisato/streamhouse --body '<ipv4>'`; `gh variable set DEPLOY_KNOWN_HOSTS --env production --repo jaisato/streamhouse --body "$(cat ~/.config/streamhouse/known_hosts_ci)"`; `gh variable set STREAMHOUSE_DOMAIN --env production --repo jaisato/streamhouse --body 'streamhouse.jasato.com'` | `gh secret list --env production --repo jaisato/streamhouse` lista `DEPLOY_SSH_KEY`; `gh variable list --env production --repo jaisato/streamhouse` lista las tres variables | 0 | Repetir la orden del secreto o variable que falte |
| 14 | Ensayo de compilación y escaneo | Con `main` en el commit preparado: `gh workflow run release.yml --repo jaisato/streamhouse --ref main -f rehearsal=true` y `gh run watch --repo jaisato/streamhouse` | Ejecución en verde: jobs «Versión» y las tres «Imagen …»; resumen de Trivy en la página del run; paquetes `streamhouse-*` privados con solo `:buildcache` | 14–22 min ≈ 0,10 $ | Fallo de disco, Trivy o GHCR: revisar el log del job, corregir en una PR y repetir el ensayo |
| 15 | Visibilidad de paquetes en GHCR | Nada si permanecen privados; si se quieren públicos: *Packages → `streamhouse-*` → Package settings → Change visibility* | Los tres paquetes muestran la visibilidad elegida | 0 | — |
| 16 | **Primera etiqueta (`v0.1.0`)** | `git fetch origin && git tag -a v0.1.0 -m 'streamhouse v0.1.0' <sha-en-main> && git push origin v0.1.0` (una sola etiqueta por `push`) | Run en verde (~45–55 min de reloj): calidad, integración, tres imágenes, Release y «Despliegue» con `desplegada v0.1.0` y «Salud desde Internet» OK; `gh release view v0.1.0 --repo jaisato/streamhouse` enseña las notas e `images.env` | 45–75 min ≈ 0,30–0,40 $ | Fallo en `verify`, calidad, integración o escaneo antes de publicar: corregir por PR, `git push --delete origin v0.1.0 && git tag -d v0.1.0` y etiquetar el nuevo commit. Publicado pero `deploy` en rojo (salida 4 sin anterior): revisar `make deploy-status` y `/opt/streamhouse/logs/`, corregir entorno y lanzar `gh workflow run release.yml --ref v0.1.0`. Si sale `denied: write_package`: *Package settings → Manage Actions access* → dar *Write* al repositorio |
| 17 | Clave de demostración del cuadro de mando | `ssh -i ~/.ssh/streamhouse_admin deploy@<ipv4> /opt/streamhouse/current/deploy/scripts/compose.sh exec -T api streamhouse api keys demo`; copiar la línea `holder` a `STREAMHOUSE_DASHBOARD_DEMO_API_KEY=<clave>` en `~/.config/streamhouse/prod.env`; `SSH_OPTS="-i ~/.ssh/streamhouse_admin" make deploy-env DEPLOY_HOST=<ipv4> PROD_ENV=~/.config/streamhouse/prod.env`; `ssh -i ~/.ssh/streamhouse_admin deploy@<ipv4> /opt/streamhouse/current/deploy/scripts/compose.sh up -d dashboard` | La página Portabilidad del cuadro de mando muestra la clave enmascarada y responde con datos reales | 0 | La clave solo se imprime una vez; si se pierde, generar otra con la misma orden |
| 18 | Comprobación externa completa | `export STREAMHOUSE_DEMO_KEY="$(grep '^STREAMHOUSE_DASHBOARD_DEMO_API_KEY=' ~/.config/streamhouse/prod.env \| cut -d= -f2-)"` y `make deploy-check DOMAIN=streamhouse.jasato.com VERSION=0.1.0 EXPORT_KEY_ENV=STREAMHOUSE_DEMO_KEY` | 13 líneas `OK` y código de salida `0` (`v0.1.0` desplegada con `/health` en verde y descarga firmada verificada) | 0 (consume 1 de las 10 exportaciones diarias del titular demo) | La línea `FALLA` nombra la comprobación; para certificados TLS revisar [Certificados en el runbook](runbook.md#certificados-tls-que-no-salen-o-caducan) |
| 19 | Estado y memoria en el servidor | `SSH_OPTS="-i ~/.ssh/streamhouse_admin" make deploy-status DEPLOY_HOST=<ipv4>` | Todos los contenedores `healthy`, digests de `v0.1.0` activos y `docker stats` por debajo de sus topes | 0 | Ante un OOM o evento `max`: revisar [OOM y memoria sin swap](runbook.md#oom-y-memoria-sin-swap) |
| 20 | Redespliegue idempotente | `gh workflow run release.yml --repo jaisato/streamhouse --ref v0.1.0` | Jobs «Digests publicados» y «Despliegue» en verde; `make deploy-status` conserva `.previous-tag` sin alterar | 8–10 min ≈ 0,05 $ | Salida `2` del guardián (el árbol remoto difiere del paquete): no tocar a mano e inspeccionar `/opt/streamhouse/releases/v0.1.0` |
| 21 | Siguiente versión (`vX.Y.Z`) | Cuando se fusione la PR que cierre la versión siguiente con su preparación: `git tag -a vX.Y.Z -m 'streamhouse vX.Y.Z' <sha> && git push origin vX.Y.Z` | Igual que el paso 16, mostrando `anterior: v0.1.0` en `status` | 45–55 min ≈ 0,30 $ | Igual que el paso 16 |
| 22 | Vuelta atrás y avance de ensayo | `gh workflow run release.yml --repo jaisato/streamhouse --ref v0.1.0`, `make deploy-check DOMAIN=streamhouse.jasato.com VERSION=0.1.0`, y de nuevo con `--ref vX.Y.Z` y `VERSION=X.Y.Z` | Ambas ejecuciones en verde; la primera reutiliza las imágenes conservadas de `v0.1.0` sin descargar capas | 2 × 8–10 min ≈ 0,10 $ | Salida `1`: el servidor volvió automáticamente a la versión previa; revisar `/opt/streamhouse/logs/` |
| 23 | Primera copia nocturna | Tras las `04:50 UTC` siguientes: `SSH_OPTS="-i ~/.ssh/streamhouse_admin" make deploy-status DEPLOY_HOST=<ipv4>` | La última línea JSON de `backup.jsonl` muestra `started_at` de esa madrugada y estado limpio, y existe `/opt/streamhouse/state/backup.json` con esa misma línea (`ssh -i ~/.ssh/streamhouse_admin deploy@<ipv4> cat /opt/streamhouse/state/backup.json`) | 0 | Salida `6` (coincidió con un despliegue): esperar a la noche siguiente; cualquier otro código, ver [Si la copia falla](runbook.md#si-la-copia-falla) |
| 24 | Grupo mensual de Dependabot | Tras el día 1 del mes: *Insights → Dependency graph → Dependabot* | Ejecución limpia del grupo unificado (`uv` + `github-actions`) sin errores de configuración | ~21 min de CI por la PR generada | Si el grupo fallara, separar de nuevo los dos ecosistemas en `.github/dependabot.yml` |
| 25 | Webhook opcional de alertas | Solo si se configura un receptor: añadir `STREAMHOUSE_ALERTS_WEBHOOK_URL` y `STREAMHOUSE_ALERTS_WEBHOOK_SECRET` en `prod.env`, `make deploy-env` y recrear `caddy` y `airflow-scheduler` | Notificación firmada recibida en una prueba controlada | 0 | Verificar firma HMAC y conectividad saliente en `caddy` ([runbook](runbook.md#alertas-y-cómo-silenciar-el-webhook)) |

**Coste total en Actions de la puesta en marcha** (ensayo, `v0.1.0`, redespliegue y las dos vueltas atrás del paso 22):
**≈ 90–115 min facturados ≈ 0,55–0,70 $** (la segunda versión del paso 21, ≈ 50 min, forma parte del ciclo normal de
publicaciones).

## Alcance verificado en local frente al servidor real

- **Verificado íntegramente en local sin coste externo**: validación estática de Terraform (`make tf-validate`), esquema
  de `cloud-init` (`make cloud-init-check`), validación de Caddy (`make caddy-validate`), configuración fusionada de
  Compose (`make prod-config`), escaneo de vulnerabilidades con Trivy (`make image-scan`), suite extremo a extremo sobre
  TLS interno y registro local por digest (`make e2e` y `make deploy-check-e2e`), publicación con BuildKit fijado, SBOM
  SPDX y procedencia SLSA contra registro local, prueba sostenida de 60 minutos a 50 ev/s (`make prod-soak`), historia
  sembrada a 30 y 90 días, ensayo de despliegues por digest con desacople `setsid`, vuelta atrás sin descargas y tarea
  Docker de Airflow por digest, caos del almacén (`make chaos-store`) y ensayo completo de copia y restauración con
  anclas de auditoría.
- **Requiere la cuenta y el servidor reales (pasos 5–25)**: runner hospedado de GitHub Actions y caché `:buildcache` en
  GHCR (cubiertos en el paso 14), publicación de etiquetas de versión y Releases en GHCR/GitHub, política del entorno
  `production`, conexión SSH del runner al guardián instalado por `cloud-init`, certificados públicos de Let's Encrypt
  contra DNS real, tiempos y memoria reales de despliegue en el CX53 y primera ejecución programada de
  `streamhouse-backup.timer`. También solo en el servidor: que `ss -ltn` enseñe a Caddy escuchando solo en
  `0.0.0.0:80` y `0.0.0.0:443`, que exista `streamhouse-backup-failed.service`, que `deploy` (grupo
  `systemd-journal`) lea `journalctl -t streamhouse-backup` y `journalctl -u streamhouse-backup.service`, y que
  `/health` enseñe `host` con el uso del disco y la edad de la copia en cifras.
