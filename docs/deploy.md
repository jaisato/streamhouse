# Despliegue en producción

Guía operativa de los pasos manuales que requieren credenciales externas, facturación en Hetzner Cloud, registros DNS o
configuración de GitHub. La arquitectura de red, identidades y volúmenes está en [architecture.md](architecture.md); la
operación diaria, las copias nocturnas, la restauración y la rotación de secretos, en el
[runbook de producción](runbook.md#producción); y las decisiones de diseño, en el
[ADR-0017](adr/0017-infraestructura-de-produccion-en-un-servidor.md).

## Decisiones previas del propietario

Antes del primer paso conviene confirmar dos elecciones de coste y alcance:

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
   ssh -i ~/.ssh/streamhouse_admin deploy@<ipv4> true
   SSH_OPTS="-i ~/.ssh/streamhouse_admin" make server-check DEPLOY_HOST=<ipv4>
   ```

   **Qué se ve al acabar**: nueve líneas `OK` y código de salida `0` (`ssh root@<ipv4> denegado`, `docker 29.9.3`,
   `swap 2.0G` reservado al anfitrión, `sudo denegado` para `deploy`, `PasswordAuthentication no` en `sshd`, `fail2ban
   active`, temporizador `streamhouse-backup.timer` habilitado, zona horaria `Etc/UTC` y `/opt/streamhouse` con
   `deploy:deploy 750`). El cortafuegos perimetral de Hetzner restringe la entrada externa a `22/80/443` TCP e ICMP.

7. **Registros DNS del dominio**: crea en tu proveedor DNS los registros `A` y `AAAA` de los cuatro nombres que muestra
   `make tf-output` (`streamhouse.<dominio>`, `api.streamhouse.<dominio>`, `airflow.streamhouse.<dominio>` y
   `files.streamhouse.<dominio>`) apuntando a `ipv4` e `ipv6`:

   ```bash
   make tf-output
   dig +short A streamhouse.jasato.com api.streamhouse.jasato.com \
     airflow.streamhouse.jasato.com files.streamhouse.jasato.com
   ```

   **Qué se ve al acabar**: las cuatro consultas `dig +short A` devuelven la `ipv4` del servidor (y `dig +short AAAA`
   devuelve la dirección `::1` dentro del `/64` asignado).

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

11. **Publicación de imágenes y primer despliegue por etiqueta**: a partir de este punto entran los pasos del flujo de
    publicación por etiqueta (`vX.Y.Z`) en GitHub Actions y GHCR: registrar la huella SSH del servidor y el secreto
    `DEPLOY_SSH_KEY` en el entorno `production` de GitHub, ejecutar el ensayo de despliegue, empujar la primera etiqueta
    para publicar las imágenes firmadas por digest en `ghcr.io/jaisato/streamhouse-{app,spark,airflow}`, crear la clave
    de demostración del cuadro de mando y verificar los cuatro nombres públicos. Mientras no se publique la primera
    etiqueta en GHCR, no hay imágenes remotas que descargar en el servidor.

## Alcance verificado en local frente al servidor real

- **Verificado íntegramente en local sin coste externo**: validación estática de Terraform (`make tf-validate`), esquema
  de `cloud-init` (`make cloud-init-check`), validación de Caddy (`make caddy-validate`), configuración fusionada de
  Compose (`make prod-config`), escaneo de vulnerabilidades con Trivy (`make image-scan`), suite extremo a extremo sobre
  TLS interno (`make e2e`), prueba sostenida de 60 minutos a 50 ev/s (`make prod-soak`), historia sembrada a 30 y 90
  días, cinco despliegues con vuelta atrás por el guardián SSH y ensayo completo de copia y restauración con anclas de
  auditoría.
- **Requiere el servidor real (pasos 5–11)**: emisión de certificados públicos de Let's Encrypt contra DNS real,
  comprobación en vivo de `cloud-init` y del cortafuegos de Hetzner en la VM, holgura de memoria en el anfitrión físico
  CX53 y primera ejecución programada de `streamhouse-backup.timer`.
