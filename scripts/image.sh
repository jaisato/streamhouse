#!/usr/bin/env bash
# Construye, publica con procedencia/SBOM y resuelve los digests de las tres imágenes de streamhouse.
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"

readonly BUILDKIT_IMAGE="moby/buildkit:v0.34.2@sha256:c5f8862f52499773af85bc07695b2379ef08e8002352b0df2c4864c91d78dabe"
readonly SBOM_GENERATOR="docker/buildkit-syft-scanner:1.12.1@sha256:873a7458c3c8ac8e32c7b796c10e1600b07b963d2aa000a72a2d97aaaa2d6315"
readonly PLATFORM="linux/amd64"

STREAMHOUSE_BUILDER="${STREAMHOUSE_BUILDER:-streamhouse-release}"
STREAMHOUSE_BUILDER_NETWORK="${STREAMHOUSE_BUILDER_NETWORK:-}"
STREAMHOUSE_BUILDKITD_CONFIG="${STREAMHOUSE_BUILDKITD_CONFIG:-}"
STREAMHOUSE_IMAGE_CACHE="${STREAMHOUSE_IMAGE_CACHE:-}"
STREAMHOUSE_DIST="${STREAMHOUSE_DIST:-dist}"

readonly RELEASE_TAG_RE='^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$'
readonly LOCAL_TAG_RE='^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$'
readonly REGISTRY_RE='^[A-Za-z0-9][A-Za-z0-9._:/-]*$'
readonly DIGEST_RE='^sha256:[0-9a-f]{64}$'

usage() {
    cat >&2 <<'EOF'
Uso:
  scripts/image.sh build <app|spark|airflow> <tag>
  scripts/image.sh publish <app|spark|airflow> <vX.Y.Z> <registro>
  scripts/image.sh resolve <vX.Y.Z> <registro>
EOF
    exit 2
}

dockerfile_for() {
    case "$1" in
        app) printf 'Dockerfile\n' ;;
        spark) printf 'docker/spark/Dockerfile\n' ;;
        airflow) printf 'docker/airflow/Dockerfile\n' ;;
        *)
            echo "Imagen desconocida: '$1' (esperado app, spark o airflow)" >&2
            exit 2
            ;;
    esac
}

validate_local_tag() {
    local tag="$1"
    if [[ ! "$tag" =~ $LOCAL_TAG_RE ]]; then
        echo "Etiqueta de imagen no válida: '$tag'" >&2
        exit 2
    fi
}

validate_release_tag() {
    local tag="$1"
    if [[ ! "$tag" =~ $RELEASE_TAG_RE ]]; then
        echo "Etiqueta de versión no válida: '$tag' (esperado vX.Y.Z)" >&2
        exit 2
    fi
}

validate_registry() {
    local reg="$1"
    if [[ ! "$reg" =~ $REGISTRY_RE ]]; then
        echo "Prefijo de registro no válido: '$reg'" >&2
        exit 2
    fi
}

ensure_builder() {
    if docker buildx inspect "$STREAMHOUSE_BUILDER" >/dev/null 2>&1; then
        return 0
    fi
    local create_args=(
        buildx create
        --name "$STREAMHOUSE_BUILDER"
        --driver docker-container
        --driver-opt "image=$BUILDKIT_IMAGE"
    )
    if [[ -n "$STREAMHOUSE_BUILDER_NETWORK" ]]; then
        create_args+=(--driver-opt "network=$STREAMHOUSE_BUILDER_NETWORK")
    fi
    if [[ -n "$STREAMHOUSE_BUILDKITD_CONFIG" ]]; then
        create_args+=(--buildkitd-config "$STREAMHOUSE_BUILDKITD_CONFIG")
    fi
    create_args+=(--bootstrap)
    docker "${create_args[@]}"
}

collect_cache_args() {
    local image="$1"
    CACHE_ARGS=()
    if [[ -n "$STREAMHOUSE_IMAGE_CACHE" ]]; then
        local cache_ref="${STREAMHOUSE_IMAGE_CACHE}/streamhouse-${image}:buildcache"
        CACHE_ARGS+=(
            --cache-from "type=registry,ref=${cache_ref}"
            --cache-to "type=registry,ref=${cache_ref},mode=max,image-manifest=true,oci-mediatypes=true,ignore-error=true"
        )
    fi
}

collect_build_args() {
    local image="$1"
    local tag="$2"
    # shellcheck source=docker/versions.env
    . "$REPO_ROOT/docker/versions.env"

    local version_val="dev"
    if [[ "$tag" =~ $RELEASE_TAG_RE ]]; then
        version_val="${tag#v}"
    fi
    local revision_val
    revision_val="$(git rev-parse HEAD)"
    local epoch_val
    epoch_val="$(git log -1 --format=%ct HEAD)"

    BUILD_ARGS=()
    case "$image" in
        app)
            BUILD_ARGS+=(
                --build-arg "PYTHON_IMAGE_DIGEST=$PYTHON_IMAGE_DIGEST"
                --build-arg "UV_VERSION=$UV_VERSION"
                --build-arg "UV_IMAGE_DIGEST=$UV_IMAGE_DIGEST"
            )
            ;;
        spark)
            BUILD_ARGS+=(
                --build-arg "SPARK_IMAGE_TAG=$SPARK_IMAGE_TAG"
                --build-arg "SPARK_IMAGE_DIGEST=$SPARK_IMAGE_DIGEST"
                --build-arg "UV_VERSION=$UV_VERSION"
                --build-arg "UV_IMAGE_DIGEST=$UV_IMAGE_DIGEST"
            )
            ;;
        airflow)
            BUILD_ARGS+=(
                --build-arg "AIRFLOW_IMAGE_TAG=$AIRFLOW_IMAGE_TAG"
                --build-arg "AIRFLOW_IMAGE_DIGEST=$AIRFLOW_IMAGE_DIGEST"
                --build-arg "AIRFLOW_CONSTRAINTS_SHA256=$AIRFLOW_CONSTRAINTS_SHA256"
                --build-arg "AIRFLOW_VERSION=$AIRFLOW_VERSION"
                --build-arg "AIRFLOW_PROVIDERS_DOCKER_VERSION=$AIRFLOW_PROVIDERS_DOCKER_VERSION"
                --build-arg "AIRFLOW_PROVIDERS_POSTGRES_VERSION=$AIRFLOW_PROVIDERS_POSTGRES_VERSION"
                --build-arg "UV_VERSION=$UV_VERSION"
                --build-arg "UV_IMAGE_DIGEST=$UV_IMAGE_DIGEST"
                --build-arg "PYTHON_IMAGE_DIGEST=$PYTHON_IMAGE_DIGEST"
            )
            ;;
    esac
    BUILD_ARGS+=(
        --build-arg "VERSION=$version_val"
        --build-arg "REVISION=$revision_val"
        --build-arg "SOURCE_DATE_EPOCH=$epoch_val"
    )
}

cmd_build() {
    [[ $# -eq 2 ]] || usage
    local image="$1"
    local tag="$2"
    local dockerfile
    dockerfile="$(dockerfile_for "$image")"
    validate_local_tag "$tag"

    ensure_builder
    collect_cache_args "$image"
    collect_build_args "$image" "$tag"

    docker buildx build \
        --builder "$STREAMHOUSE_BUILDER" \
        --platform "$PLATFORM" \
        --file "$dockerfile" \
        --provenance=false \
        --sbom=false \
        --load \
        --tag "streamhouse-${image}:${tag}" \
        "${CACHE_ARGS[@]}" \
        "${BUILD_ARGS[@]}" \
        .
}

cmd_publish() {
    [[ $# -eq 3 ]] || usage
    local image="$1"
    local tag="$2"
    local registry="${3%/}"
    local dockerfile
    dockerfile="$(dockerfile_for "$image")"
    validate_release_tag "$tag"
    validate_registry "$registry"

    local local_ref="streamhouse-${image}:${tag}"
    local scanned_id
    if ! scanned_id="$(docker image inspect --format '{{.Id}}' "$local_ref" 2>/dev/null)" || [[ -z "$scanned_id" ]]; then
        echo "No existe la imagen local escaneada ${local_ref}: lo publicado no es lo escaneado" >&2
        exit 1
    fi

    ensure_builder
    collect_cache_args "$image"
    collect_build_args "$image" "$tag"

    mkdir -p "$STREAMHOUSE_DIST"
    local metadata_file="${STREAMHOUSE_DIST}/${image}.metadata.json"
    local digest_file="${STREAMHOUSE_DIST}/${image}.digest"
    rm -f "$metadata_file" "$digest_file"

    local remote_tag="${registry}/streamhouse-${image}:${tag}"
    docker buildx build \
        --builder "$STREAMHOUSE_BUILDER" \
        --platform "$PLATFORM" \
        --file "$dockerfile" \
        --attest "type=provenance,mode=max" \
        --attest "type=sbom,generator=${SBOM_GENERATOR}" \
        --push \
        --metadata-file "$metadata_file" \
        --tag "$remote_tag" \
        "${CACHE_ARGS[@]}" \
        "${BUILD_ARGS[@]}" \
        .

    local pushed_digest
    pushed_digest="$(python3 - "$metadata_file" <<'PY'
import json, sys
from pathlib import Path

doc = json.loads(Path(sys.argv[1]).read_text(encoding="utf-8"))
digest = doc.get("containerimage.digest", "")
if not isinstance(digest, str):
    raise SystemExit(1)
sys.stdout.write(digest)
PY
)"
    if [[ ! "$pushed_digest" =~ $DIGEST_RE ]]; then
        echo "El metadato de publicación no devolvió un digest válido: '$pushed_digest'" >&2
        exit 1
    fi

    local tag_digest
    tag_digest="$(docker buildx imagetools inspect --format '{{json .Manifest.Digest}}' "$remote_tag" | tr -d '"[:space:]')"
    if [[ "$tag_digest" != "$pushed_digest" ]]; then
        echo "La etiqueta ${remote_tag} no apunta al digest empujado (${tag_digest} != ${pushed_digest})" >&2
        exit 1
    fi

    local index_json platform_manifest manifest_json published_config
    index_json="$(docker buildx imagetools inspect --raw "${registry}/streamhouse-${image}@${pushed_digest}")"
    platform_manifest="$(printf '%s' "$index_json" | python3 "$REPO_ROOT/scripts/release.py" pick-manifest --platform "$PLATFORM")"
    manifest_json="$(docker buildx imagetools inspect --raw "${registry}/streamhouse-${image}@${platform_manifest}")"
    published_config="$(printf '%s' "$manifest_json" | python3 "$REPO_ROOT/scripts/release.py" config-digest)"

    # Con graphdriver clásico (Docker 28), {{.Id}} es config.digest; con el almacén containerd
    # (Docker 29+), {{.Id}} es el digest del propio manifiesto linux/amd64, que incluye config.digest
    # y todas las capas. Ambos casos prueban que la imagen publicada coincide con la escaneada.
    if [[ "$scanned_id" != "$published_config" && "$scanned_id" != "$platform_manifest" ]]; then
        echo "Lo publicado no es lo escaneado: config.digest ${published_config} (manifiesto ${platform_manifest}) != Id local ${scanned_id}" >&2
        exit 1
    fi

    printf '%s\n' "$pushed_digest" > "$digest_file"
}

cmd_resolve() {
    [[ $# -eq 2 ]] || usage
    local tag="$1"
    local registry="${2%/}"
    validate_release_tag "$tag"
    validate_registry "$registry"

    local image remote_tag digest
    local lines=()
    for image in app spark airflow; do
        remote_tag="${registry}/streamhouse-${image}:${tag}"
        if ! digest="$(docker buildx imagetools inspect --format '{{json .Manifest.Digest}}' "$remote_tag" 2>/dev/null | tr -d '"[:space:]')" \
            || [[ ! "$digest" =~ $DIGEST_RE ]]; then
            echo "Falta o no se pudo resolver el digest publicado de '${image}' (${remote_tag})" >&2
            exit 1
        fi
        lines+=("${image}=${digest}")
    done

    printf '%s\n' "${lines[@]}"
}

[[ $# -ge 1 ]] || usage
subcommand="$1"
shift

case "$subcommand" in
    build) cmd_build "$@" ;;
    publish) cmd_publish "$@" ;;
    resolve) cmd_resolve "$@" ;;
    *) usage ;;
esac
