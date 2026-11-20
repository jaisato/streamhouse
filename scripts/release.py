#!/usr/bin/env python3
"""Release helper for tag validation, changelog preparation, image manifests and tar packaging.

Runs with the Python 3.12 standard library alone so ``ubuntu-slim`` jobs can invoke it directly
without installing virtual environments. Exit codes: ``0`` ok, ``1`` validation/check failed,
``2`` CLI/usage error.
"""

from __future__ import annotations

import argparse
import copy
import datetime as dt
import io
import json
import os
import re
import shutil
import subprocess
import sys
import tarfile
import tomllib
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any, TextIO

TAG_RE = r"^v(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)$"
_TAG_PATTERN = re.compile(TAG_RE)
_DIGEST_PATTERN = re.compile(r"^sha256:[0-9a-f]{64}$")
_DATE_PATTERN = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_SECTION_HEADING = re.compile(r"^## \[([^\]]+)\](?:\s*-\s*(.*))?$")

PACKAGE_PATHS: tuple[str, ...] = (
    "compose.yaml",
    "compose.prod.yaml",
    "deploy",
    "scripts/wait-for-stack.sh",
)
REQUIRED_PACKAGE_FILES: frozenset[str] = frozenset(
    {"compose.yaml", "compose.prod.yaml", "deploy/images.env", "scripts/wait-for-stack.sh"}
)
DEFAULT_REGISTRY = "ghcr.io/jaisato"

RunnerFn = Callable[[list[str]], subprocess.CompletedProcess[str]]


def parse_tag(tag: str) -> tuple[int, int, int]:
    """Parse a strict ``vMAJOR.MINOR.PATCH`` tag into ``(major, minor, patch)``."""
    if "\n" in tag or "\r" in tag:
        raise ValueError(f"etiqueta no válida (contiene salto de línea): {tag!r}")
    match = _TAG_PATTERN.fullmatch(tag)
    if match is None:
        raise ValueError(f"etiqueta no válida (esperado vMAJOR.MINOR.PATCH): {tag!r}")
    return int(match.group(1)), int(match.group(2)), int(match.group(3))


def parse_version(version: str) -> tuple[int, int, int]:
    """Parse a strict ``MAJOR.MINOR.PATCH`` version string."""
    if "\n" in version or "\r" in version or version.startswith("v"):
        raise ValueError(f"versión no válida (esperado MAJOR.MINOR.PATCH): {version!r}")
    return parse_tag(f"v{version}")


def is_valid_digest(digest: str) -> bool:
    """Return True when ``digest`` is ``sha256:<64 lowercase hex>``."""
    return "\n" not in digest and "\r" not in digest and bool(_DIGEST_PATTERN.fullmatch(digest))


def _parse_iso_date(raw: str) -> dt.date:
    if not _DATE_PATTERN.fullmatch(raw):
        raise ValueError(f"fecha no válida (esperado AAAA-MM-DD): {raw}")
    return dt.date.fromisoformat(raw)


def _read_pyproject_version(root: Path) -> str:
    path = root / "pyproject.toml"
    data = tomllib.loads(path.read_text(encoding="utf-8"))
    project = data.get("project")
    ver = project.get("version") if isinstance(project, dict) else None
    if not isinstance(ver, str):
        raise ValueError("pyproject.toml no contiene [project].version")
    return ver


def _read_lock_root_version(root: Path) -> str:
    path = root / "uv.lock"
    data = tomllib.loads(path.read_text(encoding="utf-8"))
    packages = data.get("package")
    if not isinstance(packages, list):
        raise ValueError("uv.lock no contiene entradas [[package]]")
    for pkg in packages:
        if isinstance(pkg, dict) and pkg.get("name") == "streamhouse":
            ver = pkg.get("version")
            if isinstance(ver, str):
                return ver
    raise ValueError('uv.lock no contiene [[package]] con name = "streamhouse"')


def _read_openapi_version(root: Path) -> str:
    path = root / "docs" / "openapi.json"
    data = json.loads(path.read_text(encoding="utf-8"))
    info = data.get("info") if isinstance(data, dict) else None
    ver = info.get("version") if isinstance(info, dict) else None
    if not isinstance(ver, str):
        raise ValueError("docs/openapi.json no contiene info.version")
    return ver


def _parse_changelog_sections(
    text: str,
) -> list[tuple[str, str | None, int, int, list[str]]]:
    """Return ``[(label, date_part, heading_idx, end_idx, body_lines), ...]``."""
    lines = text.splitlines()
    headings: list[tuple[str, str | None, int]] = []
    for idx, line in enumerate(lines):
        match = _SECTION_HEADING.match(line)
        if match is not None:
            date_part = match.group(2).strip() if match.group(2) is not None else None
            headings.append((match.group(1), date_part, idx))
    sections: list[tuple[str, str | None, int, int, list[str]]] = []
    for pos, (label, date_part, start_idx) in enumerate(headings):
        end_idx = headings[pos + 1][2] if pos + 1 < len(headings) else len(lines)
        body = lines[start_idx + 1 : end_idx]
        sections.append((label, date_part, start_idx, end_idx, body))
    return sections


def parse_images_env(text: str, *, expected_tag: str | None = None) -> dict[str, str]:
    """Validate and parse the 4-line ``images.env`` content."""
    lines = text.splitlines()
    if len(lines) != 4 or not text.endswith("\n"):
        raise ValueError("images.env debe tener exactamente 4 líneas terminadas en salto de línea")
    expected_keys = (
        "STREAMHOUSE_RELEASE_TAG",
        "STREAMHOUSE_APP_DIGEST",
        "STREAMHOUSE_SPARK_DIGEST",
        "STREAMHOUSE_AIRFLOW_DIGEST",
    )
    parsed: dict[str, str] = {}
    for line, wanted_key in zip(lines, expected_keys, strict=True):
        key, sep, value = line.partition("=")
        if not sep or key != wanted_key:
            raise ValueError(f"clave inesperada en images.env (esperado {wanted_key}): {line!r}")
        parsed[key] = value
    parse_tag(parsed["STREAMHOUSE_RELEASE_TAG"])
    if expected_tag is not None and parsed["STREAMHOUSE_RELEASE_TAG"] != expected_tag:
        raise ValueError(
            f"STREAMHOUSE_RELEASE_TAG ({parsed['STREAMHOUSE_RELEASE_TAG']}) "
            f"no coincide con {expected_tag}"
        )
    for digest_key in expected_keys[1:]:
        if not is_valid_digest(parsed[digest_key]):
            raise ValueError(f"digest no válido en {digest_key}: {parsed[digest_key]!r}")
    return parsed


def cmd_mode(
    *,
    event: str,
    ref_type: str,
    ref_name: str,
    rehearsal: str,
    root: Path,
    stdout: TextIO,
    stderr: TextIO,
) -> int:
    if rehearsal not in ("true", "false"):
        print("--rehearsal debe ser 'true' o 'false'", file=stderr)
        return 2
    is_rehearsal = rehearsal == "true"

    if event == "push":
        if is_rehearsal or ref_type != "tag":
            print(
                "El evento push solo publica etiquetas de versión "
                f"(recibido {ref_type}:{ref_name})",
                file=stderr,
            )
            return 1
        try:
            parse_tag(ref_name)
        except ValueError as exc:
            print(str(exc), file=stderr)
            return 1
        stdout.write(f"mode=publish\ntag={ref_name}\nversion={ref_name[1:]}\n")
        return 0

    if event == "workflow_dispatch":
        if is_rehearsal:
            if ref_type == "tag":
                try:
                    parse_tag(ref_name)
                except ValueError as exc:
                    print(str(exc), file=stderr)
                    return 1
                tag = ref_name
            else:
                try:
                    ver = _read_pyproject_version(root)
                    parse_version(ver)
                except (OSError, tomllib.TOMLDecodeError, ValueError) as exc:
                    print(
                        f"No se pudo leer una versión válida de pyproject.toml: {exc}", file=stderr
                    )
                    return 1
                tag = f"v{ver}"
            stdout.write(f"mode=rehearsal\ntag={tag}\nversion={tag[1:]}\n")
            return 0

        if ref_type == "tag":
            try:
                parse_tag(ref_name)
            except ValueError as exc:
                print(str(exc), file=stderr)
                return 1
            stdout.write(f"mode=redeploy\ntag={ref_name}\nversion={ref_name[1:]}\n")
            return 0

        print(
            "El despliegue manual sin ensayo exige una etiqueta publicada "
            f"(recibido {ref_type}:{ref_name}); usa: gh workflow run release.yml --ref vX.Y.Z",
            file=stderr,
        )
        return 1

    print(f"Evento no admitido en release.yml: {event}", file=stderr)
    return 1


def cmd_check(*, tag: str, root: Path, stderr: TextIO) -> int:
    errors: list[str] = []
    try:
        parse_tag(tag)
    except ValueError as exc:
        print(str(exc), file=stderr)
        return 1

    expected_version = tag[1:]

    try:
        pyproject_ver = _read_pyproject_version(root)
        if pyproject_ver != expected_version:
            errors.append(
                f"pyproject.toml declara version = {pyproject_ver!r}, esperado {expected_version!r}"
            )
    except (OSError, tomllib.TOMLDecodeError, ValueError) as exc:
        errors.append(f"pyproject.toml: {exc}")

    try:
        lock_ver = _read_lock_root_version(root)
        if lock_ver != expected_version:
            errors.append(
                f"uv.lock declara streamhouse = {lock_ver!r}, esperado {expected_version!r}"
            )
    except (OSError, tomllib.TOMLDecodeError, ValueError) as exc:
        errors.append(f"uv.lock: {exc}")

    try:
        openapi_ver = _read_openapi_version(root)
        if openapi_ver != expected_version:
            errors.append(
                f"docs/openapi.json declara info.version = {openapi_ver!r}, "
                f"esperado {expected_version!r}"
            )
    except (OSError, json.JSONDecodeError, ValueError) as exc:
        errors.append(f"docs/openapi.json: {exc}")

    changelog_path = root / "CHANGELOG.md"
    try:
        changelog_text = changelog_path.read_text(encoding="utf-8")
    except OSError as exc:
        errors.append(f"CHANGELOG.md: {exc}")
    else:
        sections = _parse_changelog_sections(changelog_text)
        has_unreleased = any(
            label == "Unreleased" and date_part is None for label, date_part, *_ in sections
        )
        if not has_unreleased:
            errors.append("CHANGELOG.md no contiene la sección '## [Unreleased]'")

        matching = [s for s in sections if s[0] == expected_version]
        if not matching:
            errors.append(
                f"CHANGELOG.md no contiene la sección '## [{expected_version}] - AAAA-MM-DD'"
            )
        elif len(matching) > 1:
            errors.append(f"CHANGELOG.md repite la sección '## [{expected_version}]'")
        else:
            _, date_part, _, _, body_lines = matching[0]
            if not date_part:
                errors.append(
                    f"La sección ## [{expected_version}] en CHANGELOG.md no lleva fecha AAAA-MM-DD"
                )
            else:
                try:
                    _parse_iso_date(date_part)
                except ValueError:
                    errors.append(
                        f"Fecha no válida en CHANGELOG.md para [{expected_version}]: {date_part}"
                    )
            if not any(line.strip() for line in body_lines):
                errors.append(f"La sección ## [{expected_version}] en CHANGELOG.md está vacía")

    if errors:
        for item in errors:
            print(f"ERROR: {item}", file=stderr)
        return 1
    return 0


def cmd_notes(
    *,
    tag: str,
    images_path: Path | None,
    root: Path,
    stdout: TextIO,
    stderr: TextIO,
) -> int:
    try:
        parse_tag(tag)
    except ValueError as exc:
        print(str(exc), file=stderr)
        return 2

    expected_version = tag[1:]
    changelog_path = root / "CHANGELOG.md"
    try:
        changelog_text = changelog_path.read_text(encoding="utf-8")
    except OSError as exc:
        print(f"No se pudo leer CHANGELOG.md: {exc}", file=stderr)
        return 1

    sections = _parse_changelog_sections(changelog_text)
    matching = [s for s in sections if s[0] == expected_version]
    if len(matching) != 1:
        print(
            f"No se encontró una sección única ## [{expected_version}] en CHANGELOG.md", file=stderr
        )
        return 1
    body_text = "\n".join(matching[0][4]).strip()
    if not body_text:
        print(f"La sección ## [{expected_version}] en CHANGELOG.md está vacía", file=stderr)
        return 1

    output = body_text + "\n"
    if images_path is not None:
        try:
            images = parse_images_env(images_path.read_text(encoding="utf-8"), expected_tag=tag)
        except (OSError, ValueError) as exc:
            print(f"Fichero de imágenes no válido ({images_path}): {exc}", file=stderr)
            return 1
        app_ref = f"{DEFAULT_REGISTRY}/streamhouse-app:{tag}@{images['STREAMHOUSE_APP_DIGEST']}"
        spark_ref = (
            f"{DEFAULT_REGISTRY}/streamhouse-spark:{tag}@{images['STREAMHOUSE_SPARK_DIGEST']}"
        )
        airflow_ref = (
            f"{DEFAULT_REGISTRY}/streamhouse-airflow:{tag}@{images['STREAMHOUSE_AIRFLOW_DIGEST']}"
        )
        output += (
            "\n## Imágenes\n\n"
            f"- `{app_ref}`\n"
            f"- `{spark_ref}`\n"
            f"- `{airflow_ref}`\n\n"
            "Inspección del SBOM y de la procedencia SLSA de cualquiera de las tres "
            "referencias:\n\n"
            "```bash\n"
            f"docker buildx imagetools inspect {app_ref} --format '{{{{json .SBOM}}}}'\n"
            f"docker buildx imagetools inspect {app_ref} --format '{{{{json .Provenance}}}}'\n"
            "```\n"
        )
    stdout.write(output)
    return 0


def changelog_release(text: str, version: str, date: str) -> str:
    """Move the body of ``## [Unreleased]`` under ``## [version] - date``."""
    target_tuple = parse_version(version)
    _parse_iso_date(date)

    sections = _parse_changelog_sections(text)
    unreleased = [s for s in sections if s[0] == "Unreleased" and s[1] is None]
    if len(unreleased) != 1:
        raise ValueError("CHANGELOG.md debe contener una única sección '## [Unreleased]'")

    published_versions: list[tuple[str, tuple[int, int, int]]] = []
    for label, _, _, _, _ in sections:
        if label == "Unreleased":
            continue
        if label == version:
            raise ValueError(f"La versión [{version}] ya existe en CHANGELOG.md")
        try:
            published_versions.append((label, parse_version(label)))
        except ValueError:
            continue

    if published_versions:
        latest_label, latest_tuple = published_versions[0]
        if target_tuple <= latest_tuple:
            raise ValueError(
                f"La nueva versión {version} debe ser mayor que la última "
                f"publicada ({latest_label})"
            )

    _, _, start_idx, end_idx, body_lines = unreleased[0]
    trimmed_body = "\n".join(body_lines).strip()
    if not trimmed_body:
        raise ValueError("La sección [Unreleased] de CHANGELOG.md está vacía")

    lines = text.splitlines()
    before = lines[: start_idx + 1]
    after = lines[end_idx:]

    new_lines: list[str] = [
        *before,
        "",
        f"## [{version}] - {date}",
        "",
        *trimmed_body.splitlines(),
    ]
    if after:
        new_lines.extend(["", *after])
    return "\n".join(new_lines) + "\n"


def _lock_changed_only_root_version(
    old_text: str, new_text: str, old_ver: str, new_ver: str
) -> bool:
    old_lines = old_text.splitlines()
    new_lines = new_text.splitlines()
    if len(old_lines) != len(new_lines):
        return False
    diffs = [
        (old_line, new_line)
        for old_line, new_line in zip(old_lines, new_lines, strict=True)
        if old_line != new_line
    ]
    if len(diffs) != 1:
        return False
    before, after = diffs[0]
    return before.strip() == f'version = "{old_ver}"' and after.strip() == f'version = "{new_ver}"'


def _openapi_changed_only_version(old_text: str, new_text: str, new_ver: str) -> bool:
    try:
        old_doc = json.loads(old_text)
        new_doc = json.loads(new_text)
    except json.JSONDecodeError:
        return False
    if not isinstance(old_doc, dict) or not isinstance(old_doc.get("info"), dict):
        return False
    expected = copy.deepcopy(old_doc)
    expected["info"]["version"] = new_ver
    return bool(new_doc == expected)


def prepare_release(
    *,
    version: str,
    date_str: str | None,
    dry_run: bool,
    root: Path,
    run: RunnerFn | None = None,
    stdout: TextIO,
    stderr: TextIO,
) -> int:
    try:
        target_tuple = parse_version(version)
    except ValueError as exc:
        print(str(exc), file=stderr)
        return 2

    effective_date = date_str or dt.datetime.now(dt.UTC).date().isoformat()
    try:
        _parse_iso_date(effective_date)
    except ValueError as exc:
        print(str(exc), file=stderr)
        return 2

    def default_run(cmd: list[str]) -> subprocess.CompletedProcess[str]:
        return subprocess.run(  # noqa: S603 - fixed argv lists built by prepare_release
            cmd,
            cwd=root,
            capture_output=True,
            text=True,
            check=False,
        )

    runner = run or default_run
    status_proc = runner(["git", "status", "--porcelain"])
    if status_proc.returncode != 0 or status_proc.stdout.strip():
        print(
            "El árbol de trabajo no está limpio; confirma o descarta los cambios antes de preparar",
            file=stderr,
        )
        return 1

    pyproject_path = root / "pyproject.toml"
    lock_path = root / "uv.lock"
    openapi_path = root / "docs" / "openapi.json"
    changelog_path = root / "CHANGELOG.md"

    try:
        orig_pyproject = pyproject_path.read_text(encoding="utf-8")
        orig_lock = lock_path.read_text(encoding="utf-8")
        orig_openapi = openapi_path.read_text(encoding="utf-8")
        orig_changelog = changelog_path.read_text(encoding="utf-8")
        current_ver = _read_pyproject_version(root)
        current_tuple = parse_version(current_ver)
    except (OSError, tomllib.TOMLDecodeError, ValueError) as exc:
        print(f"No se pudo leer el estado actual de versiones: {exc}", file=stderr)
        return 1

    if target_tuple < current_tuple:
        print(
            f"La versión {version} es menor que la versión actual "
            f"de pyproject.toml ({current_ver})",
            file=stderr,
        )
        return 1

    try:
        updated_changelog = changelog_release(orig_changelog, version, effective_date)
    except ValueError as exc:
        print(str(exc), file=stderr)
        return 1

    if dry_run:
        stdout.write(
            f"Modo simulación (--dry-run): v{version} ({effective_date}) "
            "verificada sin escribir ficheros.\n"
        )
        return 0

    def restore_files() -> None:
        pyproject_path.write_text(orig_pyproject, encoding="utf-8")
        lock_path.write_text(orig_lock, encoding="utf-8")
        openapi_path.write_text(orig_openapi, encoding="utf-8")
        changelog_path.write_text(orig_changelog, encoding="utf-8")

    if version != current_ver:
        uv_proc = runner(["uv", "version", version])
        if uv_proc.returncode != 0:
            restore_files()
            print(
                f"Fallo al ejecutar 'uv version {version}': {uv_proc.stderr.strip()}", file=stderr
            )
            return 1

        oa_proc = runner(
            ["uv", "run", "streamhouse", "api", "openapi", "--out", "docs/openapi.json"]
        )
        if oa_proc.returncode != 0:
            restore_files()
            print(
                f"Fallo al regenerar docs/openapi.json: {oa_proc.stderr.strip()}",
                file=stderr,
            )
            return 1

        new_lock = lock_path.read_text(encoding="utf-8")
        new_openapi = openapi_path.read_text(encoding="utf-8")
        try:
            after_py_ver = _read_pyproject_version(root)
            after_lock_ver = _read_lock_root_version(root)
        except (OSError, tomllib.TOMLDecodeError, ValueError) as exc:
            restore_files()
            print(f"Ficheros de versión dañados tras actualizar: {exc}", file=stderr)
            return 1

        if after_py_ver != version or after_lock_ver != version:
            restore_files()
            print("pyproject.toml o uv.lock no quedaron en la versión esperada", file=stderr)
            return 1

        if not _lock_changed_only_root_version(orig_lock, new_lock, current_ver, version):
            restore_files()
            print(
                "uv.lock cambió en más líneas que la versión raíz de streamhouse; "
                "cambios revertidos",
                file=stderr,
            )
            return 1

        if not _openapi_changed_only_version(orig_openapi, new_openapi, version):
            restore_files()
            print(
                "docs/openapi.json cambió en algo más que info.version; cambios revertidos",
                file=stderr,
            )
            return 1

    changelog_path.write_text(updated_changelog, encoding="utf-8")
    touched = (
        "CHANGELOG.md"
        if version == current_ver
        else "CHANGELOG.md pyproject.toml uv.lock docs/openapi.json"
    )
    stdout.write(
        f"Versión {version} preparada ({effective_date}). Siguientes órdenes manuales:\n"
        f"  git switch -c docs/release-v{version}\n"
        f"  git add {touched}\n"
        f'  git commit -m "docs: prepara v{version}"\n'
    )
    return 0


def cmd_images_env(
    *,
    tag: str,
    app_digest: str,
    spark_digest: str,
    airflow_digest: str,
    out_path: Path,
    stderr: TextIO,
) -> int:
    try:
        parse_tag(tag)
    except ValueError as exc:
        print(str(exc), file=stderr)
        return 2

    for label, digest in (
        ("--app", app_digest),
        ("--spark", spark_digest),
        ("--airflow", airflow_digest),
    ):
        if not is_valid_digest(digest):
            print(f"Digest no válido en {label}: {digest!r}", file=stderr)
            return 2

    content = (
        f"STREAMHOUSE_RELEASE_TAG={tag}\n"
        f"STREAMHOUSE_APP_DIGEST={app_digest}\n"
        f"STREAMHOUSE_SPARK_DIGEST={spark_digest}\n"
        f"STREAMHOUSE_AIRFLOW_DIGEST={airflow_digest}\n"
    )
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(content, encoding="utf-8")
    out_path.chmod(0o644)
    return 0


def _git_bin() -> str:
    git_path = shutil.which("git")
    if git_path is None:
        raise ValueError("No se encontró el binario 'git' en PATH")
    return git_path


def _collect_ref_entries(root: Path, ref: str) -> tuple[int, list[tuple[str, int, bytes]]]:
    if not ref or ref.startswith("-"):
        raise ValueError(f"Referencia git no válida: {ref!r}")
    git = _git_bin()
    ts_proc = subprocess.run(  # noqa: S603 - validated git ref, no shell
        [git, "show", "-s", "--format=%ct", f"{ref}^{{commit}}", "--"],
        cwd=root,
        capture_output=True,
        text=True,
        check=False,
    )
    if ts_proc.returncode != 0:
        raise ValueError(f"Referencia git no válida ({ref}): {ts_proc.stderr.strip()}")
    commit_mtime = int(ts_proc.stdout.strip())

    ls_proc = subprocess.run(  # noqa: S603 - validated git ref and fixed paths
        [git, "ls-tree", "-r", "-z", ref, "--", *PACKAGE_PATHS],
        cwd=root,
        capture_output=True,
        check=False,
    )
    if ls_proc.returncode != 0:
        raise ValueError(f"Fallo en git ls-tree: {ls_proc.stderr.decode('utf-8', 'replace')}")

    items: list[tuple[str, int, bytes]] = []
    for raw_entry in ls_proc.stdout.split(b"\x00"):
        if not raw_entry:
            continue
        meta_bytes, sep, path_bytes = raw_entry.partition(b"\t")
        if not sep:
            raise ValueError("Salida inesperada en git ls-tree")
        mode_str, obj_type, obj_sha = meta_bytes.decode("utf-8").split()
        rel_path = path_bytes.decode("utf-8")
        if rel_path == "deploy/images.env":
            raise ValueError("El repositorio no puede versionar deploy/images.env")
        if mode_str == "120000" or obj_type != "blob":
            raise ValueError(
                f"Entrada no permitida en el paquete ({rel_path}: modo {mode_str}, tipo {obj_type})"
            )
        blob_proc = subprocess.run(  # noqa: S603 - object sha from git ls-tree
            [git, "cat-file", "blob", obj_sha],
            cwd=root,
            capture_output=True,
            check=False,
        )
        if blob_proc.returncode != 0:
            raise ValueError(f"No se pudo leer el objeto {obj_sha} para {rel_path}")
        file_mode = 0o755 if mode_str == "100755" else 0o644
        items.append((rel_path, file_mode, blob_proc.stdout))
    return commit_mtime, items


def _collect_worktree_entries(root: Path) -> tuple[int, list[tuple[str, int, bytes]]]:
    git = _git_bin()
    ls_proc = subprocess.run(  # noqa: S603 - fixed git ls-files argv
        [git, "ls-files", "-z", "--stage", "--", *PACKAGE_PATHS],
        cwd=root,
        capture_output=True,
        check=False,
    )
    if ls_proc.returncode != 0:
        raise ValueError(f"Fallo en git ls-files: {ls_proc.stderr.decode('utf-8', 'replace')}")

    items: list[tuple[str, int, bytes]] = []
    for raw_entry in ls_proc.stdout.split(b"\x00"):
        if not raw_entry:
            continue
        meta_bytes, sep, path_bytes = raw_entry.partition(b"\t")
        if not sep:
            raise ValueError("Salida inesperada en git ls-files")
        mode_str = meta_bytes.decode("utf-8").split()[0]
        rel_path = path_bytes.decode("utf-8")
        if rel_path == "deploy/images.env":
            raise ValueError("El repositorio no puede versionar deploy/images.env")
        if mode_str == "120000":
            raise ValueError(f"Enlace simbólico versionado no permitido: {rel_path}")
        full_path = root / rel_path
        if full_path.is_symlink() or not full_path.is_file():
            raise ValueError(f"Fichero no regular o ausente en el árbol de trabajo: {rel_path}")
        st_mode = full_path.stat().st_mode
        file_mode = 0o755 if (st_mode & 0o111) else 0o644
        items.append((rel_path, file_mode, full_path.read_bytes()))
    return 0, items


def cmd_package(
    *,
    ref: str | None,
    worktree: bool,
    tag: str,
    images_path: Path,
    out_path: Path,
    root: Path,
    stderr: TextIO,
) -> int:
    try:
        parse_tag(tag)
    except ValueError as exc:
        print(str(exc), file=stderr)
        return 2

    try:
        images_bytes = images_path.read_bytes()
        parse_images_env(images_bytes.decode("utf-8"), expected_tag=tag)
    except (OSError, UnicodeDecodeError, ValueError) as exc:
        print(f"Fichero images.env no válido: {exc}", file=stderr)
        return 1

    try:
        if worktree:
            mtime, entries = _collect_worktree_entries(root)
        elif ref is not None:
            mtime, entries = _collect_ref_entries(root, ref)
        else:
            print("Indica --ref o --worktree", file=stderr)
            return 2
    except ValueError as exc:
        print(str(exc), file=stderr)
        return 1

    entries.append(("deploy/images.env", 0o644, images_bytes))
    entries.sort(key=lambda item: item[0])

    present_names = {name for name, _, _ in entries}
    missing = sorted(REQUIRED_PACKAGE_FILES - present_names)
    if missing:
        print(f"Faltan ficheros obligatorios en el paquete: {', '.join(missing)}", file=stderr)
        return 1

    out_path.parent.mkdir(parents=True, exist_ok=True)
    with tarfile.open(out_path, mode="w", format=tarfile.GNU_FORMAT) as archive:
        for name, file_mode, payload in entries:
            info = tarfile.TarInfo(name=name)
            info.type = tarfile.REGTYPE
            info.size = len(payload)
            info.mode = file_mode
            info.uid = 0
            info.gid = 0
            info.uname = ""
            info.gname = ""
            info.mtime = mtime
            archive.addfile(info, io.BytesIO(payload))
    return 0


def cmd_pick_manifest(
    *,
    platform: str,
    stdin: TextIO,
    stdout: TextIO,
    stderr: TextIO,
) -> int:
    os_name, sep, arch = platform.partition("/")
    if not sep or not os_name or not arch:
        print(f"Plataforma no válida (esperado os/arch): {platform}", file=stderr)
        return 2

    try:
        doc: Any = json.loads(stdin.read())
    except json.JSONDecodeError as exc:
        print(f"Índice OCI JSON no válido: {exc}", file=stderr)
        return 1

    if not isinstance(doc, dict) or not isinstance(doc.get("manifests"), list) or "config" in doc:
        print("La entrada no es un índice OCI de manifiestos", file=stderr)
        return 1

    matches: list[str] = []
    for item in doc["manifests"]:
        if not isinstance(item, dict):
            continue
        annotations = item.get("annotations")
        if (
            isinstance(annotations, dict)
            and annotations.get("vnd.docker.reference.type") == "attestation-manifest"
        ):
            continue
        plat = item.get("platform")
        if not isinstance(plat, dict):
            continue
        if plat.get("os") == os_name and plat.get("architecture") == arch:
            digest = item.get("digest")
            if isinstance(digest, str) and is_valid_digest(digest):
                matches.append(digest)

    if len(matches) != 1:
        print(f"No se encontró un manifiesto único para {platform}", file=stderr)
        return 1

    stdout.write(f"{matches[0]}\n")
    return 0


def cmd_config_digest(*, stdin: TextIO, stdout: TextIO, stderr: TextIO) -> int:
    try:
        doc: Any = json.loads(stdin.read())
    except json.JSONDecodeError as exc:
        print(f"Manifiesto OCI JSON no válido: {exc}", file=stderr)
        return 1

    if not isinstance(doc, dict) or "manifests" in doc:
        print("La entrada no es un manifiesto de imagen OCI", file=stderr)
        return 1

    config = doc.get("config")
    digest = config.get("digest") if isinstance(config, dict) else None
    if not isinstance(digest, str) or not is_valid_digest(digest):
        print("El manifiesto no contiene un config.digest SHA-256 válido", file=stderr)
        return 1

    stdout.write(f"{digest}\n")
    return 0


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Utilidades de versión y paquete de despliegue.")
    sub = parser.add_subparsers(dest="subcommand", required=True)

    p_mode = sub.add_parser("mode", help="Determina el modo de ejecución de release.yml.")
    p_mode.add_argument("--event", required=True)
    p_mode.add_argument("--ref-type", required=True)
    p_mode.add_argument("--ref-name", required=True)
    p_mode.add_argument("--rehearsal", required=True)
    p_mode.add_argument("--root", type=Path, default=Path("."))

    p_check = sub.add_parser("check", help="Comprueba versión, lock, OpenAPI y CHANGELOG.")
    p_check.add_argument("--tag", required=True)
    p_check.add_argument("--root", type=Path, default=Path("."))

    p_notes = sub.add_parser("notes", help="Extrae las notas de la versión desde CHANGELOG.md.")
    p_notes.add_argument("--tag", required=True)
    p_notes.add_argument("--images", type=Path, default=None)
    p_notes.add_argument("--root", type=Path, default=Path("."))

    p_prep = sub.add_parser("prepare", help="Prepara CHANGELOG.md y actualiza versión si cambia.")
    p_prep.add_argument("--version", required=True)
    p_prep.add_argument("--date", default=None)
    p_prep.add_argument("--dry-run", action="store_true")
    p_prep.add_argument("--root", type=Path, default=Path("."))

    p_img = sub.add_parser("images-env", help="Escribe deploy/images.env validado (0644).")
    p_img.add_argument("--tag", required=True)
    p_img.add_argument("--app", required=True)
    p_img.add_argument("--spark", required=True)
    p_img.add_argument("--airflow", required=True)
    p_img.add_argument("--out", type=Path, required=True)

    p_pkg = sub.add_parser("package", help="Empaqueta de forma determinista el tar de despliegue.")
    src_group = p_pkg.add_mutually_exclusive_group(required=True)
    src_group.add_argument("--ref")
    src_group.add_argument("--worktree", action="store_true")
    p_pkg.add_argument("--tag", required=True)
    p_pkg.add_argument("--images", type=Path, required=True)
    p_pkg.add_argument("--out", type=Path, required=True)
    p_pkg.add_argument("--root", type=Path, default=Path("."))

    p_pick = sub.add_parser(
        "pick-manifest", help="Extrae el digest de una plataforma de un índice."
    )
    p_pick.add_argument("--platform", default="linux/amd64")

    sub.add_parser("config-digest", help="Extrae config.digest de un manifiesto OCI.")
    return parser


def main(
    argv: Sequence[str] | None = None,
    *,
    stdin: TextIO | None = None,
    stdout: TextIO | None = None,
    stderr: TextIO | None = None,
) -> int:
    inp = stdin if stdin is not None else sys.stdin
    out = stdout if stdout is not None else sys.stdout
    err = stderr if stderr is not None else sys.stderr

    parser = _build_parser()
    try:
        args = parser.parse_args(list(argv) if argv is not None else None)
    except SystemExit as exc:
        return int(exc.code) if isinstance(exc.code, int) else 2

    cmd = args.subcommand
    if cmd == "mode":
        return cmd_mode(
            event=args.event,
            ref_type=args.ref_type,
            ref_name=args.ref_name,
            rehearsal=args.rehearsal,
            root=args.root,
            stdout=out,
            stderr=err,
        )
    if cmd == "check":
        return cmd_check(tag=args.tag, root=args.root, stderr=err)
    if cmd == "notes":
        return cmd_notes(
            tag=args.tag,
            images_path=args.images,
            root=args.root,
            stdout=out,
            stderr=err,
        )
    if cmd == "prepare":
        return prepare_release(
            version=args.version,
            date_str=args.date,
            dry_run=bool(args.dry_run),
            root=args.root,
            stdout=out,
            stderr=err,
        )
    if cmd == "images-env":
        return cmd_images_env(
            tag=args.tag,
            app_digest=args.app,
            spark_digest=args.spark,
            airflow_digest=args.airflow,
            out_path=args.out,
            stderr=err,
        )
    if cmd == "package":
        return cmd_package(
            ref=args.ref,
            worktree=bool(args.worktree),
            tag=args.tag,
            images_path=args.images,
            out_path=args.out,
            root=args.root,
            stderr=err,
        )
    if cmd == "pick-manifest":
        return cmd_pick_manifest(platform=args.platform, stdin=inp, stdout=out, stderr=err)
    if cmd == "config-digest":
        return cmd_config_digest(stdin=inp, stdout=out, stderr=err)
    return 2


if __name__ == "__main__":
    os.umask(0o022)
    sys.exit(main())
