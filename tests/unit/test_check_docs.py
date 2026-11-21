"""Unit tests for scripts/check_docs.py (link, anchor, metric source, stale, and secret checks)."""

from __future__ import annotations

import http.client
import importlib.util
import sys
import urllib.error
from pathlib import Path
from types import ModuleType
from typing import Any

import pytest

ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / "scripts" / "check_docs.py"


def _load_module() -> ModuleType:
    spec = importlib.util.spec_from_file_location("check_docs", SCRIPT)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules["check_docs"] = module
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def check_docs() -> ModuleType:
    return _load_module()


def test_slugify_matches_github_anchors_with_accents_symbols_and_inline_code(
    check_docs: ModuleType,
) -> None:
    assert check_docs.slugify("Proyección a \u00d710 (20 000 ev/s)") == "proyección-a-10-20-000-evs"
    assert check_docs.slugify("El comando `make ci`") == "el-comando-make-ci"
    assert (
        check_docs.slugify("Producción en local: 60 minutos a 50 ev/s y presupuesto de memoria")
        == "producción-en-local-60-minutos-a-50-evs-y-presupuesto-de-memoria"
    )
    assert (
        check_docs.slugify("La compactación horaria: un día simulado")
        == "la-compactación-horaria-un-día-simulado"
    )
    assert check_docs.slugify("`--target ci` y [dbt](docs/data-model.md)") == "--target-ci-y-dbt"
    assert check_docs.slugify("Garantías y límites") == "garantías-y-límites"
    assert check_docs.slugify("🏗️ Arquitectura") == "-arquitectura"
    assert check_docs.slugify("⚖️ Cumplimiento") == "-cumplimiento"
    assert check_docs.slugify("Configurar `<dominio>` y <span>nota</span>") == (
        "configurar-dominio-y-nota"
    )


def test_headings_handles_duplicates_and_ignores_code_fences(
    check_docs: ModuleType, tmp_path: Path
) -> None:
    doc = tmp_path / "doc.md"
    doc.write_text(
        "# Título\n\n"
        "## Resumen\n\n"
        "```markdown\n"
        "## Encabezado dentro de bloque\n"
        "```\n\n"
        "## Resumen\n\n"
        "### Resumen\n",
        encoding="utf-8",
    )

    slugs = check_docs.headings(doc)
    assert "título" in slugs
    assert "resumen" in slugs
    assert "resumen-1" in slugs
    assert "resumen-2" in slugs
    assert "encabezado-dentro-de-bloque" not in slugs


def test_links_ignores_fenced_and_inline_code_and_reads_refs_and_images(
    check_docs: ModuleType, tmp_path: Path
) -> None:
    doc = tmp_path / "doc.md"
    doc.write_text(
        "Ver [guía](docs/guide.md#intro) e ![img](docs/a.png).\n"
        "Código en línea `[falso](no-existe.md)` ignorado.\n"
        "```markdown\n"
        "[bloque](tampoco-existe.md)\n"
        "```\n"
        "[ref]: docs/ref.md#sec\n",
        encoding="utf-8",
    )

    found = check_docs.links(doc)
    targets = [link.target for link in found]
    assert targets == ["docs/guide.md#intro", "docs/a.png", "docs/ref.md#sec"]


def test_check_repo_detects_broken_relative_link_and_broken_anchor(
    check_docs: ModuleType, tmp_path: Path
) -> None:
    (tmp_path / "docs").mkdir()
    (tmp_path / "docs" / "target.md").write_text(
        "# Guía\n\n## Proyección a \u00d710 (20 000 ev/s)\n\n## Resumen\n\n## Resumen\n",
        encoding="utf-8",
    )
    (tmp_path / "README.md").write_text(
        "# Proyecto\n\n"
        "- [válido](docs/target.md#proyección-a-10-20-000-evs)\n"
        "- [duplicado](docs/target.md#resumen-1)\n"
        "- [fichero roto](docs/missing.md)\n"
        "- [ancla rota](docs/target.md#no-existe)\n"
        "- [ancla local rota](#tampoco)\n",
        encoding="utf-8",
    )

    findings = check_docs.check_repo(tmp_path)
    messages = [(f.path.relative_to(tmp_path).as_posix(), f.line, f.message) for f in findings]

    assert any(p == "README.md" and line == 5 and "missing.md" in msg for p, line, msg in messages)
    assert any(p == "README.md" and line == 6 and "no-existe" in msg for p, line, msg in messages)
    assert any(p == "README.md" and line == 7 and "tampoco" in msg for p, line, msg in messages)
    assert len(findings) == 3


def test_metric_rows_requires_resolving_doc_or_perf_json_source_links(
    check_docs: ModuleType, tmp_path: Path
) -> None:
    (tmp_path / "docs" / "perf").mkdir(parents=True)
    (tmp_path / "docs" / "performance.md").write_text(
        "# Rendimiento\n\n## Condiciones\n",
        encoding="utf-8",
    )
    (tmp_path / "docs" / "perf" / "perf-prod-local.json").write_text("{}", encoding="utf-8")
    (tmp_path / "README.md").write_text(
        "# Proyecto\n\n"
        "## 📏 Cifras medidas\n\n"
        "| Qué | Medido | Condiciones | Fuente |\n"
        "|---|---|---|---|\n"
        "| Latencia | 17 s | 500 ev/s | [performance.md](docs/performance.md#condiciones) |\n"
        "| Soak | 0 OOM | 60 min | [perf-prod-local.json](docs/perf/perf-prod-local.json) |\n"
        "| Sin enlace | 42 ms | local | medido a mano |\n"
        "| Sin ancla | 10 ms | local | [performance.md](docs/performance.md) |\n",
        encoding="utf-8",
    )

    findings = check_docs.check_repo(tmp_path)
    messages = [(f.line, f.message) for f in findings]
    assert any(line == 9 and "Fuente" in msg for line, msg in messages)
    assert any(line == 10 and "Fuente" in msg for line, msg in messages)
    assert len(findings) == 2


def test_metric_rows_flags_missing_fuente_column(check_docs: ModuleType, tmp_path: Path) -> None:
    (tmp_path / "README.md").write_text(
        "# Proyecto\n\n## 📏 Cifras medidas\n\n| Qué | Medido |\n|---|---|\n| Latencia | 17 s |\n",
        encoding="utf-8",
    )

    findings = check_docs.check_repo(tmp_path)
    assert len(findings) == 1
    assert "Fuente" in findings[0].message


def test_stale_detects_phrases_but_allows_spanish_todo_and_skips_adr_changelog_design(
    check_docs: ModuleType, tmp_path: Path
) -> None:
    (tmp_path / "docs" / "adr").mkdir(parents=True)
    (tmp_path / "docs" / "design").mkdir(parents=True)
    (tmp_path / "README.md").write_text(
        "# Proyecto\n\n"
        "Aquí va todo el sistema, sobre todo en producción.\n"
        "Estado: En construcción.\n"
        "Pendiente: TODO revisar.\n",
        encoding="utf-8",
    )
    (tmp_path / "docs" / "guide.md").write_text(
        "# Guía\n\nCifra provisional y TBD para después.\n",
        encoding="utf-8",
    )
    (tmp_path / "CHANGELOG.md").write_text(
        "# Changelog\n\nEn construcción y provisional en histórico.\n",
        encoding="utf-8",
    )
    (tmp_path / "docs" / "adr" / "0001-test.md").write_text(
        "# 0001\n\nProvisional en su momento.\n",
        encoding="utf-8",
    )
    (tmp_path / "docs" / "design" / "spec.md").write_text(
        "# Spec\n\nQué hará el sistema y llegará en la fase 6.\n",
        encoding="utf-8",
    )

    findings = check_docs.check_repo(tmp_path)
    hits = {(f.path.relative_to(tmp_path).as_posix(), f.line) for f in findings}
    assert ("README.md", 4) in hits
    assert ("README.md", 5) in hits
    assert ("docs/guide.md", 3) in hits
    assert ("README.md", 3) not in hits
    excluded = {"CHANGELOG.md", "docs/adr/0001-test.md", "docs/design/spec.md"}
    assert all(p not in excluded for p, _ in hits)


def test_secrets_like_catches_tokens_and_private_keys_but_allows_ssh_host_fingerprints(
    check_docs: ModuleType, tmp_path: Path
) -> None:
    (tmp_path / "docs").mkdir()
    dapi_token = "dapi" + "0123456789abcdef" * 2
    ghp_token = "ghp_" + "A1b2C3d4E5f6G7h8I9j0K1"
    private_key = "-----BEGIN OPENSSH " + "PRIVATE KEY-----"
    (tmp_path / "docs" / "bad.md").write_text(
        f"# Bad\n\n```bash\nexport TOKEN={dapi_token}\n```\nOtro: {ghp_token}\n{private_key}\n",
        encoding="utf-8",
    )
    (tmp_path / "docs" / "deploy.md").write_text(
        "# Deploy\n\nBloque `-----BEGIN SSH HOST KEY FINGERPRINTS-----` de consola.\n",
        encoding="utf-8",
    )

    findings = check_docs.check_repo(tmp_path)
    bad_lines = [f.line for f in findings if f.path.name == "bad.md"]
    deploy_findings = [f for f in findings if f.path.name == "deploy.md"]

    assert bad_lines == [4, 6, 7]
    assert deploy_findings == []


def test_external_check_handles_ok_405_fallback_404_and_skips_local_placeholders(
    check_docs: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / "README.md").write_text(
        "# Proyecto\n\n"
        "- [ok](https://example.org/ok)\n"
        "- [get-only](https://example.org/get-only)\n"
        "- [broken](https://example.org/broken)\n"
        "- [local](http://127.0.0.1:8501)\n"
        "- [placeholder](https://<tu-workspace>)\n",
        encoding="utf-8",
    )

    class _Resp:
        def __init__(self, status: int) -> None:
            self.status = status

        def __enter__(self) -> _Resp:
            return self

        def __exit__(self, *args: Any) -> None:
            return None

    seen: list[tuple[str, str]] = []

    def _fake_urlopen(req: Any, timeout: float = 10.0) -> _Resp:
        seen.append((req.method, req.full_url))
        if req.full_url.endswith("/ok"):
            return _Resp(200)
        if req.full_url.endswith("/get-only"):
            if req.method == "HEAD":
                raise urllib.error.HTTPError(req.full_url, 405, "Method Not Allowed", {}, None)
            return _Resp(200)
        raise urllib.error.HTTPError(req.full_url, 404, "Not Found", {}, None)

    monkeypatch.setattr(check_docs.urllib.request, "urlopen", _fake_urlopen)

    findings = check_docs.check_repo(tmp_path, check_external=True)
    assert len(findings) == 1
    assert findings[0].line == 5
    assert "404" in findings[0].message
    assert ("HEAD", "https://example.org/ok") in seen
    assert ("HEAD", "https://example.org/get-only") in seen
    assert ("GET", "https://example.org/get-only") in seen
    assert all("127.0.0.1" not in url and "<tu-workspace>" not in url for _, url in seen)


def test_main_exit_codes_and_output_format(
    check_docs: ModuleType, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    (tmp_path / "README.md").write_text("# Limpio\n\nTodo correcto.\n", encoding="utf-8")
    assert check_docs.main(["--root", str(tmp_path)]) == 0
    assert capsys.readouterr().out == ""

    (tmp_path / "README.md").write_text("# Sucio\n\n[roto](no-existe.md)\n", encoding="utf-8")
    assert check_docs.main(["--root", str(tmp_path)]) == 1
    out = capsys.readouterr().out
    assert "README.md:3:" in out


def test_real_repository_documentation_passes_check_docs(check_docs: ModuleType) -> None:
    findings = check_docs.check_repo(ROOT)
    details = [f"{f.path.relative_to(ROOT).as_posix()}:{f.line}: {f.message}" for f in findings]
    assert details == []


def test_relative_root_and_query_string_links_resolve_cleanly(
    check_docs: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / "docs").mkdir()
    (tmp_path / ".superpowers").mkdir()
    (tmp_path / ".superpowers" / "notes.md").write_text("[roto](no-existe.md)\n", encoding="utf-8")
    (tmp_path / "docs" / "guide.md").write_text("# Guía\n\n## Sección\n", encoding="utf-8")
    (tmp_path / "README.md").write_text(
        "# Inicio\n\n- [local](#inicio)\n- [query](docs/guide.md?plain=1#sección)\n",
        encoding="utf-8",
    )
    monkeypatch.chdir(tmp_path)
    assert check_docs.check_repo(Path(".")) == []


def test_metric_source_blocks_parent_traversal_and_empty_table(
    check_docs: ModuleType, tmp_path: Path
) -> None:
    (tmp_path / "docs" / "sub").mkdir(parents=True)
    (tmp_path / "README.md").write_text(
        "# Inicio\n\n"
        "## 📏 Cifras medidas\n\n"
        "| Qué | Medido | Fuente |\n"
        "|-|-|-|\n"
        "| Escape | 1 | [trampa](docs/sub/../../README.md#inicio) |\n",
        encoding="utf-8",
    )
    findings = check_docs.check_repo(tmp_path)
    assert len(findings) == 1
    assert "Fuente" in findings[0].message

    (tmp_path / "README.md").write_text(
        "# Inicio\n\n## 📏 Cifras medidas\n\n| Qué | Fuente |\n|---|---|\n\nTexto.\n",
        encoding="utf-8",
    )
    empty_findings = check_docs.check_repo(tmp_path)
    assert len(empty_findings) == 1
    assert "no contiene filas" in empty_findings[0].message


def test_secrets_like_detects_extended_token_families(
    check_docs: ModuleType, tmp_path: Path
) -> None:
    (tmp_path / "docs").mkdir()
    tokens = [
        "dapi" + "ABCDEF0123456789" * 2,
        "ghs_" + "A1b2C3d4E5f6G7h8I9j0K1",
        "sk_live_" + "A1b2C3d4E5f6G7h8I9j0K1",
        "sk-proj-" + "A1b2C3d4E5f6G7h8I9j0K1",
    ]
    (tmp_path / "docs" / "tokens.md").write_text(
        "# Tokens\n\n" + "\n".join(tokens) + "\n",
        encoding="utf-8",
    )
    findings = check_docs.check_repo(tmp_path)
    assert [f.line for f in findings] == [3, 4, 5, 6]


def test_external_check_handles_non_ascii_url_501_fallback_and_http_exception(
    check_docs: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / "README.md").write_text(
        "# Proyecto\n\n"
        "- [iri](https://example.org/wiki/Vehículo#ancla)\n"
        "- [not-impl](https://example.org/not-impl)\n"
        "- [drop](https://example.org/drop)\n"
        "- [ipv6-local](http://[::1]:8000/health)\n",
        encoding="utf-8",
    )

    class _Resp:
        def __init__(self, status: int) -> None:
            self.status = status

        def __enter__(self) -> _Resp:
            return self

        def __exit__(self, *args: Any) -> None:
            return None

    seen: list[tuple[str, str]] = []

    def _fake_urlopen(req: Any, timeout: float = 10.0) -> _Resp:
        seen.append((req.method, req.full_url))
        if "Veh%C3%ADculo" in req.full_url:
            assert "#" not in req.full_url
            return _Resp(200)
        if req.full_url.endswith("/not-impl"):
            if req.method == "HEAD":
                raise urllib.error.HTTPError(req.full_url, 501, "Not Implemented", {}, None)
            return _Resp(200)
        raise http.client.RemoteDisconnected("Remote end closed connection")

    monkeypatch.setattr(check_docs.urllib.request, "urlopen", _fake_urlopen)

    findings = check_docs.check_repo(tmp_path, check_external=True)
    assert len(findings) == 1
    assert findings[0].line == 5
    assert "error de red" in findings[0].message
    assert ("GET", "https://example.org/not-impl") in seen
    assert all("::1" not in url for _, url in seen)


def test_links_handles_balanced_and_escaped_parentheses_in_destinations(
    check_docs: ModuleType, tmp_path: Path
) -> None:
    (tmp_path / "docs").mkdir()
    (tmp_path / "docs" / "guide(v2).md").write_text("# Guía\n\n## Sección\n", encoding="utf-8")
    (tmp_path / "README.md").write_text(
        "# Proyecto\n\n"
        '- [normal](docs/guide(v2).md#sección "título")\n'
        "- [escapado](docs/guide\\(v2\\).md#sección)\n",
        encoding="utf-8",
    )
    assert check_docs.check_repo(tmp_path) == []
