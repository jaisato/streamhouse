#!/usr/bin/env python3
"""Check documentation links, anchors, metric sources, stale phrases, and secret-like tokens.

Standard-library only so it runs in both local development and the lightweight ``repo-checks`` CI
job without installing project dependencies.
"""

from __future__ import annotations

import argparse
import http.client
import re
import unicodedata
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path

SKIP_DIRS = frozenset(
    {
        ".git",
        ".mypy_cache",
        ".pytest_cache",
        ".ruff_cache",
        ".tools",
        ".venv",
        ".worktrees",
        "build",
        "dist",
        "htmlcov",
        "manifests",
        "node_modules",
        "perf",
        "reference",
        "target",
    }
)

STALE_CASE_INSENSITIVE: tuple[str, ...] = (
    "en construcción",
    "provisional",
    "qué hará",
    "llegará en",
    "pendiente de medir",
)
STALE_EXACT_WORDS: tuple[str, ...] = ("TODO", "TBD")

STALE_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = tuple(
    (phrase, re.compile(re.escape(phrase), re.IGNORECASE)) for phrase in STALE_CASE_INSENSITIVE
) + tuple((word, re.compile(rf"\b{re.escape(word)}\b")) for word in STALE_EXACT_WORDS)

SECRET_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("token tipo dapi", re.compile(r"\bdapi[0-9a-fA-F]{32}\b")),
    ("token de GitHub", re.compile(r"\bgh[pousr]_[A-Za-z0-9]{20,}\b")),
    ("token tipo github_pat_", re.compile(r"\bgithub_pat_[A-Za-z0-9_]{20,}\b")),
    (
        "bloque de clave privada PEM/PGP",
        re.compile(
            r"-----BEGIN (?:(?:[A-Z0-9 ]+ )?PRIVATE KEY-----|"
            r"(?:RSA|OPENSSH|EC|DSA|PGP) (?:PRIVATE|PUBLIC|MESSAGE))"
        ),
    ),
    (
        "clave tipo sk_/pk_",
        re.compile(r"\b(?:sk|pk)_(?:live_|test_)?[A-Za-z0-9]{20,}\b"),
    ),
    (
        "clave tipo sk-",
        re.compile(r"\bsk-(?:proj-|ant-)?[A-Za-z0-9_-]{20,}\b"),
    ),
)

FENCE_RE = re.compile(r"^\s{0,3}(`{3,}|~{3,})")
HEADING_RE = re.compile(r"^\s{0,3}(#{1,6})\s+(.+?)\s*#*\s*$")
INLINE_CODE_RE = re.compile(r"(`+)(.+?)\1")
LINK_OPEN_RE = re.compile(r"!?\[((?:[^\[\]]|\[[^\]]*\])*)\]\(")
REF_DEF_RE = re.compile(r"^\s{0,3}\[([^\]]+)\]:\s*<?(\S+?)>?(?:\s+.*)?$")
MD_LINK_IN_HEADING_RE = re.compile(r"!?\[([^\]]*)\]\([^)]+\)")
HTML_TAG_RE = re.compile(r"<[^>]+>")
NON_URL_SCHEMES = ("mailto:", "tel:", "javascript:", "data:")
EXTERNAL_SKIP_HOSTS = frozenset({"localhost", "127.0.0.1", "0.0.0.0", "::1"})  # noqa: S104


@dataclass(frozen=True)
class Link:
    """Markdown link or image extracted from a file."""

    line: int
    target: str
    text: str


@dataclass(frozen=True)
class Row:
    """Data row inside the README measured-metrics table."""

    line: int
    cells: tuple[str, ...]
    source_cell: str


@dataclass(frozen=True)
class Finding:
    """Single validation problem with file path, 1-based line number, and message."""

    path: Path
    line: int
    message: str


def _iter_non_fenced_lines(text: str) -> list[tuple[int, str]]:
    """Return 1-based ``(line_number, line)`` pairs excluding fenced code blocks."""
    result: list[tuple[int, str]] = []
    fence_char: str | None = None
    fence_len = 0
    for lineno, line in enumerate(text.splitlines(), start=1):
        match = FENCE_RE.match(line)
        if match:
            token = match.group(1)
            if fence_char is None:
                fence_char = token[0]
                fence_len = len(token)
                continue
            if token[0] == fence_char and len(token) >= fence_len and line.strip() == token:
                fence_char = None
                fence_len = 0
                continue
        if fence_char is None:
            result.append((lineno, line))
    return result


def _strip_inline_code(line: str) -> str:
    """Replace inline code spans with spaces of equal length so regexes ignore them."""
    return INLINE_CODE_RE.sub(lambda m: " " * len(m.group(0)), line)


def _is_variation_selector(ch: str) -> bool:
    code = ord(ch)
    return 0xFE00 <= code <= 0xFE0F or 0xE0100 <= code <= 0xE01EF or code == 0x20E3


def slugify(heading: str) -> str:
    """Compute the GitHub anchor slug for a Markdown heading."""
    cleaned = heading.strip()
    cleaned = MD_LINK_IN_HEADING_RE.sub(r"\1", cleaned)
    # Strip raw HTML tags only outside inline code so headings like `` `<dominio>` `` keep text.
    code_spans: list[str] = []

    def _stash_code(match: re.Match[str]) -> str:
        code_spans.append(match.group(2))
        return f"\x00CODE{len(code_spans) - 1}\x00"

    cleaned = INLINE_CODE_RE.sub(_stash_code, cleaned)
    cleaned = HTML_TAG_RE.sub("", cleaned)
    for idx, span in enumerate(code_spans):
        cleaned = cleaned.replace(f"\x00CODE{idx}\x00", span)
    cleaned = cleaned.replace("**", "").replace("__", "").replace("~~", "")

    chars: list[str] = []
    for ch in cleaned.lower():
        if ch in (" ", "-", "_"):
            chars.append(ch)
            continue
        if _is_variation_selector(ch):
            continue
        category = unicodedata.category(ch)
        if category[0] in ("L", "M", "N"):
            chars.append(ch)
    return "".join(chars).replace(" ", "-")


def headings(md: Path) -> set[str]:
    """Return all GitHub anchor slugs declared in ``md`` (with ``-1``, ``-2`` duplicates)."""
    seen: dict[str, int] = {}
    slugs: set[str] = set()
    for _, line in _iter_non_fenced_lines(md.read_text(encoding="utf-8")):
        match = HEADING_RE.match(line)
        if not match:
            continue
        base = slugify(match.group(2))
        count = seen.get(base, 0)
        seen[base] = count + 1
        slugs.add(base if count == 0 else f"{base}-{count}")
    return slugs


def _parse_link_destination(line: str, start: int) -> tuple[str, int] | None:
    """Parse a Markdown inline link destination starting right after ``(``."""
    length = len(line)
    pos = start
    while pos < length and line[pos].isspace():
        pos += 1
    if pos >= length:
        return None

    if line[pos] == "<":
        end_angle = line.find(">", pos + 1)
        if end_angle == -1:
            return None
        target = line[pos + 1 : end_angle]
        close = line.find(")", end_angle + 1)
        return (target, close + 1) if close != -1 else None

    dest_chars: list[str] = []
    depth = 0
    while pos < length:
        ch = line[pos]
        if ch == "\\" and pos + 1 < length:
            dest_chars.append(line[pos + 1])
            pos += 2
            continue
        if ch == "(":
            depth += 1
            dest_chars.append(ch)
            pos += 1
            continue
        if ch == ")":
            if depth == 0:
                return "".join(dest_chars), pos + 1
            depth -= 1
            dest_chars.append(ch)
            pos += 1
            continue
        if ch.isspace():
            break
        dest_chars.append(ch)
        pos += 1

    if depth != 0:
        return None
    while pos < length and line[pos].isspace():
        pos += 1
    if pos < length and line[pos] in ('"', "'"):
        quote = line[pos]
        pos += 1
        while pos < length:
            if line[pos] == "\\" and pos + 1 < length:
                pos += 2
                continue
            if line[pos] == quote:
                pos += 1
                break
            pos += 1
        while pos < length and line[pos].isspace():
            pos += 1
    if pos < length and line[pos] == ")":
        return "".join(dest_chars), pos + 1
    return None


def _iter_inline_links(line: str) -> list[tuple[str, str]]:
    """Return ``[(text, target), ...]`` for inline links/images in ``line``."""
    results: list[tuple[str, str]] = []
    pos = 0
    while True:
        match = LINK_OPEN_RE.search(line, pos)
        if match is None:
            break
        parsed = _parse_link_destination(line, match.end())
        if parsed is None:
            pos = match.end()
            continue
        target, next_pos = parsed
        if target:
            results.append((match.group(1), target))
        pos = next_pos
    return results


def links(md: Path) -> list[Link]:
    """Extract inline links, images, and reference definitions outside code blocks."""
    found: list[Link] = []
    for lineno, line in _iter_non_fenced_lines(md.read_text(encoding="utf-8")):
        ref_match = REF_DEF_RE.match(line)
        if ref_match:
            found.append(Link(line=lineno, target=ref_match.group(2), text=ref_match.group(1)))
            continue
        stripped = _strip_inline_code(line)
        for text, target in _iter_inline_links(stripped):
            found.append(Link(line=lineno, target=target, text=text))
    return found


def _split_table_row(line: str) -> list[str]:
    raw = line.strip()
    if raw.startswith("|"):
        raw = raw[1:]
    if raw.endswith("|"):
        raw = raw[:-1]
    cells: list[str] = []
    current: list[str] = []
    escaped = False
    for ch in raw:
        if escaped:
            current.append(ch)
            escaped = False
        elif ch == "\\":
            escaped = True
        elif ch == "|":
            cells.append("".join(current).strip())
            current = []
        else:
            current.append(ch)
    cells.append("".join(current).strip())
    return cells


def _is_separator_row(cells: Sequence[str]) -> bool:
    return bool(cells) and all(re.fullmatch(r":?-{1,}:?", c.strip()) is not None for c in cells)


def metric_rows(readme: Path) -> tuple[int | None, bool, list[Row]]:
    """Return ``(table_header_line, has_source_column, rows)`` under ``## ... Cifras medidas``."""
    lines = _iter_non_fenced_lines(readme.read_text(encoding="utf-8"))
    in_section = False
    table_header_line: int | None = None
    source_col: int | None = None
    expect_sep = False
    rows: list[Row] = []

    for lineno, line in lines:
        heading_match = HEADING_RE.match(line)
        if heading_match:
            level = len(heading_match.group(1))
            title = heading_match.group(2).strip().lower()
            if level == 2 and "cifras medidas" in title:
                in_section = True
                continue
            if in_section and level <= 2:
                break
            continue
        if not in_section:
            continue
        stripped = line.strip()
        if not stripped.startswith("|"):
            if table_header_line is not None and not expect_sep:
                break
            continue
        cells = _split_table_row(stripped)
        if table_header_line is None:
            table_header_line = lineno
            for idx, header in enumerate(cells):
                if header.strip().lower() == "fuente":
                    source_col = idx
                    break
            expect_sep = True
            continue
        if expect_sep and _is_separator_row(cells):
            expect_sep = False
            continue
        source_cell = (
            cells[source_col] if source_col is not None and source_col < len(cells) else ""
        )
        rows.append(Row(line=lineno, cells=tuple(cells), source_cell=source_cell))

    return table_header_line, source_col is not None, rows


def _is_valid_metric_source(readme: Path, root: Path, target: str) -> bool:
    if target.startswith(("http://", "https://", "#")) or target.startswith(NON_URL_SCHEMES):
        return False
    path_part, _, fragment = target.partition("#")
    decoded_path = urllib.parse.unquote(path_part.partition("?")[0])
    if not decoded_path:
        return False
    dest = (readme.parent / decoded_path).resolve()
    try:
        rel = dest.relative_to(root.resolve())
    except ValueError:
        return False
    parts = rel.parts
    if len(parts) >= 3 and parts[0] == "docs" and parts[1] == "perf" and rel.suffix == ".json":
        return True
    return len(parts) >= 2 and parts[0] == "docs" and rel.suffix == ".md" and bool(fragment)


def check_metrics(readme: Path, root: Path, heading_cache: dict[Path, set[str]]) -> list[Finding]:
    """Validate that every row under ``Cifras medidas`` cites a resolving doc anchor or JSON."""
    if not readme.is_file():
        return []
    header_line, has_source, rows = metric_rows(readme)
    if header_line is None:
        return []
    if not has_source:
        return [
            Finding(
                path=readme,
                line=header_line,
                message="La tabla de «Cifras medidas» debe incluir una columna «Fuente»",
            )
        ]
    if not rows:
        return [
            Finding(
                path=readme,
                line=header_line,
                message="La tabla de «Cifras medidas» no contiene filas de datos",
            )
        ]

    findings: list[Finding] = []
    for row in rows:
        cell_links = [
            target for _, target in _iter_inline_links(_strip_inline_code(row.source_cell))
        ]
        valid_sources = [t for t in cell_links if _is_valid_metric_source(readme, root, t)]
        if not valid_sources:
            findings.append(
                Finding(
                    path=readme,
                    line=row.line,
                    message=(
                        "Fila de «Cifras medidas» sin enlace de «Fuente» a "
                        "docs/**/*.md#ancla o docs/perf/*.json"
                    ),
                )
            )
            continue
        resolved_any = False
        for target in valid_sources:
            if not _check_relative_target(readme, row.line, target, root, heading_cache):
                resolved_any = True
                break
        if not resolved_any:
            findings.append(
                Finding(
                    path=readme,
                    line=row.line,
                    message="Ningún enlace de «Fuente» en esta fila resuelve correctamente",
                )
            )
    return findings


def stale(md: Path) -> list[Finding]:
    """Find stale drafting phrases in a Markdown file (outside fenced code blocks)."""
    findings: list[Finding] = []
    for lineno, line in _iter_non_fenced_lines(md.read_text(encoding="utf-8")):
        stripped = _strip_inline_code(line)
        for label, pattern in STALE_PATTERNS:
            if pattern.search(stripped):
                findings.append(
                    Finding(
                        path=md,
                        line=lineno,
                        message=f"Expresión caducada en documentación: «{label}»",
                    )
                )
    return findings


def secrets_like(md: Path) -> list[Finding]:
    """Find secret-like tokens or private-key blocks anywhere in a Markdown file."""
    findings: list[Finding] = []
    for lineno, line in enumerate(md.read_text(encoding="utf-8").splitlines(), start=1):
        for label, pattern in SECRET_PATTERNS:
            if pattern.search(line):
                findings.append(
                    Finding(
                        path=md,
                        line=lineno,
                        message=f"Posible secreto en documentación ({label})",
                    )
                )
    return findings


def _markdown_files(root: Path) -> list[Path]:
    files: list[Path] = []
    for path in sorted(root.rglob("*.md")):
        rel_parts = path.relative_to(root).parts
        if any(part in SKIP_DIRS for part in rel_parts[:-1]):
            continue
        if rel_parts[0] == ".github":
            continue
        files.append(path)
    return files


def _is_stale_scope(md: Path, root: Path) -> bool:
    rel = md.relative_to(root)
    if rel == Path("README.md"):
        return True
    return len(rel.parts) == 2 and rel.parts[0] == "docs"


def _headings_cached(path: Path, cache: dict[Path, set[str]]) -> set[str]:
    resolved = path.resolve()
    if resolved not in cache:
        cache[resolved] = headings(resolved)
    return cache[resolved]


def _check_relative_target(
    md: Path,
    line: int,
    target: str,
    root: Path,
    heading_cache: dict[Path, set[str]],
) -> list[Finding]:
    path_part, has_hash, fragment = target.partition("#")
    decoded_path = urllib.parse.unquote(path_part.partition("?")[0])
    decoded_fragment = urllib.parse.unquote(fragment)

    dest = md.resolve() if not decoded_path else (md.parent / decoded_path).resolve()
    try:
        dest.relative_to(root.resolve())
    except ValueError:
        return [
            Finding(
                path=md,
                line=line,
                message=f"Enlace relativo fuera del repositorio: {target}",
            )
        ]

    if not dest.exists():
        return [Finding(path=md, line=line, message=f"Enlace relativo roto: {target}")]

    if (
        has_hash
        and decoded_fragment
        and dest.is_file()
        and dest.suffix.lower() == ".md"
        and decoded_fragment not in _headings_cached(dest, heading_cache)
    ):
        return [Finding(path=md, line=line, message=f"Ancla inexistente: {target}")]
    return []


def _should_check_external(url: str) -> bool:
    if "<" in url or ">" in url:
        return False
    parsed = urllib.parse.urlparse(url)
    host = (parsed.hostname or "").lower()
    if not host or host in EXTERNAL_SKIP_HOSTS:
        return False
    return not host.endswith((".localhost", ".example.test", ".test", ".invalid"))


def _normalize_external_url(url: str) -> str:
    parts = urllib.parse.urlsplit(url)
    host = parts.hostname or ""
    ascii_host = host.encode("idna").decode("ascii")
    if ":" in ascii_host and not ascii_host.startswith("["):
        ascii_host = f"[{ascii_host}]"
    netloc = f"{ascii_host}:{parts.port}" if parts.port is not None else ascii_host
    path = urllib.parse.quote(parts.path, safe="/:@!$&'()*+,;=-._~%")
    query = urllib.parse.quote(parts.query, safe="=&/:@!$'()*+,;?-._~%")
    return urllib.parse.urlunsplit((parts.scheme, netloc, path, query, ""))


def _probe_external(url: str, timeout: float = 10.0) -> str | None:
    headers = {"User-Agent": "streamhouse-docs-check/1.0"}
    try:
        normalized = _normalize_external_url(url)
    except (ValueError, UnicodeError) as exc:
        return f"URL no válida ({exc})"
    for method in ("HEAD", "GET"):
        req = urllib.request.Request(normalized, headers=headers, method=method)  # noqa: S310
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:  # noqa: S310
                status = getattr(resp, "status", 200)
                if 200 <= status < 400:
                    return None
                return f"HTTP {status}"
        except urllib.error.HTTPError as exc:
            if method == "HEAD" and exc.code in (403, 405, 501):
                continue
            return f"HTTP {exc.code}"
        except (
            urllib.error.URLError,
            http.client.HTTPException,
            TimeoutError,
            OSError,
            ValueError,
        ) as exc:
            return f"error de red ({exc})"
    return "sin respuesta"


def check_repo(root: Path, *, check_external: bool = False) -> list[Finding]:
    """Run all documentation checks across ``root`` and return sorted findings."""
    resolved_root = root.resolve()
    findings: list[Finding] = []
    heading_cache: dict[Path, set[str]] = {}
    external_cache: dict[str, str | None] = {}

    for md in _markdown_files(resolved_root):
        findings.extend(secrets_like(md))
        if _is_stale_scope(md, resolved_root):
            findings.extend(stale(md))

        for link in links(md):
            target = link.target
            if target.startswith(NON_URL_SCHEMES):
                continue
            if target.startswith(("http://", "https://")):
                if check_external and _should_check_external(target):
                    if target not in external_cache:
                        external_cache[target] = _probe_external(target)
                    err = external_cache[target]
                    if err is not None:
                        findings.append(
                            Finding(
                                path=md,
                                line=link.line,
                                message=f"URL externa fallida ({err}): {target}",
                            )
                        )
                continue
            findings.extend(
                _check_relative_target(md, link.line, target, resolved_root, heading_cache)
            )

    findings.extend(check_metrics(resolved_root / "README.md", resolved_root, heading_cache))
    findings.sort(key=lambda f: (f.path.as_posix(), f.line, f.message))
    return findings


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint for ``scripts/check_docs.py``."""
    parser = argparse.ArgumentParser(
        description=(
            "Comprueba enlaces, anclas, fuentes de «Cifras medidas», frases caducadas "
            "y secretos en la documentación."
        )
    )
    parser.add_argument(
        "--root",
        type=Path,
        default=Path("."),
        help="Raíz del repositorio a comprobar (por defecto: .)",
    )
    parser.add_argument(
        "--external",
        action="store_true",
        help="Comprueba también enlaces externos http(s) con HEAD/GET (10 s; solo a mano)",
    )
    args = parser.parse_args(argv)
    root = args.root.resolve()
    findings = check_repo(root, check_external=args.external)
    for finding in findings:
        rel = finding.path.resolve().relative_to(root).as_posix()
        print(f"{rel}:{finding.line}: {finding.message}")
    return 1 if findings else 0


if __name__ == "__main__":
    raise SystemExit(main())
