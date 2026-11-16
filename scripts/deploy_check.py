#!/usr/bin/env python3
"""External verification of the four public HTTPS names, headers, TLS and signed exports.

Runs with the Python 3.12 standard library alone. Prints one ``OK`` or ``FALLA`` line per check,
exits ``0`` when all selected checks pass, ``1`` when any check fails, and ``2`` on CLI usage
errors. Never accepts an API key on the command line and never prints secret material.
"""

from __future__ import annotations

import argparse
import datetime as dt
import http.client
import json
import os
import socket
import ssl
import sys
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Protocol, TextIO
from urllib.parse import urlsplit

RETRY_INTERVAL_S = 10.0
EXPORT_POLL_INTERVAL_S = 1.0
EXPORT_MAX_POLLS = 30

DEFAULT_CHECK_NAMES: tuple[str, ...] = (
    "dashboard-health",
    "api-health",
    "api-ready-hidden",
    "metrics-hidden",
    "airflow-health",
    "airflow-readonly",
    "quality-redirect",
    "files-unsigned",
    "files-method",
    "files-other-bucket",
    "headers",
    "certificates",
)
ALL_CHECK_NAMES: tuple[str, ...] = (*DEFAULT_CHECK_NAMES, "export-download")


@dataclass(frozen=True)
class Check:
    name: str
    ok: bool
    detail: str


@dataclass(frozen=True)
class CertInfo:
    san_dns: tuple[str, ...]
    not_after: dt.datetime
    issuer: str


class TransportFn(Protocol):
    def __call__(
        self,
        method: str,
        url: str,
        headers: Mapping[str, str] | None = None,
        body: bytes | None = None,
    ) -> tuple[int, dict[str, str], bytes]: ...


class ConnectionLike(Protocol):
    def request(
        self,
        method: str,
        url: str,
        body: bytes | None = None,
        headers: Mapping[str, str] = ...,
    ) -> None: ...

    def getresponse(self) -> Any: ...

    def close(self) -> None: ...


CertReaderFn = Callable[[str], CertInfo]


def _parse_connect(connect: str | None) -> tuple[str, int] | None:
    if not connect:
        return None
    host, sep, port_str = connect.rpartition(":")
    if not sep or not host or not port_str.isdigit():
        raise ValueError(f"--connect no válido (esperado HOST:PUERTO): {connect!r}")
    port = int(port_str)
    if not (1 <= port <= 65535):
        raise ValueError(f"Puerto fuera de rango en --connect: {port}")
    return host, port


def _build_ssl_context(ca_file: Path | None) -> ssl.SSLContext:
    ctx = ssl.create_default_context(cafile=str(ca_file) if ca_file is not None else None)
    ctx.minimum_version = ssl.TLSVersion.TLSv1_2
    return ctx


class _SniHTTPSConnection(http.client.HTTPSConnection):
    def __init__(
        self,
        tcp_host: str,
        tcp_port: int,
        *,
        sni_host: str,
        ssl_context: ssl.SSLContext,
        timeout_s: float,
    ) -> None:
        super().__init__(tcp_host, tcp_port, timeout=timeout_s, context=ssl_context)
        self._tcp_host = tcp_host
        self._tcp_port = tcp_port
        self._sni_host = sni_host
        self._ssl_ctx = ssl_context

    def connect(self) -> None:
        raw_sock = socket.create_connection((self._tcp_host, self._tcp_port), self.timeout)
        self.sock = self._ssl_ctx.wrap_socket(raw_sock, server_hostname=self._sni_host)


class HttpTransport:
    """HTTPS client supporting ``--connect HOST:PORT`` while keeping SNI and ``Host`` intact."""

    def __init__(
        self,
        *,
        connect: str | None,
        ca_file: Path | None,
        timeout_s: float,
        connection_factory: Callable[[str, int, str], ConnectionLike] | None = None,
    ) -> None:
        self._override = _parse_connect(connect)
        self._ca_file = ca_file
        self._timeout_s = timeout_s
        self._factory = connection_factory

    def _open_connection(self, tcp_host: str, tcp_port: int, sni_host: str) -> ConnectionLike:
        if self._factory is not None:
            return self._factory(tcp_host, tcp_port, sni_host)
        ssl_ctx = _build_ssl_context(self._ca_file)
        return _SniHTTPSConnection(
            tcp_host,
            tcp_port,
            sni_host=sni_host,
            ssl_context=ssl_ctx,
            timeout_s=self._timeout_s,
        )

    def __call__(
        self,
        method: str,
        url: str,
        headers: Mapping[str, str] | None = None,
        body: bytes | None = None,
    ) -> tuple[int, dict[str, str], bytes]:
        parsed = urlsplit(url)
        if parsed.scheme != "https" or not parsed.hostname:
            raise ValueError(f"Se esperaba una URL https:// válida: {url!r}")
        sni_host = parsed.hostname
        url_port = parsed.port or 443
        tcp_host, tcp_port = self._override if self._override is not None else (sni_host, url_port)

        path = parsed.path or "/"
        if parsed.query:
            path = f"{path}?{parsed.query}"

        req_headers = dict(headers or {})
        if not any(k.lower() == "host" for k in req_headers):
            req_headers["Host"] = sni_host if url_port == 443 else f"{sni_host}:{url_port}"
        if not any(k.lower() == "connection" for k in req_headers):
            req_headers["Connection"] = "close"

        conn = self._open_connection(tcp_host, tcp_port, sni_host)
        try:
            conn.request(method, path, body=body, headers=req_headers)
            resp = conn.getresponse()
            raw_body: bytes = resp.read()
            resp_headers = {str(k).lower(): str(v) for k, v in resp.getheaders()}
            return int(resp.status), resp_headers, raw_body
        finally:
            conn.close()


class SslCertReader:
    """Reads peer TLS certificate metadata via standard-library ``ssl``."""

    def __init__(
        self,
        *,
        connect: str | None,
        ca_file: Path | None,
        timeout_s: float,
    ) -> None:
        self._override = _parse_connect(connect)
        self._ca_file = ca_file
        self._timeout_s = timeout_s

    def __call__(self, host: str) -> CertInfo:
        tcp_host, tcp_port = self._override if self._override is not None else (host, 443)
        ssl_ctx = _build_ssl_context(self._ca_file)
        with (
            socket.create_connection((tcp_host, tcp_port), timeout=self._timeout_s) as raw_sock,
            ssl_ctx.wrap_socket(raw_sock, server_hostname=host) as tls_sock,
        ):
            cert = tls_sock.getpeercert()
        if not cert:
            raise ValueError(f"El servidor no presentó certificado verificable para {host}")

        san_entries = cert.get("subjectAltName", ())
        san_dns = tuple(
            str(val)
            for item in san_entries
            if isinstance(item, tuple) and len(item) == 2 and item[0] == "DNS"
            for val in (item[1],)
        )
        not_after_raw = cert.get("notAfter")
        if not isinstance(not_after_raw, str):
            raise ValueError(f"Certificado sin fecha notAfter en {host}")
        not_after = dt.datetime.fromtimestamp(
            ssl.cert_time_to_seconds(not_after_raw),
            tz=dt.UTC,
        )

        issuer_parts: list[str] = []
        for rdn in cert.get("issuer", ()):
            if isinstance(rdn, tuple):
                for attr in rdn:
                    if isinstance(attr, tuple) and len(attr) == 2:
                        issuer_parts.append(str(attr[1]))
        issuer = " / ".join(issuer_parts) if issuer_parts else "desconocido"
        return CertInfo(san_dns=san_dns, not_after=not_after, issuer=issuer)


def _host_matches_san(host: str, san_dns: Sequence[str]) -> bool:
    host_l = host.lower()
    for pattern in san_dns:
        pat_l = pattern.lower()
        if pat_l == host_l:
            return True
        if pat_l.startswith("*."):
            head, sep, tail = host_l.partition(".")
            if sep and head and "." not in head and tail == pat_l[2:]:
                return True
    return False


def _safe_request(
    transport: TransportFn,
    method: str,
    url: str,
    headers: Mapping[str, str] | None = None,
    body: bytes | None = None,
) -> tuple[int | None, dict[str, str], bytes, str | None]:
    try:
        status, resp_headers, raw = transport(method, url, headers, body)
        norm_headers = {k.lower(): v for k, v in resp_headers.items()}
        return status, norm_headers, raw, None
    except Exception as exc:  # noqa: BLE001 - network/TLS errors become check failures
        return None, {}, b"", type(exc).__name__


def _evaluate_single_check(
    name: str,
    *,
    domain: str,
    expect_version: str | None,
    ca_file: Path | None,
    export_key_env: str | None,
    min_cert_days: int,
    transport: TransportFn,
    certs: CertReaderFn,
    now_fn: Callable[[], dt.datetime],
    sleep_fn: Callable[[float], None],
) -> Check:
    hosts = (domain, f"api.{domain}", f"airflow.{domain}", f"files.{domain}")

    if name == "dashboard-health":
        st, _, _, err = _safe_request(transport, "GET", f"https://{domain}/_stcore/health")
        if err is not None or st != 200:
            return Check(name, False, f"estado={st or err} en https://{domain}/_stcore/health")
        return Check(name, True, "200")

    if name == "api-health":
        st, _, raw, err = _safe_request(transport, "GET", f"https://api.{domain}/health")
        if err is not None or st != 200:
            return Check(name, False, f"estado={st or err} en https://api.{domain}/health")
        try:
            doc = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            return Check(name, False, "respuesta no JSON en /health")
        if not isinstance(doc, dict) or doc.get("status") != "ok":
            return Check(name, False, "status != ok en /health")
        seen_ver = str(doc.get("version", ""))
        if expect_version is not None:
            wanted = expect_version.removeprefix("v")
            if seen_ver != wanted:
                return Check(name, False, f"versión {seen_ver!r} != esperada {wanted!r}")
        return Check(name, True, f"200 (version={seen_ver})")

    if name == "api-ready-hidden":
        st, _, _, err = _safe_request(transport, "GET", f"https://api.{domain}/ready")
        if err is not None or st != 404:
            return Check(name, False, f"esperado 404 en /ready, recibido {st or err}")
        return Check(name, True, "404")

    if name == "metrics-hidden":
        for target in (f"https://{domain}/metrics", f"https://api.{domain}/metrics"):
            st, _, _, err = _safe_request(transport, "GET", target)
            if err is not None or st != 404:
                return Check(name, False, f"esperado 404 en {target}, recibido {st or err}")
        return Check(name, True, "404 en raíz y api")

    if name == "airflow-health":
        st, _, raw, err = _safe_request(
            transport, "GET", f"https://airflow.{domain}/api/v2/monitor/health"
        )
        if err is not None or st != 200:
            return Check(name, False, f"estado={st or err} en /api/v2/monitor/health")
        try:
            doc = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            return Check(name, False, "respuesta no JSON en /api/v2/monitor/health")
        db_ok = isinstance(doc, dict) and (doc.get("metadatabase") or {}).get("status") == "healthy"
        sched_ok = isinstance(doc, dict) and (doc.get("scheduler") or {}).get("status") == "healthy"
        if not (db_ok and sched_ok):
            return Check(name, False, "metadatabase o scheduler no están en healthy")
        return Check(name, True, "200 (metadatabase=healthy, scheduler=healthy)")

    if name == "airflow-readonly":
        st, _, _, err = _safe_request(
            transport,
            "POST",
            f"https://airflow.{domain}/api/v2/dags/streaming_health/dagRuns",
            {"Content-Type": "application/json"},
            b'{"logical_date":null}',
        )
        if err is not None or st != 405:
            return Check(name, False, f"esperado 405 ante escritura, recibido {st or err}")
        return Check(name, True, "405")

    if name == "quality-redirect":
        st, hdrs, _, err = _safe_request(transport, "GET", f"https://{domain}/quality")
        loc = hdrs.get("location", "")
        if err is not None or st != 307 or not loc.endswith("/quality/"):
            return Check(name, False, f"esperado 307 -> /quality/, recibido {st or err} ({loc!r})")
        return Check(name, True, "307 -> /quality/")

    if name == "files-unsigned":
        st, _, _, err = _safe_request(
            transport, "GET", f"https://files.{domain}/exports/deploy-check-probe"
        )
        if err is not None or st != 403:
            return Check(name, False, f"esperado 403 sin firma, recibido {st or err}")
        return Check(name, True, "403")

    if name == "files-method":
        st, _, _, err = _safe_request(
            transport, "PUT", f"https://files.{domain}/exports/deploy-check-probe", {}, b""
        )
        if err is not None or st != 405:
            return Check(name, False, f"esperado 405 en PUT, recibido {st or err}")
        return Check(name, True, "405")

    if name == "files-other-bucket":
        st, _, _, err = _safe_request(
            transport, "GET", f"https://files.{domain}/lakehouse/deploy-check-probe"
        )
        if err is not None or st != 404:
            return Check(name, False, f"esperado 404 fuera de exports, recibido {st or err}")
        return Check(name, True, "404")

    if name == "headers":
        probes = (
            (domain, f"https://{domain}/_stcore/health"),
            (f"api.{domain}", f"https://api.{domain}/health"),
            (f"airflow.{domain}", f"https://airflow.{domain}/api/v2/monitor/health"),
            (f"files.{domain}", f"https://files.{domain}/exports/deploy-check-probe"),
        )
        for host, probe_url in probes:
            st, hdrs, _, err = _safe_request(transport, "GET", probe_url)
            if err is not None or st is None:
                return Check(name, False, f"{host} ({err})")
            hsts = hdrs.get("strict-transport-security", "")
            nosniff = hdrs.get("x-content-type-options", "")
            has_server = "server" in hdrs
            if "max-age=31536000" not in hsts or nosniff.lower() != "nosniff" or has_server:
                return Check(
                    name,
                    False,
                    f"{host} (hsts={hsts!r}, x-content-type-options={nosniff!r}, server={has_server})",
                )
        return Check(name, True, "4 nombres con HSTS, nosniff y sin Server")

    if name == "certificates":
        now = now_fn()
        for host in hosts:
            try:
                info = certs(host)
            except Exception as exc:  # noqa: BLE001
                return Check(name, False, f"{host} ({type(exc).__name__})")
            if not _host_matches_san(host, info.san_dns):
                return Check(name, False, f"{host} fuera del SAN ({info.san_dns})")
            remaining_days = (info.not_after - now).total_seconds() / 86400.0
            if remaining_days < float(min_cert_days):
                return Check(
                    name,
                    False,
                    f"{host} caduca en {remaining_days:.1f} días (< {min_cert_days})",
                )
            if ca_file is None:
                issuer_l = info.issuer.lower()
                if "let's encrypt" not in issuer_l and "zerossl" not in issuer_l:
                    return Check(name, False, f"{host} emisor no permitido ({info.issuer})")
        return Check(name, True, "4 certificados válidos")

    if name == "export-download":
        if not export_key_env:
            return Check(name, False, "falta --export-key-env")
        api_key = os.environ.get(export_key_env, "").strip()
        if not api_key:
            return Check(name, False, f"variable de entorno {export_key_env} vacía o no definida")
        auth_headers = {
            "Authorization": f"Bearer {api_key}",
            "Content-Type": "application/json",
        }
        st, _, raw, err = _safe_request(
            transport,
            "POST",
            f"https://api.{domain}/me/exports",
            auth_headers,
            b'{"format":"csv","types":["sessions"]}',
        )
        if err is not None or st != 202:
            return Check(name, False, f"POST /me/exports devolvió {st or err}")
        try:
            created = json.loads(raw.decode("utf-8"))
            export_id = str(created["id"])
        except (UnicodeDecodeError, json.JSONDecodeError, KeyError, TypeError):
            return Check(name, False, "POST /me/exports no devolvió un id válido")

        signed_url = ""
        for _ in range(EXPORT_MAX_POLLS):
            pst, _, praw, perr = _safe_request(
                transport,
                "GET",
                f"https://api.{domain}/me/exports/{export_id}",
                {"Authorization": f"Bearer {api_key}"},
            )
            if perr is not None or pst != 200:
                return Check(name, False, f"GET /me/exports/{export_id} devolvió {pst or perr}")
            try:
                view = json.loads(praw.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError):
                return Check(name, False, "respuesta no JSON al consultar la exportación")
            status_val = view.get("status") if isinstance(view, dict) else None
            if status_val == "succeeded":
                files_map = view.get("files") if isinstance(view, dict) else None
                if isinstance(files_map, dict) and files_map:
                    first_val = next(iter(files_map.values()))
                    if isinstance(first_val, str):
                        signed_url = first_val
                break
            if status_val in ("pending", "running"):
                sleep_fn(EXPORT_POLL_INTERVAL_S)
                continue
            return Check(name, False, f"exportación terminó en estado {status_val!r}")

        if not signed_url:
            return Check(name, False, "la exportación no completó con enlace firmado a tiempo")
        parsed_link = urlsplit(signed_url)
        if parsed_link.scheme != "https" or parsed_link.hostname != f"files.{domain}":
            return Check(
                name,
                False,
                f"enlace firmado apunta a host inesperado ({parsed_link.hostname!r})",
            )
        dst, _, dbody, derr = _safe_request(transport, "GET", signed_url)
        if derr is not None or dst != 200 or not dbody:
            return Check(
                name,
                False,
                f"descarga firmada devolvió estado={dst or derr}, bytes={len(dbody)}",
            )
        return Check(name, True, f"200 ({len(dbody)} bytes desde files.{domain})")

    raise ValueError(f"Comprobación desconocida: {name}")


def _selected_names(only: str | None, export_key_env: str | None) -> list[str]:
    if only is not None:
        requested = [item.strip() for item in only.split(",") if item.strip()]
        if not requested:
            raise ValueError("--only no puede estar vacío")
        unknown = [item for item in requested if item not in ALL_CHECK_NAMES]
        if unknown:
            raise ValueError(f"Comprobaciones desconocidas en --only: {', '.join(unknown)}")
        wanted_set = set(requested)
        return [name for name in ALL_CHECK_NAMES if name in wanted_set]
    names = list(DEFAULT_CHECK_NAMES)
    if export_key_env:
        names.append("export-download")
    return names


def run_checks(
    transport: TransportFn,
    certs: CertReaderFn,
    args: argparse.Namespace,
    *,
    now: Callable[[], dt.datetime] | None = None,
    monotonic: Callable[[], float] = time.monotonic,
    sleep: Callable[[float], None] = time.sleep,
) -> list[Check]:
    now_fn = now or (lambda: dt.datetime.now(dt.UTC))
    selected = _selected_names(args.only, args.export_key_env)
    deadline = monotonic() + float(args.retry_for)
    results: dict[str, Check] = {}

    while True:
        for name in selected:
            prev = results.get(name)
            if prev is not None and prev.ok:
                continue
            results[name] = _evaluate_single_check(
                name,
                domain=args.domain,
                expect_version=args.expect_version,
                ca_file=args.ca,
                export_key_env=args.export_key_env,
                min_cert_days=int(args.min_cert_days),
                transport=transport,
                certs=certs,
                now_fn=now_fn,
                sleep_fn=sleep,
            )
        ordered = [results[name] for name in selected]
        if all(item.ok for item in ordered) or float(args.retry_for) <= 0:
            return ordered
        remaining = deadline - monotonic()
        if remaining <= 0:
            return ordered
        sleep(min(RETRY_INTERVAL_S, remaining))


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Comprueba desde fuera los cuatro nombres HTTPS de streamhouse."
    )
    parser.add_argument("--domain", required=True, help="Dominio raíz (p. ej. streamhouse.jasato.com)")
    parser.add_argument("--expect-version", default=None, help="Versión esperada en /health (X.Y.Z)")
    parser.add_argument("--connect", default=None, help="Dirección TCP HOST:PUERTO (mantiene SNI y Host)")
    parser.add_argument("--ca", type=Path, default=None, help="CA PEM de confianza (acepta CA interna)")
    parser.add_argument(
        "--export-key-env",
        default=None,
        help="Nombre de la variable de entorno con la clave de API para export-download",
    )
    parser.add_argument("--only", default=None, help="Lista separada por comas de comprobaciones")
    parser.add_argument("--retry-for", type=float, default=0.0, help="Segundos de reintento (cada 10 s)")
    parser.add_argument("--min-cert-days", type=int, default=14, help="Días mínimos de validez TLS")
    parser.add_argument("--timeout", type=float, default=10.0, help="Plazo por petición en segundos")
    return parser


def main(
    argv: Sequence[str] | None = None,
    *,
    transport: TransportFn | None = None,
    certs: CertReaderFn | None = None,
    now: Callable[[], dt.datetime] | None = None,
    monotonic: Callable[[], float] = time.monotonic,
    sleep: Callable[[float], None] = time.sleep,
    stdout: TextIO | None = None,
    stderr: TextIO | None = None,
) -> int:
    out = stdout if stdout is not None else sys.stdout
    err = stderr if stderr is not None else sys.stderr
    parser = _build_parser()
    try:
        args = parser.parse_args(list(argv) if argv is not None else None)
        _parse_connect(args.connect)
        _selected_names(args.only, args.export_key_env)
    except SystemExit as exc:
        return int(exc.code) if isinstance(exc.code, int) else 2
    except ValueError as exc:
        print(str(exc), file=err)
        return 2

    if args.ca is not None and not args.ca.is_file():
        print(f"No existe el fichero --ca: {args.ca}", file=err)
        return 2

    eff_transport: TransportFn = transport or HttpTransport(
        connect=args.connect,
        ca_file=args.ca,
        timeout_s=float(args.timeout),
    )
    eff_certs: CertReaderFn = certs or SslCertReader(
        connect=args.connect,
        ca_file=args.ca,
        timeout_s=float(args.timeout),
    )

    checks = run_checks(
        eff_transport,
        eff_certs,
        args,
        now=now,
        monotonic=monotonic,
        sleep=sleep,
    )
    for item in checks:
        prefix = "OK" if item.ok else "FALLA"
        out.write(f"{prefix} {item.name}: {item.detail}\n")

    return 0 if all(item.ok for item in checks) else 1


if __name__ == "__main__":
    sys.exit(main())
