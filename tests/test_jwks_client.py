from contextlib import contextmanager
import asyncio
import datetime
from http.server import BaseHTTPRequestHandler, HTTPServer
import ipaddress
import ssl
import threading

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from fastapi import HTTPException
from jwcrypto import jwk
import pytest

from project.config import ProxyConfig, Settings
from project.server import _build_jwks_cache, _build_ssl_context
from tests.common.auth import get_oid_test_jwk


@contextmanager
def serve_jwks(ssl_context: ssl.SSLContext | None = None):
    """Serve the test JWKS on a free port for any requested URL. Yields the port and the received request targets."""
    jwks = jwk.JWKSet()
    jwks["keys"].add(get_oid_test_jwk())
    body = jwks.export(private_keys=False).encode("utf-8")
    targets = []

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            targets.append(self.path)
            self.send_response(200)
            self.send_header("Content-type", "application/json")
            self.end_headers()
            self.wfile.write(body)

    httpd = HTTPServer(("127.0.0.1", 0), Handler)
    if ssl_context is not None:
        httpd.socket = ssl_context.wrap_socket(httpd.socket, server_side=True)

    t = threading.Thread(target=httpd.serve_forever)
    t.start()

    try:
        yield httpd.server_port, targets
    finally:
        httpd.shutdown()
        httpd.server_close()
        t.join()


def fetch_jwks(certs_url: str, **overrides) -> jwk.JWKSet:
    s = Settings()
    s = s.model_copy(update={"oidc": s.oidc.model_copy(update={"certs_url": certs_url}), **overrides})
    kid = get_oid_test_jwk()["kid"]
    jwks = asyncio.run(_build_jwks_cache(s, _build_ssl_context(s)).get(kid))
    assert jwks.get_key(kid) is not None
    return jwks


@pytest.fixture(autouse=True)
def no_proxy_env(monkeypatch):
    for name in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "NO_PROXY"):
        monkeypatch.delenv(name, raising=False)
        monkeypatch.delenv(name.lower(), raising=False)


@pytest.fixture
def self_signed_cert(tmp_path):
    key = ec.generate_private_key(ec.SECP256R1())
    name = x509.Name([x509.NameAttribute(x509.NameOID.COMMON_NAME, "127.0.0.1")])
    now = datetime.datetime.now(datetime.timezone.utc)
    cert = (
        x509.CertificateBuilder()
        .subject_name(name)
        .issuer_name(name)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - datetime.timedelta(days=1))
        .not_valid_after(now + datetime.timedelta(days=1))
        .add_extension(x509.SubjectAlternativeName([x509.IPAddress(ipaddress.ip_address("127.0.0.1"))]), False)
        .add_extension(x509.BasicConstraints(ca=True, path_length=None), True)
        .add_extension(x509.ExtendedKeyUsage([x509.ExtendedKeyUsageOID.SERVER_AUTH]), False)
        .sign(key, hashes.SHA256())
    )

    cert_path, key_path = tmp_path / "cert.pem", tmp_path / "key.pem"
    cert_path.write_bytes(cert.public_bytes(serialization.Encoding.PEM))
    key_path.write_bytes(
        key.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption())
    )
    return cert_path, key_path


@pytest.mark.parametrize("proxy_setting", ["http_url", "https_url"])
def test_jwks_request_uses_proxy(proxy_setting):
    # The host does not resolve, so the request can only succeed through the proxy.
    certs_url = "http://auth.invalid/jwks"

    with serve_jwks() as (port, targets):
        fetch_jwks(certs_url, proxy=ProxyConfig(**{proxy_setting: f"http://127.0.0.1:{port}"}))

    assert targets == [certs_url]


def test_jwks_request_skips_proxy_for_no_proxy_hosts(monkeypatch):
    monkeypatch.setenv("NO_PROXY", "127.0.0.1")

    with serve_jwks() as (proxy_port, proxy_targets), serve_jwks() as (port, targets):
        fetch_jwks(f"http://127.0.0.1:{port}/jwks", proxy=ProxyConfig(http_url=f"http://127.0.0.1:{proxy_port}"))

    assert targets == ["/jwks"]
    assert proxy_targets == []


def test_jwks_request_uses_extra_ca_certs(self_signed_cert):
    cert_path, key_path = self_signed_cert
    server_context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    server_context.load_cert_chain(cert_path, key_path)

    with serve_jwks(server_context) as (port, _):
        certs_url = f"https://127.0.0.1:{port}/jwks"

        with pytest.raises(HTTPException):
            fetch_jwks(certs_url, extra_ca_certs=None)

        fetch_jwks(certs_url, extra_ca_certs=cert_path)
