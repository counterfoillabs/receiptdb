"""RECEIPTDB_CORS_ORIGINS (M6-22): the origins a browser may call the API from. Unset sets no header and adds no
middleware; a wildcard is refused while a key or an authenticator is set. No network: the test client."""

import pytest
from fastapi.testclient import TestClient

from receiptdb import Ledger, config, server
from receiptdb.server import create_app

SCHEMA = "receipt_test_cors"
H = {"Authorization": "Bearer k"}
ALLOWED = "https://app.example.com"
OTHER = "https://evil.example.net"


def _preflight(client, origin, path="/v1/records", method="POST", headers="authorization,content-type"):
    return client.options(path, headers={"Origin": origin, "Access-Control-Request-Method": method,
                                         "Access-Control-Request-Headers": headers})


def _cors_headers(response):
    return {k: v for k, v in response.headers.items() if k.lower().startswith("access-control-")}


@pytest.fixture
def db():
    import psycopg
    try:
        Ledger.connect(schema=SCHEMA).init_schema(reset=True)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")


def _has_cors(app):
    return any(m.cls.__name__ == "CORSMiddleware" for m in app.user_middleware)


def test_unset_adds_no_middleware_and_no_header(db, monkeypatch):
    monkeypatch.delenv("RECEIPTDB_CORS_ORIGINS", raising=False)
    app = create_app(schema=SCHEMA, api_key="k")
    assert not _has_cors(app)
    with TestClient(app) as client:
        for response in (client.get("/v1/status", headers={**H, "Origin": ALLOWED}),
                         client.get("/v1/status", headers={"Origin": ALLOWED}),  # a 401
                         _preflight(client, ALLOWED)):
            assert _cors_headers(response) == {}


def test_empty_string_is_unset(monkeypatch):
    monkeypatch.setenv("RECEIPTDB_CORS_ORIGINS", " , ")
    assert not _has_cors(create_app(schema=SCHEMA, api_key="k"))


def test_one_origin_preflight_and_request(db, monkeypatch):
    monkeypatch.setenv("RECEIPTDB_CORS_ORIGINS", ALLOWED)
    with TestClient(create_app(schema=SCHEMA, api_key="k")) as client:
        pre = _preflight(client, ALLOWED, headers="authorization,content-type,x-request-id,x-receiptdb-tenant")
        assert pre.status_code == 200
        assert pre.headers["access-control-allow-origin"] == ALLOWED
        allowed_methods = pre.headers["access-control-allow-methods"]
        assert all(m in allowed_methods for m in ("GET", "POST", "PUT", "PATCH", "DELETE"))
        allowed_headers = pre.headers["access-control-allow-headers"].lower()
        assert all(h in allowed_headers for h in ("authorization", "content-type", "x-request-id", "x-receiptdb-tenant"))
        assert "access-control-allow-credentials" not in pre.headers  # a bearer header, never a cookie

        ok = client.get("/v1/status", headers={**H, "Origin": ALLOWED})
        assert ok.status_code == 200
        assert ok.headers["access-control-allow-origin"] == ALLOWED

        # a refusal from the allowed origin carries the header too, so a browser can show the 401
        refused = client.get("/v1/status", headers={"Origin": ALLOWED})
        assert refused.status_code == 401
        assert refused.headers["access-control-allow-origin"] == ALLOWED

        # another origin: the request is served as ever, with no header; its preflight is refused
        other = client.get("/v1/status", headers={**H, "Origin": OTHER})
        assert other.status_code == 200 and "access-control-allow-origin" not in other.headers  # (Starlette still lists the exposed names)
        assert _preflight(client, OTHER).status_code == 400
        assert "access-control-allow-origin" not in _preflight(client, OTHER).headers

        # no Origin (a server-side client): no header either
        assert _cors_headers(client.get("/v1/status", headers=H)) == {}


def test_a_list_allows_each_origin_and_nothing_else(monkeypatch):
    monkeypatch.setenv("RECEIPTDB_CORS_ORIGINS", f" {ALLOWED} , https://two.example.com,")
    client = TestClient(create_app(schema=SCHEMA, api_key="k"))
    assert _preflight(client, ALLOWED).headers["access-control-allow-origin"] == ALLOWED
    assert _preflight(client, "https://two.example.com").headers["access-control-allow-origin"] == "https://two.example.com"
    assert _preflight(client, OTHER).status_code == 400
    assert _preflight(client, "").status_code != 200 or "access-control-allow-origin" not in _preflight(client, "").headers


def test_the_body_limit_refusal_carries_the_header(monkeypatch):
    monkeypatch.setenv("RECEIPTDB_CORS_ORIGINS", ALLOWED)
    monkeypatch.setenv("RECEIPTDB_MAX_BODY_BYTES", "10")
    client = TestClient(create_app(schema=SCHEMA, api_key="k"))
    response = client.post("/v1/sources", headers={**H, "Origin": ALLOWED}, json={"uri": "x://a", "text": "x" * 100})
    assert response.status_code == 413
    assert response.headers["access-control-allow-origin"] == ALLOWED


def test_wildcard_is_refused_with_a_key(monkeypatch):
    monkeypatch.setenv("RECEIPTDB_CORS_ORIGINS", "*")
    with pytest.raises(config.ConfigError) as refused:
        create_app(schema=SCHEMA, api_key="k")
    assert str(refused.value) == config.CORS_WILDCARD_REFUSAL and "\n" not in str(refused.value)
    monkeypatch.setenv("RECEIPTDB_CORS_ORIGINS", f"{ALLOWED},*")  # inside a list too
    with pytest.raises(config.ConfigError):
        create_app(schema=SCHEMA, api_key="k")
    monkeypatch.setenv("RECEIPTDB_API_KEY", "from-env")  # and the key from the environment
    with pytest.raises(config.ConfigError):
        create_app(schema=SCHEMA)


def test_wildcard_is_refused_with_an_authenticator(monkeypatch):
    """Enterprise installs its authenticator after the routes are built: the check runs after the extensions load."""
    monkeypatch.setenv("RECEIPTDB_CORS_ORIGINS", "*")
    monkeypatch.delenv("RECEIPTDB_API_KEY", raising=False)

    def install(app, ctx):
        app.state.key_authenticator = lambda request, authorization: None

    monkeypatch.setattr(server, "_load_extensions", install)
    with pytest.raises(config.ConfigError, match="RECEIPTDB_CORS_ORIGINS=\\*"):
        create_app(schema=SCHEMA, api_key="")


def test_wildcard_is_accepted_with_no_key_and_no_authenticator(monkeypatch):
    """The waiver path (RECEIPTDB_ALLOW_UNAUTHENTICATED) is the only way to serve such an API beyond localhost."""
    monkeypatch.setenv("RECEIPTDB_CORS_ORIGINS", "*")
    monkeypatch.delenv("RECEIPTDB_API_KEY", raising=False)
    client = TestClient(create_app(schema=SCHEMA, api_key=""))
    pre = _preflight(client, OTHER)
    assert pre.status_code == 200 and pre.headers["access-control-allow-origin"] == "*"
    assert "access-control-allow-credentials" not in pre.headers


def test_the_doctor_reports_a_wildcard_with_a_key():
    env = {"RECEIPTDB_CORS_ORIGINS": "*", "RECEIPTDB_API_KEY": "k"}
    assert config.CORS_WILDCARD_REFUSAL in config.check(env).errors
    assert config.CORS_WILDCARD_REFUSAL not in config.check({**env, "RECEIPTDB_CORS_ORIGINS": ALLOWED}).errors
    assert config.CORS_WILDCARD_REFUSAL not in config.check({"RECEIPTDB_CORS_ORIGINS": "*"}).errors


def test_a_route_an_extension_adds_is_covered(monkeypatch):
    """The middleware wraps the whole app, so the routes Enterprise adds in `_load_extensions` get the header."""
    monkeypatch.setenv("RECEIPTDB_CORS_ORIGINS", ALLOWED)
    real = server._load_extensions

    def with_route(app, ctx):
        real(app, ctx)

        @app.get("/v1/ee-only")
        def ee_only():
            return {"ok": True}

    monkeypatch.setattr(server, "_load_extensions", with_route)
    client = TestClient(create_app(schema=SCHEMA, api_key="k"))
    response = client.get("/v1/ee-only", headers={"Origin": ALLOWED})
    assert response.status_code == 200 and response.headers["access-control-allow-origin"] == ALLOWED
    assert _preflight(client, ALLOWED, "/v1/ee-only", "GET").status_code == 200


@pytest.mark.parametrize("item", ["https://app.example.com/", "https://app.example.com/app", "app.example.com",
                                  "ftp://app.example.com", "https://", "https://app.example.com?x=1",
                                  "https://app.example.com#top", "https://user@app.example.com",
                                  "https://app.example.com:abc", "https://app.example.com:99999"])
def test_a_malformed_origin_is_refused_in_the_report_and_in_create_app(item, monkeypatch):
    monkeypatch.setenv("RECEIPTDB_CORS_ORIGINS", item)
    errors = config.check({"RECEIPTDB_CORS_ORIGINS": item}).errors
    assert len(errors) == 1 and item in errors[0] and config.CORS_ORIGIN_FORM in errors[0] and "\n" not in errors[0]
    with pytest.raises(config.ConfigError) as refused:
        create_app(schema=SCHEMA, api_key="k")
    assert str(refused.value) == errors[0]


@pytest.mark.parametrize("written", ["HTTPS://app.example.com", "https://APP.Example.com", "https://app.example.com:443"])
def test_the_scheme_host_and_default_port_are_normalised(written, monkeypatch):
    assert config.check({"RECEIPTDB_CORS_ORIGINS": written}).errors == []
    monkeypatch.setenv("RECEIPTDB_CORS_ORIGINS", written)
    client = TestClient(create_app(schema=SCHEMA, api_key="k"))
    assert _preflight(client, ALLOWED).headers["access-control-allow-origin"] == ALLOWED


def test_ports_and_http_forms_are_kept_or_dropped_rightly():
    assert config.cors_origin("http://localhost:3000") == "http://localhost:3000"
    assert config.cors_origin("http://localhost:80") == "http://localhost"
    assert config.cors_origin("https://localhost:80") == "https://localhost:80"
    assert config.cors_origin("http://[::1]:8080") == "http://[::1]:8080"
    assert config.cors_origin("*") == "*"


def test_the_request_id_and_retry_after_are_exposed(monkeypatch):
    monkeypatch.setenv("RECEIPTDB_CORS_ORIGINS", ALLOWED)
    client = TestClient(create_app(schema=SCHEMA, api_key="k"))
    exposed = client.get("/v1/status", headers={"Origin": ALLOWED}).headers["access-control-expose-headers"].lower()
    assert "x-request-id" in exposed and "retry-after" in exposed
