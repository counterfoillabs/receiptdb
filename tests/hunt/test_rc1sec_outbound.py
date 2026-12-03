"""The RC1 security review (2026-11-30, Fable), the outbound area: what ReceiptDB sends, where, with which credentials,
and what of it reaches a log. RECEIPTDB_HUNT=1. A probe asserts the safe behaviour: one that fails is a finding, one
that passes holds. None opens a database connection; two read the server's source for a line (marked "by source"),
since the line they name runs only in a started server."""

import inspect
import json
import re
import time

import pytest

from receiptdb import config, webhooks

AT = "2026-11-30T00:00:00+00:00"


# ------------------------------------------------------------------------------------------ egress labels

class _Rows:
    """A connection that answers every statement with the same rows (`Ledger.passages` reads `records` once)."""

    def __init__(self, rows):
        self.rows = rows

    def execute(self, *a, **kw):
        return iter(self.rows)


def test_model_grounding_is_sent_only_passages_whose_egress_labels_allow_its_model():
    """FINDING. `docs/configuration.md`: "Content sent to the model is filtered by its egress labels"; `docs/security.md`
    B3: "a source's text goes only to destinations its egress labels allow". With RECEIPTDB_GROUNDING=model the passages
    of an answer's inputs go to the grounding model (`Ledger.passages`, `server._ground_later`, `Ledger._grounding`)
    whatever their egress labels say: a chunk ingested with `--egress local` and cited by `POST /v1/answers` is sent to
    Anthropic. `passages` reads `id, payload, acl` and never the `egress` column."""
    from receiptdb.ledger import Ledger

    led = object.__new__(Ledger)
    led.conn = _Rows([
        {"id": "open", "payload": "the fee is 30 pounds", "acl": [], "egress": []},
        {"id": "kept", "payload": "privileged: the settlement is 2 million", "acl": [], "egress": [["local"]]}])
    led.access, led.resolve_principals, led.codec = None, None, None
    seen: list[str] = []

    class Verdict:
        def to_meta(self, threshold):
            return {"grounded": True}

    class Chat:
        destination = "anthropic"

    class Checker:
        remote, threshold, destination, chat = True, 0.8, "anthropic", Chat()

        def __call__(self, answer, passages):
            seen.extend(passages)
            return Verdict()

    led._grounding(Checker(), "The fee is 30 pounds.", ["open", "kept"])
    assert not any("privileged" in p for p in seen), "a passage labelled egress: [local] went to a hosted grounding model"


def test_an_ollama_model_at_a_remote_endpoint_is_not_the_local_destination():
    """FINDING. `chat_from_spec` gives every `ollama:` model the destination `local`, and takes its endpoint from
    RECEIPTDB_MODEL_BASE_URL, then OPENAI_BASE_URL, before Ollama's own localhost default. With OPENAI_BASE_URL set for
    another tool (or an Ollama on another network), `ollama:<model>` posts to that host, with OPENAI_API_KEY as its
    bearer, and is still `local`: `receipt ask` retrieves `egress: [local]` passages for it and the model scanner is
    sent `egress: [local]` sources. The `openai:` branch checks the host; the `ollama:` branch doesn't."""
    from receiptdb.llm import chat_from_spec

    chat = chat_from_spec("ollama:llama3.3", base_url="https://api.openai.com/v1", api_key="sk-not-a-key")
    assert chat.base_url == "https://api.openai.com/v1"
    assert chat.destination != "local", "an endpoint off this host is the destination `local`"


def test_a_hosted_embedder_names_its_destination():
    """FINDING (structural: the check itself needs a ledger). `docs/getting-started.md`: "`receipt ingest ./privileged
    --egress local` marks documents that must never be sent to a hosted model". With `--embed-model openai:<model>` (or
    RECEIPTDB_EMBED_MODEL) every chunk of those documents is POSTed to the embeddings endpoint: an embedder has no
    destination, and `ingest_path`, `Ledger.embed_many` and the importers never ask `may_send` for one, as the scanners
    do (`scanners.run`). The first thing the check needs is the embedder's destination."""
    from receiptdb.embedders import OpenAIEmbedder

    hosted = OpenAIEmbedder("text-embedding-3-small", "https://api.openai.com/v1", "sk-not-a-key", client=object())
    assert getattr(hosted, "destination", None) not in (None, "local"), "a hosted embedder names no egress destination"


# ------------------------------------------------------------------------------------------ the sinks

def test_the_otlp_sink_takes_the_event_of_a_user_erased_as_a_subject():
    """FINDING. `siem.actor` gives `{"type": "user", "hash": ...}` for an event whose `by` an erasure replaced with its
    keyed hash (decision 35); `OtlpSink.record` reads `who["name"]` for every user and raises KeyError. The round calls
    that an outage (`_attempt`: "whatever failed"), so the sink retries the same batch for good and the audit export to
    the collector stops at that event: an erasure of a signed-in user ahead of the sink's cursor (a backlog, a new sink
    with RECEIPTDB_SIEM_FROM=start, a dead letter's replay). Splunk's and syslog's senders don't read the name."""
    from receiptdb.siem import OtlpSink

    event = {"id": 7, "at": AT, "op": "retract", "record_id": None, "detail": {"by": "hmac1:" + "a" * 64}}
    record = OtlpSink.record(event, "default")
    assert json.loads(record["body"]["stringValue"])["actor"]["type"] == "user"


class _Counted:
    """An answer's body, 8 MiB in 64 KiB parts, counting what the client pulled."""

    def __init__(self):
        self.pulled = 0

    def __iter__(self):
        for _ in range(128):
            self.pulled += 65536
            yield b"x" * 65536


def test_a_webhook_sender_reads_no_more_of_an_answer_than_it_keeps():
    """FINDING. Every outbound call keeps 200 or 300 characters of the answer (`_first_line`, `r.text[:200]`) and reads
    all of it into memory first (`httpx` without `stream`), with a timeout per read and none for the whole answer. A
    receiver that answers without end (compromised, or a proxy's error page in a loop) grows the API process until it is
    killed, and holds one of the four delivery threads meanwhile; the same in the SIEM, span and lineage sinks, Sombra,
    OneTrust, the HTTP scanner and Lakera. The sender should stop at a cap (64 KiB is plenty for a first line)."""
    import httpx

    body = _Counted()
    client = httpx.Client(transport=httpx.MockTransport(lambda request: httpx.Response(200, stream=_Stream(body))))
    sender = webhooks.HttpSender(client)
    status, _ = sender(webhooks.Target("https://receiver.example/hook", (webhooks.new_secret(),)), [{"id": 1}], "msg_1")
    assert status == 200
    assert body.pulled <= 1 << 20, f"the sender read {body.pulled} bytes of an answer it keeps 200 characters of"


def _Stream(body):
    import httpx

    class S(httpx.SyncByteStream):
        def __iter__(self):
            return iter(body)
    return S()


def test_verify_answers_false_for_a_timestamp_it_cannot_read():
    """FINDING (the receiver's helper, `receiptdb.webhooks.verify`). The timestamp is checked with `str.isdigit` and
    read with `int`: a superscript digit passes the first and fails the second, as does a run of more than 4,300
    digits, so an unsigned request raises ValueError in the receiver (its 500, and a traceback per request) where the
    contract is False."""
    secret = webhooks.new_secret()
    for timestamp in ("²", "1" * 5000):
        headers = {"webhook-id": "msg_1", "webhook-timestamp": timestamp, "webhook-signature": "v1,AAAA"}
        assert webhooks.verify(secret, b"{}", headers) is False


# ------------------------------------------------------------------------------------------ Transcend

def test_a_sombra_token_without_an_expiry_is_refused():
    """FINDING. The token binds the subject (`value`, AI-1) and nothing else the job says: not its type, its nonce or
    whether it is a test. `jwt.decode` checks `exp` only when the token carries one, and nothing remembers a token or a
    nonce, so a webhook captured once (the TLS path, a proxy's log) can be sent again at any time with
    `"type": "ERASURE"`: an ACCESS job's token erases its subject. An expiry must be required (and its distance from
    `iat` bounded), since the request type isn't under the signature."""
    jwt = pytest.importorskip("jwt")
    ec = pytest.importorskip("cryptography.hazmat.primitives.asymmetric.ec")
    from cryptography.hazmat.primitives import serialization

    from receiptdb.dsr import Refused, Transcend

    key = ec.generate_private_key(ec.SECP384R1())
    pem = key.public_key().public_bytes(serialization.Encoding.PEM,
                                        serialization.PublicFormat.SubjectPublicKeyInfo).decode()
    transcend = Transcend("https://sombra.example", "not-a-key", public_key=pem)
    token = jwt.encode({"scope": "coreIdentifier", "value": "alice@example.com"}, key, algorithm="ES384")  # no exp
    body = {"type": "ERASURE", "coreIdentifier": {"value": "alice@example.com"}}
    with pytest.raises(Refused):
        transcend.verify({"x-sombra-token": token, "x-transcend-nonce": "n-1"}, body)


# ------------------------------------------------------------------------------------------ logs and `config check`

def _server_source() -> str:
    from receiptdb import server
    return inspect.getsource(server)


def test_the_start_line_names_the_webhook_url_without_its_credentials():
    """FINDING (by source). AD-3: an endpoint behind basic auth carries its credentials in the URL's userinfo, and
    `public_url` drops them "in `status()`, `show()` and the log lines". The server's start line for the default
    schema's endpoint logs `webhook_target.url` as given (`receiptdb/server.py`, "delivering lifecycle events to"),
    beside three sink lines that do call `public_url`: RECEIPTDB_WEBHOOK_URL=https://hook:s3cret@receiver/… is in the
    log at INFO at every start."""
    line = next(ln for ln in _server_source().splitlines() if "delivering lifecycle events to" in ln)
    assert "public_url(" in line, line.strip()


def test_the_unhandled_error_line_names_the_route_not_the_path():
    """FINDING (by source). `receiptdb/logs.py`: the access line carries "the route template, never the raw path", since
    a path holds identifiers (`/v1/memory/users/{user_id}` is a data subject's). The line an unhandled error writes logs
    `request.url.path`, percent-decoded: the identifier stays in the log past the subject's erasure, and with the text
    format a `%0A` in a path parameter starts a line of the caller's choosing."""
    line = next(ln for ln in _server_source().splitlines() if '"unhandled error in' in ln)
    assert "request.url.path" not in line, line.strip()


def test_config_check_shows_no_part_of_a_password_with_an_escaped_quote_or_space():
    """FINDING. `redact_dsn` (what `receipt config check` prints of a DSN) ends a key-value password at the first quote
    or space; libpq lets a backslash escape either (`password='it\\'s here'`, `password=two\\ words`), and the rest of
    such a password is printed."""
    for dsn, tail in (("host=db user=receipt password='first\\' SECONDHALF' dbname=receipt", "SECONDHALF"),
                      ("host=db user=receipt password=first\\ SECONDHALF dbname=receipt", "SECONDHALF")):
        assert tail not in config.redact_dsn(dsn), config.redact_dsn(dsn)


# ------------------------------------------------------------------------------------------ what holds

def test_no_outbound_client_follows_redirects():
    """Holds. A redirect would carry the bearer token, the signature or the content to a host the operator didn't name:
    every client the product makes either says `follow_redirects=False` or takes httpx's default, which is the same."""
    import httpx

    from receiptdb import answer_spans, dsr, embedders, importers, llm, onetrust, openlineage, pii, scanners, siem
    assert httpx.Client().follow_redirects is False
    for module in (answer_spans, dsr, embedders, importers, llm, onetrust, openlineage, pii, scanners, siem, webhooks):
        assert not re.search(r"follow_redirects\s*=\s*True", inspect.getsource(module)), module.__name__
        assert not re.search(r"verify\s*=\s*False", inspect.getsource(module)), module.__name__


def test_a_signature_is_bound_to_its_id_timestamp_and_body_and_expires():
    """Holds. Standard Webhooks' construction: the MAC covers the ID, the timestamp and the body; a delivery older than
    the tolerance, a changed body and a changed ID are refused; either of two secrets verifies mid-rotation."""
    old, new = webhooks.new_secret(), webhooks.new_secret()
    body, now = b'{"events": []}', int(time.time())
    headers = {"webhook-id": "msg_1", "webhook-timestamp": str(now),
               "webhook-signature": webhooks.signature_header((new, old), "msg_1", str(now), body)}
    assert webhooks.verify(new, body, headers) and webhooks.verify(old, body, headers)
    assert not webhooks.verify(new, body + b" ", headers)
    assert not webhooks.verify(new, body, {**headers, "webhook-id": "msg_2"})
    assert not webhooks.verify(new, body, headers, now=now + webhooks.TOLERANCE + 1)
    assert not webhooks.verify(webhooks.new_secret(), body, headers)


def test_every_setting_that_holds_a_credential_is_shown_only_as_present():
    """Holds. The support bundle and `config check` show a setting by its class: none whose name says key, token,
    secret, password or DSN, nor the OTLP headers (an Authorization header rides there), is shown as its value."""
    for s in config.SETTINGS.values():
        if re.search(r"(API_KEY|_TOKEN|SECRET|PASSWORD|_DSN|OTLP_HEADERS|CIPHERTEXT|LICENSE)$", s.name) \
                or s.name in ("RECEIPTDB_MASTER_KEY", "AZURE_STORAGE_KEY"):
            assert config.show_class(s) == "present", s.name
