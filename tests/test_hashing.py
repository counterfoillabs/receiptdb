"""Keyed hashes (ADR-0011, audit F-22; roadmap M1-15): the scheme itself, without a database."""

import hashlib
import hmac

import pytest

from receiptdb.hashing import Hasher, sha256_hex

SUBJECT = "alice@example.com"
DIGEST = hashlib.sha256(SUBJECT.encode()).hexdigest()


def test_without_a_secret_hashes_are_the_unkeyed_form():
    h = Hasher()
    assert not h.enabled and h.layers == 0
    assert h.keyed(SUBJECT) == "sha256:" + DIGEST
    assert h.forms(SUBJECT) == ["sha256:" + DIGEST]
    assert h.upgrade("sha256:" + DIGEST) is None  # nothing to bring it to


def test_with_a_secret_the_stored_value_is_an_hmac_over_the_digest():
    h = Hasher((b"s1",))
    expected = hmac.new(b"s1", DIGEST.encode(), hashlib.sha256).hexdigest()
    assert h.keyed(SUBJECT) == "hmac1:" + expected
    assert h.keyed_hex(DIGEST) == h.keyed(SUBJECT)
    assert DIGEST not in h.keyed(SUBJECT)  # the guessable digest never appears
    assert h.forms(SUBJECT) == ["sha256:" + DIGEST, "hmac1:" + expected]


def test_an_unkeyed_hash_upgrades_without_the_plaintext():
    h = Hasher((b"s1",))
    assert h.upgrade("sha256:" + DIGEST) == h.keyed(SUBJECT)
    assert h.upgrade_bare(DIGEST) == h.keyed(SUBJECT)  # 0.3.x content_hash and key-store rows are bare hex
    assert h.upgrade(h.keyed(SUBJECT)) is None  # already current
    assert h.upgrade("doc://plain") is None and h.upgrade_bare("doc://plain") is None


def test_rotation_adds_a_layer_and_older_forms_still_upgrade():
    old, new = Hasher((b"s1",)), Hasher((b"s1", b"s2"))
    rotated = new.keyed(SUBJECT)
    assert rotated.startswith("hmac2:")
    assert new.upgrade(old.keyed(SUBJECT)) == rotated  # from the stored one-layer value
    assert new.upgrade("sha256:" + DIGEST) == rotated  # or from a never-keyed one
    assert new.forms(SUBJECT) == ["sha256:" + DIGEST, old.keyed(SUBJECT), rotated]
    assert old.upgrade(rotated) is None  # a process that wasn't told about the rotation leaves it alone


def test_is_hashed_and_layers():
    assert Hasher.is_hashed("sha256:" + DIGEST) and Hasher.is_hashed("hmac3:" + DIGEST)
    assert not Hasher.is_hashed("alice@example.com") and not Hasher.is_hashed(None) and not Hasher.is_hashed("hmac:x")
    assert Hasher.stored_layers("sha256:" + DIGEST) == 0 and Hasher.stored_layers("hmac2:" + DIGEST) == 2
    assert Hasher.stored_layers("user:alice") is None


def test_from_env(monkeypatch):
    monkeypatch.delenv("RECEIPTDB_SUBJECT_SECRET", raising=False)
    monkeypatch.delenv("RECEIPTDB_SUBJECT_SECRET_PREVIOUS", raising=False)
    assert Hasher.from_env() == Hasher()
    monkeypatch.setenv("RECEIPTDB_SUBJECT_SECRET", "new")
    monkeypatch.setenv("RECEIPTDB_SUBJECT_SECRET_PREVIOUS", "first,second")
    assert Hasher.from_env().secrets == (b"first", b"second", b"new")


def test_derived_from_a_master_key_is_deterministic():
    pytest.importorskip("cryptography")
    a, b = Hasher.derived(b"k" * 32), Hasher.derived(b"k" * 32)
    assert a == b and a.layers == 1 and a.secrets[0] != b"k" * 32
    assert Hasher.derived(b"j" * 32) != a
    assert sha256_hex("x") == hashlib.sha256(b"x").hexdigest()
