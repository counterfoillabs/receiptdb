"""Keyed hashes for what erasure keeps (ADR-0011, audit F-22; roadmap M1-15).

Erasure replaces a subject's identifier, a source's URI and its content with hashes, so the ledger can
still say "this was erased" and refuse the same data again. An unsalted SHA-256 of an email address is
still that address to anyone who can guess it, so every such hash is stored as

    hmac<n>:<hex>   HMAC-SHA256 over the SHA-256 hex, under a secret held outside the database

when a secret is configured, and as `sha256:<hex>` (the 0.3.x form) when none is. The secret comes from
`RECEIPTDB_SUBJECT_SECRET`; ReceiptDB Enterprise derives one from the master key instead. `<n>` is how
many secrets have been applied, one after another: a rotation adds a layer (`RECEIPTDB_SUBJECT_SECRET_PREVIOUS`
lists the earlier secrets, oldest first) and `Ledger.upgrade_hashes` brings every stored hash to the
current count without needing the plaintext, since each layer is computed from the stored value.

Lookups ("was this content erased?", "is a key stored for this subject?") compute every form a stored
value might still have (`forms`), so a process that ran without the secret or a row not yet upgraded is
still matched.
"""

from __future__ import annotations

import hashlib
import hmac
import re
from dataclasses import dataclass, field

from . import config

_KEYED = re.compile(r"^hmac(\d+):([0-9a-f]{64})$")
UNKEYED_PREFIX = "sha256:"


def sha256_hex(value: str) -> str:
    return hashlib.sha256(value.encode()).hexdigest()


def _layer(secret: bytes, hex_digest: str) -> str:
    return hmac.new(secret, hex_digest.encode(), hashlib.sha256).hexdigest()


@dataclass(frozen=True)
class Hasher:
    """The hash scheme of one database: the secrets applied to every stored hash, oldest first."""

    secrets: tuple[bytes, ...] = field(default_factory=tuple)

    @classmethod
    def from_env(cls) -> "Hasher":
        current = config.get("RECEIPTDB_SUBJECT_SECRET")
        if not current:
            return cls()
        previous = config.get("RECEIPTDB_SUBJECT_SECRET_PREVIOUS")
        return cls(tuple(s.encode() for s in [*previous, current]))

    @classmethod
    def derived(cls, master_key: bytes, info: bytes = b"receiptdb:subject-hash:v1") -> "Hasher":
        """One secret derived from a master key (Enterprise): nothing new to back up or lose."""
        from cryptography.hazmat.primitives import hashes
        from cryptography.hazmat.primitives.kdf.hkdf import HKDF
        return cls((HKDF(hashes.SHA256(), 32, salt=None, info=info).derive(master_key),))

    @property
    def enabled(self) -> bool:
        return bool(self.secrets)

    @property
    def layers(self) -> int:
        return len(self.secrets)

    # ----------------------------------------------------------------- stored forms

    def keyed_hex(self, hex_digest: str, layers: int | None = None) -> str:
        """The stored form of an existing SHA-256 hex digest (a 0.3.x hash, or a key store's lookup)."""
        n = self.layers if layers is None else layers
        if n == 0:
            return UNKEYED_PREFIX + hex_digest
        h = hex_digest
        for secret in self.secrets[:n]:
            h = _layer(secret, h)
        return f"hmac{n}:{h}"

    def keyed(self, value: str) -> str:
        """The stored form of `value` (a subject, URI, content or reason)."""
        return self.keyed_hex(sha256_hex(value))

    def forms(self, value: str) -> list[str]:
        """Every stored form `value` may have, from unkeyed to the current secret: for lookups."""
        digest = sha256_hex(value)
        return [self.keyed_hex(digest, n) for n in range(self.layers + 1)]

    @staticmethod
    def is_hashed(stored: str | None) -> bool:
        """Whether a stored string is a hash in either form (rather than an identifier in plaintext)."""
        return bool(stored) and (stored.startswith(UNKEYED_PREFIX) or _KEYED.match(stored) is not None)

    @staticmethod
    def stored_layers(stored: str) -> int | None:
        """How many secrets a stored hash carries: 0 for `sha256:`, None for a value that isn't a hash."""
        if stored.startswith(UNKEYED_PREFIX):
            return 0
        m = _KEYED.match(stored)
        return int(m.group(1)) if m else None

    def upgrade(self, stored: str) -> str | None:
        """`stored` brought to the current number of layers, or None if it already is (or isn't a hash, or
        carries more layers than this process knows: a rotation this process wasn't told about)."""
        n = self.stored_layers(stored)
        if n is None or n >= self.layers:
            return None
        h = stored.split(":", 1)[1]
        for secret in self.secrets[n:]:
            h = _layer(secret, h)
        return f"hmac{self.layers}:{h}"

    def upgrade_bare(self, hex_digest: str) -> str | None:
        """`upgrade` for a column that stored bare SHA-256 hex (0.3.x `content_hash`, the key store)."""
        if self.is_hashed(hex_digest):
            return self.upgrade(hex_digest)
        return self.keyed_hex(hex_digest) if self.enabled and re.fullmatch(r"[0-9a-f]{64}", hex_digest) else None
