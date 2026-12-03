# Key management: KMS and Vault

For whoever holds crypto-shredding's master key in AWS KMS, Google Cloud KMS, Azure Key Vault or HashiCorp
Vault: how it is fetched at start, what a failure says, and Vault's Transit engine set up step by step.

## The master key from a KMS

Keep the master key outside the database, in a secrets manager or KMS. Without it, sealed content can't be read.
A key held by AWS KMS, Google Cloud KMS, Azure Key Vault or Vault is fetched once, at start, within
`RECEIPTDB_MASTER_KEY_STARTUP_SECONDS` (30; `0` makes one attempt). A request waits at most 10 s, or the window if
shorter, and a failed one is retried while the window lasts: a provider that drops traffic fails the start when it ends, and a refusal
is one line naming the provider, the setting to check and the likely cause (a key not found, a role missing, a key
disabled, a ciphertext from another key or key version), with the provider's own words. A provider's own failure
(a 5xx after its retries, or a throttle) says so and names no setting. An Azure key's expiry and activation dates
don't stop a start: Key Vault still unwraps with an expired key, so disable a key to stop its use.

## HashiCorp Vault

<a id="hashicorp-vault"></a>The master key can be held by Vault's Transit engine, as by AWS, Google Cloud or Azure
KMS: the deployment holds only its ciphertext, and each process decrypts it once, at startup, over Transit's HTTP
API. Tested in CI against Vault 2.1 (`hashicorp/vault:2.1.1`), including every failure below.

```bash
vault secrets enable transit
vault write -f transit/keys/receiptdb
vault write -f transit/datakey/wrapped/receiptdb bits=256   # prints the ciphertext only: nobody sees the key
```

Set `RECEIPTDB_MASTER_KEY_VAULT_CIPHERTEXT` to that ciphertext (`vault:v1:…`; from a file, as
`RECEIPTDB_MASTER_KEY_VAULT_CIPHERTEXT_FILE`, is how Vault Agent delivers it from KV), `RECEIPTDB_MASTER_KEY_VAULT_KEY`
to the key's name (`receiptdb`), and `VAULT_ADDR`. The token's policy needs `update` on
`transit/decrypt/receiptdb`. How the call authenticates (`RECEIPTDB_VAULT_AUTH`):

- **`agent`** (recommended on Kubernetes): `VAULT_ADDR` is Vault Agent's listener (the injector's sidecar with
  `agent-cache-enable`, or an Agent on the host), which adds its own token. ReceiptDB sends no credential, and the
  pod holds none. The worked values file is `deploy/helm/examples/vault-agent.yaml` ([ops/security.md](../ops/security.md#secrets-from-vault)).
- **`kubernetes`**: logs in with the pod's service account (`RECEIPTDB_VAULT_ROLE`; the token is read from
  `RECEIPTDB_VAULT_JWT_FILE`). The way for the Helm chart's Jobs, which run the Agent as an init container only,
  and its watchers, which take the Jobs' settings (`jobEnv`).
- **`approle`**: `RECEIPTDB_VAULT_ROLE_ID` and `RECEIPTDB_VAULT_SECRET_ID`. The secret ID kept in a Secret is used at
  every start and every CronJob run, so the role must allow reuse (`secret_id_num_uses=0`, bounded by
  `secret_id_ttl` and `secret_id_bound_cidrs`): a role hardened to one use fails at the second start with the login
  refused. A single-use secret ID per pod is what the Agent delivers, under `agent` or `kubernetes`.
- **`token`** (the default): `VAULT_TOKEN`, or `VAULT_TOKEN_FILE` (the Agent's token sink).

A login's token is revoked right after the one call (a batch token can't be, and expires on its own; revoking needs
Vault's `default` policy, which roles attach unless `token_no_default_policy` is set, so a role without it logs a
warning at every start and its tokens live out their TTL); a token the
process was given is never revoked. `VAULT_NAMESPACE` and `VAULT_CACERT` are read as Vault's tools read them; TLS is
always verified, and `VAULT_SKIP_VERIFY` is not read. A Transit key created `derived` or `convergent` isn't supported
(Vault's error says it needs a context).

**Failures stop the start, and say why.** The process never falls back to another master-key source:

| Vault | The start stops with |
|---|---|
| unreachable (connection, DNS, TLS) | "Vault is unreachable at …", with the cause |
| sealed, or not initialised | "Vault at … is sealed" or "… is not initialised" |
| the token's policy lacks the path | "permission denied on transit/decrypt/…" |
| a login refused (role, secret ID, service account) | "Vault refused the … login" |
| the key deleted | "the Transit key … doesn't exist" |
| the ciphertext's version below `min_decryption_version` | "… rewrap it" |

Unreachable, sealed and not initialised, and a 502, 503 or 504 from a load balancer in front of Vault, are tried
again within `RECEIPTDB_MASTER_KEY_STARTUP_SECONDS` (30), since a pod and
its Agent, or Vault after a failover or a restore, may come up together; a refusal is never retried. **A running
process never calls Vault again**: the master key is in its memory, so a Vault outage never stops a running server,
and a revoked policy, a deleted key or a sealed Vault reaches a deployment at its next start, not before. That is
true of the KMS providers too.

**Rotation** changes the key that wraps the master key, never the master key: the subject keys, the keyed hashes and
the database are untouched. In this order, so no process is ever left holding a ciphertext it can't decrypt:

1. `vault write -f transit/keys/receiptdb/rotate` (a new key version);
2. `receipt-ee master-key rewrap` prints the configured ciphertext under the latest version (`vault:v2:…`; the token
   needs `update` on `transit/rewrap/receiptdb`);
3. put it where the old one was (the Secret, or KV for the Agent) and roll the deployment and the CronJobs;
4. then `vault write transit/keys/receiptdb/config min_decryption_version=2`. A process still holding the old
   ciphertext now stops at its next start ("rewrap it").

`rewrap` decrypts first, so a ciphertext whose version is already below `min_decryption_version` can't be rewrapped:
lower it to the ciphertext's version, rewrap, and raise it again (the command says so). AWS, Google Cloud and Azure
re-encrypt under a new key version with their own tools; `rewrap` refuses them. Replacing the master key itself (a
new key, every subject key re-wrapped and every keyed hash re-keyed) is not built yet, for any provider.

**Moving an existing deployment onto Vault**: with its current master-key source still configured, and
`VAULT_ADDR`, `RECEIPTDB_MASTER_KEY_VAULT_KEY` and a token with `update` on `transit/encrypt/receiptdb` set,
`receipt-ee master-key wrap-for-vault` prints the master key encrypted by Transit (never the key). Configure it as
`RECEIPTDB_MASTER_KEY_VAULT_CIPHERTEXT`, remove the old source, and roll; the master key is the same, so the
ledger's check at start passes. The alternative, for a key Vault never saw: an Agent template that decrypts it and
writes the plaintext to a memory volume read as `RECEIPTDB_MASTER_KEY_FILE` needs no Transit settings here, but puts
the plaintext in a file and leaves the CLI needing an Agent.

OpenBao, a fork of Vault with the same Transit and login API, is expected to work and hasn't been tested.
