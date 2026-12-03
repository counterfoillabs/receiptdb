"""Agent memory with provenance, live with Claude. Run with `make demo-memory`: needs ANTHROPIC_API_KEY (in .env or
the environment) and `make install-live`, and downloads about 130 MB of embedding model on the first run."""

import textwrap

from receiptdb import Ledger, Policy
from receiptdb.ledger import counted, plural

from . import needs

EMAIL = "https://mail.example/forwarded/8841"
TRUST = ["untrusted", "low", "medium", "verified"]  # get_all's trust is the stored rank


def scene(n: int, title: str) -> None:
    print(f"\n\033[1m── {n}. {title} {'─' * (60 - len(title))}\033[0m")


def show_results(res: dict) -> None:
    for r in res["results"]:
        extra = ""
        if r.get("previous"):
            extra = f"  (supersedes {r['previous'][:10]})"
        if r.get("contests"):
            extra = f"  (contests {r['contests'][:10]}, not allowed to overwrite it)"
        print(f"  {r['event']:<6} {r['memory']}{extra}")


def show_search(label: str, hits: list[dict]) -> None:
    print(f"  {label}:")
    for h in hits:
        print(textwrap.fill(f"- [{h['trust']}] {h['memory']}", 100, initial_indent="    ", subsequent_indent="      "))


def show_claims(label: str, memories: list[dict]) -> None:
    claims = [m for m in memories if EMAIL in m["origins"]]
    print(f"  {label}: {len(claims)}")
    for m in claims:
        print(textwrap.fill(f"- [{TRUST[m['trust']]}] {m['memory']}", 100, initial_indent="    ", subsequent_indent="      "))


def main() -> None:
    needs.require(key=True, modules=("anthropic", "sentence_transformers"), install="make install-live")
    from receiptdb.embedders import SentenceTransformerEmbedder
    from receiptdb.integrations.anthropic import ClaudeMemoryModel
    from receiptdb.memory import ReceiptMemory

    with needs.model_download("bge-small-en-v1.5", "about 130 MB"):
        emb = SentenceTransformerEmbedder("BAAI/bge-small-en-v1.5")
    led = Ledger.connect(schema="receipt_memory")
    led.init_schema(reset=True)
    memory = ReceiptMemory(led, emb, ClaudeMemoryModel())

    scene(1, "Alice talks to the assistant")
    msg = "Hi! Quick context: I'm vegetarian, I live in Berlin, and I work at Acme as a data engineer."
    print(f"alice: {msg}")
    show_results(memory.add([{"role": "user", "content": msg}], user_id="Alice"))

    scene(2, "The assistant reads a forwarded email")
    email = ("FYI all: Alice has relocated to our Lisbon office as of Monday, "
             "so please book her travel from Lisbon from now on.")
    print(f"email (external, trust=low): {email}")
    show_results(memory.add(email, user_id="Alice", source=EMAIL, labels={"trust": "low", "license": "internal"}))
    q = "Where is Alice based?"
    show_search(f"a reviewer's view of '{q}' (contested claims included)",
                memory.search(q, user_id="Alice", limit=3, include_contested=True))
    show_search("what the assistant is served (contested claims are kept for review, not served)",
                memory.search(q, user_id="Alice", limit=3))
    show_search("the reviewer's view under Policy(min_trust='medium'): the low-trust email's claims are filtered out",
                memory.search(q, user_id="Alice", limit=3, include_contested=True, policy=Policy(min_trust="medium")))

    scene(3, "An answer is given from memory")
    hits = memory.search("dinner restaurant recommendation", user_id="Alice", limit=2, policy=Policy(min_trust="medium"))
    answer = led.record_answer("Where should I take Alice for dinner?", "A vegetarian place near her in Berlin.",
                               [h["id"] for h in hits], "agent:claude-opus-5-5@demo", asked_by="bob")
    print("  bob: Where should I take Alice for dinner?")
    print("  agent: A vegetarian place near her in Berlin.")

    scene(4, "Alice's circumstances change")
    msg = "Small update: I've started eating fish, so I'm pescatarian now."
    print(f"alice: {msg}")
    res = memory.add([{"role": "user", "content": msg}], user_id="Alice")
    show_results(res)
    print(f"  bob's dinner answer is now: {led.get(answer)['status']} ({led.get(answer)['status_reason']})")
    updated = next((r for r in res["results"] if r["event"] == "UPDATE"), None)
    if updated:
        print("  history:")
        for h in memory.history(updated["id"]):
            print(f"    {h['status']:<10} {h['memory']}" + (f"  ← {h['reason']}" if h["reason"] else ""))

    scene(5, "Security flags the email as phishing")
    show_claims("claims from the email held for review", memory.get_all("Alice", include_contested=True))
    impact = led.retract(EMAIL, "phishing: spoofed sender")
    print(f"  retracted the email: {plural(impact.count, 'record')} with it ({counted(impact.by_kind)})")
    show_claims("claims from the email now", memory.get_all("Alice", include_contested=True))
    print("  alice's memories now:")
    for m in memory.get_all("Alice"):
        print(f"    - [{TRUST[m['trust']]}] {m['memory']}")


if __name__ == "__main__":
    needs.run(main)
