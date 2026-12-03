# Versioning and deprecation

How ReceiptDB's version numbers promise what they promise, and how a stable thing leaves. Which thing is in which
tier is [stability.md](stability.md)'s; this page is the rules of change. They apply from 1.0.0, the first supported release.

## Semantic versioning

Releases are numbered `MAJOR.MINOR.PATCH` ([semver.org](https://semver.org/)).

- **A patch release** (1.4.1) fixes bugs. Nothing stable changes shape.
- **A minor release** (1.5.0) adds. Everything stable that worked in 1.4 works the same in 1.5. A minor may change
  [beta](stability.md) things, with a note in the CHANGELOG, and may deprecate stable ones (below).
- **A major release** (2.0.0) is the only one that removes or incompatibly changes a stable thing, and only what a
  minor release had already deprecated.

A security fix may change a stable behaviour within a minor only when there is no safe fix without it; the release
is then a patch, its **Security** entry in the CHANGELOG names the behaviour that changed and why, and so does the
advisory ([SECURITY.md](../SECURITY.md)).

When releases come, what a release candidate promises and how long each release gets fixes is
[releases.md](releases.md); the security windows are [SECURITY.md](../SECURITY.md#supported-versions)'s. This page
repeats neither.

## What counts as a breaking change to a stable thing

A change is breaking when code or an operation that worked against the last release can stop working or change its
meaning without the caller changing anything. For each part of the stable surface:

| Surface | Breaking (only in a major) | Allowed in a minor |
|---|---|---|
| **HTTP route** | Removing a route; removing or renaming a request field or query parameter; making an optional one required or adding a required one; narrowing the values accepted; removing or renaming a response field, or changing its type or meaning; a different status code for an outcome that already had one; a key needing a scope it didn't need | A new route; a new optional request field or query parameter; a new field in a response; a new value in a response field the reference documents as open |
| **Client method** (Python and TypeScript) | Removing or renaming a method or parameter; reordering positional parameters; a default that changes what an existing call does; a different exception or error class for a case that had one | A new method; a new optional (keyword) parameter |
| **CLI command** | Removing a command or flag; changing what a flag means; a different exit code for a case that had one; changing or removing a field of the JSON a command prints with `--json` | A new command or flag; a new field in `--json`; a change to the wording of the human-readable output |
| **Setting** | Removing or renaming a setting a stable feature reads; a changed default that makes an existing deployment behave differently | A new setting whose default keeps today's behaviour |
| **Webhook payload** | Today deliveries are [beta](stability.md#clients-and-adapters), so they may change in a minor with a CHANGELOG note; once stable, the route rules above apply to the envelope and each event's fields | (as for a route's response) |

Callers must tolerate what a minor adds: ignore response fields you don't know, and don't depend on the order of
fields or on the text of an error message. The server is strict the other way where a dropped field would be
dangerous: the lifecycle requests (retract, supersede, quarantine, erase and the parts routes), a search `policy` and
the bodies that carry one (search, memory search and the cache lookup) refuse a field they don't know with a 422 that
names it, so a misspelt `dry_run` never commits and a misspelt filter, or a misspelt `policy`, never searches
unfiltered. The stable routes' OpenAPI document is frozen in
[openapi-stable.json](openapi-stable.json) and checked in CI, so a change to one of them can't be made by accident.

## How a stable thing is deprecated

Nothing is deprecated today. When something is, the release that announces it (a minor, say 1.6.0), at least one
minor release before the major that removes it (2.0.0):

1. **Keeps it working, unchanged.** A deprecated route, method, command or setting behaves as before until the major.
2. **Warns at runtime, once per process.** The Python package raises a `ReceiptDeprecationWarning` (a
   `DeprecationWarning` of the project's own, `receiptdb.stability.ReceiptDeprecationWarning`) naming what is
   deprecated, since when, when it goes and what replaces it, and the server writes the same message once to its log
   at `WARNING`, on the `receiptdb.deprecation` logger, which `RECEIPTDB_LOG_LEVEL=info` (the default) shows. A hot
   route warns once, not per request. The log line is the channel an operator sees by default: Python's default
   filters hide a `DeprecationWarning` raised from library code (a test run shows it), so to see the warning in your
   own program run `python -W default::receiptdb.stability.ReceiptDeprecationWarning your_app.py`.
3. **Marks it where you read the reference.** An OpenAPI operation carries `deprecated: true` with
   `x-deprecated-since` and `x-removal`; a command's description in `receipt --help` ends `[deprecated since 1.6.0]`.
4. **Lists it in the CHANGELOG** under **Deprecated**, in the announcing release, naming the thing and its
   replacement; and removal is listed under **Changed** in the major, with the upgrade step.

**The notice.** A deprecated thing works unchanged in every later 1.x release, so the notice is not one minor's
six to eight weeks: the removal is announced at least two minor releases and never less than three months before
the major that makes it, and the last 1.x minor gets security fixes until
12 months after 2.0.0 ships ([SECURITY.md](../SECURITY.md#supported-versions)), so a deployment that can't move yet
has that whole window.

Filter the warning with the standard tools, by its class and without silencing other libraries' warnings
(`warnings.filterwarnings("ignore", category=ReceiptDeprecationWarning)`), or make it fail your own test run to find
every use before the major (`python -W error::receiptdb.stability.ReceiptDeprecationWarning -m pytest`). The
TypeScript client has no runtime warning of its own: its notice is the route's OpenAPI mark and the CHANGELOG entry.

## Beta and experimental

- **Beta** may change in a minor release. Every change is in the CHANGELOG under that release, with the upgrade step
  if there is one; there is no deprecation period.
- **Experimental** may change or disappear in any release, and warns on first use (a `FutureWarning`).

A thing is promoted to stable in a minor release, by a CHANGELOG entry and, for a route, a regenerated
`openapi-stable.json`.

## For contributors

A deprecation is declared in `receiptdb/stability.py` (`deprecate_route`, `deprecate_command`, `deprecated`) and is
announced in the same change: the test suite fails when a registered deprecation has no line naming it under a
CHANGELOG `### Deprecated` heading, and `scripts/check-openapi-stable.py` names a deprecation of a stable route as a
change to the frozen document, which has to be regenerated on purpose (`--write`).
