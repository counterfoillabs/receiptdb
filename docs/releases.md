# Releases and support

For anyone running ReceiptDB who needs to know how a release is made, what a release candidate promises, and how long
each release gets fixes. What a release may change is [stability.md](stability.md#versioning-and-deprecation); how a security report is
handled, and what counts as severity 1, is [SECURITY.md](../SECURITY.md).

## How a release is made

Each Community release is one tag, `vX.Y.Z`, in the public repository, and everything is built from it: the container
image (`receiptdb:X.Y.Z`, and `receiptdb:X.Y`, which moves to each patch of that minor), the Python package, the
TypeScript client, the Helm chart and a GitHub release whose notes are the release's section of the
[CHANGELOG](../CHANGELOG.md). Enterprise is released under the same version number from its own repository, for
licence holders. The Community release workflow signs the image and the Helm chart as it publishes them;
[verifying-releases.md](verifying-releases.md) has the commands to check those signatures.

One version covers all of these: the image, the package, the client and the chart of a release carry its number, and
what this page says about a release applies to each. A client works with a server of its own minor or any later 1.x
one, since a minor only adds to the stable surface ([stability.md](stability.md#versioning-and-deprecation)); a client newer than the server may
call what that server doesn't have yet, so upgrade the server first.

Minor releases come roughly every 6 to 8 weeks and patch releases as needed.

## Release candidates

Before 1.0.0 there are at least two release candidates, at least two weeks apart: `1.0.0-rc.1`, `1.0.0-rc.2` and so
on (the Python package spells it `1.0.0rc1`; pip accepts either). Each candidate runs on our reference deployments:
the scale runs and an upgrade from the previous candidate. The candidate that becomes 1.0.0 has also passed the
failover test: the primary lost and its standby promoted, with every retraction and erasure that returned still in
place. 1.0.0 ships once a candidate has run
for two weeks with no open severity-1 issue. Any change to shipped code after a candidate, a dependency update
included, makes a new candidate with its own two weeks; a change to the documentation alone doesn't.

What a candidate promises:

- **The stable list is frozen.** Nothing becomes stable after the first candidate; anything added after it starts
  experimental ([stability.md](stability.md)).
- **It upgrades.** The last candidate upgrades to 1.0.0 in place (`receipt migrate`). An earlier candidate upgrades
  through the latest one: install that first, then 1.0.0.
- **It is marked as a pre-release.** The GitHub release is a pre-release, the TypeScript client is published under
  npm's `next` tag, the image gets no `X.Y` tag, and the guides install the Python package by its exact version
  (`receiptdb==1.0.0rcN`). Until 1.0.0 is on PyPI, an install line with no version takes the newest candidate, as pip
  does for a project with no final release; from 1.0.0, pip takes a candidate only when asked for by version (or with
  `--pre`).

What it doesn't: a candidate gets no fixes of its own (the fix is the next candidate, or 1.0.0) and reaches end of life
when 1.0.0 ships, and compatibility starts at 1.0.0 ([stability.md](stability.md#versioning-and-deprecation)).

Release candidates are Community's: Enterprise's first 1.0 release follows 1.0.0. Later minor releases may have
candidates too; none are promised.

## Support and end of life

Each 1.x minor release gets security fixes until 6 months after the next minor ships; the last 1.x minor before 2.0
gets them until 12 months after 2.0.0 ships ([SECURITY.md](../SECURITY.md#supported-versions)). A fix for a
severity-1 issue ships the same way, as a patch of every supported minor, whether or not it is a security issue.
Other bug fixes ship in the latest minor only.

A minor's end of life is set the day the next minor ships, so it is known at least 6 months ahead. The release that
sets it names it in its CHANGELOG summary, and the table below gives the date.

| Release | Released | Security fixes until |
|---|---|---|
| 1.0 | not yet | 6 months after 1.1.0 ships |

1.0.0 is the first supported release.

## PostgreSQL versions

The PostgreSQL versions a release supports are in [ops/deploy.md](ops/deploy.md). Support for a PostgreSQL major
version ends only in a minor release. It is announced under **Deprecated** in the CHANGELOG one minor release
ahead, and never before the PostgreSQL project ends that version's own support.

## Editions

Community and Enterprise share one version line and the same support windows; each is released on its own, and
Enterprise runs only with the Community release of its own version. An Enterprise agreement may add support terms of its
own.
