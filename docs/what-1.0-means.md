# What 1.0 means

One page on what you can rely on from ReceiptDB 1.0.0, the first supported release, and what you can't yet. Each part links to the page that
holds the detail.

## What you can build on

- **A stable surface, under semantic versioning.** Every route, command, client and adapter is marked stable,
  beta or experimental where you meet it, and each setting follows the feature it configures. Nothing stable breaks within 1.x: a removal or an incompatible
  change is announced one minor release ahead, with a runtime warning, and lands in the next major. The stable
  routes' OpenAPI document is frozen and checked on every change ([stability tiers](stability.md),
  [versioning and deprecation](versioning.md)).
- **Upgrades in place.** `receipt migrate` upgrades the database in place; the replicas already running go on
  serving through a short rolling-upgrade window, and each release says what its older code does in it
  ([upgrading](ops/upgrading.md)).
- **The guarantees the receipts give.** Labels inherited fail-closed, retraction and erasure reaching everything
  derived, answers with their receipts: each is held by tests in the repository and stated with its limits.

## How releases work

- **Release candidates first.** Before 1.0.0, at least two candidates, at least two weeks apart, each run on the
  reference deployments (the scale runs, an upgrade from the previous candidate), and the failover test passed before
  1.0.0. 1.0.0 ships
  once a candidate has run two weeks with no open severity-1 issue ([releases and support](releases.md)).
- **A steady cadence.** Minor releases roughly every 6 to 8 weeks, patches as needed; one version number covers the
  image, the Python package, the TypeScript client and the Helm chart.
- **Support windows.** Each 1.x minor gets security fixes until 6 months after the next minor ships, and the last
  1.x minor until 12 months after 2.0.0. Security reports go through [SECURITY.md](../SECURITY.md), with its response
  times.
- **Editions.** Community 1.0.0 comes first. ReceiptDB Enterprise follows; until its own 1.0.0, everything
  Enterprise is beta.

## What 1.0 doesn't mean

- **Not proven at every scale.** The benchmarks go to 1 million chunks on one PostgreSQL server with the API on its
  own; read replicas for search aren't supported yet ([benchmarks](benchmarks.md)).
- **Not every integration run live.** Several connectors, identity providers and key services are tested only
  against mocks or stand-ins; they are listed, and ship marked beta ([live validation](validation/README.md),
  [enterprise status](enterprise/README.md#status-of-each-integration)).
- **Erasure has edges.** It doesn't reach backups or text already sent to a hosted model by itself
  ([erasure](compliance/erasure.md)).

Everything not done or not proven is in [known limitations](limitations.md), so nothing in production should surprise
you.
