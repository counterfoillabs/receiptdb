The OpenLineage specification's JSON Schemas, as of OpenLineage 1.53.0 (2026-09-01): `OpenLineage.json` (2-0-2) and the
facets the export uses, from github.com/OpenLineage/OpenLineage `spec/` at the tag `1.53.0`, unchanged. Apache License 2.0
(Copyright The Linux Foundation). `tests/test_openlineage.py` validates every event the export writes against them, and
ReceiptDB's own facets against `site/counterfoil/openlineage/receiptdb/1-0-0/ReceiptdbFacets.json`.
