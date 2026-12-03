# Confluence Cloud

For whoever syncs a Confluence Cloud space: who may read a restricted and an unrestricted page.

- **Confluence Cloud:**
  - a page with read restrictions is readable by its restricted users (`user:<email>`) and groups, by name, [resolved](README.md#groups-from-the-sources) to the directory's IDs (Atlassian keeps its own IDs for the groups an identity provider syncs to it, so the name is the link);
  - a page without restrictions inherits the space's audience, `--space-principal`;
  - bodies are converted from storage-format XHTML to text, and drafts are skipped.

  **Status: tested against mocked REST v1/v2 responses only, not a live site.**
