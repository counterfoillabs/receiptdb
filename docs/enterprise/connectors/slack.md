# Slack

For whoever syncs Slack channels: what a document is and who may read a public or a private channel's messages.

- **Slack:**
  - each channel-day of messages is one document;
  - **private channels are readable only by their current members** (`user:<email>`), and public channels by `workspace_principal` (the whole workspace);
  - when someone leaves a private channel, the next sync revokes their access to its messages and to every summary, memory or answer derived from them.

  This is the class of leak reported in Slack AI, where retrieval surfaced private-channel content to people outside the channel. Thread replies are included under their parent. Joins, leaves and bot messages are skipped. **Status: tested against a mocked Web API only, not a live workspace.**
