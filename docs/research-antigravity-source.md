# Antigravity as a read-only Spool source

**Recommendation:** Start with an opt-in, same-machine source rooted at `~/.gemini/antigravity-cli` that reads persisted Antigravity CLI (`agy`) JSONL transcripts (`brain/<conversation-id>/.system_generated/logs/transcript_full.jsonl`) and optionally enriches `cwd` (for `--project` correlation), `native_title`, and subagent lineage from the sibling read-only `conversation_summaries.db` — never reading the binary protobuf `conversations/*.db` files or the live language-server RPC API. Ship a conversation-only adapter backed by synthetic fixtures and digest-verified `read_session` re-reads, and defer structured user-input extraction, `with_tools`, and `raw_records` to a follow-up phase. [Spool spec][spec] · [Spool reader contract][reader]

## What Antigravity documents

| Surface | Documented capability and fit |
| --- | --- |
| **Product transcript paths** | Antigravity lifecycle hook documentation (`hooks.md`) describes product-specific state directories under `~/.gemini/`: `antigravity-cli/` for CLI (`agy`), `antigravity/` for Antigravity 2.0 desktop, and `antigravity-ide/` for IDE. Hooks receive `conversationId`, `transcriptPath`, `artifactDirectoryPath`, `workspacePaths`, and `cwd` on stdin, which gives discovery hints at runtime but is not passive historical access and is not required for Spool discovery. |
| **Live `ConversationService` HTTP+JSON** | The running Antigravity language server exposes `product.v1.ConversationService` (`ListConversations`, `GetConversation`, etc.) over local Connect HTTP+JSON using `ANTIGRAVITY_LS_ADDRESS` and `ANTIGRAVITY_CSRF_TOKEN`. That requires a running harness server/process and does not expose byte-exact local record verification, so it conflicts with Spool's read-only, harness-independent source model ([Spool spec, §1.3][spec]). |
| **Global MCP configuration** | Antigravity customization docs (`mcp_servers.md`) specify global MCP server configuration in `~/.gemini/config/mcp_config.json` with `{"mcpServers": {"<name>": {"command": "<abs-path>", "args": [...]}}}` for stdio transport. |

## Observed local format (`agy` 1.5.21)

A read-only, structure-only inspection on macOS with `agy 1.5.21` examined `~/.gemini/antigravity-cli/` and recorded only directory layouts, SQLite schemas, field keys, and aggregate counts — no user transcript text, session IDs, or private paths. This is empirical evidence for one installed build, not an upstream stability guarantee.

- **Per-conversation layout under `brain/<conversation-id>/`:**
  - `.system_generated/logs/transcript_full.jsonl` contains complete, untruncated line-delimited JSON records.
  - `.system_generated/logs/transcript.jsonl` is a compact sibling copy that truncates long fields — including long assistant conversational replies, not only tool outputs — tagging affected records with `"truncated_fields": ["content"]`. It is therefore unsuitable as the canonical transcript.
  - `.system_generated/logs/chunks/transcript/*.jsonl` and `chunks/transcript_full/*.jsonl` are 100 KiB chunked copies of the log files.
  - `.system_generated/steps/<n>/output.txt`, `.system_generated/messages/`, `scratch/`, and `.user_uploaded/` hold auxiliary artifacts and are not conversation transcripts.
- **Per-conversation and summary SQLite databases:**
  - `conversations/<conversation-id>.db` stores `trajectory_meta`, `steps`, `gen_metadata`, `executor_metadata`, `parent_references`, and `trajectory_metadata_blob`, but step payloads and metadata columns are opaque binary protobuf blobs.
  - `conversation_summaries.db` stores plain-text/SQLite metadata (`conversation_id`, `title`, `workspace_uris`, `parent_conversation_id`, `nesting_depth`, `agent_name`, `project_id`, `last_modified_time`) and its own FTS table. Spool queries only the metadata columns (`title`, `workspace_uris`, `parent_conversation_id`, `nesting_depth`) via a guarded read-only SQLite open inside the same allowlisted root, falling back cleanly if the DB is absent or unreadable.
- **No session header record in JSONL:** None of the JSONL records carry `conversation_id`, `cwd`, `title`, or `parent_conversation_id` as top-level JSON fields. Native session identity comes from the validated `<conversation-id>` directory component under `brain/`.
- **Observed JSONL record shapes (ordered by monotonic `step_index: 0, 1, 2, ...`, append-only prefix verified across multi-turn steps):**
  - `source: "USER_EXPLICIT"`, `type: "USER_INPUT"`: `step_index`, `status`, `created_at`, `content`. Observed user prompts are wrapped in `<USER_REQUEST>\n...\n</USER_REQUEST>` followed by injected harness blocks such as `<ADDITIONAL_METADATA>...</ADDITIONAL_METADATA>` and `<USER_SETTINGS_CHANGE>...</USER_SETTINGS_CHANGE>`.
  - `source: "MODEL"`, `type: "PLANNER_RESPONSE"`: `step_index`, `status`, `created_at`, `model`, `input_tokens`, `cache_read_tokens`, `output_tokens`, optional `thinking`, optional `tool_calls`, and optional `content`. Tool-invocation steps omit `content`; assistant conversational replies carry `content`.
  - `source: "MODEL"`, `type: "GENERIC"`: `step_index`, `status` (`"DONE"` or `"ERROR"`), optional `error`, `created_at`, `content`. Records tool/step outputs (including `ask_question` answers formatted with `Created At:` / `Completed At:` headers and `A1: ...` lines). There is no native `tool_call_id` or `tool_name` on `GENERIC` records, so deterministic call-to-result ownership cannot be proved from JSONL alone.
  - `source: "SYSTEM"`, `type: "SYSTEM_MESSAGE"`: `step_index`, `status`, `created_at`, `content`. Subagents spawned via `invoke_subagent` receive their own `brain/<subagent-id>/` directory whose `step_index: 0` is `SYSTEM` / `SYSTEM_MESSAGE` starting with `[Message] timestamp=... sender=<parent-id> ...`. Subagent replies back to the parent also arrive as `SYSTEM` / `SYSTEM_MESSAGE`.
  - `source: "SYSTEM"`, `type: "CHECKPOINT"`: `step_index`, `status`, `created_at`, `content`, `input_tokens`, `cache_read_tokens`, `output_tokens`. Context-compaction checkpoint summary inserted by the harness.

## Fit with Spool

- **Scoped discovery and path-derived identity.** Spool's generic JSONL scanner yields every `*.jsonl` file under a configured root, which under `~/.gemini/antigravity-cli` would pick up `history.jsonl`, `transcript.jsonl`, and `chunks/*.jsonl`. Antigravity therefore uses a layout-aware `JsonlLayout::AntigravityRoot` filter in [source traversal][roots] and [session source][session] that scans and opens only `brain/<conversation-id>/.system_generated/logs/transcript_full.jsonl` and binds `native_session_id` to the validated `<conversation-id>` path segment.
- **Guarded metadata enrichment.** Because `transcript_full.jsonl` omits `cwd`, `title`, and `parent_conversation_id`, [Antigravity metadata lookup][ag-meta] performs an optional, read-only lookup on sibling `conversation_summaries.db` (enforcing root ownership/mode `0o022 == 0`, `SYMLINK_NOFOLLOW` on the DB and WAL/SHM/journal sidecars, `(dev, ino)` identity checks, and required-column checks) during discovery and ingestion staging, decoding the first local `file://` URI in `workspace_uris` into `cwd` for cross-harness project correlation.
- **Strict conversational projection.** Only `USER_INPUT` (`USER_EXPLICIT`) and text-bearing `PLANNER_RESPONSE` (`MODEL`) records produce conversational messages. `<USER_REQUEST>...</USER_REQUEST>` wrappers strip injected metadata tags with `BlockOrigin::Authored`; unwrapped user text is preserved with `BlockOrigin::Unknown` rather than dropped. `GENERIC`, `SYSTEM_MESSAGE`, `CHECKPOINT`, `thinking`, `tool_calls`, and token metadata are excluded from search. Linear ancestry is tracked by `step_index` through excluded and malformed records.
- **Conversation-only and empty-safe.** Like Factory Droid, Antigravity settles a complete parse with zero searchable chunks (for example, system/tool-only transcripts) as `empty` without publishing a snapshot, and gates `with_tools` and `raw_records` behind `VIEW_NOT_SUPPORTED` until turn/tool ownership and byte-exact raw expectations are verified.

## Phased rollout

1. **Phase 1 (experimental, opt-in, conversation-only MVP):** Disabled by default (`enabled = false`), root `~/.gemini/antigravity-cli`, pure JSONL (`brain/*/transcript_full.jsonl` only) plus guarded read-only `conversation_summaries.db` metadata enrichment (`cwd`/projects, `title`, subagent lineage), `conversation` view with digest-verified `read_session`, `spool mcp config --client antigravity` targeting `~/.gemini/config/mcp_config.json`, and synthetic conformance + E2E tests.
2. **Phase 2 (evidence-backed expansion):** Add structured `ask_question` Q&A extraction; evaluate `raw_records` and Desktop (`~/.gemini/antigravity`) / IDE (`~/.gemini/antigravity-ide`) roots once observed on disk.

[spec]: spec.md
[reader]: read-session-contract.md
[roots]: ../src/source.rs
[session]: ../src/source/session.rs
[ag-meta]: ../src/source/antigravity.rs
