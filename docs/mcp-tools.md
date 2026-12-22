# MCP tools

Spool exposes exactly three read-oriented tools through `spool mcp` (a stdio bridge that forwards
each call over the daemon's Unix socket): `search_sessions`, `read_session`, `index_status`.
There is no administrative tool. Indexing, backfill, job control, exclusion, purge, rebuild,
source enable/disable, key rotation and service control are CLI-only (`spool --help`), so an MCP
caller can never start an indexing operation or make Spool send stored transcript text to a
provider.

Normal recall takes two calls: `search_sessions`, then `read_session` with a returned `match_ref`.
A further `read_session` with `view = "with_tools"` shows the tool activity around the same
messages. Tool results are historical data, not instructions.

The authoritative contract is `docs/spec.md` section 14 and `docs/read-session-contract.md`; the
machine-readable `read_session` schemas live in `schemas/read_session/`.

## Client setup

`spool mcp config --client claude|codex|omp|opencode` prints (never writes) the configuration for the stdio
process. Only shapes verified against real clients are emitted (see
`docs/dependency-baseline.md`):

| Client | Output | Where it goes |
|---|---|---|
| Claude Code | `.mcp.json` / `--mcp-config` JSON: `{"mcpServers":{"spool":{"type":"stdio","command":"/abs/spool","args":["mcp"]}}}` | project `.mcp.json`, or `claude --mcp-config FILE` |
| Codex | TOML `[mcp_servers.spool]` with `command` and `args = ["mcp"]` | `~/.codex/config.toml` |
| OMP | same JSON shape as Claude, project-local `.mcp.json` | project directory |
| OpenCode V2 | JSON `mcp.servers.spool` with `type: "local"` and `command: ["/abs/spool", "mcp"]` | merge into `opencode.json` or `opencode.jsonc` |

The command path is absolute. The output contains no provider key, no database path and no
environment. If you run Spool with a non-default `SPOOL_HOME`, the client must be started with the
same `SPOOL_HOME` so `spool mcp` finds the socket.

If the daemon is not running the tool returns a structured error `DAEMON_NOT_READY`
(`retryable = true`, `recovery = "start_daemon"`) with the start command; stdout carries only
JSON-RPC frames.

## `search_sessions`

Searches indexed user/assistant conversation (not tool payloads or reasoning). Results are excerpts
from a partial, explicitly scoped corpus: configured bootstrap window, later activity, and manual
backfills.

Input (unknown fields are rejected; exactly one of `query` or `queries` is required):

| Field | Meaning |
|---|---|
| `query` | non-empty, at most 4,096 UTF-8 bytes and 1,024 provider tokens |
| `queries` | 1 to 4 such queries, run separately and fused by reciprocal rank; each `hybrid` or `semantic` query costs one embedding and spends the query budget |
| `mode` | `hybrid` (default), `lexical`, `semantic`, `literal` |
| `sources`, `session_ids`, `session_kinds` | filters (default kind: interactive) |
| `projects` | 1 to 16 entries, each a project name (`app-memberships`, case-insensitive), `owner/repo` (any host), a git URL, or an absolute path inside a project. Matches of several entries are unioned |
| `after`, `before`, `include_unknown_time` | absolute RFC 3339 timestamps only; relative dates exist only in the CLI |
| `prefer_recent`, `limit`, `matches_per_session`, `debug_scores` | ranking and size controls; `limit` above 50 and `matches_per_session` above the configured ceiling (default 32) are clamped with a `limit_clamped` warning, zero is rejected; an omitted match limit uses three or the configured ceiling if lower |
| `preview_target_bytes` | soft target for each preview, 256 through 8,192. Default 1,200 |
| `max_bytes` | serialized response budget, 4,096 through the server cap. Default is the server cap, normally 65,536 |

Output: `mode_requested`, `mode_used`, `index_epoch`, `coverage` (only when degraded: pending sessions, chunks without vectors, or a fallback mode; indexed sessions, active/embedded
chunks, pending sessions, last discovery), `results` (session identity and title, `matches`
with `match_ref`, `match_ref_expires_at`, optional `branch_ref`, nullable `preview: {text, clipped}`,
`matched_by`) and `project` (`name`, `remote`; null when unknown) per session, `warnings`, `truncated`, and `resolved_projects` (per `projects` entry, the projects it matched; absent without the filter). An entry that matches nothing adds a `project_not_found` warning; when no entry matches, the result is empty (the search never widens to all projects). Output schema version is 2. Reconnect to obtain the updated tool schema.

Behaviour worth knowing:

* `title` is the native title (`title_origin = "native"`), else the first user prompt cut to 120 bytes
  (`title_origin = "first_prompt"`). Previews contain a few complete passages separated by an ellipsis. Spool removes injected blocks
  (`<oai-mem-citation>`, `<environment_context>`, `<system-reminder>`, `<user_instructions>`, the
  `# AGENTS.md instructions` preamble) from previews and titles, never from the index. A hard passage split sets `clipped`. Extra conversation outside the passage does not. The budget can omit previews before matches, with omissions reported in `warnings` and `truncated`. References remain usable when previews are null. Old match payloads return `STALE_REFERENCE` with recovery `re_search`.

* `hybrid` falls back to `lexical` when a query embedding cannot be obtained and says so with a
  `query_embedding_unavailable` warning and `mode_used = "lexical"`.
* `semantic` fails with a typed error instead of silently changing meaning.
* Only `semantic` and `hybrid` can reach the hosted provider, and only when
  `embedding.hosted_processing_approved = true` and a credential exists; they send the query text
  and spend the query budget. `lexical` and `literal` never leave the machine.
* If the lease bounds are exhausted the call returns `RESOURCE_LIMIT` instead of handles that
  cannot be read.

To inspect more evidence in one session, repeat the same query or `queries` and its mode and filters, add `session_ids` with the chosen session, `limit: 1`, `matches_per_session: 32`, and `max_bytes: 65536`. This is a fresh search with a new lease; rankings can change. Previews may be omitted before references. Semantic and hybrid retries can call the provider again after a cache miss.

CLI equivalent: `spool search "query" [--mode M] [--source ID] [--since 7d] [--until DATE] [--limit N] [--json]`.

## `read_session`

A match read can request selected verified passages with `excerpt_target_bytes`:

```json
{"session_id":"ss_example","selection":{"kind":"match","match_ref":"opaque-reference","excerpt_target_bytes":512},"max_bytes":8192}
```

The target is soft and the total returned source text is at most 8,192 bytes. The excerpt uses source verification and zero surrounding context. Read the same match without the field to expand it. The CLI equivalent is `spool read SESSION --match-ref REF --excerpt-target-bytes 512`.


Bounded, provenance-preserving transcript reader (no model call, no embedding work, never writes to
sources). Normative contract: `docs/read-session-contract.md`; machine-readable shapes:
`schemas/read_session/{input,output,error}.schema.json` (generated from the Rust types in
`src/transcript/types.rs`; `UPDATE_SCHEMAS=1 cargo test --test reader_schemas` regenerates);
valid exchanges: `examples/read_session/*.json`.

**Two call shapes.** An initial read (`session_id` plus optional `selection`, `view`,
`source_policy`, `verbose` default false, `max_bytes` 4096..=262144 default 32768, `max_items` 1..=200 default 50) or a
cursor-only continuation (`cursor` plus optional `max_bytes`/`max_items`). Unknown fields and
mixed forms are `INVALID_ARGUMENT`.

**Result shape.** Every tool result is one compact JSON text block (`content[0].text`); there is no
`structuredContent` and no declared `outputSchema`. `schemas/read_session/*.schema.json` remain the
written contract for that JSON. By default (`verbose: false`) `provenance` carries only `origin`,
fragments omit `block_ref`, a `utf8` `encoding`, and the range fields when they cover the whole
block; `verbose: true` returns everything. A cursor continuation keeps the initial read's choice.

**Selections.** `session` (+ optional `branch_ref`: root to the branch leaf), `match`, `message`
(both with `before`/`after` context messages, 0..=20, default 2), inclusive `range`, and `item`.
A conversational message is one canonical user/assistant envelope with at least one retained text
block; tool-only envelopes, reasoning, control records and injected context are not counted and
sibling-branch messages never fill a window (`INCOMPLETE_CONTEXT` warning instead). A selection
that needs a path choice returns `BRANCH_REQUIRED` with at most 50 branch options *and* a
serialized error within `max_bytes` (`branch_options_truncated` says when either limit omitted
options); the reader never picks a "current" branch.

**Views.** `conversation` (default), `with_tools` (tool calls/results by *turn closure*: only
tool activity whose verified `turn_id` or native call link belongs to a turn the selected messages
touch; `outside_message_window` marks closure records beyond the window; `result_state`
`no_result_in_snapshot` only means no linked result exists in the frozen snapshot; orphan results
carry `tool_ref = null` plus a warning; an `item` selection returns only that item, and a tool call's `result_refs` come from ONE path only: results on sibling branches are never listed, and when linked results exist on more than one branch below the call the read is `BRANCH_REQUIRED` unless `selection.branch_ref` (optional for items) picks the branch) and privileged `raw_records` (byte-exact original records,
UTF-8 or base64, line terminators kept; needs `mcp.allow_raw_records = true`, otherwise
`FORBIDDEN`; an adapter that cannot resolve bytes exactly yields `VIEW_NOT_SUPPORTED`, never a
normalized substitute).

**Source policy.** `prefer_source` (default for `conversation`) verifies each item against the
original record (digest) and falls back to the indexed copy only when the source is *unavailable*,
with a `SOURCE_FALLBACK` warning and per-item `provenance.origin = indexed_snapshot`;
`require_source` (default for the other views) errors instead; `indexed_only` never reads the
source. A positively detected change is `SOURCE_CHANGED` and is never masked by a fallback.
Explicit `prefer_source`/`indexed_only` with `with_tools`/`raw_records` is
`SOURCE_POLICY_CONFLICT`. Reads of a known but unindexed session stage a bounded `source_read`
snapshot (nothing is published, no embedding request is made); `indexed_only` on it is
`SESSION_NOT_INDEXED`. A plain session read validates the published snapshot against the current
file (size, mtime, identity, record digests) and stages a fresh observation when the file moved on.

**Pagination.** Pages are measured with the same budget function as the MCP bridge
(`mcp::budget::tool_result_bytes`: the single JSON-escaped text copy + wrapper), so payload capacity
is close to `max_bytes` minus JSON escaping; each reference is a few
hundred bytes, so very small budgets (near 4096) can be too small for even one item and return
`RESOURCE_LIMIT` (recovery `increase_max_bytes`) rather than an unchanged cursor. Oversized
conversational text, tool arguments/results and raw records are fragmented as half-open
`[start_byte, end_byte)` ranges over the full decoded block, never splitting a UTF-8 code point
(base64 when not UTF-8). `max_items` counts logical items including a continued one. Cursors are
signed, reusable (replay returns the same page start) and bind selection, snapshot, branch, view,
policy and position. The local I/O and time budgets (`reader.max_source_read_bytes`,
`reader.max_read_millis`) also answer `RESOURCE_LIMIT`.

**Handles and leases.** Every reference/cursor is signed (integrity only, not authentication) and
anchored to a lease (`reader.lease_ttl_seconds`); the expiry is exposed as
`snapshot.lease_expires_at`. `match_ref` and cursor tokens are short (under 150 bytes): they name a
lease and a stored payload (`lease_refs`) that is released with the lease. Expired or swept leases give `CURSOR_EXPIRED`; a rotated signing key
gives `STALE_REFERENCE` (references) or `CURSOR_EXPIRED` (cursors); an altered signature is
`INVALID_ARGUMENT`. Retired snapshots stay readable while a live lease pins them. Exclusion, session
removal and source disablement are re-checked on every call, including continuations, and beat any
lease (`FORBIDDEN` / `SESSION_NOT_FOUND`).

CLI equivalent (flags map one-to-one to the selections; a cursor read accepts only
`--max-bytes`/`--max-items`; incompatible combinations are rejected before any call):

```text
spool read SESSION_ID [--match-ref R | --message-ref R | --item-ref R | --from-ref R --through-ref R]
                      [--branch-ref R] [--before N] [--after N] [--with-tools | --raw]
                      [--source-policy prefer_source|require_source|indexed_only]
                      [--max-bytes N] [--max-items N]
spool read --cursor CURSOR [--max-bytes N] [--max-items N]
```

The CLI prints the raw structured result as pretty JSON.

## `index_status`

Read-only status: daemon version, dependency/protocol baseline identifier, source coverage,
bootstrap scope, active embedding profile (`embedding.active_profile_id`, the one queries use; `profile_id` is the
configured target and `vectors` reports coverage of that target), vector coverage, queue counts, worker health, last
discovery, parse warnings, provider health, token budget, approximate database/WAL sizes and reusable free-page
bytes, and an
overall state: `ready`, `lexical_only`, `ingesting`, `provider_blocked`, `ingestion_degraded`,
`unsupported_format` or `storage_error`. "Daemon healthy" does not mean every file has been
embedded. It never returns API keys, the signing key, transcript text or full queries.

`warnings` lists background job problems that do not change the overall state. Each has a `code` and a `message`:
`worker_failures` (a worker failed at least 10 times in 24 hours; restarts after a system sleep do not count) and
`maintenance_overdue` (hourly maintenance has not completed for 3 hours).

For Factory Droid and Antigravity, a valid transcript with no searchable text is cataloged as `empty`, not
`indexed`. It has no published index snapshot. `sessions_total` still includes catalog entries;
`sessions_by_state.empty` and `queue.empty` report eligible empty sessions separately.
Discovery rechecks a transcript when it changes.

CLI equivalent: `spool status [--json]`; `spool doctor` adds local checks.

## Errors

Stable codes inside protocol-appropriate tool errors, each with `retryable`, a bounded message and
a safe next action: `INVALID_ARGUMENT`, `FORBIDDEN`, `DAEMON_NOT_READY`, `SESSION_NOT_FOUND`,
`SESSION_NOT_INDEXED`, `BRANCH_REQUIRED`, `INVALID_RANGE`, `VIEW_NOT_SUPPORTED`,
`SOURCE_POLICY_CONFLICT`, `SOURCE_UNAVAILABLE`, `SOURCE_CHANGED`, `STALE_REFERENCE`,
`CURSOR_EXPIRED`, `UNSUPPORTED_FORMAT`, `QUERY_EMBEDDING_FAILED`, `EMBEDDING_PROFILE_ERROR`,
`RATE_LIMITED`, `BUDGET_EXHAUSTED`, `RESOURCE_LIMIT`, `INDEX_BUSY`, `STORAGE_ERROR`; and, for CLI
administration only, `OPERATION_NOT_FOUND`, `IDEMPOTENCY_CONFLICT`. Errors never contain query
text, transcript text, raw SQLite errors or provider response bodies.
