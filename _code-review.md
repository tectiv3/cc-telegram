# Code Review: cc-telegram-plugin refactor

## Table of Contents
- [Summary](#summary)
- [Critical Issues (Blocking)](#critical-issues-blocking)
- [Required Changes](#required-changes)
- [Suggestions](#suggestions)
- [Untested Assumptions](#untested-assumptions)
- [Verdict](#verdict)

---

## Summary

The split from a single `main.go` into 10 files is structurally sound. File boundaries follow functional lines (access, bot, dashboard, db, hooks, mcp, modes, tools, util) and there's no circular logic between them. The codebase is ~1500 LOC of glue between Telegram Bot API, MCP JSON-RPC over stdio, a Unix socket IPC layer, a WebSocket dashboard, and SQLite session tracking. For a single-user local tool, it's fit for purpose — but the refactor exposed issues that were already latent and introduced nothing to fix them.

---

## Critical Issues (Blocking)

### C1. Lock ordering violation in `pruneStalePermissions` — potential deadlock

**File:** `mcp.go:239-262`

`pruneStalePermissions()` holds `permMu` and calls `writeJSON()`, which acquires `stdoutMu`. The comment on line 237 acknowledges this ("lock ordering: permMu -> stdoutMu") but declares it "safe as long as no reverse ordering exists." That's a load-bearing comment, not a safety guarantee. If any future code path acquires `stdoutMu` then `permMu`, you deadlock silently.

**Fix:** Collect the stale entries under `permMu`, release it, then call `writeJSON` and `bot.Edit` outside the lock.

### C2. `sessDB` never closed — resource leak on shutdown

**File:** `db.go:22`

`sql.Open` is called in `initSessionDB()` but `sessDB.Close()` is never called. The `main()` shutdown path closes the hook listener and stops the bot but ignores the database. SQLite with WAL mode can lose the last transaction or leave stale `-wal`/`-shm` files.

**Fix:** `defer sessDB.Close()` in `main()` (after nil check), or close it in the shutdown path.

### C3. Database errors silently discarded on table creation

**File:** `db.go:27-45`

All three `Exec` return values for CREATE TABLE / CREATE INDEX are discarded. If schema creation fails (corrupt DB, permission issue), every subsequent `db*` function silently operates on a broken database. The nil-check on `sessDB` guards against `Open` failure but not schema failure.

### C4. `rows.Scan` errors silently discarded in all DB query functions

**File:** `db.go:83, 101, 138`

If `Scan` fails (NULL in a non-pointer Go field, type mismatch), the struct is appended with zero values. This corrupts dashboard state silently.

---

## Required Changes

### R1. Goroutine leak: approval checker and dashboard HTTP server have no shutdown path

**File:** `main.go:370-378`, `dashboard.go:51`

The ticker goroutine runs `for range ticker.C` with no select on a done channel or context. `http.Serve(ln, mux)` in the dashboard goroutine has no graceful shutdown. For a CLI tool this is tolerable but not correct. At minimum, pass a `context.Context` from `main` and select on `ctx.Done()`.

### R2. `readMode` / `writeMode` have a TOCTOU race

**File:** `modes.go:61-76`

No locking. The `/mode toggle` handler in `main.go:212` reads then writes. The `handleAPIMode` in `dashboard.go:356-370` does the same. Concurrent Telegram `/mode toggle` and dashboard mode toggle produce nondeterministic results.

**Fix:** Protect with a `modeMu sync.Mutex` or use an atomic string.

### R3. `handlePermissionRequest` sends to all allowlisted users but stores only the last

**File:** `mcp.go:162-190`

The `for _, uid := range access.AllowFrom` loop sends a permission request to every allowlisted user, but each iteration overwrites `pendingPerms[callbackID]` with the latest user's `TgMsgID`/`TgChatID`. If user A responds first, the Edit call targets user B's message. The callbackID is the same for all recipients.

**Fix:** Generate a unique `callbackID` per recipient, or send only to `AllowFrom[0]` (which is what the hook permission relay already does).

### R4. `handleInbound` fires goroutines with captured pointers

**File:** `bot.go:186-197`

`msg.Sender` is a pointer from the telebot framework captured in goroutines. If the framework reuses `Message` structs across callbacks, this is a data race.

### R5. `loadEnvFile` parser is fragile

**File:** `util.go:42-57`

Doesn't handle `#` comments, `export` prefix, or lines with whitespace only. A `.env` file with `KEY=value # comment` silently sets the wrong value.

### R6. `wsBroadcast` closes conns that have a deferred cleanup in `handleWS`

**File:** `dashboard.go:129-135`

`wsBroadcast` holds `wsClientsMu` and calls `conn.Close()`. This causes `conn.ReadMessage()` in `handleWS` to error, hitting the deferred `wsClientsMu.Lock()` — which blocks until `wsBroadcast` releases the lock. The conn is then double-closed by the defer. Not a deadlock, but a stall + double-close.

**Fix:** In `wsBroadcast`, collect failed conns and only close/delete after the iteration, or let `handleWS`'s defer handle all cleanup.

### R7. Dashboard token leaks via URL query parameter

**File:** `dashboard.go:45, 81-88`

`?token=<secret>` in the URL leaks via browser history, Referer header on external resource loads. The redirect-and-cookie pattern mitigates partially, but the token remains in address bar history. Low severity for localhost-only.

---

## Suggestions

### S1. Replace `any` with concrete types in MCP response construction

Throughout `mcp.go` and `hooks.go`, response payloads are built with `map[string]any`. Define structs for `MCPInitializeResult`, `MCPToolResult`, `HookResponse`, etc. Catches typos at compile time.

### S2. `chunk()` operates on byte length, not rune/grapheme length

**File:** `util.go:61-88`

`len(text)` is byte length. Messages with emoji or CJK characters will chunk at byte boundaries, potentially splitting a multi-byte rune. Telegram counts in UTF-16 code units.

### S3. `generatePairingCode` reused for callback IDs — 24-bit entropy

**File:** `util.go:259-263`

24 bits = 16M possibilities. For pairing codes with 1-hour TTL and max 3 pending, fine. For callback IDs stored across four concurrent maps, collision means silent misbehavior. Use 8+ bytes for callback IDs.

### S4. No context propagation anywhere

No function accepts `context.Context`. HTTP handlers don't use `r.Context()`. Hook connections use raw deadlines. Impossible to propagate cancellation cleanly.

### S5. `mcpReady` is a data race

**File:** `util.go:22`, `mcp.go:97`

`mcpReady` is a plain `bool` written in `runMCP` goroutine and read in `logf` from any goroutine. Textbook data race. Use `atomic.Bool`.

### S6. Dead code in `handleAPIState`

`handleAPIState` (dashboard.go:148) creates `inputJSON` by marshaling an empty map — the preview is always `"{}"`. Either pass real data or remove the placeholder.

### S7. `stopHookMode` and `sessionHookMode` are near-identical

**File:** `modes.go:111-183`

Both: read stdin, dial socket, write JSON + newline, read response, write to stdout. Extract a `hookDial(toolName, timeout, processResponse)` helper.

### S8. HTTP handlers don't validate Content-Type

`handleAPICallback`, `handleAPIArchive` decode JSON without checking Content-Type. CSRF vector if dashboard is ever network-exposed.

### S9. `json.Marshal` errors silently discarded

Multiple locations: `data, _ := json.Marshal(v)` in `writeJSON`, `wsBroadcast`, `saveAccess`. If marshaling fails, `null` is written to stdout, corrupting the MCP protocol stream.

### S10. File organization: `modes.go` is a grab bag

Contains `handleSessionStartRelay`, CLI hook modes, `readMode`/`writeMode`, `isSingleUser`. The session-start relay and stop/session hook CLI modes belong in `hooks.go`.

---

## Untested Assumptions

1. **Telegram Bot API struct reuse**: Pointers like `msg.Sender` are captured in goroutines. If telebot recycles `Message` structs, this is a data race. The tectiv3 fork's behavior is not verified.

2. **`SendMessageDraft` thread safety**: Called from goroutines without synchronization. Whether the tectiv3 fork's custom method is goroutine-safe is assumed.

3. **SQLite concurrent access**: `sessDB` is used from MCP reader, hook handlers, and HTTP handlers without a database-level mutex. `modernc.org/sqlite` with WAL should handle this, but `database/sql` pool defaults may cause "database is locked" under load.

4. **`os.MkdirAll(stateDir, 0700)` error discarded in `main()` line 143**: If the state directory can't be created, all subsequent file operations fail silently.

5. **No validation on `ext` from Telegram's `FilePath`**: The extension from `f.FilePath` is used directly in local filenames. Assumed benign but not validated.

---

## Verdict

**Conditional pass.** The refactor achieved its structural goal — the file split is logical and the code is navigable. But it's a reorganization, not a cleanup. The codebase carries forward every pre-existing wart: silent error discards throughout the DB layer, a lock-ordering hazard in permission pruning, a data race on `mcpReady`, unclosed database handle, and TOCTOU on mode toggling.

For a single-user localhost tool, none of these are likely to bite in practice today. But they represent the kind of technical debt that turns a "works on my machine" tool into an undebuggable mess when any assumption changes.

**Priority for fixes:**
1. C1 (deadlock risk in `pruneStalePermissions`) — restructure lock scope
2. C2 (close `sessDB`) — one line
3. R3 (permission broadcast overwrites) — logic bug
4. S5 (`mcpReady` data race) — one line with `atomic.Bool`
5. R6 (double-close in `wsBroadcast`) — restructure write loop
6. R2 (mode TOCTOU) — add mutex

Everything else is incremental improvement.
