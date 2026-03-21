# cc-telegram-plugin

Telegram MCP channel plugin for Claude Code. Bridges Telegram Bot API with Claude Code via the Model Context Protocol (MCP) over stdio.

## Tech Stack
- **Language:** Go 1.25+
- **Telegram:** telebot v3 (tectiv3 fork at github.com/tectiv3/telebot, streaming-v3 branch, with `sendMessageDraft` support)
- **MCP:** Hand-rolled JSON-RPC 2.0 over stdio (no mcp-go dependency)
- **Single binary:** `cc-telegram` built from a single `main.go`

## What It Does
- Exposes 4 MCP tools: `reply`, `react`, `edit_message`, `download_attachment`
- Polls Telegram for inbound text and photo messages
- Access control: pairing codes, DM allowlists, group policies with mention detection
- File-based state in `~/.claude/channels/telegram/` (access.json, .env, inbox/, approved/, telegram.lock)
- Message chunking (4096 char Telegram limit), photo download/forwarding
- Markdown-to-Telegram-HTML conversion for outbound messages
- Instance locking via flock (lockFd must be package-level to prevent GC release)
- Static mode for read-only access config
- Logging to stderr only — debug with `claude --debug mcp --debug-file /tmp/debug.log`

## Architecture
- 3 goroutines: MCP stdio reader (main), Telegram bot poller, approval checker (5s ticker)
- `sync.Mutex` protects access.json reads/writes
- Signal handler for graceful shutdown (SIGINT/SIGTERM)
- stdout is MCP-only; stderr for logging
- flock-based instance locking prevents multiple pollers stealing Telegram updates

## Plugin Distribution
- Plugin name: `tg-channel` (renamed from `telegram` to avoid collision with official plugin)
- Marketplace name: `cc-telegram`
- MCP server entry: `sh -c "cd '${CLAUDE_PLUGIN_ROOT}' && go build -o cc-telegram . 2>/dev/null && exec ./cc-telegram"`
- Run with: `claude --dangerously-load-development-channels plugin:tg-channel@cc-telegram`
- Remote: git@github.com:tectiv3/cc-telegram.git
