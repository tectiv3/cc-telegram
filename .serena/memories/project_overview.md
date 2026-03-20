# cc-telegram-plugin

Telegram MCP channel plugin for Claude Code. Bridges Telegram Bot API with Claude Code via the Model Context Protocol (MCP) over stdio.

## Tech Stack
- **Language:** Go 1.25+
- **Telegram:** telebot v3 (tectiv3 fork with `sendMessageDraft` streaming support)
- **MCP:** Hand-rolled JSON-RPC 2.0 over stdio (no mcp-go dependency)
- **Single binary:** `cc-telegram` built from a single `main.go`

## What It Does
- Exposes 3 MCP tools: `reply`, `react`, `edit_message`
- Polls Telegram for inbound text and photo messages
- Access control: pairing codes, DM allowlists, group policies with mention detection
- File-based state in `~/.claude/channels/telegram/` (access.json, .env, inbox/, approved/)
- Message chunking (4096 char Telegram limit), photo download/forwarding
- `sendMessageDraft` for streaming long replies
- Static mode for read-only access config

## Architecture
- 3 goroutines: MCP stdio reader (main), Telegram bot poller, approval checker (5s ticker)
- `sync.Mutex` protects access.json reads/writes
- Signal handler for graceful shutdown (SIGINT/SIGTERM)
- stdout is MCP-only; stderr for logging
