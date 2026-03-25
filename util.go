package main

import (
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"unicode/utf16"

	tele "gopkg.in/telebot.v3"
)

// --- Logging ---

var mcpReady atomic.Bool

func logf(format string, args ...any) {
	msg := fmt.Sprintf(format, args...)
	fmt.Fprintf(os.Stderr, "telegram channel: %s\n", msg)
	if mcpReady.Load() {
		writeJSON(jrpcNotification{
			JSONRPC: "2.0",
			Method:  "notifications/message",
			Params: map[string]any{
				"level":  "info",
				"logger": "tg-channel",
				"data":   msg,
			},
		})
	}
}

// --- .env loader ---

func loadEnvFile() {
	data, err := os.ReadFile(envFile)
	if err != nil {
		return
	}
	for _, line := range strings.Split(string(data), "\n") {
		line = strings.TrimRight(line, "\r")
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		// Strip "export " prefix
		line = strings.TrimPrefix(line, "export ")
		if idx := strings.Index(line, "="); idx > 0 {
			key, val := line[:idx], line[idx+1:]
			// Strip inline comments (unquoted)
			if val == "" || (val[0] != '"' && val[0] != '\'') {
				if ci := strings.Index(val, " #"); ci >= 0 {
					val = strings.TrimSpace(val[:ci])
				}
			}
			val = strings.Trim(val, `"'`)
			if _, exists := os.LookupEnv(key); !exists {
				os.Setenv(key, val)
			}
		}
	}
}

// --- Helpers ---

func chunk(text string, limit int, mode string) []string {
	if len(text) <= limit {
		return []string{text}
	}
	var out []string
	rest := text
	for len(rest) > limit {
		cut := limit
		if mode == "newline" {
			para := strings.LastIndex(rest[:limit], "\n\n")
			line := strings.LastIndex(rest[:limit], "\n")
			space := strings.LastIndex(rest[:limit], " ")
			if para > limit/2 {
				cut = para
			} else if line > limit/2 {
				cut = line
			} else if space > 0 {
				cut = space
			}
		}
		out = append(out, rest[:cut])
		rest = strings.TrimLeft(rest[cut:], "\n")
	}
	if rest != "" {
		out = append(out, rest)
	}
	return out
}

var htmlEscaper = strings.NewReplacer("&", "&amp;", "<", "&lt;", ">", "&gt;")

func htmlEscape(s string) string { return htmlEscaper.Replace(s) }

// Extract the most useful part of input_preview for display.
func formatInputPreview(toolName, raw string) string {
	if raw == "" {
		return ""
	}
	// Try to parse as JSON and extract the most relevant field.
	var obj map[string]any
	if err := json.Unmarshal([]byte(raw), &obj); err == nil {
		switch toolName {
		case "Bash":
			if cmd, ok := obj["command"].(string); ok {
				if len(cmd) > 500 {
					cmd = cmd[:500] + "..."
				}
				return cmd
			}
		case "Read", "Edit", "Write":
			if fp, ok := obj["file_path"].(string); ok {
				return fp
			}
		case "WebFetch", "WebSearch":
			if u, ok := obj["url"].(string); ok {
				return u
			}
			if q, ok := obj["query"].(string); ok {
				return q
			}
		}
	}
	// Fallback: show raw preview, truncated.
	if len(raw) > 500 {
		raw = raw[:500] + "..."
	}
	return raw
}

func markdownToTelegramHTML(text string) string {
	// 1. Extract fenced code blocks
	var codeBlocks []struct{ lang, code string }
	text = reFencedCode.ReplaceAllStringFunc(text, func(m string) string {
		parts := reFencedCode.FindStringSubmatch(m)
		idx := len(codeBlocks)
		codeBlocks = append(codeBlocks, struct{ lang, code string }{parts[1], parts[2]})
		return fmt.Sprintf("\x00CB%d\x00", idx)
	})

	// 2. Extract inline code
	var inlineCodes []string
	text = reInlineCode.ReplaceAllStringFunc(text, func(m string) string {
		parts := reInlineCode.FindStringSubmatch(m)
		idx := len(inlineCodes)
		inlineCodes = append(inlineCodes, parts[1])
		return fmt.Sprintf("\x00IC%d\x00", idx)
	})

	// 3. HTML-escape remaining text
	text = htmlEscape(text)

	// 4. Markdown conversions (order matters)
	text = reBold.ReplaceAllString(text, "<b>$1</b>")
	text = reBoldUnderscore.ReplaceAllString(text, "<b>$1</b>")
	text = reStrike.ReplaceAllString(text, "<s>$1</s>")
	text = reItalicStar.ReplaceAllStringFunc(text, func(m string) string {
		parts := reItalicStar.FindStringSubmatch(m)
		return strings.Replace(m, "*"+parts[1]+"*", "<i>"+parts[1]+"</i>", 1)
	})
	text = reItalicUnderscore.ReplaceAllStringFunc(text, func(m string) string {
		parts := reItalicUnderscore.FindStringSubmatch(m)
		return strings.Replace(m, "_"+parts[1]+"_", "<i>"+parts[1]+"</i>", 1)
	})
	text = reLink.ReplaceAllString(text, `<a href="$2">$1</a>`)
	text = reHeader.ReplaceAllString(text, "<b>$1</b>")

	// Blockquotes: merge consecutive > lines
	lines := strings.Split(text, "\n")
	var out []string
	inBlock := false
	for _, line := range lines {
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "&gt; ") {
			content := trimmed[len("&gt; "):]
			if !inBlock {
				out = append(out, "<blockquote>"+content)
				inBlock = true
			} else {
				out = append(out, content)
			}
		} else {
			if inBlock {
				out[len(out)-1] += "</blockquote>"
				inBlock = false
			}
			out = append(out, line)
		}
	}
	if inBlock {
		out[len(out)-1] += "</blockquote>"
	}
	text = strings.Join(out, "\n")

	// 5. Restore inline code
	for i, code := range inlineCodes {
		text = strings.Replace(text, fmt.Sprintf("\x00IC%d\x00", i), "<code>"+htmlEscape(code)+"</code>", 1)
	}

	// 6. Restore code blocks
	for i, cb := range codeBlocks {
		var replacement string
		if cb.lang != "" {
			replacement = fmt.Sprintf("<pre><code class=\"language-%s\">%s</code></pre>", cb.lang, htmlEscape(cb.code))
		} else {
			replacement = "<pre>" + htmlEscape(cb.code) + "</pre>"
		}
		text = strings.Replace(text, fmt.Sprintf("\x00CB%d\x00", i), replacement, 1)
	}

	return text
}

func isMentioned(msg *tele.Message, extraPatterns []string) bool {
	if msg == nil {
		return false
	}
	text := msg.Text
	if text == "" {
		text = msg.Caption
	}
	entities := msg.Entities
	if len(entities) == 0 {
		entities = msg.CaptionEntities
	}
	// Telegram entity offsets are UTF-16 code units; convert to byte offsets.
	runes := []rune(text)
	u16 := utf16.Encode(runes)
	for _, e := range entities {
		if e.Type == tele.EntityMention {
			mentioned := string(utf16.Decode(u16[e.Offset : e.Offset+e.Length]))
			if strings.EqualFold(mentioned, "@"+botUsername) {
				return true
			}
		}
		if e.Type == tele.EntityTMention && e.User != nil && e.User.IsBot && e.User.Username == botUsername {
			return true
		}
	}
	if msg.ReplyTo != nil && msg.ReplyTo.Sender != nil && msg.ReplyTo.Sender.Username == botUsername {
		return true
	}
	// NOTE: compiled per message. Cache if performance matters. User-supplied patterns
	// could be ReDoS vectors (e.g. "(a+)+$"); acceptable for single-user.
	for _, pat := range extraPatterns {
		re, err := regexp.Compile("(?i)" + pat)
		if err != nil {
			continue
		}
		if re.MatchString(text) {
			return true
		}
	}
	return false
}

// NOTE: 24-bit entropy (6 hex chars). Fine for time-limited pairing codes.
// Also used for callback IDs — low collision risk at typical concurrency but
// increase to 8+ bytes if brute-force on callback buttons becomes a concern.
func generatePairingCode() string {
	buf := make([]byte, 3)
	rand.Read(buf)
	return hex.EncodeToString(buf)
}

func generateDraftID() int {
	var buf [4]byte
	rand.Read(buf[:])
	id := int(binary.BigEndian.Uint32(buf[:]) & 0x7FFFFFFF)
	if id == 0 {
		id = 1
	}
	return id
}

func parseChatID(s string) int64 {
	id, _ := strconv.ParseInt(s, 10, 64)
	return id
}

// Held open for the lifetime of the process so GC never closes the fd and releases the flock.
var lockFd *os.File

func acquireLock() {
	lockPath := filepath.Join(stateDir, "telegram.lock")
	if err := os.MkdirAll(stateDir, 0700); err != nil {
		logf("cannot create state dir: %v", err)
		os.Exit(1)
	}
	f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		logf("cannot open lock file: %v", err)
		os.Exit(1)
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		f.Close()
		logf("another instance is already running (lock: %s)", lockPath)
		os.Exit(1)
	}
	lockFd = f
}

func setReaction(chatID string, msgID int, emoji string) {
	reactionJSON, _ := json.Marshal([]map[string]string{{"type": "emoji", "emoji": emoji}})
	_, _ = bot.Raw("setMessageReaction", map[string]any{
		"chat_id":    chatID,
		"message_id": msgID,
		"reaction":   json.RawMessage(reactionJSON),
	})
}
