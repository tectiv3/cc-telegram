package main

import (
	"database/sql"
	"embed"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/gorilla/websocket"
	tele "gopkg.in/telebot.v3"
	_ "modernc.org/sqlite"
)

//go:embed web/index.html
var dashboardHTML embed.FS

// Paths — set in main()
var (
	stateDir    string
	accessFile  string
	approvedDir string
	envFile     string
	inboxDir    string
)

const (
	maxChunkLimit      = 4096
	maxAttachmentBytes = 50 * 1024 * 1024
)

var photoExts = map[string]bool{
	".jpg": true, ".jpeg": true, ".png": true, ".gif": true, ".webp": true,
}

// Permission-reply spec: 5 lowercase letters a-z minus 'l', case-insensitive.
var permissionReplyRE = regexp.MustCompile(`(?i)^\s*(y|yes|n|no)\s+([a-km-z]{5})\s*$`)

// Compiled regexes for markdown→HTML conversion
var (
	reFencedCode       = regexp.MustCompile("(?s)```(\\w*)\\n(.*?)```")
	reInlineCode       = regexp.MustCompile("`([^`\n]+)`")
	reBold             = regexp.MustCompile(`\*\*(.+?)\*\*`)
	reBoldUnderscore   = regexp.MustCompile(`__(.+?)__`)
	reStrike           = regexp.MustCompile(`~~(.+?)~~`)
	reItalicStar       = regexp.MustCompile(`(?:^|[\s(])\*([^*\n]+?)\*(?:[\s).,!?;:]|$)`)
	reItalicUnderscore = regexp.MustCompile(`(?:^|[\s(])_([^_\n]+?)_(?:[\s).,!?;:]|$)`)
	reLink             = regexp.MustCompile(`\[([^\]]+)\]\(([^)]+)\)`)
	reHeader           = regexp.MustCompile(`(?m)^#{1,6}\s+(.*)$`)
)

// --- Globals ---

var (
	accessMu    sync.Mutex
	stdoutMu    sync.Mutex
	staticMode  bool
	bootAccess  *Access
	bot         *tele.Bot
	botUsername string

	// Per-chat draft state: set on inbound, consumed by reply tool.
	draftMu sync.Mutex
	drafts  = map[string]draftState{}

	// Pending permission relay requests
	permMu       sync.Mutex
	pendingPerms = map[string]*PermissionRequest{}

	// Pending question relay (hook → socket → Telegram → callback → socket)
	questionMu       sync.Mutex
	pendingQuestions = map[string]*PendingQuestion{}

	// Pending hook permission relay
	hookPermMu       sync.Mutex
	pendingHookPerms = map[string]*PendingHookPermission{}

	// Session database
	sessDB *sql.DB

	// WebSocket hub
	wsClients   = map[*websocket.Conn]bool{}
	wsClientsMu sync.Mutex

	// Dashboard auth
	dashToken string

	// NOTE: accepts any origin. Safe for localhost-only single-user; revisit if exposed to network.
	wsUpgrader = websocket.Upgrader{CheckOrigin: func(r *http.Request) bool { return true }}
)

// --- Main ---

func main() {
	home, err := os.UserHomeDir()
	if err != nil {
		fmt.Fprintf(os.Stderr, "telegram channel: cannot determine home directory: %v\n", err)
		os.Exit(1)
	}
	stateDir = filepath.Join(home, ".claude", "channels", "telegram")
	accessFile = filepath.Join(stateDir, "access.json")
	approvedDir = filepath.Join(stateDir, "approved")
	envFile = filepath.Join(stateDir, ".env")
	inboxDir = filepath.Join(stateDir, "inbox")

	// Hook CLI mode — thin socket client, no lock needed
	if len(os.Args) > 1 {
		switch os.Args[1] {
		case "hook":
			hookMode()
			return
		case "stop":
			stopHookMode()
			return
		case "session":
			sessionHookMode()
			return
		case "mode":
			modeCommand(os.Args[2:])
			return
		}
	}

	// Single-user is the default; --multi-user opts out.
	singleUser := true
	for _, arg := range os.Args[1:] {
		if arg == "--multi-user" {
			singleUser = false
			break
		}
	}

	acquireLock()
	_ = os.MkdirAll(stateDir, 0700)
	if singleUser {
		_ = os.WriteFile(filepath.Join(stateDir, "single_user"), nil, 0600)
		logf("starting in single-user mode")
	} else {
		_ = os.Remove(filepath.Join(stateDir, "single_user"))
	}
	initSessionDB()
	defer func() {
		if sessDB != nil {
			sessDB.Close()
		}
	}()
	loadEnvFile()

	token := os.Getenv("TELEGRAM_BOT_TOKEN")
	if token == "" {
		fmt.Fprintf(os.Stderr,
			"telegram channel: TELEGRAM_BOT_TOKEN required\n  set in %s\n  format: TELEGRAM_BOT_TOKEN=123456789:AAH...\n",
			envFile)
		os.Exit(1)
	}

	staticMode = os.Getenv("TELEGRAM_ACCESS_MODE") == "static"
	if staticMode {
		a := readAccessFile()
		if a.DMPolicy == "pairing" {
			logf(`static mode — dmPolicy "pairing" downgraded to "allowlist"`)
			a.DMPolicy = "allowlist"
		}
		a.Pending = map[string]PendingEntry{}
		bootAccess = &a
	}

	bot, err = tele.NewBot(tele.Settings{
		Token:  token,
		Poller: &tele.LongPoller{Timeout: 10 * time.Second},
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "telegram channel: bot init failed: %v\n", err)
		os.Exit(1)
	}
	botUsername = bot.Me.Username
	logf("polling as @%s", botUsername)

	bot.Handle("/mode", func(c tele.Context) error {
		// Only allowlisted users can toggle mode.
		if c.Sender() == nil {
			return nil
		}
		senderID := strconv.FormatInt(c.Sender().ID, 10)
		accessMu.Lock()
		access := loadAccess()
		accessMu.Unlock()
		allowed := false
		for _, id := range access.AllowFrom {
			if id == senderID {
				allowed = true
				break
			}
		}
		if !allowed {
			return nil
		}

		arg := strings.TrimSpace(c.Message().Payload)
		switch arg {
		case "remote", "on":
			writeMode("remote")
			_, _ = bot.Send(c.Chat(), "Mode: <b>remote</b> — permissions go to Telegram", tele.ModeHTML)
		case "local", "off":
			writeMode("local")
			_, _ = bot.Send(c.Chat(), "Mode: <b>local</b> — permissions go to terminal", tele.ModeHTML)
		case "toggle", "":
			if readMode() == "remote" {
				writeMode("local")
				_, _ = bot.Send(c.Chat(), "Mode: <b>local</b> — permissions go to terminal", tele.ModeHTML)
			} else {
				writeMode("remote")
				_, _ = bot.Send(c.Chat(), "Mode: <b>remote</b> — permissions go to Telegram", tele.ModeHTML)
			}
		case "status":
			_, _ = bot.Send(c.Chat(), fmt.Sprintf("Mode: <b>%s</b>", readMode()), tele.ModeHTML)
		default:
			_, _ = bot.Send(c.Chat(), "Usage: /mode [remote|local|toggle|status]")
		}
		return nil
	})

	bot.Handle(tele.OnText, func(c tele.Context) error {
		handleInbound(c.Message(), c.Text(), nil)
		return nil
	})

	bot.Handle(tele.OnPhoto, func(c tele.Context) error {
		caption := c.Message().Caption
		if caption == "" {
			caption = "(photo)"
		}
		photo := c.Message().Photo
		extra := map[string]string{"file_type": "photo"}
		if photo != nil {
			extra["file_id"] = photo.FileID
		}
		handleInbound(c.Message(), caption, func() (string, error) {
			if photo == nil {
				return "", fmt.Errorf("no photo data")
			}
			f, err := bot.FileByID(photo.FileID)
			if err != nil {
				return "", err
			}
			reader, err := bot.File(&f)
			if err != nil {
				return "", err
			}
			defer reader.Close()

			ext := "jpg"
			if f.FilePath != "" {
				if idx := strings.LastIndex(f.FilePath, "."); idx >= 0 {
					ext = f.FilePath[idx+1:]
				}
			}
			_ = os.MkdirAll(inboxDir, 0755)
			path := filepath.Join(inboxDir, fmt.Sprintf("%d-%s.%s", time.Now().UnixMilli(), photo.UniqueID, ext))
			// NOTE: no size limit; Telegram Bot API caps photos at 20MB.
			data, err := io.ReadAll(reader)
			if err != nil {
				return "", err
			}
			return path, os.WriteFile(path, data, 0644)
		}, extra)
		return nil
	})

	bot.Handle(tele.OnDocument, func(c tele.Context) error {
		doc := c.Message().Document
		caption := c.Message().Caption
		if caption == "" {
			caption = fmt.Sprintf("(document: %s)", doc.FileName)
		}
		handleInbound(c.Message(), caption, nil, map[string]string{
			"file_id":   doc.FileID,
			"file_name": doc.FileName,
			"file_type": "document",
		})
		return nil
	})

	bot.Handle(tele.OnVoice, func(c tele.Context) error {
		voice := c.Message().Voice
		caption := c.Message().Caption
		if caption == "" {
			caption = "(voice message)"
		}
		handleInbound(c.Message(), caption, nil, map[string]string{
			"file_id":   voice.FileID,
			"file_type": "voice",
		})
		return nil
	})

	bot.Handle(tele.OnVideo, func(c tele.Context) error {
		video := c.Message().Video
		caption := c.Message().Caption
		if caption == "" {
			caption = "(video)"
		}
		handleInbound(c.Message(), caption, nil, map[string]string{
			"file_id":   video.FileID,
			"file_type": "video",
		})
		return nil
	})

	bot.Handle(tele.OnAudio, func(c tele.Context) error {
		audio := c.Message().Audio
		caption := c.Message().Caption
		if caption == "" {
			caption = fmt.Sprintf("(audio: %s)", audio.FileName)
		}
		handleInbound(c.Message(), caption, nil, map[string]string{
			"file_id":   audio.FileID,
			"file_name": audio.FileName,
			"file_type": "audio",
		})
		return nil
	})

	bot.Handle(&tele.InlineButton{Unique: "perm_allow"}, func(c tele.Context) error {
		handlePermissionDecision(c, true)
		return nil
	})
	bot.Handle(&tele.InlineButton{Unique: "perm_deny"}, func(c tele.Context) error {
		handlePermissionDecision(c, false)
		return nil
	})
	bot.Handle(&tele.InlineButton{Unique: "qopt"}, func(c tele.Context) error {
		handleQuestionCallback(c, false)
		return nil
	})
	bot.Handle(&tele.InlineButton{Unique: "qskip"}, func(c tele.Context) error {
		handleQuestionCallback(c, true)
		return nil
	})
	bot.Handle(&tele.InlineButton{Unique: "hook_allow"}, func(c tele.Context) error {
		handleHookPermCallback(c, "allow", false)
		return nil
	})
	bot.Handle(&tele.InlineButton{Unique: "hook_deny"}, func(c tele.Context) error {
		handleHookPermCallback(c, "deny", false)
		return nil
	})
	bot.Handle(&tele.InlineButton{Unique: "hook_allow_all"}, func(c tele.Context) error {
		handleHookPermCallback(c, "allow", true)
		return nil
	})
	bot.Handle(&tele.InlineButton{Unique: "hook_skip"}, func(c tele.Context) error {
		handleHookPermCallback(c, "", false)
		return nil
	})
	bot.Handle(&tele.InlineButton{Unique: "stop_reply"}, func(c tele.Context) error {
		handleStopReplyButton(c)
		return nil
	})
	bot.Handle(&tele.InlineButton{Unique: "stop_finish"}, func(c tele.Context) error {
		handleStopFinishButton(c)
		return nil
	})

	stopTicker := make(chan struct{})
	if !staticMode {
		go func() {
			ticker := time.NewTicker(5 * time.Second)
			defer ticker.Stop()
			for {
				select {
				case <-ticker.C:
					checkApprovals()
					pruneStalePermissions()
				case <-stopTicker:
					return
				}
			}
		}()
	}

	hookLn := startHookListener()
	if !singleUser {
		startDashboard()
	}

	go bot.Start()

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	done := make(chan struct{})
	go func() {
		runMCP()
		close(done)
	}()
	select {
	case <-sig:
	case <-done:
	}
	close(stopTicker)
	if hookLn != nil {
		hookLn.Close()
		_ = os.Remove(hookSocketPath())
	}
	_ = os.Remove(filepath.Join(stateDir, "single_user"))
	bot.Stop()
}
