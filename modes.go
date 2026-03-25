package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	tele "gopkg.in/telebot.v3"
)

var modeMu sync.Mutex

func handleSessionStartRelay(req HookRequest) any {
	sessionID := req.SessionID
	if sessionID == "" {
		if sid, ok := req.ToolInput["session_id"].(string); ok {
			sessionID = sid
		}
	}
	if sessionID == "" {
		sessionID = fmt.Sprintf("unknown-%d", time.Now().UnixMilli())
	}
	logf("session-start: id=%s cwd=%s", sessionID, req.CWD)
	cwd := req.CWD
	project := ""
	if cwd != "" {
		project = filepath.Base(cwd)
	}

	sess := &SessionRecord{
		ID:        sessionID,
		CWD:       cwd,
		Project:   project,
		StartedAt: time.Now().UTC().Format(time.RFC3339),
		Status:    "active",
	}
	dbSaveSession(sess)
	wsBroadcast("session", sessionID, sess)

	if readMode() == "remote" {
		accessMu.Lock()
		access := loadAccess()
		accessMu.Unlock()
		text := fmt.Sprintf("🚀 <b>New session</b> — <i>%s</i>", htmlEscape(project))
		for _, uid := range access.AllowFrom {
			chat := &tele.Chat{ID: parseChatID(uid)}
			_, _ = bot.Send(chat, text, tele.ModeHTML)
		}
	}

	modeStr := readMode()
	return map[string]any{
		"systemMessage": fmt.Sprintf("Telegram channel is active (mode: %s). Project: %s", modeStr, project),
	}
}

func readMode() string {
	modeMu.Lock()
	defer modeMu.Unlock()
	data, err := os.ReadFile(filepath.Join(stateDir, "mode"))
	if err != nil {
		return "local"
	}
	mode := strings.TrimSpace(string(data))
	if mode == "remote" || mode == "local" {
		return mode
	}
	return "local"
}

func writeMode(mode string) {
	modeMu.Lock()
	defer modeMu.Unlock()
	_ = os.MkdirAll(stateDir, 0700)
	_ = os.WriteFile(filepath.Join(stateDir, "mode"), []byte(mode+"\n"), 0600)
}

func isSingleUser() bool {
	_, err := os.Stat(filepath.Join(stateDir, "single_user"))
	return err == nil
}

func modeCommand(args []string) {
	if len(args) == 0 {
		fmt.Println(readMode())
		return
	}
	switch args[0] {
	case "remote", "on":
		writeMode("remote")
		fmt.Println("remote")
	case "local", "off":
		writeMode("local")
		fmt.Println("local")
	case "toggle":
		if readMode() == "remote" {
			writeMode("local")
			fmt.Println("local")
		} else {
			writeMode("remote")
			fmt.Println("remote")
		}
	case "status":
		fmt.Println(readMode())
	default:
		fmt.Fprintf(os.Stderr, "usage: cc-telegram mode [remote|local|toggle|on|off|status]\n")
		os.Exit(1)
	}
}

func stopHookMode() {
	data, err := io.ReadAll(os.Stdin)
	if err != nil || len(data) == 0 {
		os.Exit(0)
	}

	sockPath := hookSocketPath()
	conn, err := net.DialTimeout("unix", sockPath, 5*time.Second)
	if err != nil {
		os.Exit(0)
	}
	defer conn.Close()
	// Stop hooks can wait a long time for user reply.
	conn.SetDeadline(time.Now().Add(6 * time.Hour))

	// Wrap as a hook request with tool_name "Stop"
	var raw map[string]any
	_ = json.Unmarshal(data, &raw)
	raw["tool_name"] = "Stop"
	wrapped, _ := json.Marshal(raw)
	conn.Write(wrapped)
	conn.Write([]byte("\n"))

	scanner := bufio.NewScanner(conn)
	scanner.Buffer(make([]byte, 64*1024), 64*1024)
	if scanner.Scan() {
		line := scanner.Text()
		if line == "" || line == "null" || line == "{}" {
			os.Exit(0)
		}
		// Check for reply injection (exit 2 + stderr)
		var resp map[string]any
		if err := json.Unmarshal([]byte(line), &resp); err == nil {
			if reply, ok := resp["reply"].(string); ok && reply != "" {
				fmt.Fprint(os.Stderr, reply)
				os.Exit(2)
			}
		}
		os.Stdout.Write([]byte(line))
	}
}

func sessionHookMode() {
	data, err := io.ReadAll(os.Stdin)
	if err != nil || len(data) == 0 {
		os.Exit(0)
	}
	fmt.Fprintf(os.Stderr, "session hook: raw input: %s\n", string(data))

	sockPath := hookSocketPath()
	conn, err := net.DialTimeout("unix", sockPath, 5*time.Second)
	if err != nil {
		os.Exit(0)
	}
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(10 * time.Second))

	var raw map[string]any
	_ = json.Unmarshal(data, &raw)
	raw["tool_name"] = "SessionStart"
	wrapped, _ := json.Marshal(raw)
	conn.Write(wrapped)
	conn.Write([]byte("\n"))

	scanner := bufio.NewScanner(conn)
	scanner.Buffer(make([]byte, 64*1024), 64*1024)
	if scanner.Scan() {
		line := scanner.Text()
		if line != "" && line != "null" {
			os.Stdout.Write([]byte(line))
		}
	}
}

func hookMode() {
	mode := readMode()
	su := isSingleUser()
	fmt.Fprintf(os.Stderr, "hook: mode=%s single_user=%v\n", mode, su)

	if mode != "remote" && !su {
		fmt.Fprintf(os.Stderr, "hook: skipping (local, not single-user)\n")
		os.Exit(0)
	}

	data, err := io.ReadAll(os.Stdin)
	if err != nil || len(data) == 0 {
		fmt.Fprintf(os.Stderr, "hook: no stdin data\n")
		os.Exit(0)
	}
	fmt.Fprintf(os.Stderr, "hook: got %d bytes: %s\n", len(data), string(data[:min(len(data), 200)]))

	sockPath := hookSocketPath()
	conn, err := net.DialTimeout("unix", sockPath, 5*time.Second)
	if err != nil {
		// Server not running — fall through to Claude UI
		os.Exit(0)
	}
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(5 * time.Minute))

	conn.Write(data)
	conn.Write([]byte("\n"))

	scanner := bufio.NewScanner(conn)
	scanner.Buffer(make([]byte, 64*1024), 64*1024)
	if scanner.Scan() {
		line := scanner.Text()
		if line != "" && line != "null" {
			os.Stdout.Write([]byte(line))
		}
	}
}
