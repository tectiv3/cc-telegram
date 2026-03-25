package main

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"time"

	"github.com/gorilla/websocket"
	tele "gopkg.in/telebot.v3"
)

func generateToken() string {
	buf := make([]byte, 16)
	rand.Read(buf)
	return hex.EncodeToString(buf)
}

func startDashboard() {
	dashToken = generateToken()
	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("ok"))
	})
	mux.HandleFunc("/", handleDashboardPage)
	mux.HandleFunc("/ws", handleWS)
	mux.HandleFunc("/api/state", authWrap(handleAPIState))
	mux.HandleFunc("/api/callback", authWrap(handleAPICallback))
	mux.HandleFunc("/api/mode", authWrap(handleAPIMode))
	mux.HandleFunc("/api/archive", authWrap(handleAPIArchive))
	mux.HandleFunc("/api/events", authWrap(handleAPIEvents))

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		logf("dashboard: listen failed: %v", err)
		return
	}
	addr := ln.Addr().String()
	dashURL := fmt.Sprintf("http://%s?token=%s", addr, dashToken)
	logf("dashboard: %s", dashURL)

	// Write port file so other tools (sonar) can discover us.
	_ = os.WriteFile(filepath.Join(stateDir, "http.port"), []byte(addr+"\n"), 0600)

	go func() { _ = http.Serve(ln, mux) }()

	// Send login link to Telegram after bot is ready.
	go func() {
		time.Sleep(2 * time.Second)
		accessMu.Lock()
		access := loadAccess()
		accessMu.Unlock()
		for _, uid := range access.AllowFrom {
			chat := &tele.Chat{ID: parseChatID(uid)}
			_, _ = bot.Send(chat, fmt.Sprintf("🖥 Dashboard: %s", dashURL))
		}
	}()
}

func authWrap(handler http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if c, err := r.Cookie("cc-tg-auth"); err == nil && c.Value == dashToken {
			handler(w, r)
			return
		}
		http.Error(w, "Unauthorized", http.StatusUnauthorized)
	}
}

func handleDashboardPage(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/" {
		http.NotFound(w, r)
		return
	}
	if t := r.URL.Query().Get("token"); t == dashToken {
		http.SetCookie(w, &http.Cookie{
			Name: "cc-tg-auth", Value: dashToken, Path: "/",
			HttpOnly: true, MaxAge: 30 * 24 * 3600,
		})
		http.Redirect(w, r, "/", http.StatusFound)
		return
	}
	if c, err := r.Cookie("cc-tg-auth"); err != nil || c.Value != dashToken {
		http.Error(w, "Unauthorized — use the login link from the terminal", http.StatusUnauthorized)
		return
	}
	data, _ := dashboardHTML.ReadFile("web/index.html")
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Write(data)
}

func handleWS(w http.ResponseWriter, r *http.Request) {
	if c, err := r.Cookie("cc-tg-auth"); err != nil || c.Value != dashToken {
		http.Error(w, "Unauthorized", http.StatusUnauthorized)
		return
	}
	conn, err := wsUpgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	wsClientsMu.Lock()
	wsClients[conn] = true
	wsClientsMu.Unlock()

	defer func() {
		wsClientsMu.Lock()
		delete(wsClients, conn)
		wsClientsMu.Unlock()
		conn.Close()
	}()

	for {
		if _, _, err := conn.ReadMessage(); err != nil {
			break
		}
	}
}

func wsBroadcast(eventType, id string, data any) {
	msg, _ := json.Marshal(map[string]any{"type": eventType, "id": id, "data": data})
	wsClientsMu.Lock()
	var failed []*websocket.Conn
	for conn := range wsClients {
		if err := conn.WriteMessage(websocket.TextMessage, msg); err != nil {
			failed = append(failed, conn)
		}
	}
	for _, conn := range failed {
		delete(wsClients, conn)
	}
	wsClientsMu.Unlock()
	// Let handleWS's defer handle conn.Close()
}

func handleAPIState(w http.ResponseWriter, r *http.Request) {
	active := dbActiveSessions()
	sessions := map[string]*SessionRecord{}
	for i := range active {
		sessions[active[i].ID] = &active[i]
	}
	recent := dbRecentSessions(20)

	pending := map[string]any{}
	hookPermMu.Lock()
	for id, hp := range pendingHookPerms {
		inputJSON, _ := json.Marshal(map[string]any{}) // placeholder
		preview := formatInputPreview(hp.ToolName, string(inputJSON))
		pending[id] = map[string]any{
			"type": "permission", "id": id, "tool": hp.ToolName,
			"preview": preview, "has_suggestions": len(hp.PermissionSuggestions) > 0,
		}
	}
	hookPermMu.Unlock()

	questionMu.Lock()
	for id, pq := range pendingQuestions {
		opts := make([]map[string]string, len(pq.Options))
		for i, o := range pq.Options {
			opts[i] = map[string]string{"label": o.Label, "description": o.Description}
		}
		pending[id] = map[string]any{
			"type": "question", "id": id, "options": opts,
		}
	}
	questionMu.Unlock()

	stopMu.Lock()
	for id := range pendingStops {
		pending[id] = map[string]any{"type": "stop", "id": id}
	}
	stopMu.Unlock()

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{
		"mode": readMode(), "sessions": sessions, "pending": pending, "recent": recent,
	})
}

func handleAPICallback(w http.ResponseWriter, r *http.Request) {
	if r.Method != "POST" {
		http.Error(w, "POST only", http.StatusMethodNotAllowed)
		return
	}
	var req struct {
		ID          string `json:"id"`
		Action      string `json:"action"`
		OptionIndex int    `json:"option_index"`
		Text        string `json:"text"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "bad JSON", http.StatusBadRequest)
		return
	}

	result, err := dispatchWebCallback(req.ID, req.Action, req.OptionIndex, req.Text)
	if err != nil {
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]string{"result": result})
}

func dispatchWebCallback(id, action string, optIdx int, text string) (string, error) {
	// Check hook permissions
	hookPermMu.Lock()
	if hp, ok := pendingHookPerms[id]; ok {
		delete(pendingHookPerms, id)
		hookPermMu.Unlock()
		answer := &HookPermissionAnswer{}
		label := "Skipped"
		emoji := "🔧"
		switch action {
		case "allow":
			answer.Behavior = "allow"
			label = "Allowed"
			emoji = "✅"
		case "deny":
			answer.Behavior = "deny"
			label = "Denied"
			emoji = "❌"
		case "allow_all":
			answer.Behavior = "allow"
			answer.UpdatedPermissions = hp.PermissionSuggestions
			label = "Allowed All"
			emoji = "🔓"
		}
		hp.AnswerCh <- answer
		_, _ = bot.Edit(&tele.Message{ID: hp.TgMsgID, Chat: &tele.Chat{ID: hp.TgChatID}},
			fmt.Sprintf("%s <b>%s</b> — <code>%s</code>", emoji, label, htmlEscape(hp.ToolName)), tele.ModeHTML)
		wsBroadcast("answered", id, map[string]string{"result": label})
		dbSaveEvent(hp.SessionID, "permission", hp.ToolName, hp.Preview, label)
		return label, nil
	}
	hookPermMu.Unlock()

	// Check questions
	questionMu.Lock()
	if pq, ok := pendingQuestions[id]; ok {
		delete(pendingQuestions, id)
		questionMu.Unlock()
		if action == "qskip" {
			pq.AnswerCh <- ""
			_, _ = bot.Edit(&tele.Message{ID: pq.TgMsgID, Chat: &tele.Chat{ID: pq.TgChatID}},
				"🔧 <b>Delegated to UI</b>", tele.ModeHTML)
			wsBroadcast("answered", id, map[string]string{"result": "Skipped"})
			return "Skipped", nil
		}
		if optIdx >= 0 && optIdx < len(pq.Options) {
			answer := pq.Options[optIdx].Label
			pq.AnswerCh <- answer
			_, _ = bot.Edit(&tele.Message{ID: pq.TgMsgID, Chat: &tele.Chat{ID: pq.TgChatID}},
				fmt.Sprintf("✅ <b>Answered</b> — %s", htmlEscape(answer)), tele.ModeHTML)
			wsBroadcast("answered", id, map[string]string{"result": answer})
			return answer, nil
		}
		pq.AnswerCh <- ""
		return "Invalid option", nil
	}
	questionMu.Unlock()

	// Check stops
	stopMu.Lock()
	if ps, ok := pendingStops[id]; ok {
		if action == "finish" {
			delete(pendingStops, id)
			stopMu.Unlock()
			ps.AnswerCh <- &StopAnswer{}
			_, _ = bot.Edit(&tele.Message{ID: ps.TgMsgID, Chat: &tele.Chat{ID: ps.TgChatID}},
				"✅ <b>Session finished</b>", tele.ModeHTML)
			wsBroadcast("answered", id, map[string]string{"result": "Finished"})
			return "Finished", nil
		}
		if action == "reply" && text != "" {
			delete(pendingStops, id)
			stopMu.Unlock()
			ps.AnswerCh <- &StopAnswer{Reply: text}
			short := text
			if len(short) > 30 {
				short = short[:30] + "..."
			}
			_, _ = bot.Edit(&tele.Message{ID: ps.TgMsgID, Chat: &tele.Chat{ID: ps.TgChatID}},
				fmt.Sprintf("💬 <b>Replied</b> — %s", htmlEscape(short)), tele.ModeHTML)
			wsBroadcast("answered", id, map[string]string{"result": "Replied"})
			return "Replied", nil
		}
		stopMu.Unlock()
		return "", fmt.Errorf("invalid stop action")
	}
	stopMu.Unlock()

	// Check MCP channel permissions
	permMu.Lock()
	if pp, ok := pendingPerms[id]; ok {
		delete(pendingPerms, id)
		permMu.Unlock()
		behavior := "deny"
		label := "Denied"
		emoji := "❌"
		if action == "allow" {
			behavior = "allow"
			label = "Allowed"
			emoji = "✅"
		}
		writeJSON(jrpcNotification{
			JSONRPC: "2.0",
			Method:  "notifications/claude/channel/permission",
			Params:  map[string]any{"request_id": pp.RequestID, "behavior": behavior},
		})
		_, _ = bot.Edit(&tele.Message{ID: pp.TgMsgID, Chat: &tele.Chat{ID: pp.TgChatID}},
			fmt.Sprintf("%s <b>%s</b> — <code>%s</code>", emoji, label, htmlEscape(pp.ToolName)), tele.ModeHTML)
		wsBroadcast("answered", id, map[string]string{"result": label})
		return label, nil
	}
	permMu.Unlock()

	return "", fmt.Errorf("not found")
}

func handleAPIArchive(w http.ResponseWriter, r *http.Request) {
	if r.Method != "POST" {
		http.Error(w, "POST only", http.StatusMethodNotAllowed)
		return
	}
	var req struct {
		ID string `json:"id"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.ID == "" {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	if err := dbArchiveSession(req.ID); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]string{"result": "archived"})
}

func handleAPIEvents(w http.ResponseWriter, r *http.Request) {
	sid := r.URL.Query().Get("session_id")
	if sid == "" {
		http.Error(w, "session_id required", http.StatusBadRequest)
		return
	}
	events := dbSessionEvents(sid)
	if events == nil {
		events = []EventRecord{}
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(events)
}

func handleAPIMode(w http.ResponseWriter, r *http.Request) {
	if r.Method != "POST" {
		http.Error(w, "POST only", http.StatusMethodNotAllowed)
		return
	}
	if readMode() == "remote" {
		writeMode("local")
	} else {
		writeMode("remote")
	}
	mode := readMode()
	wsBroadcast("mode", "", mode)
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]string{"mode": mode})
}
