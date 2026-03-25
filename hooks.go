package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	tele "gopkg.in/telebot.v3"
)

// --- Hook IPC types ---

type HookRequest struct {
	ToolName              string         `json:"tool_name"`
	ToolInput             map[string]any `json:"tool_input"`
	SessionID             string         `json:"session_id"`
	CWD                   string         `json:"cwd"`
	PermissionSuggestions []any          `json:"permission_suggestions,omitempty"`
}

type HookQuestion struct {
	Question    string       `json:"question"`
	Options     []HookOption `json:"options"`
	MultiSelect bool         `json:"multiSelect"`
	Header      string       `json:"header"`
}

type HookOption struct {
	Label       string `json:"label"`
	Description string `json:"description"`
}

type PendingQuestion struct {
	CallbackID string
	TgMsgID    int
	TgChatID   int64
	Options    []HookOption
	AnswerCh   chan string // receives selected label, or "" for skip
}

type PendingHookPermission struct {
	CallbackID            string
	TgMsgID               int
	TgChatID              int64
	ToolName              string
	Preview               string
	SessionID             string
	PermissionSuggestions []any
	AnswerCh              chan *HookPermissionAnswer
}

type HookPermissionAnswer struct {
	Behavior           string // "allow", "deny", or "" (skip)
	UpdatedPermissions []any  // non-nil only for "allow all"
}

// --- Hook socket IPC ---

func hookSocketPath() string {
	return filepath.Join(stateDir, "hook.sock")
}

// NOTE: socket has no auth beyond filesystem permissions. Any local process can connect.
// Acceptable for single-user; add SO_PEERCRED check if multi-user.
func startHookListener() net.Listener {
	sockPath := hookSocketPath()
	_ = os.Remove(sockPath)
	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		logf("hook socket listen failed: %v", err)
		return nil
	}
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go handleHookConnection(conn)
		}
	}()
	return ln
}

func handleHookConnection(conn net.Conn) {
	defer conn.Close()
	// Short deadline for initial read; extended per tool type below.
	conn.SetDeadline(time.Now().Add(30 * time.Second))

	scanner := bufio.NewScanner(conn)
	scanner.Buffer(make([]byte, 256*1024), 256*1024)
	if !scanner.Scan() {
		return
	}

	var req HookRequest
	if err := json.Unmarshal(scanner.Bytes(), &req); err != nil {
		logf("hook: bad request: %v", err)
		return
	}

	// Extend deadline based on how long the handler may block.
	switch req.ToolName {
	case "Stop":
		conn.SetDeadline(time.Now().Add(6 * time.Hour))
	case "SessionStart":
		conn.SetDeadline(time.Now().Add(10 * time.Second))
	default:
		conn.SetDeadline(time.Now().Add(5 * time.Minute))
	}

	su := isSingleUser()

	var resp any
	switch req.ToolName {
	case "AskUserQuestion":
		questions := extractQuestions(req.ToolInput)
		if len(questions) == 0 {
			return
		}
		resp = handleQuestionRelay(req, questions)
	case "Stop":
		if su {
			return
		}
		resp = handleStopRelay(req)
	case "SessionStart":
		if su {
			return
		}
		resp = handleSessionStartRelay(req)
	default:
		resp = handlePermissionRelay(req)
	}

	data, _ := json.Marshal(resp)
	conn.Write(data)
	conn.Write([]byte("\n"))
}

func extractQuestions(toolInput map[string]any) []HookQuestion {
	raw, ok := toolInput["questions"]
	if !ok {
		return nil
	}
	// Re-marshal and unmarshal to convert from map[string]any to typed struct.
	data, err := json.Marshal(raw)
	if err != nil {
		logf("hook: failed to marshal questions: %v", err)
		return nil
	}
	var questions []HookQuestion
	if err := json.Unmarshal(data, &questions); err != nil {
		logf("hook: failed to parse questions: %v", err)
		return nil
	}
	return questions
}

func handleQuestionRelay(req HookRequest, questions []HookQuestion) any {
	accessMu.Lock()
	access := loadAccess()
	accessMu.Unlock()

	if len(access.AllowFrom) == 0 {
		return nil
	}
	targetChatID := parseChatID(access.AllowFrom[0])

	answers := map[string]any{}
	for _, q := range questions {
		answer := askQuestionViaTelegram(targetChatID, q)
		if answer == "" {
			return nil
		}
		answers[q.Question] = answer
	}

	return map[string]any{
		"hookSpecificOutput": map[string]any{
			"hookEventName": "PermissionRequest",
			"decision": map[string]any{
				"behavior":     "allow",
				"updatedInput": map[string]any{"answers": answers},
			},
		},
	}
}

func askQuestionViaTelegram(chatID int64, q HookQuestion) string {
	// Format message
	var parts []string
	parts = append(parts, "📋 <b>Question</b>")
	if q.Header != "" {
		parts = append(parts, "<i>"+htmlEscape(q.Header)+"</i>")
	}
	parts = append(parts, "")
	parts = append(parts, "<b>"+htmlEscape(q.Question)+"</b>")
	parts = append(parts, "")
	for i, opt := range q.Options {
		line := fmt.Sprintf("%d. <b>%s</b>", i+1, htmlEscape(opt.Label))
		if opt.Description != "" {
			line += " — " + htmlEscape(opt.Description)
		}
		parts = append(parts, line)
	}
	text := strings.Join(parts, "\n")

	// Build inline keyboard
	callbackID := generatePairingCode()
	var rows [][]tele.InlineButton
	for i, opt := range q.Options {
		label := opt.Label
		if len(label) > 30 {
			label = label[:28] + ".."
		}
		rows = append(rows, []tele.InlineButton{
			{Unique: "qopt", Text: fmt.Sprintf("%d. %s", i+1, label), Data: fmt.Sprintf("%s:%d", callbackID, i)},
		})
	}
	rows = append(rows, []tele.InlineButton{
		{Unique: "qskip", Text: "🔧 Skip to UI", Data: callbackID},
	})
	markup := &tele.ReplyMarkup{InlineKeyboard: rows}

	chat := &tele.Chat{ID: chatID}
	msg, err := bot.Send(chat, text, &tele.SendOptions{
		ParseMode:   tele.ModeHTML,
		ReplyMarkup: markup,
	})
	if err != nil {
		logf("question: failed to send: %v", err)
		return ""
	}

	answerCh := make(chan string, 1)
	pq := &PendingQuestion{
		CallbackID: callbackID,
		TgMsgID:    msg.ID,
		TgChatID:   chatID,
		Options:    q.Options,
		AnswerCh:   answerCh,
	}
	questionMu.Lock()
	pendingQuestions[callbackID] = pq
	questionMu.Unlock()

	opts := make([]map[string]string, len(q.Options))
	for i, o := range q.Options {
		opts[i] = map[string]string{"label": o.Label, "description": o.Description}
	}
	wsBroadcast("question", callbackID, map[string]any{
		"question": q.Question, "header": q.Header, "options": opts,
	})

	defer func() {
		questionMu.Lock()
		delete(pendingQuestions, callbackID)
		questionMu.Unlock()
	}()

	select {
	case answer := <-answerCh:
		return answer
	case <-time.After(5 * time.Minute):
		_, _ = bot.Edit(&tele.Message{ID: msg.ID, Chat: chat},
			"⏰ <b>Question expired</b>\n\n"+htmlEscape(q.Question), tele.ModeHTML)
		return ""
	}
}

func handleQuestionCallback(c tele.Context, skip bool) {
	data := c.Callback().Data
	var callbackID string
	var optIndex int

	if skip {
		callbackID = data
	} else {
		idx := strings.LastIndex(data, ":")
		if idx < 0 {
			_ = bot.Respond(c.Callback(), &tele.CallbackResponse{Text: "Invalid callback"})
			return
		}
		callbackID = data[:idx]
		optIndex, _ = strconv.Atoi(data[idx+1:])
	}

	// Delete from map first to prevent double-tap.
	questionMu.Lock()
	pq, ok := pendingQuestions[callbackID]
	if ok {
		delete(pendingQuestions, callbackID)
	}
	questionMu.Unlock()

	if !ok {
		_ = bot.Respond(c.Callback(), &tele.CallbackResponse{Text: "Expired or already answered."})
		return
	}

	if skip {
		pq.AnswerCh <- ""
		_ = bot.Respond(c.Callback(), &tele.CallbackResponse{Text: "Skipped"})
		_, _ = bot.Edit(&tele.Message{ID: pq.TgMsgID, Chat: &tele.Chat{ID: pq.TgChatID}},
			"🔧 <b>Delegated to UI</b>", tele.ModeHTML)
		wsBroadcast("answered", callbackID, map[string]string{"result": "Skipped"})
		return
	}

	if optIndex < 0 || optIndex >= len(pq.Options) {
		pq.AnswerCh <- ""
		_ = bot.Respond(c.Callback(), &tele.CallbackResponse{Text: "Invalid option"})
		return
	}

	answer := pq.Options[optIndex].Label
	pq.AnswerCh <- answer
	_ = bot.Respond(c.Callback(), &tele.CallbackResponse{Text: answer})
	_, _ = bot.Edit(&tele.Message{ID: pq.TgMsgID, Chat: &tele.Chat{ID: pq.TgChatID}},
		fmt.Sprintf("✅ <b>Answered</b> — %s", htmlEscape(answer)), tele.ModeHTML)
	wsBroadcast("answered", callbackID, map[string]string{"result": answer})
}

// --- Hook permission relay ---

func handlePermissionRelay(req HookRequest) any {
	accessMu.Lock()
	access := loadAccess()
	accessMu.Unlock()

	if len(access.AllowFrom) == 0 {
		return nil
	}
	targetChatID := parseChatID(access.AllowFrom[0])

	// Format tool input preview
	inputJSON, _ := json.Marshal(req.ToolInput)
	preview := formatInputPreview(req.ToolName, string(inputJSON))

	// Project label from CWD
	project := ""
	if req.CWD != "" {
		project = filepath.Base(req.CWD)
	}

	callbackID := generatePairingCode()

	var parts []string
	if project != "" {
		parts = append(parts, fmt.Sprintf("🔐 <b>Permission</b> — <i>%s</i> [<code>%s</code>]", htmlEscape(project), callbackID))
	} else {
		parts = append(parts, fmt.Sprintf("🔐 <b>Permission</b> [<code>%s</code>]", callbackID))
	}
	parts = append(parts, "")
	parts = append(parts, fmt.Sprintf("<b>%s</b>", htmlEscape(req.ToolName)))
	if preview != "" {
		parts = append(parts, "<code>"+htmlEscape(preview)+"</code>")
	}
	text := strings.Join(parts, "\n")

	// Build inline keyboard
	var rows [][]tele.InlineButton
	rows = append(rows, []tele.InlineButton{
		{Unique: "hook_allow", Text: "✅ Allow", Data: callbackID},
		{Unique: "hook_deny", Text: "❌ Deny", Data: callbackID},
	})
	if len(req.PermissionSuggestions) > 0 {
		rows = append(rows, []tele.InlineButton{
			{Unique: "hook_allow_all", Text: "🔓 Allow All", Data: callbackID},
			{Unique: "hook_skip", Text: "🔧 Skip to UI", Data: callbackID},
		})
	} else {
		rows = append(rows, []tele.InlineButton{
			{Unique: "hook_skip", Text: "🔧 Skip to UI", Data: callbackID},
		})
	}
	markup := &tele.ReplyMarkup{InlineKeyboard: rows}

	chat := &tele.Chat{ID: targetChatID}
	msg, err := bot.Send(chat, text, &tele.SendOptions{
		ParseMode:   tele.ModeHTML,
		ReplyMarkup: markup,
	})
	if err != nil {
		logf("hook-permission: failed to send: %v", err)
		return nil
	}

	answerCh := make(chan *HookPermissionAnswer, 1)
	hp := &PendingHookPermission{
		CallbackID:            callbackID,
		TgMsgID:               msg.ID,
		TgChatID:              targetChatID,
		ToolName:              req.ToolName,
		Preview:               preview,
		SessionID:             req.SessionID,
		PermissionSuggestions: req.PermissionSuggestions,
		AnswerCh:              answerCh,
	}
	hookPermMu.Lock()
	pendingHookPerms[callbackID] = hp
	hookPermMu.Unlock()

	wsBroadcast("permission", callbackID, map[string]any{
		"tool": req.ToolName, "preview": preview, "project": project,
		"has_suggestions": len(req.PermissionSuggestions) > 0,
	})

	defer func() {
		hookPermMu.Lock()
		delete(pendingHookPerms, callbackID)
		hookPermMu.Unlock()
	}()

	select {
	case answer := <-answerCh:
		if answer == nil || answer.Behavior == "" {
			return nil
		}
		decision := map[string]any{"behavior": answer.Behavior}
		if answer.Behavior == "deny" {
			decision["message"] = "Denied via Telegram"
		}
		if answer.UpdatedPermissions != nil {
			decision["updatedPermissions"] = answer.UpdatedPermissions
		}
		return map[string]any{
			"hookSpecificOutput": map[string]any{
				"hookEventName": "PermissionRequest",
				"decision":      decision,
			},
		}
	case <-time.After(5 * time.Minute):
		_, _ = bot.Edit(&tele.Message{ID: msg.ID, Chat: chat},
			fmt.Sprintf("⏰ <b>Expired</b> — %s", htmlEscape(req.ToolName)), tele.ModeHTML)
		return nil
	}
}

func handleHookPermCallback(c tele.Context, behavior string, includePerms bool) {
	callbackID := c.Callback().Data

	// Delete from map first to prevent double-tap.
	hookPermMu.Lock()
	hp, ok := pendingHookPerms[callbackID]
	if ok {
		delete(pendingHookPerms, callbackID)
	}
	hookPermMu.Unlock()

	if !ok {
		_ = bot.Respond(c.Callback(), &tele.CallbackResponse{Text: "Expired or already handled."})
		return
	}

	answer := &HookPermissionAnswer{Behavior: behavior}
	if includePerms && len(hp.PermissionSuggestions) > 0 {
		answer.UpdatedPermissions = hp.PermissionSuggestions
	}

	hp.AnswerCh <- answer

	emoji := "🔧"
	label := "Skipped"
	switch behavior {
	case "allow":
		if includePerms {
			emoji = "🔓"
			label = "Allowed All"
		} else {
			emoji = "✅"
			label = "Allowed"
		}
	case "deny":
		emoji = "❌"
		label = "Denied"
	}

	_ = bot.Respond(c.Callback(), &tele.CallbackResponse{Text: label})
	_, _ = bot.Edit(&tele.Message{ID: hp.TgMsgID, Chat: &tele.Chat{ID: hp.TgChatID}},
		fmt.Sprintf("%s <b>%s</b> — <code>%s</code>", emoji, label, htmlEscape(hp.ToolName)), tele.ModeHTML)
	wsBroadcast("answered", callbackID, map[string]string{"result": label})
	dbSaveEvent(hp.SessionID, "permission", hp.ToolName, hp.Preview, label)
}

// --- Stop relay ---

type PendingStop struct {
	CallbackID string
	TgMsgID    int
	TgChatID   int64
	AnswerCh   chan *StopAnswer
}

type StopAnswer struct {
	Reply string // non-empty = inject as user message (exit 2)
	// empty Reply = finish (exit 0)
}

var (
	stopMu       sync.Mutex
	pendingStops = map[string]*PendingStop{}
)

func handleStopRelay(req HookRequest) any {
	// Always persist session end.
	if req.SessionID != "" {
		dbEndSession(req.SessionID, "stopped")
		wsBroadcast("session_end", req.SessionID, nil)
	}

	// In local mode, just persist — don't send to Telegram or wait.
	if readMode() != "remote" {
		return map[string]any{}
	}

	accessMu.Lock()
	access := loadAccess()
	accessMu.Unlock()

	if len(access.AllowFrom) == 0 {
		return map[string]any{}
	}
	targetChatID := parseChatID(access.AllowFrom[0])

	project := ""
	if req.CWD != "" {
		project = filepath.Base(req.CWD)
	}

	var parts []string
	if project != "" {
		parts = append(parts, fmt.Sprintf("🛑 <b>Session stopped</b> — <i>%s</i>", htmlEscape(project)))
	} else {
		parts = append(parts, "🛑 <b>Session stopped</b>")
	}
	parts = append(parts, "")
	parts = append(parts, "Reply to continue or finish the session.")
	text := strings.Join(parts, "\n")

	callbackID := generatePairingCode()
	markup := &tele.ReplyMarkup{
		InlineKeyboard: [][]tele.InlineButton{
			{
				{Unique: "stop_reply", Text: "💬 Reply", Data: callbackID},
				{Unique: "stop_finish", Text: "✅ Finish", Data: callbackID},
			},
		},
	}

	chat := &tele.Chat{ID: targetChatID}
	msg, err := bot.Send(chat, text, &tele.SendOptions{
		ParseMode:   tele.ModeHTML,
		ReplyMarkup: markup,
	})
	if err != nil {
		logf("stop-relay: failed to send: %v", err)
		return nil
	}

	answerCh := make(chan *StopAnswer, 1)
	ps := &PendingStop{
		CallbackID: callbackID,
		TgMsgID:    msg.ID,
		TgChatID:   targetChatID,
		AnswerCh:   answerCh,
	}
	stopMu.Lock()
	pendingStops[callbackID] = ps
	stopMu.Unlock()

	wsBroadcast("stop", callbackID, map[string]string{"project": project})

	defer func() {
		stopMu.Lock()
		delete(pendingStops, callbackID)
		stopMu.Unlock()
	}()

	select {
	case answer := <-answerCh:
		if answer != nil && answer.Reply != "" {
			return map[string]string{"reply": answer.Reply}
		}
		return map[string]any{}
	case <-time.After(6 * time.Hour):
		_, _ = bot.Edit(&tele.Message{ID: msg.ID, Chat: chat},
			"⏰ <b>Stop hook expired</b>", tele.ModeHTML)
		return map[string]any{}
	}
}

func handleStopReplyButton(c tele.Context) {
	callbackID := c.Callback().Data

	// Delete from map immediately to prevent Finish button from racing.
	stopMu.Lock()
	ps, ok := pendingStops[callbackID]
	if ok {
		delete(pendingStops, callbackID)
	}
	stopMu.Unlock()

	if !ok {
		_ = bot.Respond(c.Callback(), &tele.CallbackResponse{Text: "Expired or already handled."})
		return
	}

	_ = bot.Respond(c.Callback(), &tele.CallbackResponse{Text: "Send your reply..."})

	_, _ = bot.Edit(&tele.Message{ID: ps.TgMsgID, Chat: &tele.Chat{ID: ps.TgChatID}},
		"🛑 <b>Session stopped</b>\n\n⏳ Waiting for your reply...", tele.ModeHTML)

	replyCh := make(chan string, 1)
	chatID := strconv.FormatInt(ps.TgChatID, 10)
	textWaiterMu.Lock()
	textWaiters[chatID] = replyCh
	textWaiterMu.Unlock()

	defer func() {
		textWaiterMu.Lock()
		delete(textWaiters, chatID)
		textWaiterMu.Unlock()
	}()

	select {
	case reply := <-replyCh:
		ps.AnswerCh <- &StopAnswer{Reply: reply}
		short := reply
		if len(short) > 30 {
			short = short[:30] + "..."
		}
		_, _ = bot.Edit(&tele.Message{ID: ps.TgMsgID, Chat: &tele.Chat{ID: ps.TgChatID}},
			fmt.Sprintf("💬 <b>Replied</b> — %s", htmlEscape(short)), tele.ModeHTML)
		wsBroadcast("answered", callbackID, map[string]string{"result": "Replied"})
	case <-time.After(5 * time.Minute):
		_, _ = bot.Edit(&tele.Message{ID: ps.TgMsgID, Chat: &tele.Chat{ID: ps.TgChatID}},
			"⏰ <b>Reply timed out</b>", tele.ModeHTML)
		ps.AnswerCh <- &StopAnswer{}
		wsBroadcast("answered", callbackID, map[string]string{"result": "Timed out"})
	}
}

func handleStopFinishButton(c tele.Context) {
	callbackID := c.Callback().Data

	stopMu.Lock()
	ps, ok := pendingStops[callbackID]
	if ok {
		delete(pendingStops, callbackID)
	}
	stopMu.Unlock()

	if !ok {
		_ = bot.Respond(c.Callback(), &tele.CallbackResponse{Text: "Expired or already handled."})
		return
	}

	ps.AnswerCh <- &StopAnswer{}
	_ = bot.Respond(c.Callback(), &tele.CallbackResponse{Text: "Finished"})
	_, _ = bot.Edit(&tele.Message{ID: ps.TgMsgID, Chat: &tele.Chat{ID: ps.TgChatID}},
		"✅ <b>Session finished</b>", tele.ModeHTML)
	wsBroadcast("answered", callbackID, map[string]string{"result": "Finished"})
}

// Text waiters: stop reply flow registers a channel for a chat ID,
// handleInbound checks and diverts text there instead of forwarding to MCP.
var (
	textWaiterMu sync.Mutex
	textWaiters  = map[string]chan string{}
)
