package main

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	tele "gopkg.in/telebot.v3"
)

type draftState struct {
	ID    int
	MsgID int // inbound message ID for reply threading
}

type PermissionRequest struct {
	RequestID    string `json:"request_id"`
	ToolName     string `json:"tool_name"`
	Description  string `json:"description"`
	InputPreview string `json:"input_preview"`
	TgMsgID      int
	TgChatID     int64
	CreatedAt    int64
}

// --- Gate ---

type gateAction int

const (
	gateDrop gateAction = iota
	gateDeliver
	gatePair
)

type gateResult struct {
	action   gateAction
	access   Access
	code     string
	isResend bool
}

func gate(msg *tele.Message) gateResult {
	accessMu.Lock()
	defer accessMu.Unlock()
	access := loadAccess()
	if pruneExpired(&access) {
		saveAccess(&access)
	}

	if access.DMPolicy == "disabled" {
		return gateResult{action: gateDrop}
	}
	if msg.Sender == nil {
		return gateResult{action: gateDrop}
	}
	senderID := strconv.FormatInt(msg.Sender.ID, 10)

	if msg.Chat.Type == tele.ChatPrivate {
		for _, id := range access.AllowFrom {
			if id == senderID {
				return gateResult{action: gateDeliver, access: access}
			}
		}
		if access.DMPolicy == "allowlist" {
			return gateResult{action: gateDrop}
		}
		// Pairing mode — check for existing code
		for code, p := range access.Pending {
			if p.SenderID == senderID {
				if p.Replies >= 2 {
					return gateResult{action: gateDrop}
				}
				p.Replies++
				access.Pending[code] = p
				saveAccess(&access)
				return gateResult{action: gatePair, code: code, isResend: true}
			}
		}
		if len(access.Pending) >= 3 {
			return gateResult{action: gateDrop}
		}
		code := generatePairingCode()
		now := time.Now().UnixMilli()
		access.Pending[code] = PendingEntry{
			SenderID:  senderID,
			ChatID:    strconv.FormatInt(msg.Chat.ID, 10),
			CreatedAt: now,
			ExpiresAt: now + 60*60*1000,
			Replies:   1,
		}
		saveAccess(&access)
		return gateResult{action: gatePair, code: code}
	}

	if msg.Chat.Type == tele.ChatGroup || msg.Chat.Type == tele.ChatSuperGroup {
		groupID := strconv.FormatInt(msg.Chat.ID, 10)
		policy, ok := access.Groups[groupID]
		if !ok {
			return gateResult{action: gateDrop}
		}
		if len(policy.AllowFrom) > 0 {
			found := false
			for _, id := range policy.AllowFrom {
				if id == senderID {
					found = true
					break
				}
			}
			if !found {
				return gateResult{action: gateDrop}
			}
		}
		// TS defaults to true when missing
		requireMention := true
		if policy.RequireMention != nil {
			requireMention = *policy.RequireMention
		}
		if requireMention && !isMentioned(msg, access.MentionPatterns) {
			return gateResult{action: gateDrop}
		}
		return gateResult{action: gateDeliver, access: access}
	}

	return gateResult{action: gateDrop}
}

// --- Telegram inbound ---

func handleInbound(msg *tele.Message, text string, downloadImage func() (string, error), extraMeta ...map[string]string) {
	result := gate(msg)
	if result.action == gateDrop {
		return
	}

	if result.action == gatePair {
		lead := "Pairing required"
		if result.isResend {
			lead = "Still pending"
		}
		_, _ = bot.Send(msg.Chat, fmt.Sprintf("%s — run in Claude Code:\n\n/telegram:access pair %s", lead, result.code))
		return
	}

	access := result.access
	chatID := strconv.FormatInt(msg.Chat.ID, 10)

	// Text waiter intercept: stop reply flow is waiting for a text message.
	textWaiterMu.Lock()
	waiter, hasWaiter := textWaiters[chatID]
	textWaiterMu.Unlock()
	if hasWaiter {
		waiter <- text
		return
	}

	// Permission-reply intercept: "yes xxxxx" or "no xxxxx" for a pending request.
	// Sender is already gate()-approved so we trust the reply.
	if m := permissionReplyRE.FindStringSubmatch(text); m != nil {
		behavior := "deny"
		emoji := "❌"
		if strings.HasPrefix(strings.ToLower(m[1]), "y") {
			behavior = "allow"
			emoji = "✅"
		}
		writeJSON(jrpcNotification{
			JSONRPC: "2.0",
			Method:  "notifications/claude/channel/permission",
			Params: map[string]any{
				"request_id": strings.ToLower(m[2]),
				"behavior":   behavior,
			},
		})
		if msg.ID != 0 {
			go setReaction(chatID, msg.ID, emoji)
		}
		return
	}

	// Copy sender to avoid capturing telebot's potentially reused pointer.
	sender := &tele.User{ID: msg.Sender.ID, Username: msg.Sender.Username, FirstName: msg.Sender.FirstName}
	msgID := msg.ID
	msgChatID := msg.Chat.ID

	// Cancel any stale draft from a previous unanswered message.
	draftMu.Lock()
	if oldDraft, ok := drafts[chatID]; ok {
		go func() { _ = bot.SendMessageDraft(sender, oldDraft.ID, "") }()
	}
	// Show a persistent "thinking" draft threaded under the user's message.
	draftID := generateDraftID()
	drafts[chatID] = draftState{ID: draftID, MsgID: msgID}
	draftMu.Unlock()
	go func() {
		_ = bot.SendMessageDraft(sender, draftID, "·",
			&tele.SendOptions{ReplyTo: &tele.Message{ID: msgID}},
		)
	}()
	go func() { _ = bot.Notify(&tele.Chat{ID: msgChatID}, tele.Typing) }()

	if access.AckReaction != "" {
		ack := access.AckReaction
		id := msg.ID
		go func() { setReaction(chatID, id, ack) }()
	}

	var imagePath string
	if downloadImage != nil {
		path, err := downloadImage()
		if err != nil {
			logf("photo download failed: %v", err)
		} else {
			imagePath = path
		}
	}

	meta := map[string]string{
		"chat_id": chatID,
		"user_id": strconv.FormatInt(sender.ID, 10),
		"ts":      time.Unix(msg.Unixtime, 0).UTC().Format(time.RFC3339),
	}
	if sender.Username != "" {
		meta["user"] = sender.Username
	} else {
		meta["user"] = strconv.FormatInt(sender.ID, 10)
	}
	if msgID != 0 {
		meta["message_id"] = strconv.Itoa(msgID)
	}
	if imagePath != "" {
		meta["image_path"] = imagePath
	}
	if len(extraMeta) > 0 {
		for k, v := range extraMeta[0] {
			meta[k] = v
		}
	}

	sendChannelNotification(text, meta)
}

func checkApprovals() {
	entries, err := os.ReadDir(approvedDir)
	if err != nil || len(entries) == 0 {
		return
	}
	for _, entry := range entries {
		senderID := entry.Name()
		f := filepath.Join(approvedDir, senderID)
		chat := &tele.Chat{ID: parseChatID(senderID)}
		_, err := bot.Send(chat, "Paired! Say hi to Claude.")
		if err != nil {
			logf("failed to send approval confirm: %v", err)
		}
		_ = os.Remove(f)
	}
}
