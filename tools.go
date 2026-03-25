package main

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	tele "gopkg.in/telebot.v3"
)

func handleReply(args map[string]any) (string, bool) {
	chatID, _ := args["chat_id"].(string)
	text, _ := args["text"].(string)
	replyToStr, _ := args["reply_to"].(string)

	if err := assertAllowedChat(chatID); err != nil {
		return "reply failed: " + err.Error(), true
	}

	var files []string
	if raw, ok := args["files"].([]any); ok {
		for _, f := range raw {
			if s, ok := f.(string); ok && s != "" {
				files = append(files, s)
			}
		}
	}
	for _, f := range files {
		if err := assertSendable(f); err != nil {
			return "reply failed: " + err.Error(), true
		}
		info, err := os.Stat(f)
		if err != nil {
			return "reply failed: " + err.Error(), true
		}
		if info.Size() > maxAttachmentBytes {
			return fmt.Sprintf("reply failed: file too large: %s (%.1fMB, max 50MB)", f, float64(info.Size())/1024/1024), true
		}
	}

	accessMu.Lock()
	access := loadAccess()
	accessMu.Unlock()

	limit := maxChunkLimit
	if access.TextChunkLimit > 0 && access.TextChunkLimit < maxChunkLimit {
		limit = access.TextChunkLimit
	}
	mode := access.ChunkMode
	if mode == "" {
		mode = "length"
	}
	replyMode := access.ReplyToMode
	if replyMode == "" {
		replyMode = "first"
	}

	chunks := chunk(text, limit, mode)
	chat := &tele.Chat{ID: parseChatID(chatID)}
	var replyTo int
	if replyToStr != "" {
		replyTo, _ = strconv.Atoi(replyToStr)
	}

	// Dismiss the "thinking" draft, then send the real reply via bot.Send().
	draftMu.Lock()
	draft, hasDraft := drafts[chatID]
	delete(drafts, chatID)
	draftMu.Unlock()
	if hasDraft {
		_ = bot.SendMessageDraft(chat, draft.ID, chunks[0])
		// Use the inbound message ID for threading if caller didn't specify reply_to
		if replyTo == 0 {
			replyTo = draft.MsgID
		}
	}

	var sentIDs []int
	for i, c := range chunks {
		shouldReplyTo := replyTo != 0 && replyMode != "off" && (replyMode == "all" || i == 0)
		opts := &tele.SendOptions{ParseMode: tele.ModeHTML}
		if shouldReplyTo {
			opts.ReplyTo = &tele.Message{ID: replyTo}
		}

		msg, err := bot.Send(chat, markdownToTelegramHTML(c), opts)
		if err != nil {
			return fmt.Sprintf("reply failed after %d of %d chunk(s) sent: %s", len(sentIDs), len(chunks), err), true
		}
		sentIDs = append(sentIDs, msg.ID)
	}

	for _, f := range files {
		ext := strings.ToLower(filepath.Ext(f))
		opts := &tele.SendOptions{}
		if replyTo != 0 && replyMode != "off" {
			opts.ReplyTo = &tele.Message{ID: replyTo}
		}
		var msg *tele.Message
		var err error
		if photoExts[ext] {
			msg, err = bot.Send(chat, &tele.Photo{File: tele.FromDisk(f)}, opts)
		} else {
			msg, err = bot.Send(chat, &tele.Document{File: tele.FromDisk(f)}, opts)
		}
		if err != nil {
			return fmt.Sprintf("reply failed sending file: %s", err), true
		}
		sentIDs = append(sentIDs, msg.ID)
	}

	if len(sentIDs) == 1 {
		return fmt.Sprintf("sent (id: %d)", sentIDs[0]), false
	}
	ids := make([]string, len(sentIDs))
	for i, id := range sentIDs {
		ids[i] = strconv.Itoa(id)
	}
	return fmt.Sprintf("sent %d parts (ids: %s)", len(sentIDs), strings.Join(ids, ", ")), false
}

func handleReact(args map[string]any) (string, bool) {
	chatID, _ := args["chat_id"].(string)
	msgIDStr, _ := args["message_id"].(string)
	emoji, _ := args["emoji"].(string)

	if err := assertAllowedChat(chatID); err != nil {
		return "react failed: " + err.Error(), true
	}

	msgID, _ := strconv.Atoi(msgIDStr)
	reactionJSON, _ := json.Marshal([]map[string]string{{"type": "emoji", "emoji": emoji}})
	_, err := bot.Raw("setMessageReaction", map[string]any{
		"chat_id":    chatID,
		"message_id": msgID,
		"reaction":   json.RawMessage(reactionJSON),
	})
	if err != nil {
		return "react failed: " + err.Error(), true
	}
	return "reacted", false
}

func handleEditMessage(args map[string]any) (string, bool) {
	chatID, _ := args["chat_id"].(string)
	msgIDStr, _ := args["message_id"].(string)
	text, _ := args["text"].(string)

	if err := assertAllowedChat(chatID); err != nil {
		return "edit_message failed: " + err.Error(), true
	}

	msgID, _ := strconv.Atoi(msgIDStr)
	edited, err := bot.Edit(&tele.Message{ID: msgID, Chat: &tele.Chat{ID: parseChatID(chatID)}}, markdownToTelegramHTML(text), tele.ModeHTML)
	if err != nil {
		return "edit_message failed: " + err.Error(), true
	}
	id := msgIDStr
	if edited != nil {
		id = strconv.Itoa(edited.ID)
	}
	return fmt.Sprintf("edited (id: %s)", id), false
}

func handleDownloadAttachment(args map[string]any) (string, bool) {
	fileID, _ := args["file_id"].(string)
	if fileID == "" {
		return "download_attachment failed: file_id is required", true
	}

	f, err := bot.FileByID(fileID)
	if err != nil {
		return "download_attachment failed: " + err.Error(), true
	}

	reader, err := bot.File(&f)
	if err != nil {
		return "download_attachment failed: " + err.Error(), true
	}
	defer reader.Close()

	ext := "bin"
	if f.FilePath != "" {
		if idx := strings.LastIndex(f.FilePath, "."); idx >= 0 {
			ext = f.FilePath[idx+1:]
		}
	}

	_ = os.MkdirAll(inboxDir, 0755)
	shortID := fileID
	if len(shortID) > 12 {
		shortID = shortID[:12]
	}
	path := filepath.Join(inboxDir, fmt.Sprintf("%d-%s.%s", time.Now().UnixMilli(), shortID, ext))
	// NOTE: no size limit on download. Telegram Bot API caps at 20MB (50MB local API).
	data, err := io.ReadAll(reader)
	if err != nil {
		return "download_attachment failed: " + err.Error(), true
	}
	if err := os.WriteFile(path, data, 0644); err != nil {
		return "download_attachment failed: " + err.Error(), true
	}

	result, _ := json.Marshal(map[string]string{"path": path})
	return string(result), false
}
