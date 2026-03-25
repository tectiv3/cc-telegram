package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"
)

type PendingEntry struct {
	SenderID  string `json:"senderId"`
	ChatID    string `json:"chatId"`
	CreatedAt int64  `json:"createdAt"`
	ExpiresAt int64  `json:"expiresAt"`
	Replies   int    `json:"replies"`
}

type GroupPolicy struct {
	RequireMention *bool    `json:"requireMention"`
	AllowFrom      []string `json:"allowFrom"`
}

type Access struct {
	DMPolicy        string                  `json:"dmPolicy"`
	AllowFrom       []string                `json:"allowFrom"`
	Groups          map[string]GroupPolicy  `json:"groups"`
	Pending         map[string]PendingEntry `json:"pending"`
	MentionPatterns []string                `json:"mentionPatterns,omitempty"`
	AckReaction     string                  `json:"ackReaction,omitempty"`
	ReplyToMode     string                  `json:"replyToMode,omitempty"`
	TextChunkLimit  int                     `json:"textChunkLimit,omitempty"`
	ChunkMode       string                  `json:"chunkMode,omitempty"`
}

func defaultAccess() Access {
	return Access{
		DMPolicy:  "pairing",
		AllowFrom: []string{},
		Groups:    map[string]GroupPolicy{},
		Pending:   map[string]PendingEntry{},
	}
}

func readAccessFile() Access {
	data, err := os.ReadFile(accessFile)
	if err != nil {
		if os.IsNotExist(err) {
			return defaultAccess()
		}
		_ = os.Rename(accessFile, fmt.Sprintf("%s.corrupt-%d", accessFile, time.Now().UnixMilli()))
		logf("access.json is corrupt, moved aside. Starting fresh.")
		return defaultAccess()
	}
	var a Access
	if err := json.Unmarshal(data, &a); err != nil {
		_ = os.Rename(accessFile, fmt.Sprintf("%s.corrupt-%d", accessFile, time.Now().UnixMilli()))
		logf("access.json is corrupt, moved aside. Starting fresh.")
		return defaultAccess()
	}
	if a.DMPolicy == "" {
		a.DMPolicy = "pairing"
	}
	if a.AllowFrom == nil {
		a.AllowFrom = []string{}
	}
	if a.Groups == nil {
		a.Groups = map[string]GroupPolicy{}
	}
	if a.Pending == nil {
		a.Pending = map[string]PendingEntry{}
	}
	return a
}

// Caller must hold accessMu.
func saveAccess(a *Access) {
	if staticMode {
		return
	}
	if err := os.MkdirAll(stateDir, 0700); err != nil {
		logf("saveAccess: mkdir failed: %v", err)
		return
	}
	data, _ := json.MarshalIndent(a, "", "  ")
	data = append(data, '\n')
	tmp := accessFile + ".tmp"
	if err := os.WriteFile(tmp, data, 0600); err != nil {
		logf("saveAccess: write failed: %v", err)
		return
	}
	if err := os.Rename(tmp, accessFile); err != nil {
		logf("saveAccess: rename failed: %v", err)
	}
}

// Caller must hold accessMu.
func pruneExpired(a *Access) bool {
	now := time.Now().UnixMilli()
	changed := false
	for code, p := range a.Pending {
		if p.ExpiresAt < now {
			delete(a.Pending, code)
			changed = true
		}
	}
	return changed
}

// Caller must hold accessMu.
func loadAccess() Access {
	if bootAccess != nil {
		return *bootAccess
	}
	return readAccessFile()
}

func assertAllowedChat(chatID string) error {
	accessMu.Lock()
	access := loadAccess()
	accessMu.Unlock()
	for _, id := range access.AllowFrom {
		if id == chatID {
			return nil
		}
	}
	if _, ok := access.Groups[chatID]; ok {
		return nil
	}
	return fmt.Errorf("chat %s is not allowlisted — add via /telegram:access", chatID)
}

func assertSendable(f string) error {
	real, err := filepath.EvalSymlinks(f)
	if err != nil {
		return fmt.Errorf("cannot resolve path: %s: %w", f, err)
	}
	stateReal, err := filepath.EvalSymlinks(stateDir)
	if err != nil {
		// Can't resolve state dir — nothing to protect against.
		return nil
	}
	inbox := filepath.Join(stateReal, "inbox")
	if strings.HasPrefix(real, stateReal+string(os.PathSeparator)) &&
		!strings.HasPrefix(real, inbox+string(os.PathSeparator)) {
		return fmt.Errorf("refusing to send channel state: %s", f)
	}
	return nil
}
