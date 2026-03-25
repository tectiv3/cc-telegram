package main

import (
	"database/sql"
	"fmt"
	"path/filepath"
)

type SessionRecord struct {
	ID         string  `json:"id"`
	CWD        string  `json:"cwd"`
	Project    string  `json:"project"`
	StartedAt  string  `json:"started_at"`
	EndedAt    *string `json:"ended_at,omitempty"`
	Status     string  `json:"status"`
	ArchivedAt *string `json:"archived_at,omitempty"`
}

func initSessionDB() {
	dbPath := filepath.Join(stateDir, "sessions.db")
	var err error
	sessDB, err = sql.Open("sqlite", dbPath+"?_pragma=journal_mode(wal)")
	if err != nil {
		logf("sessions db open failed: %v", err)
		return
	}
	for _, stmt := range []string{
		`CREATE TABLE IF NOT EXISTS sessions (
			id TEXT PRIMARY KEY,
			cwd TEXT,
			project TEXT,
			started_at DATETIME DEFAULT CURRENT_TIMESTAMP,
			ended_at DATETIME,
			status TEXT DEFAULT 'active',
			archived_at DATETIME
		)`,
		`CREATE TABLE IF NOT EXISTS events (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			session_id TEXT,
			type TEXT,
			tool_name TEXT,
			preview TEXT,
			result TEXT,
			created_at DATETIME DEFAULT CURRENT_TIMESTAMP
		)`,
		`CREATE INDEX IF NOT EXISTS idx_events_session ON events(session_id)`,
	} {
		if _, err := sessDB.Exec(stmt); err != nil {
			logf("sessions db schema failed: %v", err)
			sessDB.Close()
			sessDB = nil
			return
		}
	}
}

func dbSaveSession(s *SessionRecord) {
	if sessDB == nil {
		return
	}
	// NOTE: INSERT OR REPLACE resets ended_at/archived_at on reconnect. Use upsert if preserving those matters.
	sessDB.Exec(`INSERT OR REPLACE INTO sessions (id, cwd, project, started_at, status) VALUES (?, ?, ?, ?, 'active')`,
		s.ID, s.CWD, s.Project, s.StartedAt)
}

func dbEndSession(id, status string) {
	if sessDB == nil {
		return
	}
	sessDB.Exec(`UPDATE sessions SET ended_at = CURRENT_TIMESTAMP, status = ? WHERE id = ?`, status, id)
}

func dbArchiveSession(id string) error {
	if sessDB == nil {
		return fmt.Errorf("no database")
	}
	_, err := sessDB.Exec(`UPDATE sessions SET archived_at = CURRENT_TIMESTAMP WHERE id = ?`, id)
	return err
}

func dbActiveSessions() []SessionRecord {
	if sessDB == nil {
		return nil
	}
	rows, err := sessDB.Query(`SELECT id, cwd, project, started_at, status FROM sessions WHERE status = 'active' ORDER BY started_at DESC`)
	if err != nil {
		return nil
	}
	defer rows.Close()
	var out []SessionRecord
	for rows.Next() {
		var s SessionRecord
		if err := rows.Scan(&s.ID, &s.CWD, &s.Project, &s.StartedAt, &s.Status); err != nil {
			logf("dbActiveSessions scan: %v", err)
			continue
		}
		out = append(out, s)
	}
	return out
}

func dbRecentSessions(limit int) []SessionRecord {
	if sessDB == nil {
		return nil
	}
	rows, err := sessDB.Query(`SELECT id, cwd, project, started_at, ended_at, status FROM sessions WHERE archived_at IS NULL ORDER BY started_at DESC LIMIT ?`, limit)
	if err != nil {
		return nil
	}
	defer rows.Close()
	var out []SessionRecord
	for rows.Next() {
		var s SessionRecord
		if err := rows.Scan(&s.ID, &s.CWD, &s.Project, &s.StartedAt, &s.EndedAt, &s.Status); err != nil {
			logf("dbRecentSessions scan: %v", err)
			continue
		}
		out = append(out, s)
	}
	return out
}

type EventRecord struct {
	ID        int    `json:"id"`
	SessionID string `json:"session_id"`
	Type      string `json:"type"`
	ToolName  string `json:"tool_name"`
	Preview   string `json:"preview"`
	Result    string `json:"result"`
	CreatedAt string `json:"created_at"`
}

func dbSaveEvent(sessionID, eventType, toolName, preview, result string) {
	if sessDB == nil {
		return
	}
	sessDB.Exec(`INSERT INTO events (session_id, type, tool_name, preview, result) VALUES (?, ?, ?, ?, ?)`,
		sessionID, eventType, toolName, preview, result)
}

func dbSessionEvents(sessionID string) []EventRecord {
	if sessDB == nil {
		return nil
	}
	rows, err := sessDB.Query(`SELECT id, session_id, type, tool_name, preview, result, created_at FROM events WHERE session_id = ? ORDER BY created_at DESC LIMIT 50`, sessionID)
	if err != nil {
		return nil
	}
	defer rows.Close()
	var out []EventRecord
	for rows.Next() {
		var e EventRecord
		if err := rows.Scan(&e.ID, &e.SessionID, &e.Type, &e.ToolName, &e.Preview, &e.Result, &e.CreatedAt); err != nil {
			logf("dbSessionEvents scan: %v", err)
			continue
		}
		out = append(out, e)
	}
	return out
}
