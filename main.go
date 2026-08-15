package main

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	_ "modernc.org/sqlite"
)

const (
	serviceName = "neighborhood event api"
	port        = "8111"
	defaultDB   = "/data/events.db"

	codeLen    = 6
	defaultTTL = 30   // minutes
	maxTTL     = 1440 // 24h
)

var resources = map[string]bool{"residents": true, "event_types": true, "events": true, "registrations": true, "checkins": true, "checkin_codes": true}
var actions = map[string]bool{"register": true, "cancel_registration": true, "checkin": true, "close_event": true, "generate_checkin_code": true, "disable_checkin_code": true}
var seedKind = "event_types"
var seeds = []string{"亲子活动", "便民服务", "安全宣讲"}

type app struct{ db *sql.DB }
type resp struct {
	Code    int      `json:"code"`
	Message string   `json:"message"`
	Data    any      `json:"data,omitempty"`
	Errors  []string `json:"errors,omitempty"`
}

func main() {
	a, err := newApp()
	if err != nil {
		log.Fatal(err)
	}
	defer a.db.Close()
	log.Printf("service=%q port=%s", serviceName, port)
	log.Fatal(http.ListenAndServe(":"+port, a))
}

func newApp() (*app, error) {
	p := getenv("DB_PATH", defaultDB)
	if err := os.MkdirAll(filepath.Dir(p), 0755); err != nil {
		return nil, err
	}
	// _txlock=immediate makes every db.Begin() issue BEGIN IMMEDIATE, so the
	// write lock is acquired BEFORE the capacity/uniqueness reads that guard
	// checkin dedup and code usage against concurrent writers.
	db, err := sql.Open("sqlite", "file:"+p+"?_txlock=immediate&_pragma=busy_timeout(5000)&_pragma=foreign_keys(ON)")
	if err != nil {
		return nil, err
	}
	a := &app{db: db}
	return a, a.migrate()
}

func (a *app) migrate() error {
	stmts := []string{
		`CREATE TABLE IF NOT EXISTS records(id INTEGER PRIMARY KEY AUTOINCREMENT,kind TEXT NOT NULL,name TEXT NOT NULL,status TEXT NOT NULL DEFAULT 'active',payload TEXT NOT NULL DEFAULT '{}',deleted_at TEXT,created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP)`,
		`CREATE TABLE IF NOT EXISTS audit_logs(id INTEGER PRIMARY KEY AUTOINCREMENT,actor TEXT NOT NULL,action TEXT NOT NULL,kind TEXT,target_id INTEGER,note TEXT,created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP)`,
		// checkin codes: one short-term code per event. enabled=1 rows are the
		// "current" code; the partial unique index keeps at most one enabled per
		// event, code is globally unique so a code unambiguously maps to an event.
		`CREATE TABLE IF NOT EXISTS checkin_codes(id INTEGER PRIMARY KEY AUTOINCREMENT,event_id INTEGER NOT NULL REFERENCES records(id),code TEXT NOT NULL,enabled INTEGER NOT NULL DEFAULT 1,max_uses INTEGER NOT NULL DEFAULT 0,used_count INTEGER NOT NULL DEFAULT 0,expires_at TEXT NOT NULL,created_by TEXT NOT NULL DEFAULT 'system',created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP)`,
		`CREATE UNIQUE INDEX IF NOT EXISTS idx_checkin_codes_event_enabled ON checkin_codes(event_id) WHERE enabled=1`,
		`CREATE UNIQUE INDEX IF NOT EXISTS idx_checkin_codes_code ON checkin_codes(code)`,
		// checkins: one per registration. The partial unique index on
		// registration_id is the last-line guard against concurrent duplicates.
		`CREATE TABLE IF NOT EXISTS checkins(id INTEGER PRIMARY KEY AUTOINCREMENT,event_id INTEGER NOT NULL REFERENCES records(id),registration_id INTEGER NOT NULL REFERENCES records(id),source TEXT NOT NULL,checkin_code_id INTEGER REFERENCES checkin_codes(id),operator TEXT NOT NULL DEFAULT 'system',created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP)`,
		`CREATE UNIQUE INDEX IF NOT EXISTS idx_checkins_reg ON checkins(registration_id)`,
	}
	for _, s := range stmts {
		if _, err := a.db.Exec(s); err != nil {
			return err
		}
	}
	if err := a.ensureCheckinForeignKeys(); err != nil {
		return err
	}
	if err := a.ensureCheckinTriggers(); err != nil {
		return err
	}
	for _, n := range seeds {
		_, _ = a.db.Exec(`INSERT INTO records(kind,name,status,payload) SELECT ?,?,'active','{}' WHERE NOT EXISTS(SELECT 1 FROM records WHERE kind=? AND name=? AND deleted_at IS NULL)`, seedKind, n, seedKind, n)
	}
	return nil
}

// ensureCheckinForeignKeys upgrades databases created before the check-in
// tables had relational constraints. Invalid legacy rows are not copied into
// the constrained tables.
func (a *app) ensureCheckinForeignKeys() error {
	codeFKs, err := foreignKeyCount(a.db, "checkin_codes")
	if err != nil {
		return err
	}
	checkinFKs, err := foreignKeyCount(a.db, "checkins")
	if err != nil {
		return err
	}
	if codeFKs >= 1 && checkinFKs >= 3 {
		return nil
	}

	conn, err := a.db.Conn(context.Background())
	if err != nil {
		return err
	}
	defer conn.Close()
	if _, err = conn.ExecContext(context.Background(), `PRAGMA foreign_keys=OFF`); err != nil {
		return err
	}
	defer conn.ExecContext(context.Background(), `PRAGMA foreign_keys=ON`)
	tx, err := conn.BeginTx(context.Background(), nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	stmts := []string{
		`DROP TRIGGER IF EXISTS trg_checkin_codes_event_insert`,
		`DROP TRIGGER IF EXISTS trg_checkin_codes_event_update`,
		`DROP TRIGGER IF EXISTS trg_checkins_refs_insert`,
		`DROP TRIGGER IF EXISTS trg_checkins_refs_update`,
		`ALTER TABLE checkins RENAME TO checkins_legacy`,
		`ALTER TABLE checkin_codes RENAME TO checkin_codes_legacy`,
		`CREATE TABLE checkin_codes(id INTEGER PRIMARY KEY AUTOINCREMENT,event_id INTEGER NOT NULL REFERENCES records(id),code TEXT NOT NULL,enabled INTEGER NOT NULL DEFAULT 1,max_uses INTEGER NOT NULL DEFAULT 0,used_count INTEGER NOT NULL DEFAULT 0,expires_at TEXT NOT NULL,created_by TEXT NOT NULL DEFAULT 'system',created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP)`,
		`INSERT INTO checkin_codes(id,event_id,code,enabled,max_uses,used_count,expires_at,created_by,created_at) SELECT c.id,c.event_id,c.code,c.enabled,c.max_uses,c.used_count,c.expires_at,c.created_by,c.created_at FROM checkin_codes_legacy c JOIN records e ON e.id=c.event_id AND e.kind='events'`,
		`CREATE TABLE checkins(id INTEGER PRIMARY KEY AUTOINCREMENT,event_id INTEGER NOT NULL REFERENCES records(id),registration_id INTEGER NOT NULL REFERENCES records(id),source TEXT NOT NULL,checkin_code_id INTEGER REFERENCES checkin_codes(id),operator TEXT NOT NULL DEFAULT 'system',created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP)`,
		`INSERT INTO checkins(id,event_id,registration_id,source,checkin_code_id,operator,created_at) SELECT c.id,c.event_id,c.registration_id,c.source,c.checkin_code_id,c.operator,c.created_at FROM checkins_legacy c JOIN records e ON e.id=c.event_id AND e.kind='events' JOIN records r ON r.id=c.registration_id AND r.kind='registrations' WHERE CAST(json_extract(r.payload,'$.event_id') AS INTEGER)=c.event_id AND (c.checkin_code_id IS NULL OR EXISTS(SELECT 1 FROM checkin_codes cc WHERE cc.id=c.checkin_code_id AND cc.event_id=c.event_id))`,
		`DROP TABLE checkins_legacy`,
		`DROP TABLE checkin_codes_legacy`,
		`CREATE UNIQUE INDEX idx_checkin_codes_event_enabled ON checkin_codes(event_id) WHERE enabled=1`,
		`CREATE UNIQUE INDEX idx_checkin_codes_code ON checkin_codes(code)`,
		`CREATE UNIQUE INDEX idx_checkins_reg ON checkins(registration_id)`,
	}
	for _, stmt := range stmts {
		if _, err = tx.Exec(stmt); err != nil {
			return err
		}
	}
	if err = tx.Commit(); err != nil {
		return err
	}
	if _, err = conn.ExecContext(context.Background(), `PRAGMA foreign_keys=ON`); err != nil {
		return err
	}
	checkRows, err := conn.QueryContext(context.Background(), `PRAGMA foreign_key_check`)
	if err != nil {
		return err
	}
	defer checkRows.Close()
	if checkRows.Next() {
		return errors.New("foreign key check failed after check-in migration")
	}
	return nil
}

func foreignKeyCount(db *sql.DB, table string) (int, error) {
	rows, err := db.Query(fmt.Sprintf(`PRAGMA foreign_key_list(%s)`, table))
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	count := 0
	for rows.Next() {
		count++
	}
	return count, rows.Err()
}

// Foreign keys ensure existence. These triggers additionally enforce the kind,
// active state, and same-event relationships stored in the polymorphic records
// table.
func (a *app) ensureCheckinTriggers() error {
	stmts := []string{
		`CREATE TRIGGER IF NOT EXISTS trg_checkin_codes_event_insert BEFORE INSERT ON checkin_codes WHEN NOT EXISTS(SELECT 1 FROM records WHERE id=NEW.event_id AND kind='events' AND deleted_at IS NULL) BEGIN SELECT RAISE(ABORT,'invalid event reference'); END`,
		`CREATE TRIGGER IF NOT EXISTS trg_checkin_codes_event_update BEFORE UPDATE OF event_id ON checkin_codes WHEN NOT EXISTS(SELECT 1 FROM records WHERE id=NEW.event_id AND kind='events' AND deleted_at IS NULL) BEGIN SELECT RAISE(ABORT,'invalid event reference'); END`,
		`CREATE TRIGGER IF NOT EXISTS trg_checkins_refs_insert BEFORE INSERT ON checkins WHEN NOT EXISTS(SELECT 1 FROM records WHERE id=NEW.event_id AND kind='events' AND deleted_at IS NULL) OR NOT EXISTS(SELECT 1 FROM records WHERE id=NEW.registration_id AND kind='registrations' AND status='active' AND deleted_at IS NULL AND CAST(json_extract(payload,'$.event_id') AS INTEGER)=NEW.event_id) OR (NEW.checkin_code_id IS NOT NULL AND NOT EXISTS(SELECT 1 FROM checkin_codes WHERE id=NEW.checkin_code_id AND event_id=NEW.event_id)) BEGIN SELECT RAISE(ABORT,'invalid checkin references'); END`,
		`CREATE TRIGGER IF NOT EXISTS trg_checkins_refs_update BEFORE UPDATE OF event_id,registration_id,checkin_code_id ON checkins WHEN NOT EXISTS(SELECT 1 FROM records WHERE id=NEW.event_id AND kind='events' AND deleted_at IS NULL) OR NOT EXISTS(SELECT 1 FROM records WHERE id=NEW.registration_id AND kind='registrations' AND status='active' AND deleted_at IS NULL AND CAST(json_extract(payload,'$.event_id') AS INTEGER)=NEW.event_id) OR (NEW.checkin_code_id IS NOT NULL AND NOT EXISTS(SELECT 1 FROM checkin_codes WHERE id=NEW.checkin_code_id AND event_id=NEW.event_id)) BEGIN SELECT RAISE(ABORT,'invalid checkin references'); END`,
	}
	for _, stmt := range stmts {
		if _, err := a.db.Exec(stmt); err != nil {
			return err
		}
	}
	return nil
}

func (a *app) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	log.Printf(`method=%s path=%s remote=%s`, r.Method, r.URL.Path, r.RemoteAddr)
	switch {
	case r.URL.Path == "/health":
		write(w, 200, resp{Code: 0, Message: "ok", Data: map[string]string{"service": serviceName}})
	case strings.HasPrefix(r.URL.Path, "/api/stats"):
		a.stats(w, r)
	case strings.HasPrefix(r.URL.Path, "/api/actions/"):
		a.doAction(w, r)
	case strings.HasPrefix(r.URL.Path, "/api/"):
		a.records(w, r)
	default:
		write(w, 404, resp{Code: 404, Message: "not_found"})
	}
}

func (a *app) records(w http.ResponseWriter, r *http.Request) {
	parts := split(r.URL.Path)
	if len(parts) < 2 || !resources[parts[1]] {
		write(w, 404, resp{Code: 404, Message: "unknown_resource"})
		return
	}
	kind := parts[1]
	switch kind {
	case "checkin_codes":
		a.checkinCodesRes(w, r, parts)
		return
	case "checkins":
		a.checkinsRes(w, r, parts)
		return
	}
	if len(parts) == 2 {
		if r.Method == http.MethodGet {
			if kind == "registrations" {
				a.listRegistrations(w, r)
			} else {
				a.list(w, r, kind)
			}
			return
		}
		if r.Method == http.MethodPost {
			a.create(w, r, kind)
			return
		}
	}
	if len(parts) == 3 {
		id, err := strconv.Atoi(parts[2])
		if err != nil {
			bad(w, "id must be number")
			return
		}
		switch r.Method {
		case http.MethodGet:
			if kind == "events" {
				a.eventDetail(w, id)
			} else {
				a.detail(w, kind, id)
			}
		case http.MethodPatch:
			a.update(w, r, kind, id)
		case http.MethodDelete:
			a.archive(w, r, kind, id)
		default:
			write(w, 405, resp{Code: 405, Message: "method_not_allowed"})
		}
		return
	}
	write(w, 404, resp{Code: 404, Message: "not_found"})
}

func (a *app) list(w http.ResponseWriter, r *http.Request, kind string) {
	q := r.URL.Query()
	page, size := clamp(q.Get("page"), 1, 100), clamp(q.Get("size"), 10, 100)
	sort := "id DESC"
	if q.Get("sort") == "name" {
		sort = "name ASC"
	}
	where, args := "kind=? AND deleted_at IS NULL", []any{kind}
	if s := q.Get("status"); s != "" {
		where += " AND status=?"
		args = append(args, s)
	}
	if key := q.Get("q"); key != "" {
		where += " AND name LIKE ?"
		args = append(args, "%"+key+"%")
	}
	args = append(args, size, (page-1)*size)
	rows, err := a.db.Query(fmt.Sprintf(`SELECT id,kind,name,status,payload,created_at,updated_at FROM records WHERE %s ORDER BY %s LIMIT ? OFFSET ?`, where, sort), args...)
	if err != nil {
		write(w, 500, resp{Code: 500, Message: "db_error"})
		return
	}
	defer rows.Close()
	out := []map[string]any{}
	for rows.Next() {
		var id int
		var k, n, s, p, c, u string
		_ = rows.Scan(&id, &k, &n, &s, &p, &c, &u)
		out = append(out, map[string]any{"id": id, "kind": k, "name": n, "status": s, "payload": raw(p), "created_at": c, "updated_at": u})
	}
	write(w, 200, resp{Code: 0, Message: "ok", Data: map[string]any{"items": out, "page": page, "size": size}})
}

func (a *app) create(w http.ResponseWriter, r *http.Request, kind string) {
	in, errs := readBody(r)
	if len(errs) > 0 {
		write(w, 400, resp{Code: 400, Message: "validation_failed", Errors: errs})
		return
	}
	p := encode(in["payload"])
	res, err := a.db.Exec(`INSERT INTO records(kind,name,status,payload) VALUES(?,?,?,?)`, kind, in["name"], value(in["status"], "active"), p)
	if err != nil {
		write(w, 500, resp{Code: 500, Message: "db_error"})
		return
	}
	id, _ := res.LastInsertId()
	a.audit(value(in["actor"], "system"), "create", kind, id, "")
	write(w, 201, resp{Code: 0, Message: "created", Data: map[string]any{"id": id}})
}

func (a *app) detail(w http.ResponseWriter, kind string, id int) {
	row := a.db.QueryRow(`SELECT id,kind,name,status,payload,created_at,updated_at FROM records WHERE kind=? AND id=? AND deleted_at IS NULL`, kind, id)
	var k, n, s, p, c, u string
	if err := row.Scan(&id, &k, &n, &s, &p, &c, &u); err != nil {
		write(w, 404, resp{Code: 404, Message: "not_found"})
		return
	}
	write(w, 200, resp{Code: 0, Message: "ok", Data: map[string]any{"id": id, "kind": k, "name": n, "status": s, "payload": raw(p), "created_at": c, "updated_at": u}})
}

func (a *app) update(w http.ResponseWriter, r *http.Request, kind string, id int) {
	in, errs := readBody(r)
	if len(errs) > 0 {
		write(w, 400, resp{Code: 400, Message: "validation_failed", Errors: errs})
		return
	}
	res, err := a.db.Exec(`UPDATE records SET name=?,status=?,payload=?,updated_at=CURRENT_TIMESTAMP WHERE kind=? AND id=? AND deleted_at IS NULL`, in["name"], value(in["status"], "active"), encode(in["payload"]), kind, id)
	if err != nil {
		write(w, 500, resp{Code: 500, Message: "db_error"})
		return
	}
	if n, _ := res.RowsAffected(); n == 0 {
		write(w, 404, resp{Code: 404, Message: "not_found"})
		return
	}
	a.audit(value(in["actor"], "system"), "update", kind, int64(id), "")
	write(w, 200, resp{Code: 0, Message: "updated"})
}

func (a *app) archive(w http.ResponseWriter, r *http.Request, kind string, id int) {
	actor := r.URL.Query().Get("actor")
	if actor == "" {
		actor = "system"
	}
	res, _ := a.db.Exec(`UPDATE records SET deleted_at=?,updated_at=CURRENT_TIMESTAMP WHERE kind=? AND id=? AND deleted_at IS NULL`, time.Now().Format(time.RFC3339), kind, id)
	if n, _ := res.RowsAffected(); n == 0 {
		write(w, 404, resp{Code: 404, Message: "not_found"})
		return
	}
	a.audit(actor, "archive", kind, int64(id), "")
	write(w, 200, resp{Code: 0, Message: "archived"})
}

// eventDetail returns an event record plus the current checkin code status and
// the number of people already checked in.
func (a *app) eventDetail(w http.ResponseWriter, id int) {
	row := a.db.QueryRow(`SELECT id,kind,name,status,payload,created_at,updated_at FROM records WHERE kind='events' AND id=? AND deleted_at IS NULL`, id)
	var k, n, s, p, c, u string
	if err := row.Scan(&id, &k, &n, &s, &p, &c, &u); err != nil {
		write(w, 404, resp{Code: 404, Message: "not_found"})
		return
	}
	data := map[string]any{"id": id, "kind": k, "name": n, "status": s, "payload": raw(p), "created_at": c, "updated_at": u}
	data["checkin_code"] = a.currentCode(id)
	var cnt int
	_ = a.db.QueryRow(`SELECT COUNT(*) FROM checkins WHERE event_id=?`, id).Scan(&cnt)
	data["checked_in_count"] = cnt
	write(w, 200, resp{Code: 0, Message: "ok", Data: data})
}

// currentCode returns the enabled checkin code for an event (or nil).
func (a *app) currentCode(eventID int) any {
	var cid int
	var enabled, maxUses, usedCount int
	var exp, createdBy, createdAt string
	err := a.db.QueryRow(`SELECT id,enabled,max_uses,used_count,expires_at,created_by,created_at FROM checkin_codes WHERE event_id=? AND enabled=1 ORDER BY id DESC LIMIT 1`, eventID).Scan(&cid, &enabled, &maxUses, &usedCount, &exp, &createdBy, &createdAt)
	if err != nil {
		return nil
	}
	return map[string]any{
		"id": cid, "enabled": enabled == 1, "max_uses": maxUses,
		"used_count": usedCount, "expires_at": exp, "created_by": createdBy,
		"created_at": createdAt, "available": codeAvailable(enabled == 1, maxUses, usedCount, exp),
	}
}

// listRegistrations lists registration records and augments each with its
// checkin status and whether its event currently holds an available code.
// Filters: event_id, pending (0/1), has_available_code (0/1).
func (a *app) listRegistrations(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	page, size := clamp(q.Get("page"), 1, 100), clamp(q.Get("size"), 10, 100)
	where := "kind='registrations' AND deleted_at IS NULL"
	args := []any{}
	if s := q.Get("status"); s != "" {
		where += " AND status=?"
		args = append(args, s)
	}
	if key := q.Get("q"); key != "" {
		where += " AND name LIKE ?"
		args = append(args, "%"+key+"%")
	}
	if eid := q.Get("event_id"); eid != "" {
		ei, err := positiveQueryInt(eid, "event_id")
		if err != nil {
			bad(w, err.Error())
			return
		}
		where += " AND json_extract(payload,'$.event_id')=?"
		args = append(args, ei)
	}
	if pv := q.Get("pending"); pv != "" {
		flag, err := binaryQueryFlag(pv, "pending")
		if err != nil {
			bad(w, err.Error())
			return
		}
		if flag == 1 {
			where += " AND id NOT IN (SELECT registration_id FROM checkins)"
		} else {
			where += " AND id IN (SELECT registration_id FROM checkins)"
		}
	}
	now := time.Now().UTC().Format(time.RFC3339)
	if hv := q.Get("has_available_code"); hv != "" {
		flag, err := binaryQueryFlag(hv, "has_available_code")
		if err != nil {
			bad(w, err.Error())
			return
		}
		sub := "(json_extract(payload,'$.event_id') IN (SELECT event_id FROM checkin_codes WHERE enabled=1 AND expires_at>? AND (max_uses=0 OR used_count<max_uses)) AND id NOT IN (SELECT registration_id FROM checkins))"
		if flag == 1 {
			where += " AND " + sub
			args = append(args, now)
		} else {
			where += " AND NOT " + sub
			args = append(args, now)
		}
	}
	args = append(args, size, (page-1)*size)
	rows, err := a.db.Query(fmt.Sprintf(`SELECT id,kind,name,status,payload,created_at,updated_at FROM records WHERE %s ORDER BY id DESC LIMIT ? OFFSET ?`, where), args...)
	if err != nil {
		write(w, 500, resp{Code: 500, Message: "db_error"})
		return
	}
	defer rows.Close()
	out := []map[string]any{}
	for rows.Next() {
		var id int
		var k, n, s, p, c, u string
		_ = rows.Scan(&id, &k, &n, &s, &p, &c, &u)
		item := map[string]any{"id": id, "kind": k, "name": n, "status": s, "payload": raw(p), "created_at": c, "updated_at": u}
		var ci int
		_ = a.db.QueryRow(`SELECT COUNT(*) FROM checkins WHERE registration_id=?`, id).Scan(&ci)
		item["checked_in"] = ci > 0
		var hc int
		_ = a.db.QueryRow(`SELECT COUNT(*) FROM checkin_codes WHERE event_id=(SELECT json_extract(payload,'$.event_id') FROM records WHERE id=?) AND enabled=1 AND expires_at>? AND (max_uses=0 OR used_count<max_uses)`, id, now).Scan(&hc)
		item["event_has_available_code"] = hc > 0
		item["has_available_code"] = hc > 0 && ci == 0
		out = append(out, item)
	}
	write(w, 200, resp{Code: 0, Message: "ok", Data: map[string]any{"items": out, "page": page, "size": size}})
}

// checkinCodesRes exposes checkin codes read-only (codes are created/disabled
// via /api/actions). GET list (event_id, enabled filters) + GET detail.
func (a *app) checkinCodesRes(w http.ResponseWriter, r *http.Request, parts []string) {
	if r.Method != http.MethodGet {
		write(w, 405, resp{Code: 405, Message: "method_not_allowed"})
		return
	}
	if len(parts) == 2 {
		q := r.URL.Query()
		page, size := clamp(q.Get("page"), 1, 100), clamp(q.Get("size"), 10, 100)
		where := "1=1"
		args := []any{}
		if eid := q.Get("event_id"); eid != "" {
			ei, err := positiveQueryInt(eid, "event_id")
			if err != nil {
				bad(w, err.Error())
				return
			}
			where += " AND event_id=?"
			args = append(args, ei)
		}
		if en := q.Get("enabled"); en != "" {
			flag, err := binaryQueryFlag(en, "enabled")
			if err != nil {
				bad(w, err.Error())
				return
			}
			where += " AND enabled=?"
			args = append(args, flag)
		}
		args = append(args, size, (page-1)*size)
		rows, err := a.db.Query(fmt.Sprintf(`SELECT id,event_id,code,enabled,max_uses,used_count,expires_at,created_by,created_at FROM checkin_codes WHERE %s ORDER BY id DESC LIMIT ? OFFSET ?`, where), args...)
		if err != nil {
			write(w, 500, resp{Code: 500, Message: "db_error"})
			return
		}
		defer rows.Close()
		out := []map[string]any{}
		for rows.Next() {
			out = append(out, scanCode(rows))
		}
		write(w, 200, resp{Code: 0, Message: "ok", Data: map[string]any{"items": out, "page": page, "size": size}})
		return
	}
	if len(parts) == 3 {
		id, err := strconv.Atoi(parts[2])
		if err != nil {
			bad(w, "id must be number")
			return
		}
		row := a.db.QueryRow(`SELECT id,event_id,code,enabled,max_uses,used_count,expires_at,created_by,created_at FROM checkin_codes WHERE id=?`, id)
		c, err := scanCodeRow(row)
		if err != nil {
			write(w, 404, resp{Code: 404, Message: "not_found"})
			return
		}
		write(w, 200, resp{Code: 0, Message: "ok", Data: c})
		return
	}
	write(w, 404, resp{Code: 404, Message: "not_found"})
}

// checkinsRes exposes checkin records read-only (checkins are created via the
// checkin action). GET list (event_id, registration_id filters) + GET detail.
func (a *app) checkinsRes(w http.ResponseWriter, r *http.Request, parts []string) {
	if r.Method != http.MethodGet {
		write(w, 405, resp{Code: 405, Message: "method_not_allowed"})
		return
	}
	if len(parts) == 2 {
		q := r.URL.Query()
		page, size := clamp(q.Get("page"), 1, 100), clamp(q.Get("size"), 10, 100)
		where := "1=1"
		args := []any{}
		if eid := q.Get("event_id"); eid != "" {
			ei, err := positiveQueryInt(eid, "event_id")
			if err != nil {
				bad(w, err.Error())
				return
			}
			where += " AND event_id=?"
			args = append(args, ei)
		}
		if rid := q.Get("registration_id"); rid != "" {
			ri, err := positiveQueryInt(rid, "registration_id")
			if err != nil {
				bad(w, err.Error())
				return
			}
			where += " AND registration_id=?"
			args = append(args, ri)
		}
		args = append(args, size, (page-1)*size)
		rows, err := a.db.Query(fmt.Sprintf(`SELECT id,event_id,registration_id,source,checkin_code_id,operator,created_at FROM checkins WHERE %s ORDER BY id DESC LIMIT ? OFFSET ?`, where), args...)
		if err != nil {
			write(w, 500, resp{Code: 500, Message: "db_error"})
			return
		}
		defer rows.Close()
		out := []map[string]any{}
		for rows.Next() {
			out = append(out, scanCheckin(rows))
		}
		write(w, 200, resp{Code: 0, Message: "ok", Data: map[string]any{"items": out, "page": page, "size": size}})
		return
	}
	if len(parts) == 3 {
		id, err := strconv.Atoi(parts[2])
		if err != nil {
			bad(w, "id must be number")
			return
		}
		row := a.db.QueryRow(`SELECT id,event_id,registration_id,source,checkin_code_id,operator,created_at FROM checkins WHERE id=?`, id)
		c, err := scanCheckinRow(row)
		if err != nil {
			write(w, 404, resp{Code: 404, Message: "not_found"})
			return
		}
		write(w, 200, resp{Code: 0, Message: "ok", Data: c})
		return
	}
	write(w, 404, resp{Code: 404, Message: "not_found"})
}

func (a *app) doAction(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		write(w, 405, resp{Code: 405, Message: "method_not_allowed"})
		return
	}
	name := strings.TrimPrefix(r.URL.Path, "/api/actions/")
	if !actions[name] {
		write(w, 404, resp{Code: 404, Message: "unknown_action"})
		return
	}
	var in map[string]any
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
		write(w, 400, resp{Code: 400, Message: "validation_failed", Errors: []string{"invalid json"}})
		return
	}
	switch name {
	case "checkin":
		a.actionCheckin(w, in)
	case "generate_checkin_code":
		a.actionGenerateCode(w, in)
	case "disable_checkin_code":
		a.actionDisableCode(w, in)
	default:
		a.actionStub(w, in, name)
	}
}

// actionStub preserves the logged-only behavior for register,
// cancel_registration and close_event (not part of this iteration).
func (a *app) actionStub(w http.ResponseWriter, in map[string]any, name string) {
	actor, target := value(in["actor"], ""), int64(num(in["target_id"]))
	if actor == "" || target == 0 {
		write(w, 400, resp{Code: 400, Message: "validation_failed", Errors: []string{"actor and target_id are required"}})
		return
	}
	tx, err := a.db.Begin()
	if err != nil {
		write(w, 500, resp{Code: 500, Message: "tx_error"})
		return
	}
	defer tx.Rollback()
	if _, err = tx.Exec(`INSERT INTO audit_logs(actor,action,kind,target_id,note) VALUES(?,?,?,?,?)`, actor, name, "action", target, value(in["note"], "")); err != nil {
		write(w, 500, resp{Code: 500, Message: "db_error"})
		return
	}
	if err = tx.Commit(); err != nil {
		write(w, 500, resp{Code: 500, Message: "tx_commit_failed"})
		return
	}
	write(w, 200, resp{Code: 0, Message: "done"})
}

// actionGenerateCode creates a short-term checkin code for a non-archived event.
// An event may hold at most one enabled code at a time.
func (a *app) actionGenerateCode(w http.ResponseWriter, in map[string]any) {
	actor := value(in["actor"], "")
	eventID := int64(num(in["event_id"]))
	if actor == "" || eventID == 0 {
		write(w, 400, resp{Code: 400, Message: "validation_failed", Errors: []string{"actor and event_id are required"}})
		return
	}
	ttl, err := integerField(in, "ttl_minutes", defaultTTL)
	if err != nil || ttl <= 0 {
		bad(w, "ttl_minutes must be a positive integer")
		return
	}
	if ttl > maxTTL {
		ttl = maxTTL
	}
	maxUses, err := integerField(in, "max_uses", 0)
	if err != nil || maxUses < 0 {
		bad(w, "max_uses must be a non-negative integer")
		return
	}

	tx, err := a.db.Begin()
	if err != nil {
		write(w, 500, resp{Code: 500, Message: "tx_error"})
		return
	}
	defer tx.Rollback()

	var archived sql.NullString
	if err := tx.QueryRow(`SELECT deleted_at FROM records WHERE kind='events' AND id=?`, eventID).Scan(&archived); err != nil {
		write(w, 404, resp{Code: 404, Message: "event_not_found"})
		return
	}
	if archived.Valid {
		write(w, 409, resp{Code: 409, Message: "event_archived"})
		return
	}
	var existingID int64
	var enabled, existingMaxUses, usedCount int
	var existingExpiry string
	err = tx.QueryRow(`SELECT id,enabled,max_uses,used_count,expires_at FROM checkin_codes WHERE event_id=? AND enabled=1 ORDER BY id DESC LIMIT 1`, eventID).Scan(&existingID, &enabled, &existingMaxUses, &usedCount, &existingExpiry)
	if err == nil {
		if codeAvailable(enabled == 1, existingMaxUses, usedCount, existingExpiry) {
			write(w, 409, resp{Code: 409, Message: "active_code_exists"})
			return
		}
		if _, err = tx.Exec(`UPDATE checkin_codes SET enabled=0 WHERE id=?`, existingID); err != nil {
			write(w, 500, resp{Code: 500, Message: "db_error"})
			return
		}
		if err = auditTx(tx, actor, "disable_checkin_code", "checkin_codes", existingID, "auto-disabled expired or exhausted code"); err != nil {
			write(w, 500, resp{Code: 500, Message: "db_error"})
			return
		}
	} else if !errors.Is(err, sql.ErrNoRows) {
		write(w, 500, resp{Code: 500, Message: "db_error"})
		return
	}

	now := time.Now().UTC().Format(time.RFC3339)
	expiresAt := time.Now().UTC().Add(time.Duration(ttl) * time.Minute).Format(time.RFC3339)
	var codeID int64
	var code string
	for i := 0; i < 5; i++ {
		code = genCode()
		res, err := tx.Exec(`INSERT INTO checkin_codes(event_id,code,enabled,max_uses,used_count,expires_at,created_by,created_at) VALUES(?,?,1,?,0,?,?,?)`, eventID, code, maxUses, expiresAt, actor, now)
		if err != nil {
			if isUniqueViolation(err) {
				continue // code collision, retry
			}
			write(w, 500, resp{Code: 500, Message: "db_error"})
			return
		}
		codeID, _ = res.LastInsertId()
		break
	}
	if codeID == 0 {
		write(w, 500, resp{Code: 500, Message: "code_generation_failed"})
		return
	}
	if err := auditTx(tx, actor, "generate_checkin_code", "checkin_codes", codeID, fmt.Sprintf("event_id=%d ttl=%dm max_uses=%d", eventID, ttl, maxUses)); err != nil {
		write(w, 500, resp{Code: 500, Message: "db_error"})
		return
	}
	if err := tx.Commit(); err != nil {
		write(w, 500, resp{Code: 500, Message: "tx_commit_failed"})
		return
	}
	write(w, 201, resp{Code: 0, Message: "created", Data: map[string]any{
		"id": codeID, "code": code, "event_id": eventID, "enabled": true,
		"max_uses": maxUses, "used_count": 0, "expires_at": expiresAt,
		"created_by": actor, "created_at": now, "available": true,
	}})
}

// actionDisableCode disables an enabled checkin code, identified by code_id or
// (when omitted) by the event's current enabled code.
func (a *app) actionDisableCode(w http.ResponseWriter, in map[string]any) {
	actor := value(in["actor"], "")
	if actor == "" {
		write(w, 400, resp{Code: 400, Message: "validation_failed", Errors: []string{"actor is required"}})
		return
	}
	codeID := int64(num(in["code_id"]))
	eventID := int64(num(in["event_id"]))
	if codeID == 0 && eventID == 0 {
		write(w, 400, resp{Code: 400, Message: "validation_failed", Errors: []string{"code_id or event_id is required"}})
		return
	}
	tx, err := a.db.Begin()
	if err != nil {
		write(w, 500, resp{Code: 500, Message: "tx_error"})
		return
	}
	defer tx.Rollback()
	var id int64
	if codeID > 0 {
		if err := tx.QueryRow(`SELECT id FROM checkin_codes WHERE id=? AND enabled=1`, codeID).Scan(&id); err != nil {
			write(w, 404, resp{Code: 404, Message: "no_active_code"})
			return
		}
	} else {
		if err := tx.QueryRow(`SELECT id FROM checkin_codes WHERE event_id=? AND enabled=1 ORDER BY id DESC LIMIT 1`, eventID).Scan(&id); err != nil {
			write(w, 404, resp{Code: 404, Message: "no_active_code"})
			return
		}
	}
	if _, err := tx.Exec(`UPDATE checkin_codes SET enabled=0 WHERE id=?`, id); err != nil {
		write(w, 500, resp{Code: 500, Message: "db_error"})
		return
	}
	if err := auditTx(tx, actor, "disable_checkin_code", "checkin_codes", id, ""); err != nil {
		write(w, 500, resp{Code: 500, Message: "db_error"})
		return
	}
	if err := tx.Commit(); err != nil {
		write(w, 500, resp{Code: 500, Message: "tx_commit_failed"})
		return
	}
	write(w, 200, resp{Code: 0, Message: "disabled", Data: map[string]any{"id": id, "enabled": false}})
}

// actionCheckin always targets one explicit registration. checkin_code is an
// optional credential for that registration; target_id remains a compatibility
// alias for older clients.
func (a *app) actionCheckin(w http.ResponseWriter, in map[string]any) {
	actor := value(in["actor"], "")
	if actor == "" {
		write(w, 400, resp{Code: 400, Message: "validation_failed", Errors: []string{"actor is required"}})
		return
	}
	regID := int64(num(in["registration_id"]))
	legacyID := int64(num(in["target_id"]))
	if regID > 0 && legacyID > 0 && regID != legacyID {
		bad(w, "registration_id and target_id must identify the same registration")
		return
	}
	if regID == 0 {
		regID = legacyID
	}
	code := value(in["checkin_code"], "")
	if regID <= 0 {
		write(w, 400, resp{Code: 400, Message: "validation_failed", Errors: []string{"registration_id or target_id is required"}})
		return
	}

	tx, err := a.db.Begin()
	if err != nil {
		write(w, 500, resp{Code: 500, Message: "tx_error"})
		return
	}
	defer tx.Rollback()

	var status, payload string
	if err := tx.QueryRow(`SELECT status,payload FROM records WHERE kind='registrations' AND id=? AND deleted_at IS NULL`, regID).Scan(&status, &payload); err != nil {
		write(w, 404, resp{Code: 404, Message: "registration_not_found"})
		return
	}
	if status != "active" {
		write(w, 409, resp{Code: 409, Message: "registration_not_active"})
		return
	}
	eventID, ok := positiveJSONID(payload, "event_id")
	if !ok {
		write(w, 409, resp{Code: 409, Message: "invalid_registration"})
		return
	}
	var archived sql.NullString
	if err := tx.QueryRow(`SELECT deleted_at FROM records WHERE kind='events' AND id=?`, eventID).Scan(&archived); err != nil {
		write(w, 404, resp{Code: 404, Message: "event_not_found"})
		return
	}
	if archived.Valid {
		write(w, 409, resp{Code: 409, Message: "event_archived"})
		return
	}

	source, note := "registration_id", "source=registration_id"
	var codeID sql.NullInt64
	if code != "" {
		var cid, eid int64
		var enabled, mx, uc int
		var exp string
		if err := tx.QueryRow(`SELECT id,event_id,enabled,max_uses,used_count,expires_at FROM checkin_codes WHERE code=?`, code).Scan(&cid, &eid, &enabled, &mx, &uc, &exp); err != nil {
			write(w, 404, resp{Code: 404, Message: "code_not_found"})
			return
		}
		if enabled == 0 {
			write(w, 409, resp{Code: 409, Message: "code_disabled"})
			return
		}
		if t, e := time.Parse(time.RFC3339, exp); e != nil || !time.Now().UTC().Before(t) {
			write(w, 409, resp{Code: 409, Message: "code_expired"})
			return
		}
		if mx > 0 && uc >= mx {
			write(w, 409, resp{Code: 409, Message: "code_exhausted"})
			return
		}
		if eid != eventID {
			write(w, 409, resp{Code: 409, Message: "code_event_mismatch"})
			return
		}
		codeID = sql.NullInt64{Int64: cid, Valid: true}
		source = "code"
		note = "source=code"
		if _, err := tx.Exec(`UPDATE checkin_codes SET used_count=used_count+1 WHERE id=?`, cid); err != nil {
			write(w, 500, resp{Code: 500, Message: "db_error"})
			return
		}
		if err := auditTx(tx, actor, "use_checkin_code", "checkin_codes", cid, ""); err != nil {
			write(w, 500, resp{Code: 500, Message: "db_error"})
			return
		}
	}

	// One checkin per registration: explicit check first, unique index as the
	// concurrency backstop. Both paths return the same unified error.
	var dup int
	_ = tx.QueryRow(`SELECT COUNT(*) FROM checkins WHERE registration_id=?`, regID).Scan(&dup)
	if dup > 0 {
		write(w, 409, resp{Code: 409, Message: "already_checked_in"})
		return
	}
	now := time.Now().UTC().Format(time.RFC3339)
	res, err := tx.Exec(`INSERT INTO checkins(event_id,registration_id,source,checkin_code_id,operator,created_at) VALUES(?,?,?,?,?,?)`, eventID, regID, source, codeID, actor, now)
	if err != nil {
		if isUniqueViolation(err) {
			write(w, 409, resp{Code: 409, Message: "already_checked_in"})
			return
		}
		write(w, 500, resp{Code: 500, Message: "db_error"})
		return
	}
	cid, _ := res.LastInsertId()
	if err := auditTx(tx, actor, "checkin", "checkins", cid, note); err != nil {
		write(w, 500, resp{Code: 500, Message: "db_error"})
		return
	}
	if err := tx.Commit(); err != nil {
		write(w, 500, resp{Code: 500, Message: "tx_commit_failed"})
		return
	}
	write(w, 200, resp{Code: 0, Message: "checked_in", Data: map[string]any{
		"id": cid, "event_id": eventID, "registration_id": regID, "source": source,
		"checkin_code_id": nullInt(codeID), "operator": actor, "created_at": now,
	}})
}

func (a *app) stats(w http.ResponseWriter, r *http.Request) {
	rows, _ := a.db.Query(`SELECT kind,status,COUNT(*) FROM records WHERE deleted_at IS NULL GROUP BY kind,status ORDER BY kind`)
	defer rows.Close()
	out := []map[string]any{}
	for rows.Next() {
		var k, s string
		var c int
		_ = rows.Scan(&k, &s, &c)
		out = append(out, map[string]any{"kind": k, "status": s, "count": c})
	}
	write(w, 200, resp{Code: 0, Message: "ok", Data: out})
}

func (a *app) audit(actor, action, kind string, id int64, note string) {
	_, _ = a.db.Exec(`INSERT INTO audit_logs(actor,action,kind,target_id,note) VALUES(?,?,?,?,?)`, actor, action, kind, id, note)
}

func auditTx(tx *sql.Tx, actor, action, kind string, id int64, note string) error {
	_, err := tx.Exec(`INSERT INTO audit_logs(actor,action,kind,target_id,note) VALUES(?,?,?,?,?)`, actor, action, kind, id, note)
	return err
}

func readBody(r *http.Request) (map[string]any, []string) {
	var in map[string]any
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
		return nil, []string{"invalid json"}
	}
	errs := []string{}
	if strings.TrimSpace(value(in["name"], "")) == "" {
		errs = append(errs, "name is required")
	}
	if len(value(in["name"], "")) > 80 {
		errs = append(errs, "name too long")
	}
	return in, errs
}

func write(w http.ResponseWriter, status int, v resp) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
func bad(w http.ResponseWriter, msg string) {
	write(w, 400, resp{Code: 400, Message: "validation_failed", Errors: []string{msg}})
}
func split(p string) []string { return strings.Split(strings.Trim(p, "/"), "/") }
func getenv(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}
func clamp(s string, d, max int) int {
	n, _ := strconv.Atoi(s)
	if n < 1 {
		return d
	}
	if n > max {
		return max
	}
	return n
}
func value(v any, d string) string {
	if s, ok := v.(string); ok && strings.TrimSpace(s) != "" {
		return strings.TrimSpace(s)
	}
	return d
}
func num(v any) int { f, _ := v.(float64); return int(f) }

func integerField(in map[string]any, key string, defaultValue int) (int, error) {
	v, ok := in[key]
	if !ok {
		return defaultValue, nil
	}
	f, ok := v.(float64)
	if !ok || math.IsNaN(f) || math.IsInf(f, 0) || f != math.Trunc(f) || f > float64(math.MaxInt) || f < float64(math.MinInt) {
		return 0, fmt.Errorf("%s must be an integer", key)
	}
	return int(f), nil
}

func positiveQueryInt(rawValue, name string) (int, error) {
	n, err := strconv.Atoi(rawValue)
	if err != nil || n <= 0 {
		return 0, fmt.Errorf("%s must be a positive integer", name)
	}
	return n, nil
}

func binaryQueryFlag(rawValue, name string) (int, error) {
	switch strings.ToLower(rawValue) {
	case "1", "true":
		return 1, nil
	case "0", "false":
		return 0, nil
	default:
		return 0, fmt.Errorf("%s must be 0 or 1", name)
	}
}

func positiveJSONID(payload, key string) (int64, bool) {
	var data map[string]any
	if err := json.Unmarshal([]byte(payload), &data); err != nil {
		return 0, false
	}
	f, ok := data[key].(float64)
	if !ok || f <= 0 || f != math.Trunc(f) || f > float64(math.MaxInt64) {
		return 0, false
	}
	return int64(f), true
}
func raw(s string) any {
	var v any
	if json.Unmarshal([]byte(s), &v) != nil {
		return map[string]any{}
	}
	return v
}
func encode(v any) string {
	if v == nil {
		return "{}"
	}
	b, err := json.Marshal(v)
	if errors.Is(err, nil) {
		return string(b)
	}
	return "{}"
}
func nullInt(n sql.NullInt64) any {
	if n.Valid {
		return n.Int64
	}
	return nil
}
func isUniqueViolation(err error) bool {
	return err != nil && strings.Contains(err.Error(), "UNIQUE constraint failed")
}

// codeAvailable reports whether a code is enabled, not expired and (when a usage
// cap is set) not exhausted. expires_at is RFC3339 UTC; comparison is lexical
// which equals chronological for that fixed-width format.
func codeAvailable(enabled bool, maxUses, usedCount int, expiresAt string) bool {
	if !enabled {
		return false
	}
	if t, e := time.Parse(time.RFC3339, expiresAt); e != nil || !time.Now().UTC().Before(t) {
		return false
	}
	if maxUses > 0 && usedCount >= maxUses {
		return false
	}
	return true
}

// genCode returns a random short code. The alphabet has 32 symbols and 256 is a
// multiple of 32, so int(b[i])%32 is unbiased. Retries on (rare) collision are
// handled by the caller.
func genCode() string {
	const chars = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"
	b := make([]byte, codeLen)
	if _, err := rand.Read(b); err != nil {
		return "CHKIN0"
	}
	for i := range b {
		b[i] = chars[int(b[i])%len(chars)]
	}
	return string(b)
}

type rowScanner interface{ Scan(dest ...any) error }

func scanCode(rows *sql.Rows) map[string]any {
	var id, eventID, enabled, maxUses, usedCount int
	var code, exp, createdBy, createdAt string
	_ = rows.Scan(&id, &eventID, &code, &enabled, &maxUses, &usedCount, &exp, &createdBy, &createdAt)
	return codeMap(id, eventID, code, enabled, maxUses, usedCount, exp, createdBy, createdAt)
}

func scanCodeRow(row *sql.Row) (map[string]any, error) {
	var id, eventID, enabled, maxUses, usedCount int
	var code, exp, createdBy, createdAt string
	if err := row.Scan(&id, &eventID, &code, &enabled, &maxUses, &usedCount, &exp, &createdBy, &createdAt); err != nil {
		return nil, err
	}
	return codeMap(id, eventID, code, enabled, maxUses, usedCount, exp, createdBy, createdAt), nil
}

func codeMap(id, eventID int, code string, enabled, maxUses, usedCount int, exp, createdBy, createdAt string) map[string]any {
	return map[string]any{
		"id": id, "event_id": eventID, "code": code, "enabled": enabled == 1,
		"max_uses": maxUses, "used_count": usedCount, "expires_at": exp,
		"created_by": createdBy, "created_at": createdAt,
		"available": codeAvailable(enabled == 1, maxUses, usedCount, exp),
	}
}

func scanCheckin(rows *sql.Rows) map[string]any {
	var id, eventID, regID int
	var source, operator, createdAt string
	var codeID sql.NullInt64
	_ = rows.Scan(&id, &eventID, &regID, &source, &codeID, &operator, &createdAt)
	return checkinMap(id, eventID, regID, source, codeID, operator, createdAt)
}

func scanCheckinRow(row *sql.Row) (map[string]any, error) {
	var id, eventID, regID int
	var source, operator, createdAt string
	var codeID sql.NullInt64
	if err := row.Scan(&id, &eventID, &regID, &source, &codeID, &operator, &createdAt); err != nil {
		return nil, err
	}
	return checkinMap(id, eventID, regID, source, codeID, operator, createdAt), nil
}

func checkinMap(id, eventID, regID int, source string, codeID sql.NullInt64, operator, createdAt string) map[string]any {
	return map[string]any{
		"id": id, "event_id": eventID, "registration_id": regID, "source": source,
		"checkin_code_id": nullInt(codeID), "operator": operator, "created_at": createdAt,
	}
}
