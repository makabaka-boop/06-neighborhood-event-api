package main

import (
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
	"unicode/utf8"

	_ "modernc.org/sqlite"
)

const (
	serviceName = "neighborhood event api"
	port        = "8111"
	defaultDB   = "/data/events.db"
)

// Resources exposed through the generic /api/{resource} CRUD layer.
var resources = map[string]bool{"residents": true, "event_types": true, "events": true, "registrations": true, "checkins": true, "waitlists": true}

// Actions exposed through /api/actions/{name}. register/cancel_registration are
// real capacity-aware operations; the rest are logged as before.
var actions = map[string]bool{"register": true, "cancel_registration": true, "checkin": true, "close_event": true, "waitlist": true, "promote_waitlist": true, "cancel_waitlist": true}

// Waitlist status values.
const (
	waitlistWaiting   = "waiting"   // 等待中
	waitlistConverted = "converted" // 已转正
	waitlistCancelled = "cancelled" // 已取消
)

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
	// _txlock=immediate makes every db.Begin() issue BEGIN IMMEDIATE, acquiring
	// the write lock before capacity/uniqueness reads so concurrent writers
	// serialize correctly instead of over-booking on stale reads.
	db, err := sql.Open("sqlite", "file:"+p+"?_pragma=busy_timeout(5000)&_pragma=foreign_keys(ON)&_txlock=immediate")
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
		// registrations links a resident to an event with capacity-aware status.
		`CREATE TABLE IF NOT EXISTS registrations(id INTEGER PRIMARY KEY AUTOINCREMENT,event_id INTEGER NOT NULL,resident_id INTEGER NOT NULL,contact TEXT NOT NULL,note TEXT NOT NULL DEFAULT '',status TEXT NOT NULL DEFAULT 'active' CHECK(status IN ('active','cancelled')),created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP)`,
		// waitlists records the waitlist order, application time, contact and note.
		`CREATE TABLE IF NOT EXISTS waitlists(id INTEGER PRIMARY KEY AUTOINCREMENT,event_id INTEGER NOT NULL,resident_id INTEGER NOT NULL,sequence_no INTEGER NOT NULL,contact TEXT NOT NULL,note TEXT NOT NULL DEFAULT '',status TEXT NOT NULL DEFAULT 'waiting' CHECK(status IN ('waiting','converted','cancelled')),created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP)`,
		// A resident may hold at most one active registration per event.
		`CREATE UNIQUE INDEX IF NOT EXISTS idx_reg_active ON registrations(event_id,resident_id) WHERE status='active'`,
		// A resident may hold at most one effective (waiting) waitlist per event.
		`CREATE UNIQUE INDEX IF NOT EXISTS idx_waitlist_waiting ON waitlists(event_id,resident_id) WHERE status='waiting'`,
	}
	for _, s := range stmts {
		if _, err := a.db.Exec(s); err != nil {
			return err
		}
	}
	// Upgrade databases created before waitlists had an explicit FIFO sequence.
	if ok, err := a.hasColumn("waitlists", "sequence_no"); err != nil {
		return err
	} else if !ok {
		if _, err := a.db.Exec(`ALTER TABLE waitlists ADD COLUMN sequence_no INTEGER NOT NULL DEFAULT 0`); err != nil {
			return err
		}
	}
	if _, err := a.db.Exec(`UPDATE waitlists SET sequence_no=(SELECT COUNT(*) FROM waitlists old WHERE old.event_id=waitlists.event_id AND old.id<=waitlists.id) WHERE sequence_no=0`); err != nil {
		return err
	}
	if _, err := a.db.Exec(`CREATE UNIQUE INDEX IF NOT EXISTS idx_waitlist_sequence ON waitlists(event_id,sequence_no)`); err != nil {
		return err
	}
	for _, n := range seeds {
		_, _ = a.db.Exec(`INSERT INTO records(kind,name,status,payload) SELECT ?,?,'active','{}' WHERE NOT EXISTS(SELECT 1 FROM records WHERE kind=? AND name=? AND deleted_at IS NULL)`, seedKind, n, seedKind, n)
	}
	return nil
}

func (a *app) hasColumn(table, column string) (bool, error) {
	rows, err := a.db.Query(`PRAGMA table_info(` + table + `)`)
	if err != nil {
		return false, err
	}
	defer rows.Close()
	for rows.Next() {
		var cid, notNull, pk int
		var name, typ string
		var defaultValue sql.NullString
		if err := rows.Scan(&cid, &name, &typ, &notNull, &defaultValue, &pk); err != nil {
			return false, err
		}
		if name == column {
			return true, nil
		}
	}
	return false, rows.Err()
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
	// Registrations and waitlists are domain resources backed by their dedicated
	// tables, not generic records.
	if kind == "registrations" {
		a.registrations(w, r, parts)
		return
	}
	// waitlists live in a dedicated table; only list/detail are exposed, the
	// lifecycle is driven through /api/actions/*.
	if kind == "waitlists" {
		a.waitlists(w, r, parts)
		return
	}
	if len(parts) == 2 {
		if r.Method == http.MethodGet {
			a.list(w, r, kind)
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
			a.detail(w, kind, id)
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
	actor := strings.TrimSpace(r.URL.Query().Get("actor"))
	if actor == "" {
		bad(w, "actor is required")
		return
	}
	tx, err := a.db.Begin()
	if err != nil {
		write(w, 500, resp{Code: 500, Message: "tx_error"})
		return
	}
	defer tx.Rollback()
	res, err := tx.Exec(`UPDATE records SET deleted_at=?,updated_at=CURRENT_TIMESTAMP WHERE kind=? AND id=? AND deleted_at IS NULL`, time.Now().Format(time.RFC3339), kind, id)
	if err != nil {
		write(w, 500, resp{Code: 500, Message: "db_error"})
		return
	}
	if n, _ := res.RowsAffected(); n == 0 {
		write(w, 404, resp{Code: 404, Message: "not_found"})
		return
	}
	if kind == "residents" {
		if _, err = tx.Exec(`UPDATE registrations SET status='cancelled',updated_at=CURRENT_TIMESTAMP WHERE resident_id=? AND status='active'`, id); err != nil {
			write(w, 500, resp{Code: 500, Message: "db_error"})
			return
		}
		if _, err = tx.Exec(`UPDATE waitlists SET status='cancelled',updated_at=CURRENT_TIMESTAMP WHERE resident_id=? AND status='waiting'`, id); err != nil {
			write(w, 500, resp{Code: 500, Message: "db_error"})
			return
		}
	}
	if err = auditTx(tx, actor, "archive", kind, int64(id), ""); err != nil {
		write(w, 500, resp{Code: 500, Message: "db_error"})
		return
	}
	if err = tx.Commit(); err != nil {
		write(w, 500, resp{Code: 500, Message: "tx_commit_failed"})
		return
	}
	write(w, 200, resp{Code: 0, Message: "archived"})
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
	case "register":
		a.actRegister(w, in)
	case "cancel_registration":
		a.actCancelRegistration(w, in)
	case "waitlist":
		a.actWaitlist(w, in)
	case "promote_waitlist":
		a.actPromoteWaitlist(w, in)
	case "cancel_waitlist":
		a.actCancelWaitlist(w, in)
	default:
		// checkin / close_event: iter2/iter3 features, logged only.
		a.actLogged(w, in, name)
	}
}

// actLogged preserves the original generic action behavior: require actor and
// target_id, then write an audit log row. No domain logic.
func (a *app) actLogged(w http.ResponseWriter, in map[string]any, name string) {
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

func (a *app) stats(w http.ResponseWriter, r *http.Request) {
	rows, _ := a.db.Query(`SELECT kind,status,COUNT(*) FROM records WHERE deleted_at IS NULL GROUP BY kind,status ORDER BY kind`)
	recs := []map[string]any{}
	for rows.Next() {
		var k, s string
		var c int
		_ = rows.Scan(&k, &s, &c)
		recs = append(recs, map[string]any{"kind": k, "status": s, "count": c})
	}
	rows.Close()
	// Start from events so activities without a waitlist are represented by zeroes.
	wrows, _ := a.db.Query(`SELECT e.id,e.name,COALESCE(SUM(CASE WHEN w.status='waiting' THEN 1 ELSE 0 END),0),COALESCE(SUM(CASE WHEN w.status='converted' THEN 1 ELSE 0 END),0) FROM records e LEFT JOIN waitlists w ON w.event_id=e.id WHERE e.kind='events' AND e.deleted_at IS NULL GROUP BY e.id,e.name ORDER BY e.id`)
	wl := []map[string]any{}
	for wrows.Next() {
		var eid int
		var name string
		var waiting, converted int
		_ = wrows.Scan(&eid, &name, &waiting, &converted)
		wl = append(wl, map[string]any{"event_id": eid, "event_name": name, "waiting": waiting, "converted": converted})
	}
	wrows.Close()
	write(w, 200, resp{Code: 0, Message: "ok", Data: map[string]any{"records": recs, "waitlists": wl}})
}

func (a *app) audit(actor, action, kind string, id int64, note string) {
	_, _ = a.db.Exec(`INSERT INTO audit_logs(actor,action,kind,target_id,note) VALUES(?,?,?,?,?)`, actor, action, kind, id, note)
}

// auditTx writes an audit log row inside an ongoing transaction so the audit
// record commits atomically with the domain change it describes.
func auditTx(tx *sql.Tx, actor, action, kind string, id int64, note string) error {
	_, err := tx.Exec(`INSERT INTO audit_logs(actor,action,kind,target_id,note) VALUES(?,?,?,?,?)`, actor, action, kind, id, note)
	return err
}

// eventInfo loads an event's capacity and archive state. ok is false when the
// event does not exist; archived is true when it has been soft-deleted.
func (a *app) eventInfo(tx *sql.Tx, eventID int) (capacity int, ok, archived bool) {
	var payload, deleted sql.NullString
	err := tx.QueryRow(`SELECT payload,deleted_at FROM records WHERE kind='events' AND id=?`, eventID).Scan(&payload, &deleted)
	if err != nil {
		return 0, false, false
	}
	if deleted.Valid {
		return 0, true, true
	}
	return jsonInt(payload.String, "capacity"), true, false
}

// residentInfo loads a resident's name. ok is false when the resident does not
// exist or has been archived (已归档居民不可进入候补/报名).
func (a *app) residentInfo(tx *sql.Tx, residentID int) (name string, ok bool) {
	var n string
	var deleted sql.NullString
	err := tx.QueryRow(`SELECT name,deleted_at FROM records WHERE kind='residents' AND id=?`, residentID).Scan(&n, &deleted)
	if err != nil || deleted.Valid {
		return "", false
	}
	return n, true
}

// registeredCount returns the number of active registrations for an event.
func (a *app) registeredCount(tx *sql.Tx, eventID int) int {
	var c int
	_ = tx.QueryRow(`SELECT COUNT(*) FROM registrations reg JOIN records resident ON resident.id=reg.resident_id AND resident.kind='residents' AND resident.deleted_at IS NULL WHERE reg.event_id=? AND reg.status='active'`, eventID).Scan(&c)
	return c
}

// hasActiveRegistration reports whether a resident already holds an active
// registration for an event. Checked before the capacity check so an
// already-registered resident gets a precise error instead of event_full; the
// unique index still guards against concurrent duplicates.
func (a *app) hasActiveRegistration(tx *sql.Tx, eventID, residentID int) bool {
	var c int
	_ = tx.QueryRow(`SELECT COUNT(*) FROM registrations WHERE event_id=? AND resident_id=? AND status='active'`, eventID, residentID).Scan(&c)
	return c > 0
}

// actRegister creates a formal registration when remaining capacity allows.
func (a *app) actRegister(w http.ResponseWriter, in map[string]any) {
	actor := value(in["actor"], "")
	eventID := num(in["event_id"])
	residentID := num(in["resident_id"])
	contact, note := value(in["contact"], ""), value(in["note"], "")
	if errs := validateOperation(in, true, "event_id", "resident_id"); len(errs) > 0 {
		write(w, 400, resp{Code: 400, Message: "validation_failed", Errors: errs})
		return
	}
	tx, err := a.db.Begin()
	if err != nil {
		write(w, 500, resp{Code: 500, Message: "tx_error"})
		return
	}
	defer tx.Rollback()
	capacity, found, archived := a.eventInfo(tx, eventID)
	if !found {
		write(w, 404, resp{Code: 404, Message: "event_not_found"})
		return
	}
	if archived {
		write(w, 400, resp{Code: 400, Message: "event_archived"})
		return
	}
	rname, rok := a.residentInfo(tx, residentID)
	if !rok {
		write(w, 400, resp{Code: 400, Message: "resident_not_found_or_archived"})
		return
	}
	if a.hasActiveRegistration(tx, eventID, residentID) {
		write(w, 409, resp{Code: 409, Message: "already_registered"})
		return
	}
	var waitingForResident int
	_ = tx.QueryRow(`SELECT COUNT(*) FROM waitlists WHERE event_id=? AND resident_id=? AND status='waiting'`, eventID, residentID).Scan(&waitingForResident)
	if waitingForResident > 0 {
		write(w, 409, resp{Code: 409, Message: "already_waitlisted"})
		return
	}
	var waiting int
	_ = tx.QueryRow(`SELECT COUNT(*) FROM waitlists WHERE event_id=? AND status='waiting'`, eventID).Scan(&waiting)
	if waiting > 0 {
		write(w, 409, resp{Code: 409, Message: "waitlist_pending", Errors: []string{"promote the first waiting resident before accepting a new registration"}})
		return
	}
	count := a.registeredCount(tx, eventID)
	if count >= capacity {
		write(w, 409, resp{Code: 409, Message: "event_full", Errors: []string{"no remaining capacity, consider waitlist"}})
		return
	}
	res, err := tx.Exec(`INSERT INTO registrations(event_id,resident_id,contact,note,status) VALUES(?,?,?,?,'active')`, eventID, residentID, contact, note)
	if err != nil {
		if isUniqueViolation(err) {
			write(w, 409, resp{Code: 409, Message: "already_registered"})
			return
		}
		write(w, 500, resp{Code: 500, Message: "db_error"})
		return
	}
	regID, _ := res.LastInsertId()
	if err = auditTx(tx, actor, "register", "registrations", regID, note); err != nil {
		write(w, 500, resp{Code: 500, Message: "db_error"})
		return
	}
	if err = tx.Commit(); err != nil {
		write(w, 500, resp{Code: 500, Message: "tx_commit_failed"})
		return
	}
	write(w, 201, resp{Code: 0, Message: "registered", Data: map[string]any{"id": regID, "event_id": eventID, "resident": rname, "remaining": capacity - count - 1}})
}

// actCancelRegistration cancels an active registration, releasing its seat, and
// reports how many waitlist entries are now promotable for that event.
func (a *app) actCancelRegistration(w http.ResponseWriter, in map[string]any) {
	actor := value(in["actor"], "")
	regID := num(in["target_id"])
	if errs := validateOperation(in, false, "target_id"); len(errs) > 0 {
		write(w, 400, resp{Code: 400, Message: "validation_failed", Errors: errs})
		return
	}
	tx, err := a.db.Begin()
	if err != nil {
		write(w, 500, resp{Code: 500, Message: "tx_error"})
		return
	}
	defer tx.Rollback()
	var eventID int
	var status string
	err = tx.QueryRow(`SELECT event_id,status FROM registrations WHERE id=?`, regID).Scan(&eventID, &status)
	if err != nil {
		write(w, 404, resp{Code: 404, Message: "registration_not_found"})
		return
	}
	if status != "active" {
		write(w, 409, resp{Code: 409, Message: "already_cancelled"})
		return
	}
	res, err := tx.Exec(`UPDATE registrations SET status='cancelled',updated_at=CURRENT_TIMESTAMP WHERE id=? AND status='active'`, regID)
	if err != nil {
		write(w, 500, resp{Code: 500, Message: "db_error"})
		return
	}
	if n, _ := res.RowsAffected(); n == 0 {
		write(w, 409, resp{Code: 409, Message: "already_cancelled"})
		return
	}
	if err = auditTx(tx, actor, "cancel_registration", "registrations", int64(regID), "released 1 seat"); err != nil {
		write(w, 500, resp{Code: 500, Message: "db_error"})
		return
	}
	var waiting int
	_ = tx.QueryRow(`SELECT COUNT(*) FROM waitlists WHERE event_id=? AND status='waiting'`, eventID).Scan(&waiting)
	if err = tx.Commit(); err != nil {
		write(w, 500, resp{Code: 500, Message: "tx_commit_failed"})
		return
	}
	write(w, 200, resp{Code: 0, Message: "cancelled", Data: map[string]any{"released": true, "event_id": eventID, "waiting_waitlist": waiting}})
}

// actWaitlist submits a waitlist application recording order, application time,
// contact and note. Archived residents are rejected.
func (a *app) actWaitlist(w http.ResponseWriter, in map[string]any) {
	actor := value(in["actor"], "")
	eventID := num(in["event_id"])
	residentID := num(in["resident_id"])
	contact, note := value(in["contact"], ""), value(in["note"], "")
	if errs := validateOperation(in, true, "event_id", "resident_id"); len(errs) > 0 {
		write(w, 400, resp{Code: 400, Message: "validation_failed", Errors: errs})
		return
	}
	tx, err := a.db.Begin()
	if err != nil {
		write(w, 500, resp{Code: 500, Message: "tx_error"})
		return
	}
	defer tx.Rollback()
	capacity, found, archived := a.eventInfo(tx, eventID)
	if !found {
		write(w, 404, resp{Code: 404, Message: "event_not_found"})
		return
	}
	if archived {
		write(w, 400, resp{Code: 400, Message: "event_archived"})
		return
	}
	rname, rok := a.residentInfo(tx, residentID)
	if !rok {
		write(w, 400, resp{Code: 400, Message: "resident_not_found_or_archived"})
		return
	}
	if a.hasActiveRegistration(tx, eventID, residentID) {
		write(w, 409, resp{Code: 409, Message: "already_registered"})
		return
	}
	if a.registeredCount(tx, eventID) < capacity {
		write(w, 409, resp{Code: 409, Message: "event_has_capacity", Errors: []string{"register directly while seats are available"}})
		return
	}
	var sequence int
	_ = tx.QueryRow(`SELECT COALESCE(MAX(sequence_no),0)+1 FROM waitlists WHERE event_id=?`, eventID).Scan(&sequence)
	res, err := tx.Exec(`INSERT INTO waitlists(event_id,resident_id,sequence_no,contact,note,status) VALUES(?,?,?,?,?,'waiting')`, eventID, residentID, sequence, contact, note)
	if err != nil {
		if isUniqueViolation(err) {
			write(w, 409, resp{Code: 409, Message: "duplicate_waitlist", Errors: []string{"an effective waitlist already exists for this resident and event"}})
			return
		}
		write(w, 500, resp{Code: 500, Message: "db_error"})
		return
	}
	wid, _ := res.LastInsertId()
	var position int
	_ = tx.QueryRow(`SELECT COUNT(*) FROM waitlists WHERE event_id=? AND status='waiting' AND sequence_no<=?`, eventID, sequence).Scan(&position)
	if err = auditTx(tx, actor, "waitlist", "waitlists", wid, note); err != nil {
		write(w, 500, resp{Code: 500, Message: "db_error"})
		return
	}
	if err = tx.Commit(); err != nil {
		write(w, 500, resp{Code: 500, Message: "tx_commit_failed"})
		return
	}
	write(w, 201, resp{Code: 0, Message: "waitlisted", Data: map[string]any{"id": wid, "event_id": eventID, "resident": rname, "status": waitlistWaiting, "sequence_no": sequence, "position": position}})
}

// actPromoteWaitlist converts a waiting waitlist record into a formal
// registration when a seat is available.
func (a *app) actPromoteWaitlist(w http.ResponseWriter, in map[string]any) {
	actor := value(in["actor"], "")
	wid := num(in["target_id"])
	if errs := validateOperation(in, false, "target_id"); len(errs) > 0 {
		write(w, 400, resp{Code: 400, Message: "validation_failed", Errors: errs})
		return
	}
	tx, err := a.db.Begin()
	if err != nil {
		write(w, 500, resp{Code: 500, Message: "tx_error"})
		return
	}
	defer tx.Rollback()
	var eventID, residentID int
	var contact, note, status string
	err = tx.QueryRow(`SELECT event_id,resident_id,COALESCE(contact,''),COALESCE(note,''),status FROM waitlists WHERE id=?`, wid).Scan(&eventID, &residentID, &contact, &note, &status)
	if err != nil {
		write(w, 404, resp{Code: 404, Message: "waitlist_not_found"})
		return
	}
	if status != waitlistWaiting {
		write(w, 409, resp{Code: 409, Message: "not_waiting", Errors: []string{"waitlist record is " + status}})
		return
	}
	var headID int
	if err = tx.QueryRow(`SELECT id FROM waitlists WHERE event_id=? AND status='waiting' ORDER BY sequence_no,id LIMIT 1`, eventID).Scan(&headID); err != nil || headID != wid {
		write(w, 409, resp{Code: 409, Message: "not_waitlist_head", Errors: []string{"only the first waiting record can be promoted"}})
		return
	}
	capacity, found, archived := a.eventInfo(tx, eventID)
	if !found || archived {
		write(w, 400, resp{Code: 400, Message: "event_not_found"})
		return
	}
	if a.registeredCount(tx, eventID) >= capacity {
		write(w, 409, resp{Code: 409, Message: "event_full", Errors: []string{"no remaining capacity to promote"}})
		return
	}
	if _, rok := a.residentInfo(tx, residentID); !rok {
		write(w, 400, resp{Code: 400, Message: "resident_not_found_or_archived"})
		return
	}
	res, err := tx.Exec(`INSERT INTO registrations(event_id,resident_id,contact,note,status) VALUES(?,?,?,?,'active')`, eventID, residentID, contact, note)
	if err != nil {
		if isUniqueViolation(err) {
			write(w, 409, resp{Code: 409, Message: "already_registered"})
			return
		}
		write(w, 500, resp{Code: 500, Message: "db_error"})
		return
	}
	regID, _ := res.LastInsertId()
	if _, err = tx.Exec(`UPDATE waitlists SET status='converted',updated_at=CURRENT_TIMESTAMP WHERE id=? AND status='waiting'`, wid); err != nil {
		write(w, 500, resp{Code: 500, Message: "db_error"})
		return
	}
	if err = auditTx(tx, actor, "promote_waitlist", "waitlists", int64(wid), fmt.Sprintf("converted to registration %d", regID)); err != nil {
		write(w, 500, resp{Code: 500, Message: "db_error"})
		return
	}
	if err = tx.Commit(); err != nil {
		write(w, 500, resp{Code: 500, Message: "tx_commit_failed"})
		return
	}
	write(w, 200, resp{Code: 0, Message: "promoted", Data: map[string]any{"waitlist_id": wid, "registration_id": regID, "event_id": eventID, "status": waitlistConverted}})
}

// actCancelWaitlist cancels a waiting waitlist record.
func (a *app) actCancelWaitlist(w http.ResponseWriter, in map[string]any) {
	actor := value(in["actor"], "")
	wid := num(in["target_id"])
	if errs := validateOperation(in, false, "target_id"); len(errs) > 0 {
		write(w, 400, resp{Code: 400, Message: "validation_failed", Errors: errs})
		return
	}
	tx, err := a.db.Begin()
	if err != nil {
		write(w, 500, resp{Code: 500, Message: "tx_error"})
		return
	}
	defer tx.Rollback()
	res, err := tx.Exec(`UPDATE waitlists SET status='cancelled',updated_at=CURRENT_TIMESTAMP WHERE id=? AND status='waiting'`, wid)
	if err != nil {
		write(w, 500, resp{Code: 500, Message: "db_error"})
		return
	}
	if n, _ := res.RowsAffected(); n == 0 {
		var status string
		err = tx.QueryRow(`SELECT status FROM waitlists WHERE id=?`, wid).Scan(&status)
		if err != nil {
			write(w, 404, resp{Code: 404, Message: "waitlist_not_found"})
			return
		}
		write(w, 409, resp{Code: 409, Message: "not_waiting", Errors: []string{"waitlist record is " + status}})
		return
	}
	if err = auditTx(tx, actor, "cancel_waitlist", "waitlists", int64(wid), ""); err != nil {
		write(w, 500, resp{Code: 500, Message: "db_error"})
		return
	}
	if err = tx.Commit(); err != nil {
		write(w, 500, resp{Code: 500, Message: "tx_commit_failed"})
		return
	}
	write(w, 200, resp{Code: 0, Message: "cancelled", Data: map[string]any{"id": wid, "status": waitlistCancelled}})
}

// registrations exposes the same capacity-aware registrations created by the
// register action, so both resource and action APIs share one source of truth.
func (a *app) registrations(w http.ResponseWriter, r *http.Request, parts []string) {
	if len(parts) == 2 {
		switch r.Method {
		case http.MethodGet:
			a.listRegistrations(w, r)
		case http.MethodPost:
			in, errs := readJSON(r)
			if len(errs) > 0 {
				write(w, 400, resp{Code: 400, Message: "validation_failed", Errors: errs})
				return
			}
			a.actRegister(w, in)
		default:
			write(w, 405, resp{Code: 405, Message: "method_not_allowed"})
		}
		return
	}
	if len(parts) != 3 {
		write(w, 404, resp{Code: 404, Message: "not_found"})
		return
	}
	id, err := strconv.Atoi(parts[2])
	if err != nil || id <= 0 {
		bad(w, "id must be a positive integer")
		return
	}
	switch r.Method {
	case http.MethodGet:
		a.registrationDetail(w, id)
	case http.MethodPatch:
		a.updateRegistration(w, r, id)
	case http.MethodDelete:
		a.actCancelRegistration(w, map[string]any{"actor": r.URL.Query().Get("actor"), "target_id": float64(id)})
	default:
		write(w, 405, resp{Code: 405, Message: "method_not_allowed"})
	}
}

func (a *app) listRegistrations(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	page, size := clamp(q.Get("page"), 1, 100), clamp(q.Get("size"), 10, 100)
	where, args := []string{"1=1"}, []any{}
	if status := q.Get("status"); status != "" {
		if status != "active" && status != "cancelled" {
			bad(w, "unknown status")
			return
		}
		where, args = append(where, "reg.status=?"), append(args, status)
	}
	for _, filter := range []struct {
		name, column string
	}{{"event_id", "reg.event_id"}, {"resident_id", "reg.resident_id"}} {
		if rawID := q.Get(filter.name); rawID != "" {
			id, err := strconv.Atoi(rawID)
			if err != nil || id <= 0 {
				bad(w, filter.name+" must be a positive integer")
				return
			}
			where, args = append(where, filter.column+"=?"), append(args, id)
		}
	}
	condition := strings.Join(where, " AND ")
	var total int
	if err := a.db.QueryRow(`SELECT COUNT(*) FROM registrations reg WHERE `+condition, args...).Scan(&total); err != nil {
		write(w, 500, resp{Code: 500, Message: "db_error"})
		return
	}
	queryArgs := append(append([]any{}, args...), size, (page-1)*size)
	rows, err := a.db.Query(`SELECT reg.id,reg.event_id,reg.resident_id,COALESCE(e.name,''),COALESCE(r.name,''),COALESCE(reg.contact,''),COALESCE(reg.note,''),reg.status,reg.created_at,reg.updated_at FROM registrations reg LEFT JOIN records e ON e.id=reg.event_id AND e.kind='events' LEFT JOIN records r ON r.id=reg.resident_id AND r.kind='residents' WHERE `+condition+` ORDER BY reg.id DESC LIMIT ? OFFSET ?`, queryArgs...)
	if err != nil {
		write(w, 500, resp{Code: 500, Message: "db_error"})
		return
	}
	defer rows.Close()
	items := []map[string]any{}
	for rows.Next() {
		item, err := scanRegistration(rows)
		if err != nil {
			write(w, 500, resp{Code: 500, Message: "db_error"})
			return
		}
		items = append(items, item)
	}
	write(w, 200, resp{Code: 0, Message: "ok", Data: map[string]any{"items": items, "page": page, "size": size, "total": total}})
}

type scanner interface{ Scan(...any) error }

func scanRegistration(row scanner) (map[string]any, error) {
	var id, eventID, residentID int
	var eventName, residentName, contact, note, status, created, updated string
	if err := row.Scan(&id, &eventID, &residentID, &eventName, &residentName, &contact, &note, &status, &created, &updated); err != nil {
		return nil, err
	}
	return map[string]any{"id": id, "event_id": eventID, "resident_id": residentID, "event_name": eventName, "resident_name": residentName, "contact": contact, "note": note, "status": status, "created_at": created, "updated_at": updated}, nil
}

func (a *app) registrationDetail(w http.ResponseWriter, id int) {
	row := a.db.QueryRow(`SELECT reg.id,reg.event_id,reg.resident_id,COALESCE(e.name,''),COALESCE(r.name,''),COALESCE(reg.contact,''),COALESCE(reg.note,''),reg.status,reg.created_at,reg.updated_at FROM registrations reg LEFT JOIN records e ON e.id=reg.event_id AND e.kind='events' LEFT JOIN records r ON r.id=reg.resident_id AND r.kind='residents' WHERE reg.id=?`, id)
	item, err := scanRegistration(row)
	if err == sql.ErrNoRows {
		write(w, 404, resp{Code: 404, Message: "not_found"})
		return
	}
	if err != nil {
		write(w, 500, resp{Code: 500, Message: "db_error"})
		return
	}
	write(w, 200, resp{Code: 0, Message: "ok", Data: item})
}

func (a *app) updateRegistration(w http.ResponseWriter, r *http.Request, id int) {
	in, errs := readJSON(r)
	if len(errs) == 0 {
		errs = validateOperation(in, true)
	}
	if len(errs) > 0 {
		write(w, 400, resp{Code: 400, Message: "validation_failed", Errors: errs})
		return
	}
	res, err := a.db.Exec(`UPDATE registrations SET contact=?,note=?,updated_at=CURRENT_TIMESTAMP WHERE id=?`, value(in["contact"], ""), value(in["note"], ""), id)
	if err != nil {
		write(w, 500, resp{Code: 500, Message: "db_error"})
		return
	}
	if n, _ := res.RowsAffected(); n == 0 {
		write(w, 404, resp{Code: 404, Message: "not_found"})
		return
	}
	a.audit(value(in["actor"], ""), "update", "registrations", int64(id), value(in["note"], ""))
	write(w, 200, resp{Code: 0, Message: "updated"})
}

// waitlists routes the dedicated waitlists resource (list/detail only).
func (a *app) waitlists(w http.ResponseWriter, r *http.Request, parts []string) {
	if len(parts) == 2 && r.Method == http.MethodGet {
		a.listWaitlists(w, r)
		return
	}
	if len(parts) == 3 && r.Method == http.MethodGet {
		id, err := strconv.Atoi(parts[2])
		if err != nil {
			bad(w, "id must be number")
			return
		}
		a.waitlistDetail(w, id)
		return
	}
	write(w, 405, resp{Code: 405, Message: "method_not_allowed"})
}

// listWaitlists supports filtering by event, resident name, status and
// application time, with pagination. Order is FIFO (earliest first) so the
// waitlist order is visible to operators.
func (a *app) listWaitlists(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	page, size := clamp(q.Get("page"), 1, 100), clamp(q.Get("size"), 10, 100)
	where, args := []string{"1=1"}, []any{}
	var fromDate, toDate time.Time
	if v := q.Get("event_id"); v != "" {
		e, err := strconv.Atoi(v)
		if err != nil || e <= 0 {
			bad(w, "event_id must be a positive integer")
			return
		}
		var exists int
		if err := a.db.QueryRow(`SELECT COUNT(*) FROM records WHERE kind='events' AND id=?`, e).Scan(&exists); err != nil || exists == 0 {
			bad(w, "event_id does not exist")
			return
		}
		where = append(where, "w.event_id=?")
		args = append(args, e)
	}
	if s := q.Get("status"); s != "" {
		if s != waitlistWaiting && s != waitlistConverted && s != waitlistCancelled {
			bad(w, "unknown status")
			return
		}
		where = append(where, "w.status=?")
		args = append(args, s)
	}
	if name := q.Get("q"); name != "" {
		where = append(where, "r.name LIKE ?")
		args = append(args, "%"+name+"%")
	}
	if from := q.Get("from"); from != "" {
		var err error
		if fromDate, err = time.Parse("2006-01-02", from); err != nil {
			bad(w, "from must use YYYY-MM-DD")
			return
		}
		where = append(where, "w.created_at>=?")
		args = append(args, from)
	}
	if to := q.Get("to"); to != "" {
		date, err := time.Parse("2006-01-02", to)
		if err != nil {
			bad(w, "to must use YYYY-MM-DD")
			return
		}
		toDate = date
		where = append(where, "w.created_at<?")
		args = append(args, date.AddDate(0, 0, 1).Format("2006-01-02"))
	}
	if !fromDate.IsZero() && !toDate.IsZero() && fromDate.After(toDate) {
		bad(w, "from must not be after to")
		return
	}
	condition := strings.Join(where, " AND ")
	var total int
	if err := a.db.QueryRow(`SELECT COUNT(*) FROM waitlists w LEFT JOIN records r ON r.id=w.resident_id AND r.kind='residents' WHERE `+condition, args...).Scan(&total); err != nil {
		write(w, 500, resp{Code: 500, Message: "db_error"})
		return
	}
	queryArgs := append(append([]any{}, args...), size, (page-1)*size)
	query := fmt.Sprintf(`SELECT w.id,w.event_id,w.resident_id,w.sequence_no,COALESCE(r.name,''),COALESCE(w.contact,''),COALESCE(w.note,''),w.status,w.created_at,w.updated_at FROM waitlists w LEFT JOIN records r ON r.id=w.resident_id AND r.kind='residents' WHERE %s ORDER BY w.event_id,w.sequence_no,w.id LIMIT ? OFFSET ?`, condition)
	rows, err := a.db.Query(query, queryArgs...)
	if err != nil {
		write(w, 500, resp{Code: 500, Message: "db_error"})
		return
	}
	defer rows.Close()
	out := []map[string]any{}
	for rows.Next() {
		var id, eid, rid, sequence int
		var name, contact, note, status, c, u string
		if err := rows.Scan(&id, &eid, &rid, &sequence, &name, &contact, &note, &status, &c, &u); err != nil {
			write(w, 500, resp{Code: 500, Message: "db_error"})
			return
		}
		out = append(out, map[string]any{"id": id, "event_id": eid, "resident_id": rid, "sequence_no": sequence, "resident_name": name, "contact": contact, "note": note, "status": status, "created_at": c, "updated_at": u})
	}
	write(w, 200, resp{Code: 0, Message: "ok", Data: map[string]any{"items": out, "page": page, "size": size, "total": total}})
}

// waitlistDetail returns a single waitlist record.
func (a *app) waitlistDetail(w http.ResponseWriter, id int) {
	row := a.db.QueryRow(`SELECT w.id,w.event_id,w.resident_id,w.sequence_no,COALESCE(r.name,''),COALESCE(w.contact,''),COALESCE(w.note,''),w.status,w.created_at,w.updated_at FROM waitlists w LEFT JOIN records r ON r.id=w.resident_id AND r.kind='residents' WHERE w.id=?`, id)
	var eid, rid, sequence int
	var name, contact, note, status, c, u string
	if err := row.Scan(&id, &eid, &rid, &sequence, &name, &contact, &note, &status, &c, &u); err != nil {
		write(w, 404, resp{Code: 404, Message: "not_found"})
		return
	}
	write(w, 200, resp{Code: 0, Message: "ok", Data: map[string]any{"id": id, "event_id": eid, "resident_id": rid, "sequence_no": sequence, "resident_name": name, "contact": contact, "note": note, "status": status, "created_at": c, "updated_at": u}})
}

func readJSON(r *http.Request) (map[string]any, []string) {
	var in map[string]any
	decoder := json.NewDecoder(r.Body)
	if err := decoder.Decode(&in); err != nil {
		return nil, []string{"invalid json"}
	}
	return in, nil
}

func readBody(r *http.Request) (map[string]any, []string) {
	in, parseErrs := readJSON(r)
	if len(parseErrs) > 0 {
		return nil, parseErrs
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
func num(v any) int {
	f, ok := v.(float64)
	if !ok || f != math.Trunc(f) || f > math.MaxInt || f < math.MinInt {
		return 0
	}
	return int(f)
}

// jsonInt extracts an integer field from a JSON object stored as a string.
func jsonInt(s, key string) int {
	var m map[string]any
	if json.Unmarshal([]byte(s), &m) != nil {
		return 0
	}
	return num(m[key])
}

// isUniqueViolation reports whether err is a SQLite UNIQUE constraint failure.
func isUniqueViolation(err error) bool {
	return err != nil && strings.Contains(err.Error(), "UNIQUE constraint failed")
}

// validateIDs returns validation errors for any named field whose value is not
// a positive integer.
func validateIDs(in map[string]any, fields ...string) []string {
	errs := []string{}
	for _, f := range fields {
		v, ok := in[f].(float64)
		if !ok || v <= 0 || v != math.Trunc(v) || v > math.MaxInt {
			errs = append(errs, f+" must be a positive integer")
		}
	}
	return errs
}

func validateOperation(in map[string]any, requireContact bool, idFields ...string) []string {
	errs := validateIDs(in, idFields...)
	actor := value(in["actor"], "")
	if actor == "" {
		errs = append(errs, "actor is required")
	} else if utf8.RuneCountInString(actor) > 80 {
		errs = append(errs, "actor too long")
	}
	contact := value(in["contact"], "")
	if requireContact && contact == "" {
		errs = append(errs, "contact is required")
	}
	if utf8.RuneCountInString(contact) > 120 {
		errs = append(errs, "contact too long")
	}
	if utf8.RuneCountInString(value(in["note"], "")) > 500 {
		errs = append(errs, "note too long")
	}
	return errs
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
