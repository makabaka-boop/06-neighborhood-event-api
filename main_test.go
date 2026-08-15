package main

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"sync"
	"testing"
	"time"
)

// newTestApp builds an app backed by a fresh temp DB.
func newTestApp(t *testing.T) *app {
	t.Helper()
	os.Setenv("DB_PATH", t.TempDir()+"/app.db")
	a, err := newApp()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { a.db.Close() })
	return a
}

func do(t *testing.T, a *app, method, path string, body any) (int, map[string]any) {
	t.Helper()
	var r io.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		r = bytes.NewReader(b)
	}
	req := httptest.NewRequest(method, path, r)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	rr := httptest.NewRecorder()
	a.ServeHTTP(rr, req)
	var out map[string]any
	_ = json.Unmarshal(rr.Body.Bytes(), &out)
	return rr.Code, out
}

func createEvent(t *testing.T, a *app, name string) int {
	_, out := do(t, a, "POST", "/api/events", map[string]any{
		"name": name, "actor": "tester", "payload": map[string]any{"capacity": 30},
	})
	return int(out["data"].(map[string]any)["id"].(float64))
}

func createRegistration(t *testing.T, a *app, eventID, residentID int, name, phone string) int {
	_, out := do(t, a, "POST", "/api/registrations", map[string]any{
		"name": name, "actor": "tester",
		"payload": map[string]any{"event_id": eventID, "resident_id": residentID, "name": name, "phone": phone},
	})
	return int(out["data"].(map[string]any)["id"].(float64))
}

func generateCode(t *testing.T, a *app, actor string, eventID int, ttl, maxUses int) map[string]any {
	body := map[string]any{"actor": actor, "event_id": eventID}
	if ttl > 0 {
		body["ttl_minutes"] = ttl
	}
	if maxUses >= 0 {
		body["max_uses"] = maxUses
	}
	st, out := do(t, a, "POST", "/api/actions/generate_checkin_code", body)
	if st != 201 {
		t.Fatalf("generate code status=%d body=%v", st, out)
	}
	return out["data"].(map[string]any)
}

func msg(out map[string]any) string {
	if v, ok := out["message"].(string); ok {
		return v
	}
	return ""
}

func TestHealthCreateList(t *testing.T) {
	os.Setenv("DB_PATH", t.TempDir()+"/app.db")
	a, err := newApp()
	if err != nil {
		t.Fatal(err)
	}
	defer a.db.Close()
	req := httptest.NewRequest(http.MethodGet, "/health", nil)
	rr := httptest.NewRecorder()
	a.ServeHTTP(rr, req)
	if rr.Code != 200 {
		t.Fatalf("health=%d", rr.Code)
	}
	body := bytes.NewBufferString(`{"name":"周六跳蚤市集","actor":"tester","payload":{"capacity":30}}`)
	req = httptest.NewRequest(http.MethodPost, "/api/events", body)
	rr = httptest.NewRecorder()
	a.ServeHTTP(rr, req)
	if rr.Code != 201 {
		t.Fatalf("create=%d %s", rr.Code, rr.Body.String())
	}
	req = httptest.NewRequest(http.MethodGet, "/api/events?q=跳蚤", nil)
	rr = httptest.NewRecorder()
	a.ServeHTTP(rr, req)
	if rr.Code != 200 || !bytes.Contains(rr.Body.Bytes(), []byte("周六跳蚤市集")) {
		t.Fatalf("list failed: %d %s", rr.Code, rr.Body.String())
	}
}

// Generate: creates a usable code; a second enabled code for the same event is rejected.
func TestGenerateCode(t *testing.T) {
	a := newTestApp(t)
	ev := createEvent(t, a, "亲子运动会")
	c := generateCode(t, a, "ops", ev, 30, 0)
	if len(c["code"].(string)) != codeLen {
		t.Fatalf("code length=%v", c["code"])
	}
	if c["enabled"] != true || c["available"] != true || c["used_count"].(float64) != 0 {
		t.Fatalf("unexpected code state: %v", c)
	}
	st, out := do(t, a, "POST", "/api/actions/generate_checkin_code", map[string]any{"actor": "ops", "event_id": ev, "ttl_minutes": 30})
	if st != 409 || msg(out) != "active_code_exists" {
		t.Fatalf("second code want 409 active_code_exists, got %d %v", st, out)
	}
}

// Generate: parameters clamp and expiry boundary is explicit.
func TestGenerateCodeParams(t *testing.T) {
	a := newTestApp(t)
	ev := createEvent(t, a, "便民集市")
	// ttl clamps to default when <= 0
	c1 := generateCode(t, a, "ops", ev, 0, 0)
	exp := c1["expires_at"].(string)
	parsed, err := time.Parse(time.RFC3339, exp)
	if err != nil {
		t.Fatalf("expires_at not RFC3339: %v", err)
	}
	created, _ := time.Parse(time.RFC3339, c1["created_at"].(string))
	d := parsed.Sub(created)
	if d < 29*time.Minute || d > 31*time.Minute {
		t.Fatalf("default ttl want ~30m, got %v", d)
	}
	// Out-of-range values are rejected instead of clamped.
	st, out := do(t, a, "POST", "/api/actions/generate_checkin_code", map[string]any{"actor": "ops", "event_id": ev, "ttl_minutes": 99999})
	if st != 400 || msg(out) != "validation_failed" {
		t.Fatalf("invalid ttl should fail validation, got %d %v", st, out)
	}
	st, _ = do(t, a, "POST", "/api/actions/disable_checkin_code", map[string]any{"actor": "ops", "event_id": ev})
	if st != 200 {
		t.Fatal("disable failed")
	}
	st, out = do(t, a, "POST", "/api/actions/generate_checkin_code", map[string]any{"actor": "ops", "event_id": ev, "ttl_minutes": 10, "max_uses": -5})
	if st != 400 || msg(out) != "validation_failed" {
		t.Fatalf("negative max_uses should fail validation, got %d %v", st, out)
	}
}

// Generate requires actor + event_id and rejects unknown events.
func TestGenerateCodeValidation(t *testing.T) {
	a := newTestApp(t)
	ev := createEvent(t, a, "安全宣讲")
	cases := []struct {
		body map[string]any
		st   int
		m    string
	}{
		{map[string]any{"event_id": ev}, 400, "validation_failed"},
		{map[string]any{"actor": "ops"}, 400, "validation_failed"},
		{map[string]any{"actor": "ops", "event_id": 999999}, 404, "event_not_found"},
	}
	for _, c := range cases {
		st, out := do(t, a, "POST", "/api/actions/generate_checkin_code", c.body)
		if st != c.st || msg(out) != c.m {
			t.Fatalf("want %d %s, got %d %v", c.st, c.m, st, out)
		}
	}
}

// Disable: by event_id and by code_id; disabling twice reports no active code.
func TestDisableCode(t *testing.T) {
	a := newTestApp(t)
	ev := createEvent(t, a, "亲子运动会")
	c := generateCode(t, a, "ops", ev, 30, 0)
	codeID := int64(c["id"].(float64))

	// disable by code_id
	st, out := do(t, a, "POST", "/api/actions/disable_checkin_code", map[string]any{"actor": "ops", "code_id": codeID})
	if st != 200 || msg(out) != "disabled" {
		t.Fatalf("disable by code_id want 200 disabled, got %d %v", st, out)
	}
	// second disable -> no active code
	st, out = do(t, a, "POST", "/api/actions/disable_checkin_code", map[string]any{"actor": "ops", "event_id": ev})
	if st != 404 || msg(out) != "no_active_code" {
		t.Fatalf("second disable want 404 no_active_code, got %d %v", st, out)
	}
	// regenerate + disable by event_id
	c2 := generateCode(t, a, "ops", ev, 30, 0)
	st, out = do(t, a, "POST", "/api/actions/disable_checkin_code", map[string]any{"actor": "ops", "event_id": ev})
	if st != 200 {
		t.Fatalf("disable by event_id want 200, got %d %v", st, out)
	}
	if int64(c2["id"].(float64)) == codeID {
		t.Fatal("regenerated code should differ")
	}
}

// Expired code cannot be used to check in (expiry boundary is exclusive).
func TestExpiredCode(t *testing.T) {
	a := newTestApp(t)
	ev := createEvent(t, a, "亲子运动会")
	c := generateCode(t, a, "ops", ev, 30, 0)
	reg := createRegistration(t, a, ev, 1001, "张三", "13800000001")
	codeID := c["code"].(string)

	// Force expiry in the DB.
	past := time.Now().UTC().Add(-1 * time.Minute).Format(time.RFC3339)
	if _, err := a.db.Exec(`UPDATE checkin_codes SET expires_at=? WHERE id=?`, past, c["id"]); err != nil {
		t.Fatal(err)
	}

	st, out := do(t, a, "POST", "/api/actions/checkin", map[string]any{
		"actor": "ops", "checkin_code": codeID, "registration_id": reg,
	})
	if st != 409 || msg(out) != "code_expired" {
		t.Fatalf("expired code want 409 code_expired, got %d %v", st, out)
	}
	// detail reflects not-available
	_, d := do(t, a, "GET", "/api/events/"+itoa(ev), nil)
	cc := d["data"].(map[string]any)["checkin_code"].(map[string]any)
	if cc["available"] != false {
		t.Fatalf("expired code available want false, got %v", cc["available"])
	}
	if cc["enabled"] != false {
		t.Fatalf("expired code should auto-disable, got enabled=%v", cc["enabled"])
	}
	// The expired row no longer occupies the event's unique active-code slot.
	if replacement := generateCode(t, a, "ops", ev, 30, 0); replacement["id"] == c["id"] {
		t.Fatal("expired code was not replaced")
	}
	_ = reg
}

// Archived events cannot generate a code.
func TestArchivedNoCode(t *testing.T) {
	a := newTestApp(t)
	ev := createEvent(t, a, "便民集市")
	reg := createRegistration(t, a, ev, 1001, "张三", "13800000001")
	code := generateCode(t, a, "ops", ev, 30, 0)
	// archive the event
	st, _ := do(t, a, "DELETE", "/api/events/"+itoa(ev)+"?actor=ops", nil)
	if st != 200 {
		t.Fatalf("archive status=%d", st)
	}
	st, out := do(t, a, "POST", "/api/actions/generate_checkin_code", map[string]any{"actor": "ops", "event_id": ev, "ttl_minutes": 30})
	if st != 409 || msg(out) != "event_archived" {
		t.Fatalf("archived generate want 409 event_archived, got %d %v", st, out)
	}
	for _, body := range []map[string]any{
		{"actor": "v", "registration_id": reg},
		{"actor": "v", "registration_id": reg, "checkin_code": code["code"]},
	} {
		st, out = do(t, a, "POST", "/api/actions/checkin", body)
		if st != 409 || msg(out) != "event_archived" {
			t.Fatalf("archived event accepted checkin: %d %v", st, out)
		}
	}
	var enabled int
	_ = a.db.QueryRow(`SELECT enabled FROM checkin_codes WHERE id=?`, code["id"]).Scan(&enabled)
	if enabled != 0 {
		t.Fatalf("archiving event left code enabled=%d", enabled)
	}
}

// Two checkin modes: by registration id and by code+fields.
func TestCheckinBothModes(t *testing.T) {
	a := newTestApp(t)
	ev := createEvent(t, a, "亲子运动会")
	r1 := createRegistration(t, a, ev, 1001, "张三", "13800000001")
	r2 := createRegistration(t, a, ev, 1002, "李四", "13800000002")
	c := generateCode(t, a, "ops", ev, 30, 0)
	code := c["code"].(string)

	// Mode A: by registration id
	st, out := do(t, a, "POST", "/api/actions/checkin", map[string]any{"actor": "volunteer", "registration_id": r1})
	if st != 200 || msg(out) != "checked_in" {
		t.Fatalf("mode A want 200 checked_in, got %d %v", st, out)
	}
	d := out["data"].(map[string]any)
	if d["source"] != "registration_id" || d["operator"] != "volunteer" {
		t.Fatalf("mode A attribution wrong: %v", d)
	}

	// Mode B: by code + registration_id
	st, out = do(t, a, "POST", "/api/actions/checkin", map[string]any{"actor": "volunteer", "checkin_code": code, "registration_id": r2})
	if st != 200 {
		t.Fatalf("mode B want 200, got %d %v", st, out)
	}
	d = out["data"].(map[string]any)
	if d["source"] != "code" {
		t.Fatalf("mode B source want code, got %v", d["source"])
	}
	if d["checkin_code_id"] == nil {
		t.Fatalf("mode B should record checkin_code_id: %v", d)
	}

	// Contact fields are not used for matching; the registration id is explicit.
	r3 := createRegistration(t, a, ev, 1003, "王五", "13800000003")
	st, out = do(t, a, "POST", "/api/actions/checkin", map[string]any{"actor": "volunteer", "checkin_code": code, "registration_id": r3, "name": "ignored", "phone": "ignored"})
	if st != 200 {
		t.Fatalf("mode B by name want 200, got %d %v", st, out)
	}
}

// Duplicate checkin returns the unified already_checked_in error regardless of mode.
func TestCheckinDuplicate(t *testing.T) {
	a := newTestApp(t)
	ev := createEvent(t, a, "亲子运动会")
	r1 := createRegistration(t, a, ev, 1001, "张三", "13800000001")
	c := generateCode(t, a, "ops", ev, 30, 0)
	code := c["code"].(string)

	// initial checkin by id
	st, _ := do(t, a, "POST", "/api/actions/checkin", map[string]any{"actor": "v", "registration_id": r1})
	if st != 200 {
		t.Fatal("initial checkin failed")
	}
	// duplicate by id -> already_checked_in
	st, out := do(t, a, "POST", "/api/actions/checkin", map[string]any{"actor": "v", "registration_id": r1})
	if st != 409 || msg(out) != "already_checked_in" {
		t.Fatalf("dup by id want 409 already_checked_in, got %d %v", st, out)
	}
	// duplicate by code+fields -> same unified error
	st, out = do(t, a, "POST", "/api/actions/checkin", map[string]any{"actor": "v", "checkin_code": code, "registration_id": r1})
	if st != 409 || msg(out) != "already_checked_in" {
		t.Fatalf("dup by code want 409 already_checked_in, got %d %v", st, out)
	}
}

// Error attribution: each failure returns its specific error.
func TestCheckinErrorAttribution(t *testing.T) {
	a := newTestApp(t)
	ev := createEvent(t, a, "亲子运动会")
	createRegistration(t, a, ev, 1001, "张三", "13800000001")
	createRegistration(t, a, ev, 1002, "张三", "13800000002") // same name, different phone
	c := generateCode(t, a, "ops", ev, 30, 1)               // max_uses=1
	code := c["code"].(string)

	cases := []struct {
		name string
		body map[string]any
		st   int
		m    string
	}{
		{"no actor", map[string]any{"registration_id": 1}, 400, "validation_failed"},
		{"no target", map[string]any{"actor": "v"}, 400, "validation_failed"},
		{"unknown registration", map[string]any{"actor": "v", "registration_id": 999999}, 404, "registration_not_found"},
		{"unknown code", map[string]any{"actor": "v", "checkin_code": "NOPE00", "registration_id": c2id(t, a, ev, 1001)}, 404, "code_not_found"},
		{"code no registration id", map[string]any{"actor": "v", "checkin_code": code, "resident_id": 1001}, 400, "validation_failed"},
		{"code + unknown registration", map[string]any{"actor": "v", "checkin_code": code, "registration_id": 9999}, 404, "registration_not_found"},
	}
	for _, c := range cases {
		st, out := do(t, a, "POST", "/api/actions/checkin", c.body)
		if st != c.st || msg(out) != c.m {
			t.Fatalf("%s: want %d %s, got %d %v", c.name, c.st, c.m, st, out)
		}
	}

	// code exhausted (max_uses=1): first use succeeds, second by a different reg fails exhausted.
	r3 := createRegistration(t, a, ev, 1003, "赵六", "13800000003")
	st, out := do(t, a, "POST", "/api/actions/checkin", map[string]any{"actor": "v", "checkin_code": code, "registration_id": r3})
	if st != 200 {
		t.Fatalf("first code use want 200, got %d %v", st, out)
	}
	_ = r3
	st, out = do(t, a, "POST", "/api/actions/checkin", map[string]any{"actor": "v", "checkin_code": code, "registration_id": c2id(t, a, ev, 1001)})
	if st != 409 || msg(out) != "code_exhausted" {
		t.Fatalf("exhausted want 409 code_exhausted, got %d %v", st, out)
	}

	// Exhaustion releases the active slot; create another code, then disable it.
	disabledCode := generateCode(t, a, "ops", ev, 30, 0)["code"].(string)
	st, out = do(t, a, "POST", "/api/actions/disable_checkin_code", map[string]any{"actor": "ops", "event_id": ev})
	if st != 200 {
		t.Fatal("disable failed")
	}
	r4 := createRegistration(t, a, ev, 1004, "钱七", "13800000004")
	st, out = do(t, a, "POST", "/api/actions/checkin", map[string]any{"actor": "v", "checkin_code": disabledCode, "registration_id": r4})
	if st != 409 || msg(out) != "code_disabled" {
		t.Fatalf("disabled want 409 code_disabled, got %d %v", st, out)
	}
	_ = r4
}

// Event detail shows current checkin code status and checked-in count.
func TestEventDetail(t *testing.T) {
	a := newTestApp(t)
	ev := createEvent(t, a, "亲子运动会")
	createRegistration(t, a, ev, 1001, "张三", "13800000001")
	createRegistration(t, a, ev, 1002, "李四", "13800000002")

	_, d := do(t, a, "GET", "/api/events/"+itoa(ev), nil)
	data := d["data"].(map[string]any)
	if data["checkin_code"] != nil || data["checked_in_count"].(float64) != 0 {
		t.Fatalf("pre-code detail wrong: %v", data)
	}

	generateCode(t, a, "ops", ev, 30, 0)
	_, d = do(t, a, "GET", "/api/events/"+itoa(ev), nil)
	data = d["data"].(map[string]any)
	cc := data["checkin_code"].(map[string]any)
	if _, exposed := cc["code"]; exposed || cc["available"] != true {
		t.Fatalf("code status wrong: %v", cc)
	}

	// one checkin -> count 1
	do(t, a, "POST", "/api/actions/checkin", map[string]any{"actor": "v", "registration_id": int(c2id(t, a, ev, 1001))})
	_, d = do(t, a, "GET", "/api/events/"+itoa(ev), nil)
	data = d["data"].(map[string]any)
	if data["checked_in_count"].(float64) != 1 {
		t.Fatalf("checked_in_count want 1, got %v", data["checked_in_count"])
	}
}

// c2id finds a registration id by event+resident.
func c2id(t *testing.T, a *app, eventID, residentID int) int64 {
	t.Helper()
	var id int64
	_ = a.db.QueryRow(`SELECT id FROM records WHERE kind='registrations' AND deleted_at IS NULL AND json_extract(payload,'$.event_id')=? AND json_extract(payload,'$.resident_id')=?`, eventID, residentID).Scan(&id)
	if id == 0 {
		t.Fatalf("registration not found ev=%d res=%d", eventID, residentID)
	}
	return id
}

// Pending roster + has_available_code filter.
func TestPendingRosterFilter(t *testing.T) {
	a := newTestApp(t)
	ev := createEvent(t, a, "亲子运动会")
	ev2 := createEvent(t, a, "便民集市")
	r1 := createRegistration(t, a, ev, 1001, "张三", "13800000001")  // ev has code
	r2 := createRegistration(t, a, ev, 1002, "李四", "13800000002")  // ev has code
	r3 := createRegistration(t, a, ev2, 2001, "王五", "13800000003") // ev2 no code

	c := generateCode(t, a, "ops", ev, 30, 0)
	_ = c
	// check in r1
	st, _ := do(t, a, "POST", "/api/actions/checkin", map[string]any{"actor": "v", "registration_id": r1})
	if st != 200 {
		t.Fatal("checkin r1 failed")
	}

	// Check in r2 using the code so only that registration records code possession.
	st, out := do(t, a, "POST", "/api/actions/checkin", map[string]any{"actor": "v", "registration_id": r2, "checkin_code": c["code"]})
	if st != 200 {
		t.Fatalf("code checkin r2 failed: %v", out)
	}

	// pending=1 -> r3 (not checked-in r1/r2)
	_, out = do(t, a, "GET", "/api/registrations?pending=1&size=100", nil)
	items := out["data"].(map[string]any)["items"].([]any)
	ids := map[int]bool{}
	for _, it := range items {
		ids[int(it.(map[string]any)["id"].(float64))] = true
	}
	if ids[r1] || ids[r2] || !ids[r3] {
		t.Fatalf("pending roster wrong: %v", ids)
	}

	// has_checkin_code=1 is per registration, not per event: only r2 used a code.
	_, out = do(t, a, "GET", "/api/registrations?has_checkin_code=1&size=100", nil)
	items = out["data"].(map[string]any)["items"].([]any)
	got := map[int]bool{}
	for _, it := range items {
		got[int(it.(map[string]any)["id"].(float64))] = true
	}
	if got[r1] || got[r3] || !got[r2] {
		t.Fatalf("has_checkin_code=1 wrong: %v", got)
	}
	// The row itself carries its code association.
	for _, it := range items {
		if int(it.(map[string]any)["id"].(float64)) == r2 {
			if it.(map[string]any)["checked_in"] != true {
				t.Fatal("r2 should be checked in")
			}
			if it.(map[string]any)["has_checkin_code"] != true {
				t.Fatal("r2 should hold a checkin code association")
			}
		}
	}
	// has_checkin_code=0 includes r1 and r3, regardless of event-level code state.
	_, out = do(t, a, "GET", "/api/registrations?has_checkin_code=0&size=100", nil)
	items = out["data"].(map[string]any)["items"].([]any)
	without := map[int]bool{}
	for _, it := range items {
		without[int(it.(map[string]any)["id"].(float64))] = true
	}
	if !without[r1] || !without[r3] || without[r2] {
		t.Fatalf("has_checkin_code=0 wrong: %v", without)
	}
}

// Audit: generate / disable / use / checkin are all logged.
func TestAuditLogged(t *testing.T) {
	a := newTestApp(t)
	ev := createEvent(t, a, "亲子运动会")
	c := generateCode(t, a, "ops", ev, 30, 0)
	codeID := int64(c["id"].(float64))
	code := c["code"].(string)
	r1 := createRegistration(t, a, ev, 1001, "张三", "13800000001")

	// checkin by code triggers: use_checkin_code + checkin audits
	st, out := do(t, a, "POST", "/api/actions/checkin", map[string]any{"actor": "volunteer", "checkin_code": code, "registration_id": r1})
	if st != 200 {
		t.Fatalf("checkin want 200, got %d %v", st, out)
	}

	// disable -> disable_checkin_code audit
	do(t, a, "POST", "/api/actions/disable_checkin_code", map[string]any{"actor": "ops", "event_id": ev})

	rows, err := a.db.Query(`SELECT action,kind,target_id,actor FROM audit_logs ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	type row struct {
		action, kind string
		tid          int64
		actor        string
	}
	var got []row
	for rows.Next() {
		var r row
		_ = rows.Scan(&r.action, &r.kind, &r.tid, &r.actor)
		got = append(got, r)
	}
	want := map[string]bool{
		"generate_checkin_code": false,
		"disable_checkin_code":  false,
		"use_checkin_code":      false,
		"checkin":               false,
	}
	for _, r := range got {
		if _, ok := want[r.action]; ok {
			want[r.action] = true
		}
	}
	for k, seen := range want {
		if !seen {
			t.Fatalf("audit missing action %q (got %v)", k, got)
		}
	}
	// checkin audit target should be the checkin record; use_checkin_code target is the code
	var checkinTID, useTID int64
	for _, r := range got {
		if r.action == "checkin" {
			checkinTID = r.tid
		}
		if r.action == "use_checkin_code" {
			useTID = r.tid
		}
	}
	if useTID != codeID {
		t.Fatalf("use_checkin_code target want %d, got %d", codeID, useTID)
	}
	if checkinTID == 0 {
		t.Fatal("checkin audit target empty")
	}
	_ = r1
}

// Concurrency: many goroutines check in the same registration; exactly one succeeds.
func TestConcurrentCheckinDedup(t *testing.T) {
	a := newTestApp(t)
	ev := createEvent(t, a, "亲子运动会")
	r1 := createRegistration(t, a, ev, 1001, "张三", "13800000001")

	const n = 50
	var wg sync.WaitGroup
	var ok int
	var mu sync.Mutex
	wg.Add(n)
	for i := 0; i < n; i++ {
		go func() {
			defer wg.Done()
			st, _ := doConcurrent(a, "POST", "/api/actions/checkin", map[string]any{"actor": "v", "registration_id": r1})
			if st == 200 {
				mu.Lock()
				ok++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if ok != 1 {
		t.Fatalf("concurrent dedup want exactly 1 success, got %d", ok)
	}
	// exactly one checkin row
	var cnt int
	_ = a.db.QueryRow(`SELECT COUNT(*) FROM checkins WHERE registration_id=?`, r1).Scan(&cnt)
	if cnt != 1 {
		t.Fatalf("checkin rows want 1, got %d", cnt)
	}
}

// Concurrency: code with max_uses=1 used by two different registrations; never over-uses.
func TestConcurrentCodeNoOveruse(t *testing.T) {
	a := newTestApp(t)
	ev := createEvent(t, a, "亲子运动会")
	r1 := createRegistration(t, a, ev, 1001, "张三", "13800000001")
	r2 := createRegistration(t, a, ev, 1002, "李四", "13800000002")
	c := generateCode(t, a, "ops", ev, 30, 1) // max_uses = 1
	code := c["code"].(string)

	var wg sync.WaitGroup
	var ok, exhausted int
	var mu sync.Mutex
	wg.Add(2)
	for _, registrationID := range []int{r1, r2} {
		go func(registrationID int) {
			defer wg.Done()
			st, out := doConcurrent(a, "POST", "/api/actions/checkin", map[string]any{"actor": "v", "checkin_code": code, "registration_id": registrationID})
			mu.Lock()
			defer mu.Unlock()
			switch {
			case st == 200:
				ok++
			case st == 409 && msg(out) == "code_exhausted":
				exhausted++
			}
		}(registrationID)
	}
	wg.Wait()
	if ok != 1 || exhausted != 1 {
		t.Fatalf("over-use want 1 ok + 1 exhausted, got ok=%d exhausted=%d", ok, exhausted)
	}
	var used int
	_ = a.db.QueryRow(`SELECT used_count FROM checkin_codes WHERE id=?`, c["id"]).Scan(&used)
	if used != 1 {
		t.Fatalf("used_count want 1, got %d", used)
	}
}

// checkin_codes and checkins resources are GET-only and list/detail correctly.
func TestCodeAndCheckinResources(t *testing.T) {
	a := newTestApp(t)
	ev := createEvent(t, a, "亲子运动会")
	c := generateCode(t, a, "ops", ev, 30, 0)
	codeID := int64(c["id"].(float64))
	r1 := createRegistration(t, a, ev, 1001, "张三", "13800000001")
	do(t, a, "POST", "/api/actions/checkin", map[string]any{"actor": "v", "registration_id": r1})

	// POST checkin_codes -> 405
	st, _ := do(t, a, "POST", "/api/checkin_codes", map[string]any{"x": 1})
	if st != 405 {
		t.Fatalf("POST checkin_codes want 405, got %d", st)
	}
	// list codes by event
	_, out := do(t, a, "GET", "/api/checkin_codes?event_id="+itoa(ev), nil)
	items := out["data"].(map[string]any)["items"].([]any)
	if len(items) != 1 || int64(items[0].(map[string]any)["id"].(float64)) != codeID {
		t.Fatalf("list codes wrong: %v", items)
	}
	// detail code
	_, out = do(t, a, "GET", "/api/checkin_codes/"+itoa(int(codeID)), nil)
	if out["data"].(map[string]any)["code"] != c["code"] {
		t.Fatalf("code detail wrong: %v", out)
	}
	// list checkins by event
	_, out = do(t, a, "GET", "/api/checkins?event_id="+itoa(ev), nil)
	items = out["data"].(map[string]any)["items"].([]any)
	if len(items) != 1 {
		t.Fatalf("list checkins want 1, got %v", items)
	}
	if items[0].(map[string]any)["source"] != "registration_id" {
		t.Fatalf("checkin source wrong: %v", items[0])
	}
	// detail checkin
	chkID := int64(items[0].(map[string]any)["id"].(float64))
	_, out = do(t, a, "GET", "/api/checkins/"+itoa(int(chkID)), nil)
	if out["data"].(map[string]any)["registration_id"].(float64) != float64(r1) {
		t.Fatalf("checkin detail wrong: %v", out)
	}
}

func TestGenerateReplacesExpiredEnabledCode(t *testing.T) {
	a := newTestApp(t)
	ev := createEvent(t, a, "换码活动")
	old := generateCode(t, a, "ops", ev, 30, 0)
	past := time.Now().UTC().Add(-time.Minute).Format(time.RFC3339)
	_, _ = a.db.Exec(`UPDATE checkin_codes SET expires_at=?,enabled=1 WHERE id=?`, past, old["id"])

	replacement := generateCode(t, a, "ops", ev, 30, 0)
	if replacement["id"] == old["id"] {
		t.Fatal("expired code was reused")
	}
	var enabled int
	_ = a.db.QueryRow(`SELECT enabled FROM checkin_codes WHERE id=?`, old["id"]).Scan(&enabled)
	if enabled != 0 {
		t.Fatalf("expired code still enabled=%d", enabled)
	}
}

func TestCheckinValidatesRegistrationAndEvent(t *testing.T) {
	a := newTestApp(t)
	ev1 := createEvent(t, a, "活动一")
	ev2 := createEvent(t, a, "活动二")
	crossCode := generateCode(t, a, "ops", ev2, 30, 0)
	activeReg := createRegistration(t, a, ev1, 1001, "张三", "13800000001")

	st, out := do(t, a, "POST", "/api/actions/checkin", map[string]any{
		"actor": "v", "registration_id": activeReg, "checkin_code": crossCode["code"],
	})
	if st != 409 || msg(out) != "code_event_mismatch" {
		t.Fatalf("cross-event code accepted: %d %v", st, out)
	}

	cancelled := createRegistration(t, a, ev1, 1002, "李四", "13800000002")
	st, out = do(t, a, "PATCH", "/api/registrations/"+itoa(cancelled), map[string]any{
		"name": "李四", "actor": "ops", "status": "cancelled",
		"payload": map[string]any{"event_id": ev1, "resident_id": 1002},
	})
	if st != 200 {
		t.Fatalf("cancel registration setup failed: %d %v", st, out)
	}
	st, out = do(t, a, "POST", "/api/actions/checkin", map[string]any{"actor": "v", "registration_id": cancelled})
	if st != 409 || msg(out) != "registration_inactive" {
		t.Fatalf("cancelled registration checked in: %d %v", st, out)
	}
	st, out = do(t, a, "PATCH", "/api/events/"+itoa(ev1), map[string]any{
		"name": "活动一", "actor": "ops", "status": "closed", "payload": map[string]any{"capacity": 30},
	})
	if st != 200 {
		t.Fatalf("close event setup failed: %d %v", st, out)
	}
	st, out = do(t, a, "POST", "/api/actions/checkin", map[string]any{"actor": "v", "registration_id": activeReg})
	if st != 409 || msg(out) != "event_inactive" {
		t.Fatalf("inactive event accepted checkin: %d %v", st, out)
	}

	_, broken := do(t, a, "POST", "/api/registrations", map[string]any{
		"name": "异常报名", "actor": "tester", "payload": map[string]any{"resident_id": 1003},
	})
	brokenID := int(broken["data"].(map[string]any)["id"].(float64))
	st, out = do(t, a, "POST", "/api/actions/checkin", map[string]any{"actor": "v", "registration_id": brokenID})
	if st != 409 || msg(out) != "registration_invalid_event" {
		t.Fatalf("registration without event checked in: %d %v", st, out)
	}
}

func TestCheckinTargetIDCompatibility(t *testing.T) {
	a := newTestApp(t)
	ev := createEvent(t, a, "兼容签到")
	reg := createRegistration(t, a, ev, 1001, "张三", "13800000001")
	st, out := do(t, a, "POST", "/api/actions/checkin", map[string]any{"actor": "v", "target_id": reg})
	if st != 200 || out["data"].(map[string]any)["registration_id"].(float64) != float64(reg) {
		t.Fatalf("legacy target_id failed: %d %v", st, out)
	}
}

func TestStrictCheckinInputsAndListFilters(t *testing.T) {
	a := newTestApp(t)
	ev := createEvent(t, a, "参数校验")
	invalidBodies := []map[string]any{
		{"actor": "ops", "event_id": ev, "ttl_minutes": -1},
		{"actor": "ops", "event_id": ev, "ttl_minutes": "30"},
		{"actor": "ops", "event_id": ev, "ttl_minutes": 1.5},
		{"actor": "ops", "event_id": ev, "max_uses": -1},
		{"actor": "ops", "event_id": ev, "max_uses": "1"},
		{"actor": "ops", "event_id": "1"},
	}
	for _, body := range invalidBodies {
		st, out := do(t, a, "POST", "/api/actions/generate_checkin_code", body)
		if st != 400 || msg(out) != "validation_failed" {
			t.Fatalf("invalid generation input accepted: %d %v", st, out)
		}
	}

	paths := []string{
		"/api/registrations?event_id=nope", "/api/registrations?pending=2",
		"/api/registrations?has_checkin_code=true", "/api/registrations?status=unknown",
		"/api/checkin_codes?event_id=-1", "/api/checkin_codes?enabled=true",
		"/api/checkins?registration_id=bad", "/api/checkins?event_id=0",
		"/api/checkins?page=0", "/api/checkin_codes?size=101",
	}
	for _, path := range paths {
		st, out := do(t, a, "GET", path, nil)
		if st != 400 || msg(out) != "validation_failed" {
			t.Fatalf("invalid list filter ignored for %s: %d %v", path, st, out)
		}
	}
}

func TestDatabaseAssociationConstraints(t *testing.T) {
	a := newTestApp(t)
	ev1 := createEvent(t, a, "约束活动一")
	ev2 := createEvent(t, a, "约束活动二")
	reg1 := createRegistration(t, a, ev1, 1001, "张三", "13800000001")
	reg2 := createRegistration(t, a, ev2, 1002, "李四", "13800000002")
	code := generateCode(t, a, "ops", ev1, 30, 0)
	now := time.Now().UTC().Format(time.RFC3339)

	if _, err := a.db.Exec(`INSERT INTO checkin_codes(event_id,code,enabled,max_uses,used_count,expires_at,created_by) VALUES(999999,'BAD001',1,0,0,?,'test')`, now); err == nil {
		t.Fatal("orphan checkin code insert succeeded")
	}
	if _, err := a.db.Exec(`INSERT INTO checkins(event_id,registration_id,source,operator) VALUES(?,999999,'registration_id','test')`, ev1); err == nil {
		t.Fatal("orphan registration checkin insert succeeded")
	}
	if _, err := a.db.Exec(`INSERT INTO checkins(event_id,registration_id,source,operator) VALUES(?,?,'registration_id','test')`, ev2, reg1); err == nil {
		t.Fatal("registration/event mismatch insert succeeded")
	}
	if _, err := a.db.Exec(`INSERT INTO checkins(event_id,registration_id,source,checkin_code_id,operator) VALUES(?,?,'code',?,'test')`, ev2, reg2, code["id"]); err == nil {
		t.Fatal("checkin-code/event mismatch insert succeeded")
	}
	if _, err := a.db.Exec(`INSERT INTO checkins(event_id,registration_id,source,operator) VALUES(?,?,'code','test')`, ev1, reg1); err == nil {
		t.Fatal("code-source checkin without a code succeeded")
	}

	codeFKs, _ := a.foreignKeyCount("checkin_codes")
	checkinFKs, _ := a.foreignKeyCount("checkins")
	if codeFKs == 0 || checkinFKs < 3 {
		t.Fatalf("foreign keys missing: codes=%d checkins=%d", codeFKs, checkinFKs)
	}
}

func TestLegacyCheckinSchemaMigration(t *testing.T) {
	path := t.TempDir() + "/legacy.db"
	db, err := sql.Open("sqlite", "file:"+path)
	if err != nil {
		t.Fatal(err)
	}
	legacy := []string{
		`CREATE TABLE records(id INTEGER PRIMARY KEY AUTOINCREMENT,kind TEXT NOT NULL,name TEXT NOT NULL,status TEXT NOT NULL DEFAULT 'active',payload TEXT NOT NULL DEFAULT '{}',deleted_at TEXT,created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP)`,
		`INSERT INTO records(id,kind,name,status,payload) VALUES(1,'events','旧活动','active','{}')`,
		`INSERT INTO records(id,kind,name,status,payload) VALUES(2,'registrations','旧报名','active','{"event_id":1,"resident_id":10}')`,
		`CREATE TABLE checkin_codes(id INTEGER PRIMARY KEY AUTOINCREMENT,event_id INTEGER NOT NULL,code TEXT NOT NULL,enabled INTEGER NOT NULL DEFAULT 1,max_uses INTEGER NOT NULL DEFAULT 0,used_count INTEGER NOT NULL DEFAULT 0,expires_at TEXT NOT NULL,created_by TEXT NOT NULL DEFAULT 'system',created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP)`,
		`CREATE TABLE checkins(id INTEGER PRIMARY KEY AUTOINCREMENT,event_id INTEGER NOT NULL,registration_id INTEGER NOT NULL,source TEXT NOT NULL,checkin_code_id INTEGER,operator TEXT NOT NULL DEFAULT 'system',created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP)`,
		`INSERT INTO checkin_codes(id,event_id,code,enabled,max_uses,used_count,expires_at,created_by) VALUES(1,1,'OLD001',0,0,1,'2026-08-15T00:00:00Z','legacy')`,
		`INSERT INTO checkins(id,event_id,registration_id,source,checkin_code_id,operator) VALUES(1,1,2,'code',1,'legacy')`,
	}
	for _, statement := range legacy {
		if _, err := db.Exec(statement); err != nil {
			db.Close()
			t.Fatal(err)
		}
	}
	_ = db.Close()
	os.Setenv("DB_PATH", path)
	a, err := newApp()
	if err != nil {
		t.Fatal(err)
	}
	defer a.db.Close()
	var codes, checkins int
	_ = a.db.QueryRow(`SELECT COUNT(*) FROM checkin_codes WHERE id=1`).Scan(&codes)
	_ = a.db.QueryRow(`SELECT COUNT(*) FROM checkins WHERE id=1`).Scan(&checkins)
	if codes != 1 || checkins != 1 {
		t.Fatalf("legacy data not preserved: codes=%d checkins=%d", codes, checkins)
	}
	if err := a.migrate(); err != nil {
		t.Fatalf("migration is not idempotent: %v", err)
	}
}

// itoa is a small local strconv wrapper to keep the test file tidy.
func itoa(i int) string { return strconv.Itoa(i) }

func doConcurrent(a *app, method, path string, body any) (int, map[string]any) {
	b, _ := json.Marshal(body)
	req := httptest.NewRequest(method, path, bytes.NewReader(b))
	req.Header.Set("Content-Type", "application/json")
	rr := httptest.NewRecorder()
	a.ServeHTTP(rr, req)
	var out map[string]any
	_ = json.Unmarshal(rr.Body.Bytes(), &out)
	return rr.Code, out
}
