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

func TestGenerateReplacesExpiredOrExhaustedCode(t *testing.T) {
	a := newTestApp(t)
	ev := createEvent(t, a, "签到码轮换")
	first := generateCode(t, a, "ops", ev, 30, 1)
	if _, err := a.db.Exec(`UPDATE checkin_codes SET used_count=max_uses WHERE id=?`, first["id"]); err != nil {
		t.Fatal(err)
	}
	second := generateCode(t, a, "ops", ev, 30, 0)
	var firstEnabled int
	if err := a.db.QueryRow(`SELECT enabled FROM checkin_codes WHERE id=?`, first["id"]).Scan(&firstEnabled); err != nil || firstEnabled != 0 {
		t.Fatalf("exhausted code was not disabled: enabled=%d err=%v", firstEnabled, err)
	}

	past := time.Now().UTC().Add(-time.Minute).Format(time.RFC3339)
	if _, err := a.db.Exec(`UPDATE checkin_codes SET expires_at=? WHERE id=?`, past, second["id"]); err != nil {
		t.Fatal(err)
	}
	third := generateCode(t, a, "ops", ev, 30, 0)
	if third["id"] == second["id"] {
		t.Fatalf("expected a replacement code, got %v", third)
	}
	var enabledCount int
	_ = a.db.QueryRow(`SELECT COUNT(*) FROM checkin_codes WHERE event_id=? AND enabled=1`, ev).Scan(&enabledCount)
	if enabledCount != 1 {
		t.Fatalf("expected one enabled replacement, got %d", enabledCount)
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
	// ttl clamps to max 24h
	_, out := do(t, a, "POST", "/api/actions/generate_checkin_code", map[string]any{"actor": "ops", "event_id": ev, "ttl_minutes": 99999})
	if msg(out) != "active_code_exists" {
		t.Fatalf("expected active_code_exists after first, got %v", out)
	}
	// Invalid explicit values are rejected instead of silently normalized.
	st, _ := do(t, a, "POST", "/api/actions/disable_checkin_code", map[string]any{"actor": "ops", "event_id": ev})
	if st != 200 {
		t.Fatal("disable failed")
	}
	for _, body := range []map[string]any{
		{"actor": "ops", "event_id": ev, "ttl_minutes": 0},
		{"actor": "ops", "event_id": ev, "ttl_minutes": -1},
		{"actor": "ops", "event_id": ev, "ttl_minutes": "10"},
		{"actor": "ops", "event_id": ev, "max_uses": -5},
		{"actor": "ops", "event_id": ev, "max_uses": "1"},
		{"actor": "ops", "event_id": ev, "max_uses": 1.5},
	} {
		if st, _ := do(t, a, "POST", "/api/actions/generate_checkin_code", body); st != 400 {
			t.Fatalf("invalid generation params should return 400: %v status=%d", body, st)
		}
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
	if cc["enabled"] != true {
		t.Fatalf("expired code still enabled=%v", cc["enabled"])
	}
}

// Archived events cannot generate a code.
func TestArchivedNoCode(t *testing.T) {
	a := newTestApp(t)
	ev := createEvent(t, a, "便民集市")
	c := generateCode(t, a, "ops", ev, 30, 0)
	reg := createRegistration(t, a, ev, 1001, "张三", "13800000001")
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
		{"actor": "ops", "registration_id": reg},
		{"actor": "ops", "registration_id": reg, "checkin_code": c["code"]},
	} {
		st, out = do(t, a, "POST", "/api/actions/checkin", body)
		if st != 409 || msg(out) != "event_archived" {
			t.Fatalf("archived checkin want 409 event_archived, got %d %v", st, out)
		}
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

	// Mode B: by code + the same explicit registration-id semantics.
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

	// Legacy target_id remains supported without relying on contact fields.
	r3 := createRegistration(t, a, ev, 1003, "王五", "13800000003")
	st, out = do(t, a, "POST", "/api/actions/checkin", map[string]any{"actor": "volunteer", "target_id": r3})
	if st != 200 || int(out["data"].(map[string]any)["registration_id"].(float64)) != r3 {
		t.Fatalf("legacy target_id want 200, got %d %v", st, out)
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
	r1 := createRegistration(t, a, ev, 1001, "张三", "13800000001")
	createRegistration(t, a, ev, 1002, "张三", "13800000002") // same name is no longer ambiguous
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
		{"unknown code", map[string]any{"actor": "v", "checkin_code": "NOPE00", "registration_id": r1}, 404, "code_not_found"},
		{"code no identifying fields", map[string]any{"actor": "v", "checkin_code": code}, 400, "validation_failed"},
		{"code + unknown registration", map[string]any{"actor": "v", "checkin_code": code, "registration_id": 9999}, 404, "registration_not_found"},
		{"code + contact fields only", map[string]any{"actor": "v", "checkin_code": code, "name": "张三", "phone": "13800000001"}, 400, "validation_failed"},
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
	st, out = do(t, a, "POST", "/api/actions/checkin", map[string]any{"actor": "v", "checkin_code": code, "registration_id": r1})
	if st != 409 || msg(out) != "code_exhausted" {
		t.Fatalf("exhausted want 409 code_exhausted, got %d %v", st, out)
	}

	// disabled code: disable then use -> code_disabled
	st, out = do(t, a, "POST", "/api/actions/disable_checkin_code", map[string]any{"actor": "ops", "event_id": ev})
	if st != 200 {
		t.Fatal("disable failed")
	}
	r4 := createRegistration(t, a, ev, 1004, "钱七", "13800000004")
	st, out = do(t, a, "POST", "/api/actions/checkin", map[string]any{"actor": "v", "checkin_code": code, "registration_id": r4})
	if st != 409 || msg(out) != "code_disabled" {
		t.Fatalf("disabled want 409 code_disabled, got %d %v", st, out)
	}
	_ = r4
}

func TestCheckinValidatesRegistrationAndCodeEvent(t *testing.T) {
	a := newTestApp(t)
	ev1 := createEvent(t, a, "活动一")
	ev2 := createEvent(t, a, "活动二")
	code := generateCode(t, a, "ops", ev1, 30, 0)["code"].(string)
	cancelled := createRegistration(t, a, ev1, 1001, "已取消", "13800000001")
	if _, err := a.db.Exec(`UPDATE records SET status='cancelled' WHERE id=?`, cancelled); err != nil {
		t.Fatal(err)
	}
	if st, out := do(t, a, "POST", "/api/actions/checkin", map[string]any{"actor": "v", "registration_id": cancelled}); st != 409 || msg(out) != "registration_not_active" {
		t.Fatalf("cancelled registration: %d %v", st, out)
	}

	missingEvent := createRegistration(t, a, 0, 1002, "异常报名", "13800000002")
	if st, out := do(t, a, "POST", "/api/actions/checkin", map[string]any{"actor": "v", "registration_id": missingEvent}); st != 409 || msg(out) != "invalid_registration" {
		t.Fatalf("missing event_id: %d %v", st, out)
	}

	otherEventRegistration := createRegistration(t, a, ev2, 1003, "跨活动", "13800000003")
	if st, out := do(t, a, "POST", "/api/actions/checkin", map[string]any{"actor": "v", "registration_id": otherEventRegistration, "checkin_code": code}); st != 409 || msg(out) != "code_event_mismatch" {
		t.Fatalf("code/event mismatch: %d %v", st, out)
	}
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

	c := generateCode(t, a, "ops", ev, 30, 0)
	_, d = do(t, a, "GET", "/api/events/"+itoa(ev), nil)
	data = d["data"].(map[string]any)
	cc := data["checkin_code"].(map[string]any)
	if _, exposed := cc["code"]; exposed || cc["available"] != true {
		t.Fatalf("code status wrong: %v", cc)
	}
	_ = c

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

	// pending=1 -> r2 and r3 (not r1)
	_, out := do(t, a, "GET", "/api/registrations?pending=1&size=100", nil)
	items := out["data"].(map[string]any)["items"].([]any)
	ids := map[int]bool{}
	for _, it := range items {
		ids[int(it.(map[string]any)["id"].(float64))] = true
	}
	if ids[r1] || !ids[r3] {
		t.Fatalf("pending roster wrong: %v", ids)
	}

	// has_available_code=1 is per registration: checked-in r1 no longer holds it.
	_, out = do(t, a, "GET", "/api/registrations?has_available_code=1&size=100", nil)
	items = out["data"].(map[string]any)["items"].([]any)
	got := map[int]bool{}
	for _, it := range items {
		got[int(it.(map[string]any)["id"].(float64))] = true
	}
	if got[r3] || got[r1] || !got[r2] {
		t.Fatalf("has_available_code=1 wrong: %v", got)
	}
	// ev2 registrations: r3 should report event_has_available_code=false
	for _, it := range items {
		if int(it.(map[string]any)["id"].(float64)) == r2 {
			if it.(map[string]any)["checked_in"] != false {
				t.Fatal("r2 should be not checked in")
			}
			if it.(map[string]any)["has_available_code"] != true {
				t.Fatal("r2 should hold an available code")
			}
		}
	}
	// has_available_code=0 -> checked-in r1 plus r3 whose event has no code.
	_, out = do(t, a, "GET", "/api/registrations?has_available_code=0&size=100", nil)
	items = out["data"].(map[string]any)["items"].([]any)
	for _, it := range items {
		id := int(it.(map[string]any)["id"].(float64))
		if id != r1 && id != r3 {
			t.Fatalf("has_available_code=0 should return r1/r3, got %v", it)
		}
		if it.(map[string]any)["has_available_code"] != false {
			t.Fatal("returned registration should not hold an available code")
		}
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
	for _, regID := range []int{r1, r2} {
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
		}(regID)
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

func TestListFilterValidation(t *testing.T) {
	a := newTestApp(t)
	cases := []string{
		"/api/registrations?event_id=bad",
		"/api/registrations?pending=2",
		"/api/registrations?has_available_code=maybe",
		"/api/checkin_codes?event_id=0",
		"/api/checkin_codes?enabled=maybe",
		"/api/checkins?event_id=-1",
		"/api/checkins?registration_id=bad",
	}
	for _, path := range cases {
		if st, _ := do(t, a, "GET", path, nil); st != 400 {
			t.Fatalf("invalid filter %s returned %d", path, st)
		}
	}
}

func TestCheckinDatabaseConstraints(t *testing.T) {
	a := newTestApp(t)
	ev := createEvent(t, a, "约束测试")
	reg := createRegistration(t, a, ev, 1001, "张三", "13800000001")
	code := generateCode(t, a, "ops", ev, 30, 0)
	expires := time.Now().UTC().Add(time.Hour).Format(time.RFC3339)

	if n, err := foreignKeyCount(a.db, "checkin_codes"); err != nil || n < 1 {
		t.Fatalf("checkin_codes foreign keys=%d err=%v", n, err)
	}
	if n, err := foreignKeyCount(a.db, "checkins"); err != nil || n < 3 {
		t.Fatalf("checkins foreign keys=%d err=%v", n, err)
	}
	if _, err := a.db.Exec(`INSERT INTO checkin_codes(event_id,code,expires_at,created_by) VALUES(999999,'ORPHAN',?,'test')`, expires); err == nil {
		t.Fatal("orphan check-in code insert unexpectedly succeeded")
	}
	if _, err := a.db.Exec(`INSERT INTO checkin_codes(event_id,code,expires_at,created_by) VALUES(?,'WRONGK',?,'test')`, reg, expires); err == nil {
		t.Fatal("non-event check-in code insert unexpectedly succeeded")
	}
	if _, err := a.db.Exec(`INSERT INTO checkins(event_id,registration_id,source,operator) VALUES(?,999999,'registration_id','test')`, ev); err == nil {
		t.Fatal("orphan check-in insert unexpectedly succeeded")
	}
	other := createEvent(t, a, "其他活动")
	if _, err := a.db.Exec(`INSERT INTO checkins(event_id,registration_id,source,checkin_code_id,operator) VALUES(?,?,'code',?,'test')`, other, reg, code["id"]); err == nil {
		t.Fatal("cross-event check-in insert unexpectedly succeeded")
	}
}

func TestCheckinForeignKeyMigration(t *testing.T) {
	dbPath := t.TempDir() + "/legacy.db"
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	legacy := []string{
		`CREATE TABLE records(id INTEGER PRIMARY KEY AUTOINCREMENT,kind TEXT NOT NULL,name TEXT NOT NULL,status TEXT NOT NULL DEFAULT 'active',payload TEXT NOT NULL DEFAULT '{}',deleted_at TEXT,created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP)`,
		`CREATE TABLE checkin_codes(id INTEGER PRIMARY KEY AUTOINCREMENT,event_id INTEGER NOT NULL,code TEXT NOT NULL,enabled INTEGER NOT NULL DEFAULT 1,max_uses INTEGER NOT NULL DEFAULT 0,used_count INTEGER NOT NULL DEFAULT 0,expires_at TEXT NOT NULL,created_by TEXT NOT NULL DEFAULT 'system',created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP)`,
		`CREATE TABLE checkins(id INTEGER PRIMARY KEY AUTOINCREMENT,event_id INTEGER NOT NULL,registration_id INTEGER NOT NULL,source TEXT NOT NULL,checkin_code_id INTEGER,operator TEXT NOT NULL DEFAULT 'system',created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP)`,
		`INSERT INTO records(id,kind,name,status,payload) VALUES(1,'events','活动','active','{}'),(2,'registrations','报名','active','{"event_id":1}')`,
		`INSERT INTO checkin_codes(id,event_id,code,expires_at,created_by) VALUES(1,1,'VALID1','2099-01-01T00:00:00Z','test'),(2,999,'ORPHAN','2099-01-01T00:00:00Z','test')`,
		`INSERT INTO checkins(id,event_id,registration_id,source,checkin_code_id,operator) VALUES(1,1,2,'code',1,'test'),(2,1,999,'registration_id',NULL,'test')`,
	}
	for _, stmt := range legacy {
		if _, err = db.Exec(stmt); err != nil {
			t.Fatal(err)
		}
	}
	if err = db.Close(); err != nil {
		t.Fatal(err)
	}
	t.Setenv("DB_PATH", dbPath)
	a, err := newApp()
	if err != nil {
		t.Fatal(err)
	}
	defer a.db.Close()
	if err = a.migrate(); err != nil {
		t.Fatalf("idempotent migration failed: %v", err)
	}
	var codes, checkins int
	_ = a.db.QueryRow(`SELECT COUNT(*) FROM checkin_codes`).Scan(&codes)
	_ = a.db.QueryRow(`SELECT COUNT(*) FROM checkins`).Scan(&checkins)
	if codes != 1 || checkins != 1 {
		t.Fatalf("legacy orphan cleanup failed: codes=%d checkins=%d", codes, checkins)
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
