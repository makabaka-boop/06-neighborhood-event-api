package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"sync"
	"testing"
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

// do issues a request against the app and returns status + decoded body.
func do(t *testing.T, a *app, method, path string, body any) (int, map[string]any) {
	t.Helper()
	var r *http.Request
	if body == nil {
		r = httptest.NewRequest(method, path, nil)
	} else {
		b, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		r = httptest.NewRequest(method, path, bytes.NewReader(b))
	}
	rr := httptest.NewRecorder()
	a.ServeHTTP(rr, r)
	var out map[string]any
	_ = json.Unmarshal(rr.Body.Bytes(), &out)
	return rr.Code, out
}

// seedEvent creates an event with the given capacity and returns its id.
func seedEvent(t *testing.T, a *app, name string, capacity int) int {
	t.Helper()
	code, body := do(t, a, http.MethodPost, "/api/events", map[string]any{
		"name":    name,
		"actor":   "tester",
		"payload": map[string]any{"capacity": capacity},
	})
	if code != 201 {
		t.Fatalf("seed event: %d %v", code, body)
	}
	return int(body["data"].(map[string]any)["id"].(float64))
}

// seedResident creates a resident and returns its id.
func seedResident(t *testing.T, a *app, name string) int {
	t.Helper()
	code, body := do(t, a, http.MethodPost, "/api/residents", map[string]any{
		"name":    name,
		"actor":   "tester",
		"payload": map[string]any{"phone": "13800000000"},
	})
	if code != 201 {
		t.Fatalf("seed resident: %d %v", code, body)
	}
	return int(body["data"].(map[string]any)["id"].(float64))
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

// TestRegisterCapacity covers normal registration, exhaustion, and duplicate
// detection (uniqueness on active registration per event+resident).
func TestRegisterCapacity(t *testing.T) {
	a := newTestApp(t)
	eid := seedEvent(t, a, "亲子烘焙", 2)
	r1 := seedResident(t, a, "张三")
	r2 := seedResident(t, a, "李四")
	r3 := seedResident(t, a, "王五")

	// Two seats fill up.
	for _, rid := range []int{r1, r2} {
		code, body := do(t, a, http.MethodPost, "/api/actions/register", map[string]any{
			"actor": "ops", "event_id": eid, "resident_id": rid,
		})
		if code != 201 {
			t.Fatalf("register %d: %d %v", rid, code, body)
		}
	}

	// Third resident hits the cap -> event_full.
	code, body := do(t, a, http.MethodPost, "/api/actions/register", map[string]any{
		"actor": "ops", "event_id": eid, "resident_id": r3,
	})
	if code != 409 || body["message"] != "event_full" {
		t.Fatalf("expected event_full, got %d %v", code, body)
	}

	// Duplicate registration for an already-registered resident.
	code, body = do(t, a, http.MethodPost, "/api/actions/register", map[string]any{
		"actor": "ops", "event_id": eid, "resident_id": r1,
	})
	if code != 409 || body["message"] != "already_registered" {
		t.Fatalf("expected already_registered, got %d %v", code, body)
	}
}

// TestWaitlistSubmitAndUniqueness covers waitlist creation, duplicate prevention,
// archived-resident rejection, and position tracking.
func TestWaitlistSubmitAndUniqueness(t *testing.T) {
	a := newTestApp(t)
	eid := seedEvent(t, a, "亲子烘焙", 1)
	r1 := seedResident(t, a, "张三")
	r2 := seedResident(t, a, "李四")

	// r1 waitlists first.
	code, body := do(t, a, http.MethodPost, "/api/actions/waitlist", map[string]any{
		"actor": "ops", "event_id": eid, "resident_id": r1, "contact": "13800000001", "note": "想参加",
	})
	if code != 201 || body["message"] != "waitlisted" {
		t.Fatalf("waitlist r1: %d %v", code, body)
	}
	data := body["data"].(map[string]any)
	if data["position"].(float64) != 1 || data["status"] != "waiting" {
		t.Fatalf("unexpected waitlist data: %v", data)
	}

	// r2 waitlists second -> position 2.
	code, body = do(t, a, http.MethodPost, "/api/actions/waitlist", map[string]any{
		"actor": "ops", "event_id": eid, "resident_id": r2,
	})
	if code != 201 || body["data"].(map[string]any)["position"].(float64) != 2 {
		t.Fatalf("waitlist r2 position: %d %v", code, body)
	}

	// r1 cannot submit a second effective waitlist (unique on waiting).
	code, body = do(t, a, http.MethodPost, "/api/actions/waitlist", map[string]any{
		"actor": "ops", "event_id": eid, "resident_id": r1,
	})
	if code != 409 || body["message"] != "duplicate_waitlist" {
		t.Fatalf("expected duplicate_waitlist, got %d %v", code, body)
	}

	// Archived resident cannot enter the waitlist.
	r3 := seedResident(t, a, "王五")
	_, _ = do(t, a, http.MethodDelete, "/api/residents/"+strconv.Itoa(r3)+"?actor=ops", nil)
	code, body = do(t, a, http.MethodPost, "/api/actions/waitlist", map[string]any{
		"actor": "ops", "event_id": eid, "resident_id": r3,
	})
	if code != 400 || body["message"] != "resident_not_found_or_archived" {
		t.Fatalf("expected resident_not_found_or_archived, got %d %v", code, body)
	}

	// Non-existent event.
	code, body = do(t, a, http.MethodPost, "/api/actions/waitlist", map[string]any{
		"actor": "ops", "event_id": 9999, "resident_id": r1,
	})
	if code != 404 || body["message"] != "event_not_found" {
		t.Fatalf("expected event_not_found, got %d %v", code, body)
	}

	// Validation: missing ids.
	code, _ = do(t, a, http.MethodPost, "/api/actions/waitlist", map[string]any{"actor": "ops"})
	if code != 400 {
		t.Fatalf("expected 400 for missing ids, got %d", code)
	}
}

// TestPromoteWaitlist covers the full lifecycle: full event -> waitlist ->
// cancel a registration (releasing a seat) -> promote the waitlist into a
// formal registration, including state transitions and audit logging.
func TestPromoteWaitlist(t *testing.T) {
	a := newTestApp(t)
	eid := seedEvent(t, a, "亲子烘焙", 1)
	r1 := seedResident(t, a, "张三")
	r2 := seedResident(t, a, "李四")

	// r1 takes the only seat.
	_, body := do(t, a, http.MethodPost, "/api/actions/register", map[string]any{
		"actor": "ops", "event_id": eid, "resident_id": r1,
	})
	regID := int(body["data"].(map[string]any)["id"].(float64))

	// r2 waitlists.
	_, body = do(t, a, http.MethodPost, "/api/actions/waitlist", map[string]any{
		"actor": "ops", "event_id": eid, "resident_id": r2,
	})
	wid := int(body["data"].(map[string]any)["id"].(float64))

	// Cannot promote while no seat is free.
	code, respBody := do(t, a, http.MethodPost, "/api/actions/promote_waitlist", map[string]any{
		"actor": "ops", "target_id": wid,
	})
	if code != 409 || respBody["message"] != "event_full" {
		t.Fatalf("expected event_full on promote, got %d %v", code, respBody)
	}

	// Cancel r1's registration -> releases the seat and reports the waitlist.
	code, respBody = do(t, a, http.MethodPost, "/api/actions/cancel_registration", map[string]any{
		"actor": "ops", "target_id": regID,
	})
	if code != 200 || respBody["message"] != "cancelled" {
		t.Fatalf("cancel registration: %d %v", code, respBody)
	}
	data := respBody["data"].(map[string]any)
	if data["released"] != true || data["waiting_waitlist"].(float64) != 1 {
		t.Fatalf("unexpected cancel data: %v", data)
	}

	// Promote r2's waitlist into the freed seat.
	code, respBody = do(t, a, http.MethodPost, "/api/actions/promote_waitlist", map[string]any{
		"actor": "ops", "target_id": wid,
	})
	if code != 200 || respBody["message"] != "promoted" {
		t.Fatalf("promote: %d %v", code, respBody)
	}
	pdata := respBody["data"].(map[string]any)
	if pdata["status"] != "converted" {
		t.Fatalf("expected converted, got %v", pdata)
	}

	// Promoting an already-converted waitlist fails.
	code, respBody = do(t, a, http.MethodPost, "/api/actions/promote_waitlist", map[string]any{
		"actor": "ops", "target_id": wid,
	})
	if code != 409 || respBody["message"] != "not_waiting" {
		t.Fatalf("expected not_waiting, got %d %v", code, respBody)
	}

	// Promoting a non-existent waitlist.
	code, _ = do(t, a, http.MethodPost, "/api/actions/promote_waitlist", map[string]any{
		"actor": "ops", "target_id": 9999,
	})
	if code != 404 {
		t.Fatalf("expected 404 for missing waitlist, got %d", code)
	}

	// Audit log should record the promote action.
	var action string
	err := a.db.QueryRow(`SELECT action FROM audit_logs WHERE action='promote_waitlist'`).Scan(&action)
	if err != nil || action != "promote_waitlist" {
		t.Fatalf("audit log missing promote_waitlist: %v", err)
	}
}

// TestCancelRegistrationFailure covers cancelling unknown/already-cancelled.
func TestCancelRegistrationFailure(t *testing.T) {
	a := newTestApp(t)
	eid := seedEvent(t, a, "亲子烘焙", 1)
	r1 := seedResident(t, a, "张三")
	_, body := do(t, a, http.MethodPost, "/api/actions/register", map[string]any{
		"actor": "ops", "event_id": eid, "resident_id": r1,
	})
	regID := int(body["data"].(map[string]any)["id"].(float64))

	// Unknown registration.
	code, _ := do(t, a, http.MethodPost, "/api/actions/cancel_registration", map[string]any{
		"actor": "ops", "target_id": 9999,
	})
	if code != 404 {
		t.Fatalf("expected 404 for missing registration, got %d", code)
	}

	// Cancel once.
	code, _ = do(t, a, http.MethodPost, "/api/actions/cancel_registration", map[string]any{
		"actor": "ops", "target_id": regID,
	})
	if code != 200 {
		t.Fatalf("expected 200 on cancel, got %d", code)
	}
	// Cancel again -> already_cancelled.
	code, b := do(t, a, http.MethodPost, "/api/actions/cancel_registration", map[string]any{
		"actor": "ops", "target_id": regID,
	})
	if code != 409 || b["message"] != "already_cancelled" {
		t.Fatalf("expected already_cancelled, got %d %v", code, b)
	}
}

// TestCancelWaitlist covers cancelling a waiting waitlist and the not-waiting
// failure path, plus re-submitting after cancellation (unique is on waiting).
func TestCancelWaitlist(t *testing.T) {
	a := newTestApp(t)
	eid := seedEvent(t, a, "亲子烘焙", 1)
	r1 := seedResident(t, a, "张三")
	_, body := do(t, a, http.MethodPost, "/api/actions/waitlist", map[string]any{
		"actor": "ops", "event_id": eid, "resident_id": r1,
	})
	wid := int(body["data"].(map[string]any)["id"].(float64))

	code, respBody := do(t, a, http.MethodPost, "/api/actions/cancel_waitlist", map[string]any{
		"actor": "ops", "target_id": wid,
	})
	if code != 200 || respBody["data"].(map[string]any)["status"] != "cancelled" {
		t.Fatalf("cancel waitlist: %d %v", code, respBody)
	}

	// Cancelling again -> not_waiting.
	code, respBody = do(t, a, http.MethodPost, "/api/actions/cancel_waitlist", map[string]any{
		"actor": "ops", "target_id": wid,
	})
	if code != 409 || respBody["message"] != "not_waiting" {
		t.Fatalf("expected not_waiting, got %d %v", code, respBody)
	}

	// After cancellation the resident may submit a fresh effective waitlist.
	code, _ = do(t, a, http.MethodPost, "/api/actions/waitlist", map[string]any{
		"actor": "ops", "event_id": eid, "resident_id": r1,
	})
	if code != 201 {
		t.Fatalf("expected 201 on re-waitlist after cancel, got %d", code)
	}
}

// TestWaitlistListFilters covers filtering by event, resident name, status and
// application time, plus pagination and detail.
func TestWaitlistListFilters(t *testing.T) {
	a := newTestApp(t)
	// Capacity 5 so a waitlist can be promoted without seat juggling.
	e1 := seedEvent(t, a, "亲子烘焙", 5)
	e2 := seedEvent(t, a, "便民理发", 1)
	r1 := seedResident(t, a, "张三")
	r2 := seedResident(t, a, "李四")
	r3 := seedResident(t, a, "王五")

	// e1: one record in each status.
	wCancelled := waitlistID(t, a, e1, r1)
	cancelWaitlist(t, a, wCancelled)
	wConverted := waitlistID(t, a, e1, r2)
	promoteWaitlist(t, a, wConverted)
	wWaiting := waitlistID(t, a, e1, r3)
	// e2: one waiting.
	_ = waitlistID(t, a, e2, r1)

	// Filter by event_id=e1 -> 3 records, all belonging to e1.
	code, body := do(t, a, http.MethodGet, "/api/waitlists?event_id="+strconv.Itoa(e1), nil)
	if code != 200 {
		t.Fatalf("list by event: %d %v", code, body)
	}
	items := body["data"].(map[string]any)["items"].([]any)
	if len(items) != 3 {
		t.Fatalf("event filter expected 3 items, got %d", len(items))
	}
	for _, it := range items {
		if int(it.(map[string]any)["event_id"].(float64)) != e1 {
			t.Fatalf("event filter leaked other events: %v", it)
		}
	}

	// Status filter: each status returns exactly its own records.
	for _, c := range []struct {
		status string
		want   int
	}{
		{"waiting", 2},   // e1.r3 + e2.r1
		{"converted", 1}, // e1.r2
		{"cancelled", 1}, // e1.r1
	} {
		code, body = do(t, a, http.MethodGet, "/api/waitlists?status="+c.status, nil)
		if code != 200 {
			t.Fatalf("status=%s: %d %v", c.status, code, body)
		}
		items = body["data"].(map[string]any)["items"].([]any)
		if len(items) != c.want {
			t.Fatalf("status=%s expected %d items, got %d", c.status, c.want, len(items))
		}
		for _, it := range items {
			if it.(map[string]any)["status"] != c.status {
				t.Fatalf("status filter leaked: %v", it)
			}
		}
	}

	// Filter by resident name (q).
	code, body = do(t, a, http.MethodGet, "/api/waitlists?q=李四", nil)
	items = body["data"].(map[string]any)["items"].([]any)
	if len(items) != 1 {
		t.Fatalf("name filter expected 1 row, got %d: %v", len(items), body)
	}
	if items[0].(map[string]any)["resident_name"] != "李四" {
		t.Fatalf("name filter leaked: %v", items[0])
	}

	// Filter by application time: a "to" before everything excludes all.
	code, body = do(t, a, http.MethodGet, "/api/waitlists?to=1970-01-01", nil)
	items = body["data"].(map[string]any)["items"].([]any)
	if len(items) != 0 {
		t.Fatalf("time filter (to=1970) should return nothing, got %d", len(items))
	}
	// A "from" in the past includes everything.
	code, body = do(t, a, http.MethodGet, "/api/waitlists?from=1970-01-01", nil)
	items = body["data"].(map[string]any)["items"].([]any)
	if len(items) != 4 {
		t.Fatalf("time filter (from=1970) should return all 4 rows, got %d", len(items))
	}

	// Pagination: size=2 returns at most two items, in FIFO (id ASC) order.
	code, body = do(t, a, http.MethodGet, "/api/waitlists?size=2&page=1", nil)
	items = body["data"].(map[string]any)["items"].([]any)
	if len(items) != 2 {
		t.Fatalf("size=2 should return 2 items, got %d", len(items))
	}
	if int(items[0].(map[string]any)["id"].(float64)) > int(items[1].(map[string]any)["id"].(float64)) {
		t.Fatalf("expected FIFO (id ASC) order, got %v", items)
	}

	// Detail endpoint.
	code, body = do(t, a, http.MethodGet, "/api/waitlists/"+strconv.Itoa(wWaiting), nil)
	if code != 200 || int(body["data"].(map[string]any)["id"].(float64)) != wWaiting {
		t.Fatalf("detail: %d %v", code, body)
	}
	code, _ = do(t, a, http.MethodGet, "/api/waitlists/9999", nil)
	if code != 404 {
		t.Fatalf("missing detail should 404, got %d", code)
	}

	// Write methods are not allowed on the waitlists resource (use actions).
	code, _ = do(t, a, http.MethodPost, "/api/waitlists", map[string]any{"name": "x"})
	if code != 405 {
		t.Fatalf("expected 405 for POST /api/waitlists, got %d", code)
	}
}

// TestStats covers the per-event waitlist metrics added to /api/stats.
func TestStats(t *testing.T) {
	a := newTestApp(t)
	e1 := seedEvent(t, a, "亲子烘焙", 5)
	e2 := seedEvent(t, a, "便民理发", 1)
	r1 := seedResident(t, a, "张三")
	r2 := seedResident(t, a, "李四")

	// e1: one converted, one waiting.
	w1 := waitlistID(t, a, e1, r1)
	promoteWaitlist(t, a, w1)
	_ = waitlistID(t, a, e1, r2)

	// e2: one waiting waitlist.
	_ = waitlistID(t, a, e2, r1)

	code, body := do(t, a, http.MethodGet, "/api/stats", nil)
	if code != 200 {
		t.Fatalf("stats: %d %v", code, body)
	}
	data := body["data"].(map[string]any)
	wl := data["waitlists"].([]any)
	byEvent := map[int]map[string]any{}
	for _, row := range wl {
		m := row.(map[string]any)
		byEvent[int(m["event_id"].(float64))] = m
	}
	if int(byEvent[e1]["waiting"].(float64)) != 1 || int(byEvent[e1]["converted"].(float64)) != 1 {
		t.Fatalf("e1 stats wrong: %v", byEvent[e1])
	}
	if int(byEvent[e2]["waiting"].(float64)) != 1 || int(byEvent[e2]["converted"].(float64)) != 0 {
		t.Fatalf("e2 stats wrong: %v", byEvent[e2])
	}
	if data["records"] == nil {
		t.Fatalf("stats missing records section: %v", data)
	}
}

// TestConcurrentRegister verifies that capacity is not over-allocated under
// concurrent registration attempts: N goroutines race for fewer seats.
func TestConcurrentRegister(t *testing.T) {
	a := newTestApp(t)
	const capacity = 5
	const contenders = 50
	eid := seedEvent(t, a, "秒杀活动", capacity)
	rids := make([]int, contenders)
	for i := range rids {
		rids[i] = seedResident(t, a, "r"+strconv.Itoa(i))
	}

	var wg sync.WaitGroup
	var mu sync.Mutex
	success := 0
	wg.Add(contenders)
	for _, rid := range rids {
		go func(rid int) {
			defer wg.Done()
			code, _ := do(t, a, http.MethodPost, "/api/actions/register", map[string]any{
				"actor": "ops", "event_id": eid, "resident_id": rid,
			})
			if code == 201 {
				mu.Lock()
				success++
				mu.Unlock()
			}
		}(rid)
	}
	wg.Wait()

	if success != capacity {
		t.Fatalf("expected exactly %d successful registrations, got %d", capacity, success)
	}
	// DB count must match.
	var count int
	_ = a.db.QueryRow(`SELECT COUNT(*) FROM registrations WHERE event_id=? AND status='active'`, eid).Scan(&count)
	if count != capacity {
		t.Fatalf("db has %d active registrations, expected %d", count, capacity)
	}
}

// TestConcurrentWaitlist verifies the unique-waitlist constraint holds under
// concurrency: the same resident repeatedly waitlists; at most one waiting row.
func TestConcurrentWaitlist(t *testing.T) {
	a := newTestApp(t)
	eid := seedEvent(t, a, "热门活动", 1)
	rid := seedResident(t, a, "张三")

	const n = 20
	var wg sync.WaitGroup
	wg.Add(n)
	for i := 0; i < n; i++ {
		go func() {
			defer wg.Done()
			_, _ = do(t, a, http.MethodPost, "/api/actions/waitlist", map[string]any{
				"actor": "ops", "event_id": eid, "resident_id": rid,
			})
		}()
	}
	wg.Wait()

	var count int
	_ = a.db.QueryRow(`SELECT COUNT(*) FROM waitlists WHERE event_id=? AND resident_id=? AND status='waiting'`, eid, rid).Scan(&count)
	if count != 1 {
		t.Fatalf("expected exactly 1 waiting waitlist, got %d", count)
	}
}

// TestMigrationIdempotent runs migrate() a second time to confirm repeatability.
func TestMigrationIdempotent(t *testing.T) {
	a := newTestApp(t)
	if err := a.migrate(); err != nil {
		t.Fatalf("second migrate failed: %v", err)
	}
}

// TestActionValidation covers the generic logged actions (checkin/close_event)
// still require actor+target_id, and unknown actions 404.
func TestActionValidation(t *testing.T) {
	a := newTestApp(t)

	// Missing actor+target_id on a logged action.
	code, _ := do(t, a, http.MethodPost, "/api/actions/checkin", map[string]any{"note": "x"})
	if code != 400 {
		t.Fatalf("expected 400 for missing actor/target_id, got %d", code)
	}
	// Valid logged action.
	code, _ = do(t, a, http.MethodPost, "/api/actions/checkin", map[string]any{"actor": "ops", "target_id": 1})
	if code != 200 {
		t.Fatalf("expected 200 for logged checkin, got %d", code)
	}
	// Unknown action.
	code, _ = do(t, a, http.MethodPost, "/api/actions/nope", map[string]any{"actor": "ops", "target_id": 1})
	if code != 404 {
		t.Fatalf("expected 404 for unknown action, got %d", code)
	}
	// Invalid JSON body to an action.
	r := httptest.NewRequest(http.MethodPost, "/api/actions/register", bytes.NewReader([]byte("not json")))
	rr := httptest.NewRecorder()
	a.ServeHTTP(rr, r)
	if rr.Code != 400 {
		t.Fatalf("expected 400 for invalid json, got %d", rr.Code)
	}
}

// helpers below

func waitlistID(t *testing.T, a *app, eventID, residentID int) int {
	t.Helper()
	code, body := do(t, a, http.MethodPost, "/api/actions/waitlist", map[string]any{
		"actor": "ops", "event_id": eventID, "resident_id": residentID,
	})
	if code != 201 {
		t.Fatalf("waitlist submit: %d %v", code, body)
	}
	return int(body["data"].(map[string]any)["id"].(float64))
}

func cancelWaitlist(t *testing.T, a *app, wid int) {
	t.Helper()
	code, _ := do(t, a, http.MethodPost, "/api/actions/cancel_waitlist", map[string]any{
		"actor": "ops", "target_id": wid,
	})
	if code != 200 {
		t.Fatalf("cancel waitlist %d: %d", wid, code)
	}
}

func promoteWaitlist(t *testing.T, a *app, wid int) {
	t.Helper()
	code, body := do(t, a, http.MethodPost, "/api/actions/promote_waitlist", map[string]any{
		"actor": "ops", "target_id": wid,
	})
	if code != 200 {
		t.Fatalf("promote waitlist %d: %d %v", wid, code, body)
	}
}

var _ = fmt.Sprintf
