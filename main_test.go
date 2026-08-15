package main

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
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
		code, body := do(t, a, http.MethodPost, "/api/actions/register", regBody(eid, rid))
		if code != 201 {
			t.Fatalf("register %d: %d %v", rid, code, body)
		}
	}

	// Third resident hits the cap -> event_full.
	code, body := do(t, a, http.MethodPost, "/api/actions/register", regBody(eid, r3))
	if code != 409 || body["message"] != "event_full" {
		t.Fatalf("expected event_full, got %d %v", code, body)
	}

	// Duplicate registration for an already-registered resident.
	code, body = do(t, a, http.MethodPost, "/api/actions/register", regBody(eid, r1))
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
	// Fill the only seat so waitlisting is allowed (event must be full).
	fillEvent(t, a, eid, 1)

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
	code, body = do(t, a, http.MethodPost, "/api/actions/waitlist", wlBody(eid, r2))
	if code != 201 || body["data"].(map[string]any)["position"].(float64) != 2 {
		t.Fatalf("waitlist r2 position: %d %v", code, body)
	}

	// r1 cannot submit a second effective waitlist (unique on waiting).
	code, body = do(t, a, http.MethodPost, "/api/actions/waitlist", wlBody(eid, r1))
	if code != 409 || body["message"] != "duplicate_waitlist" {
		t.Fatalf("expected duplicate_waitlist, got %d %v", code, body)
	}

	// Archived resident cannot enter the waitlist.
	r3 := seedResident(t, a, "王五")
	_, _ = do(t, a, http.MethodDelete, "/api/residents/"+strconv.Itoa(r3)+"?actor=ops", nil)
	code, body = do(t, a, http.MethodPost, "/api/actions/waitlist", wlBody(eid, r3))
	if code != 400 || body["message"] != "resident_not_found_or_archived" {
		t.Fatalf("expected resident_not_found_or_archived, got %d %v", code, body)
	}

	// Non-existent event.
	code, body = do(t, a, http.MethodPost, "/api/actions/waitlist", wlBody(9999, r1))
	if code != 404 || body["message"] != "event_not_found" {
		t.Fatalf("expected event_not_found, got %d %v", code, body)
	}

	// Validation: missing ids.
	code, _ = do(t, a, http.MethodPost, "/api/actions/waitlist", map[string]any{"actor": "ops"})
	if code != 400 {
		t.Fatalf("expected 400 for missing ids, got %d", code)
	}
}

// TestWaitlistGuards covers the new submission guards: a waitlist is rejected
// when the event still has capacity (register directly instead), and rejected
// when the resident already holds an active registration for the event.
func TestWaitlistGuards(t *testing.T) {
	a := newTestApp(t)
	eid := seedEvent(t, a, "亲子烘焙", 2)
	r1 := seedResident(t, a, "张三")
	r2 := seedResident(t, a, "李四")

	// Not full -> waitlist rejected.
	code, body := do(t, a, http.MethodPost, "/api/actions/waitlist", wlBody(eid, r1))
	if code != 409 || body["message"] != "event_not_full" {
		t.Fatalf("expected event_not_full, got %d %v", code, body)
	}

	// r1 registers (1/2, still has capacity).
	registerOK(t, a, eid, r1)
	// Still not full -> waitlist for r2 rejected.
	code, body = do(t, a, http.MethodPost, "/api/actions/waitlist", wlBody(eid, r2))
	if code != 409 || body["message"] != "event_not_full" {
		t.Fatalf("expected event_not_full, got %d %v", code, body)
	}

	// Fill the event (2/2).
	rfill := seedResident(t, a, "占位")
	registerOK(t, a, eid, rfill)
	// Now r2 (not registered) can waitlist.
	code, _ = do(t, a, http.MethodPost, "/api/actions/waitlist", wlBody(eid, r2))
	if code != 201 {
		t.Fatalf("expected waitlist ok when full, got %d", code)
	}

	// r1 is already registered -> cannot also waitlist the same event.
	code, body = do(t, a, http.MethodPost, "/api/actions/waitlist", wlBody(eid, r1))
	if code != 409 || body["message"] != "already_registered" {
		t.Fatalf("expected already_registered, got %d %v", code, body)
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
	_, body := do(t, a, http.MethodPost, "/api/actions/register", regBody(eid, r1))
	regID := int(body["data"].(map[string]any)["id"].(float64))

	// r2 waitlists.
	_, body = do(t, a, http.MethodPost, "/api/actions/waitlist", wlBody(eid, r2))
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

// TestPromoteHeadOfQueue verifies only the head of the waiting queue may be
// promoted: a later applicant cannot jump ahead of those who applied first.
func TestPromoteHeadOfQueue(t *testing.T) {
	a := newTestApp(t)
	eid := seedEvent(t, a, "亲子烘焙", 2)
	r1 := seedResident(t, a, "张三")
	r2 := seedResident(t, a, "李四")
	// Fill both seats.
	f1 := seedResident(t, a, "占位1")
	f2 := seedResident(t, a, "占位2")
	regF1 := registerOK(t, a, eid, f1)
	regF2 := registerOK(t, a, eid, f2)
	// r1 then r2 waitlist (r1 is the head, r2 second).
	w1 := waitlistID(t, a, eid, r1)
	w2 := waitlistID(t, a, eid, r2)
	// Free a seat.
	cancelReg(t, a, regF1)
	// Promoting r2 (non-head) is rejected.
	code, body := do(t, a, http.MethodPost, "/api/actions/promote_waitlist", map[string]any{"actor": "ops", "target_id": w2})
	if code != 409 || body["message"] != "not_head_of_queue" {
		t.Fatalf("expected not_head_of_queue, got %d %v", code, body)
	}
	// Promoting the head (r1) succeeds.
	code, _ = do(t, a, http.MethodPost, "/api/actions/promote_waitlist", map[string]any{"actor": "ops", "target_id": w1})
	if code != 200 {
		t.Fatalf("expected head promote ok, got %d", code)
	}
	// Now r2 is head; free a second seat and promote r2.
	cancelReg(t, a, regF2)
	code, _ = do(t, a, http.MethodPost, "/api/actions/promote_waitlist", map[string]any{"actor": "ops", "target_id": w2})
	if code != 200 {
		t.Fatalf("expected r2 promote ok after becoming head, got %d", code)
	}
}

// TestRegisterWaitlistPriority verifies that once a waiting waitlist exists, a
// freed seat is reserved for the queue head: direct registration is rejected
// until the queue is drained.
func TestRegisterWaitlistPriority(t *testing.T) {
	a := newTestApp(t)
	eid := seedEvent(t, a, "亲子烘焙", 2)
	r1 := seedResident(t, a, "张三")
	r3 := seedResident(t, a, "王五")
	// Fill both seats.
	regF1 := registerOK(t, a, eid, seedResident(t, a, "占位1"))
	regF2 := registerOK(t, a, eid, seedResident(t, a, "占位2"))
	// r3 waitlists (full).
	w3 := waitlistID(t, a, eid, r3)
	// Cancel one registration -> 1 free seat but r3 is waiting.
	cancelReg(t, a, regF1)
	// r1 cannot register directly (the seat is reserved for the queue head).
	code, body := do(t, a, http.MethodPost, "/api/actions/register", regBody(eid, r1))
	if code != 409 || body["message"] != "waitlist_priority" {
		t.Fatalf("expected waitlist_priority, got %d %v", code, body)
	}
	// Promote r3 (head) into the freed seat.
	promoteWaitlist(t, a, w3)
	// Drain the remaining seat and confirm direct registration works again.
	cancelReg(t, a, regF2)
	code, _ = do(t, a, http.MethodPost, "/api/actions/register", regBody(eid, r1))
	if code != 201 {
		t.Fatalf("expected r1 register ok after queue drained, got %d", code)
	}
}

// TestCancelRegistrationFailure covers cancelling unknown/already-cancelled.
func TestCancelRegistrationFailure(t *testing.T) {
	a := newTestApp(t)
	eid := seedEvent(t, a, "亲子烘焙", 1)
	r1 := seedResident(t, a, "张三")
	_, body := do(t, a, http.MethodPost, "/api/actions/register", regBody(eid, r1))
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
	// Fill the seat so waitlisting is allowed.
	fillEvent(t, a, eid, 1)
	_, body := do(t, a, http.MethodPost, "/api/actions/waitlist", wlBody(eid, r1))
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
	code, _ = do(t, a, http.MethodPost, "/api/actions/waitlist", wlBody(eid, r1))
	if code != 201 {
		t.Fatalf("expected 201 on re-waitlist after cancel, got %d", code)
	}
}

// TestWaitlistListFilters covers filtering by event, resident name, status and
// application time, plus pagination and detail.
func TestWaitlistListFilters(t *testing.T) {
	a := newTestApp(t)
	// Capacity 2 so a waitlist can be promoted with minimal seat juggling.
	e1 := seedEvent(t, a, "亲子烘焙", 2)
	e2 := seedEvent(t, a, "便民理发", 1)
	r1 := seedResident(t, a, "张三")
	r2 := seedResident(t, a, "李四")
	r3 := seedResident(t, a, "王五")

	// Fill e1 (2 seats) so waitlisting is allowed.
	fillers1 := fillEvent(t, a, e1, 2)

	// e1: one record in each status.
	wCancelled := waitlistID(t, a, e1, r1)
	cancelWaitlist(t, a, wCancelled)
	wConverted := waitlistID(t, a, e1, r2)
	// Free a seat so r2 (now head, r1 cancelled) can be promoted.
	cancelReg(t, a, fillers1[0])
	promoteWaitlist(t, a, wConverted)
	wWaiting := waitlistID(t, a, e1, r3)
	// e2: fill then one waiting.
	fillEvent(t, a, e2, 1)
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

	// Pagination: size=2 returns at most two items, in FIFO (id ASC) order,
	// and reports the total count.
	code, body = do(t, a, http.MethodGet, "/api/waitlists?size=2&page=1", nil)
	items = body["data"].(map[string]any)["items"].([]any)
	if len(items) != 2 {
		t.Fatalf("size=2 should return 2 items, got %d", len(items))
	}
	if int(items[0].(map[string]any)["id"].(float64)) > int(items[1].(map[string]any)["id"].(float64)) {
		t.Fatalf("expected FIFO (id ASC) order, got %v", items)
	}
	if int(body["data"].(map[string]any)["total"].(float64)) != 4 {
		t.Fatalf("expected total=4 in pagination, got %v", body["data"])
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

func TestWaitlistListUsesSequenceAndHandlesLegacyNulls(t *testing.T) {
	a := newTestApp(t)
	eid := seedEvent(t, a, "独立顺序", 1)
	fillEvent(t, a, eid, 1)
	r1 := seedResident(t, a, "先申请")
	r2 := seedResident(t, a, "后申请")
	w1 := waitlistID(t, a, eid, r1)
	w2 := waitlistID(t, a, eid, r2)

	// Simulate migrated data whose explicit queue order differs from row IDs.
	if _, err := a.db.Exec(`UPDATE waitlists SET seq=99 WHERE id=?`, w1); err != nil {
		t.Fatal(err)
	}
	if _, err := a.db.Exec(`UPDATE waitlists SET seq=1 WHERE id=?`, w2); err != nil {
		t.Fatal(err)
	}
	if _, err := a.db.Exec(`UPDATE waitlists SET seq=2,contact=NULL,note=NULL WHERE id=?`, w1); err != nil {
		t.Fatal(err)
	}

	code, body := do(t, a, http.MethodGet, "/api/waitlists?event_id="+strconv.Itoa(eid), nil)
	if code != 200 {
		t.Fatalf("list: %d %v", code, body)
	}
	items := body["data"].(map[string]any)["items"].([]any)
	if len(items) != 2 || int(items[0].(map[string]any)["id"].(float64)) != w2 || int(items[1].(map[string]any)["id"].(float64)) != w1 {
		t.Fatalf("expected seq order [%d,%d], got %v", w2, w1, items)
	}
	if items[1].(map[string]any)["contact"] != "" || items[1].(map[string]any)["note"] != "" {
		t.Fatalf("legacy NULL fields were not normalized: %v", items[1])
	}
}

// TestStats covers the per-event waitlist metrics added to /api/stats.
func TestStats(t *testing.T) {
	a := newTestApp(t)
	e1 := seedEvent(t, a, "亲子烘焙", 1)
	e2 := seedEvent(t, a, "便民理发", 1)
	r1 := seedResident(t, a, "张三")
	r2 := seedResident(t, a, "李四")

	// e1: fill, r1 waitlist -> promote (converted), r2 waitlist (waiting).
	fillers1 := fillEvent(t, a, e1, 1)
	w1 := waitlistID(t, a, e1, r1)
	cancelReg(t, a, fillers1[0]) // free a seat
	promoteWaitlist(t, a, w1)
	_ = waitlistID(t, a, e1, r2)

	// e2: fill then one waiting.
	fillEvent(t, a, e2, 1)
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

// TestStatsZeroWaitlist verifies that events with no waitlists still appear in
// the stats (with 0/0), instead of being silently omitted.
func TestStatsZeroWaitlist(t *testing.T) {
	a := newTestApp(t)
	e1 := seedEvent(t, a, "有候补", 1)
	e2 := seedEvent(t, a, "无候补", 1)
	r1 := seedResident(t, a, "张三")
	fillEvent(t, a, e1, 1)
	waitlistID(t, a, e1, r1) // e1 has 1 waiting

	code, body := do(t, a, http.MethodGet, "/api/stats", nil)
	if code != 200 {
		t.Fatalf("stats: %d %v", code, body)
	}
	wl := body["data"].(map[string]any)["waitlists"].([]any)
	byEvent := map[int]map[string]any{}
	for _, row := range wl {
		m := row.(map[string]any)
		byEvent[int(m["event_id"].(float64))] = m
	}
	if _, ok := byEvent[e2]; !ok {
		t.Fatalf("zero-waitlist event missing from stats: %v", byEvent)
	}
	if int(byEvent[e2]["waiting"].(float64)) != 0 || int(byEvent[e2]["converted"].(float64)) != 0 {
		t.Fatalf("e2 should be 0/0: %v", byEvent[e2])
	}
	if int(byEvent[e1]["waiting"].(float64)) != 1 {
		t.Fatalf("e1 should have 1 waiting: %v", byEvent[e1])
	}
}

// TestRegistrationsResource verifies /api/registrations reads from the
// dedicated registrations table (not the generic records table) and rejects
// writes so capacity-aware actions remain the only way to register.
func TestRegistrationsResource(t *testing.T) {
	a := newTestApp(t)
	eid := seedEvent(t, a, "亲子烘焙", 2)
	r1 := seedResident(t, a, "张三")
	regID := registerOK(t, a, eid, r1)

	// List shows the registration created via the action.
	code, body := do(t, a, http.MethodGet, "/api/registrations", nil)
	if code != 200 {
		t.Fatalf("list: %d %v", code, body)
	}
	data := body["data"].(map[string]any)
	items := data["items"].([]any)
	if len(items) != 1 {
		t.Fatalf("expected 1 registration, got %d", len(items))
	}
	if int(data["total"].(float64)) != 1 {
		t.Fatalf("expected total=1, got %v", data)
	}
	if int(items[0].(map[string]any)["id"].(float64)) != regID {
		t.Fatalf("registration id mismatch: %v", items[0])
	}

	// Detail.
	code, body = do(t, a, http.MethodGet, "/api/registrations/"+strconv.Itoa(regID), nil)
	if code != 200 || int(body["data"].(map[string]any)["id"].(float64)) != regID {
		t.Fatalf("detail: %d %v", code, body)
	}

	// Writes are rejected (use /api/actions/*).
	code, _ = do(t, a, http.MethodPost, "/api/registrations", map[string]any{"name": "x", "actor": "ops"})
	if code != 405 {
		t.Fatalf("expected 405 for POST /api/registrations, got %d", code)
	}

	// The generic records table has no registrations-kind rows.
	var n int
	_ = a.db.QueryRow(`SELECT COUNT(*) FROM records WHERE kind='registrations'`).Scan(&n)
	if n != 0 {
		t.Fatalf("registrations leaked into records table: %d", n)
	}

	// Legacy nullable fields remain readable through list and detail endpoints.
	res, err := a.db.Exec(`INSERT INTO registrations(event_id,resident_id,contact,note,status) VALUES(?,?,NULL,NULL,'cancelled')`, eid, r1)
	if err != nil {
		t.Fatal(err)
	}
	legacyID, _ := res.LastInsertId()
	code, body = do(t, a, http.MethodGet, "/api/registrations/"+strconv.FormatInt(legacyID, 10), nil)
	if code != 200 || body["data"].(map[string]any)["contact"] != "" || body["data"].(map[string]any)["note"] != "" {
		t.Fatalf("legacy nullable registration: %d %v", code, body)
	}
}

// TestWaitlistListValidation covers input validation (bad event_id, unknown
// status, malformed date -> 400), the same-day date boundary fix, and the
// total count in the pagination response.
func TestWaitlistListValidation(t *testing.T) {
	a := newTestApp(t)
	eid := seedEvent(t, a, "亲子烘焙", 1)
	r1 := seedResident(t, a, "张三")
	fillEvent(t, a, eid, 1)
	waitlistID(t, a, eid, r1)

	// Bad event_id.
	if code, _ := do(t, a, http.MethodGet, "/api/waitlists?event_id=abc", nil); code != 400 {
		t.Fatalf("bad event_id: %d", code)
	}
	if code, _ := do(t, a, http.MethodGet, "/api/waitlists?event_id=0", nil); code != 400 {
		t.Fatalf("event_id=0: %d", code)
	}
	// Unknown status.
	if code, _ := do(t, a, http.MethodGet, "/api/waitlists?status=foo", nil); code != 400 {
		t.Fatalf("bad status: %d", code)
	}
	// Malformed dates.
	if code, _ := do(t, a, http.MethodGet, "/api/waitlists?from=notadate", nil); code != 400 {
		t.Fatalf("bad from: %d", code)
	}
	if code, _ := do(t, a, http.MethodGet, "/api/waitlists?to=2026-13-40", nil); code != 400 {
		t.Fatalf("bad to: %d", code)
	}
	if code, _ := do(t, a, http.MethodGet, "/api/waitlists?from=2026-08-16&to=2026-08-15", nil); code != 400 {
		t.Fatalf("inverted date range: %d", code)
	}

	// Date boundary: to=today includes same-day records (previously missed).
	today := time.Now().UTC().Format("2006-01-02")
	code, body := do(t, a, http.MethodGet, "/api/waitlists?to="+today, nil)
	if code != 200 {
		t.Fatalf("to=today: %d %v", code, body)
	}
	items := body["data"].(map[string]any)["items"].([]any)
	if len(items) != 1 {
		t.Fatalf("expected same-day record included, got %d", len(items))
	}
	if int(body["data"].(map[string]any)["total"].(float64)) != 1 {
		t.Fatalf("expected total=1, got %v", body["data"])
	}
}

// TestArchiveResidentReleasesSeat verifies that archiving a registered resident
// cancels their registration, freeing the seat for others.
func TestArchiveResidentReleasesSeat(t *testing.T) {
	a := newTestApp(t)
	eid := seedEvent(t, a, "亲子烘焙", 1)
	r1 := seedResident(t, a, "张三")
	r2 := seedResident(t, a, "李四")
	registerOK(t, a, eid, r1) // full

	// r2 cannot register (full).
	if code, _ := do(t, a, http.MethodPost, "/api/actions/register", regBody(eid, r2)); code != 409 {
		t.Fatalf("expected event_full, got %d", code)
	}
	// Archive r1 -> registration cancelled, seat freed.
	if code, _ := do(t, a, http.MethodDelete, "/api/residents/"+strconv.Itoa(r1)+"?actor=ops", nil); code != 200 {
		t.Fatalf("archive: %d", code)
	}
	// r2 can now register.
	if code, _ := do(t, a, http.MethodPost, "/api/actions/register", regBody(eid, r2)); code != 201 {
		t.Fatalf("expected r2 register ok after archive, got %d", code)
	}
}

// TestArchiveResidentCancelsWaitlist verifies that archiving a resident cancels
// their waiting waitlist so it no longer blocks the queue.
func TestArchiveResidentCancelsWaitlist(t *testing.T) {
	a := newTestApp(t)
	eid := seedEvent(t, a, "亲子烘焙", 1)
	r1 := seedResident(t, a, "张三")
	fillEvent(t, a, eid, 1)
	w1 := waitlistID(t, a, eid, r1)

	do(t, a, http.MethodDelete, "/api/residents/"+strconv.Itoa(r1)+"?actor=ops", nil)

	code, body := do(t, a, http.MethodGet, "/api/waitlists/"+strconv.Itoa(w1), nil)
	if code != 200 || body["data"].(map[string]any)["status"] != "cancelled" {
		t.Fatalf("archived resident's waitlist not cancelled: %d %v", code, body)
	}
}

// TestContactAndActorValidation covers the contact-required / note-length and
// actor-required rules on register and waitlist.
func TestContactAndActorValidation(t *testing.T) {
	a := newTestApp(t)
	eid := seedEvent(t, a, "亲子烘焙", 1)
	r1 := seedResident(t, a, "张三")

	// Missing actor on register.
	if code, _ := do(t, a, http.MethodPost, "/api/actions/register", map[string]any{"event_id": eid, "resident_id": r1, "contact": "138"}); code != 400 {
		t.Fatalf("missing actor register: %d", code)
	}
	// Missing contact on register.
	if code, _ := do(t, a, http.MethodPost, "/api/actions/register", map[string]any{"actor": "ops", "event_id": eid, "resident_id": r1}); code != 400 {
		t.Fatalf("missing contact register: %d", code)
	}
	// Note too long on register.
	longNote := strings.Repeat("x", 501)
	if code, _ := do(t, a, http.MethodPost, "/api/actions/register", map[string]any{"actor": "ops", "event_id": eid, "resident_id": r1, "contact": "138", "note": longNote}); code != 400 {
		t.Fatalf("long note register: %d", code)
	}
	// Contact too long on register.
	longContact := strings.Repeat("x", 51)
	if code, _ := do(t, a, http.MethodPost, "/api/actions/register", map[string]any{"actor": "ops", "event_id": eid, "resident_id": r1, "contact": longContact}); code != 400 {
		t.Fatalf("long contact register: %d", code)
	}
	// Limits count characters, not UTF-8 bytes.
	unicodeNote := strings.Repeat("备", 500)
	if code, _ := do(t, a, http.MethodPost, "/api/actions/register", map[string]any{"actor": "ops", "event_id": eid, "resident_id": r1, "contact": "微信联系人", "note": unicodeNote}); code != 201 {
		t.Fatalf("500-character unicode note should be accepted: %d", code)
	}

	// Register r1 to fill the seat, then exercise waitlist validation.
	r2 := seedResident(t, a, "李四")
	// Missing actor on waitlist.
	if code, _ := do(t, a, http.MethodPost, "/api/actions/waitlist", map[string]any{"event_id": eid, "resident_id": r2, "contact": "138"}); code != 400 {
		t.Fatalf("missing actor waitlist: %d", code)
	}
	// Missing contact on waitlist.
	if code, _ := do(t, a, http.MethodPost, "/api/actions/waitlist", map[string]any{"actor": "ops", "event_id": eid, "resident_id": r2}); code != 400 {
		t.Fatalf("missing contact waitlist: %d", code)
	}
	// Note too long on waitlist.
	if code, _ := do(t, a, http.MethodPost, "/api/actions/waitlist", map[string]any{"actor": "ops", "event_id": eid, "resident_id": r2, "contact": "138", "note": longNote}); code != 400 {
		t.Fatalf("long note waitlist: %d", code)
	}

	// Actor required on promote and cancel as well.
	if code, _ := do(t, a, http.MethodPost, "/api/actions/promote_waitlist", map[string]any{"target_id": 9999}); code != 400 {
		t.Fatalf("missing actor promote: %d", code)
	}
	if code, _ := do(t, a, http.MethodPost, "/api/actions/cancel_waitlist", map[string]any{"target_id": 9999}); code != 400 {
		t.Fatalf("missing actor cancel_waitlist: %d", code)
	}
	if code, _ := do(t, a, http.MethodPost, "/api/actions/cancel_registration", map[string]any{"target_id": 9999}); code != 400 {
		t.Fatalf("missing actor cancel_registration: %d", code)
	}

	// Actor required on create/archive via the generic resource layer too.
	if code, _ := do(t, a, http.MethodPost, "/api/events", map[string]any{"name": "x", "payload": map[string]any{"capacity": 1}}); code != 400 {
		t.Fatalf("missing actor create event: %d", code)
	}
	if code, _ := do(t, a, http.MethodDelete, "/api/residents/"+strconv.Itoa(r1), nil); code != 400 {
		t.Fatalf("missing actor archive: %d", code)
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
			code, _ := do(t, a, http.MethodPost, "/api/actions/register", regBody(eid, rid))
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
	// Fill the seat so waitlisting is allowed.
	fillEvent(t, a, eid, 1)

	const n = 20
	var wg sync.WaitGroup
	wg.Add(n)
	for i := 0; i < n; i++ {
		go func() {
			defer wg.Done()
			_, _ = do(t, a, http.MethodPost, "/api/actions/waitlist", wlBody(eid, rid))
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

// TestMigrationUpgradeSeq simulates an upgraded database: a waitlists table
// created without the seq column plus existing rows is migrated forward. The
// seq column is added, existing rows are backfilled with a per-event order, and
// the unique (event_id, seq) index is created without error.
func TestMigrationUpgradeSeq(t *testing.T) {
	os.Setenv("DB_PATH", t.TempDir()+"/app.db")
	db, err := sql.Open("sqlite", "file:"+os.Getenv("DB_PATH")+"?_pragma=foreign_keys(ON)")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	// Old schema (no seq column) with two pre-existing rows for one event.
	if _, err := db.Exec(`CREATE TABLE waitlists(id INTEGER PRIMARY KEY AUTOINCREMENT,event_id INTEGER NOT NULL,resident_id INTEGER NOT NULL,contact TEXT,note TEXT,status TEXT NOT NULL DEFAULT 'waiting',created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO waitlists(event_id,resident_id,status) VALUES(1,1,'waiting'),(1,2,'waiting')`); err != nil {
		t.Fatal(err)
	}
	a := &app{db: db}
	if err := a.migrate(); err != nil {
		t.Fatalf("upgrade migrate failed: %v", err)
	}
	var s1, s2 int
	if err := db.QueryRow(`SELECT seq FROM waitlists WHERE id=1`).Scan(&s1); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(`SELECT seq FROM waitlists WHERE id=2`).Scan(&s2); err != nil {
		t.Fatal(err)
	}
	if s1 != 1 || s2 != 2 {
		t.Fatalf("seq backfill wrong: %d, %d", s1, s2)
	}
	// The unique index now exists; inserting a duplicate (event_id, seq) fails.
	_, err = db.Exec(`INSERT INTO waitlists(event_id,resident_id,seq,status) VALUES(1,3,1,'waiting')`)
	if err == nil || !strings.Contains(err.Error(), "UNIQUE constraint failed") {
		t.Fatalf("expected UNIQUE violation on duplicate seq, got %v", err)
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

// regBody builds a valid register request body.
func regBody(eid, rid int) map[string]any {
	return map[string]any{"actor": "ops", "event_id": eid, "resident_id": rid, "contact": "13800000000"}
}

// wlBody builds a valid waitlist request body.
func wlBody(eid, rid int) map[string]any {
	return map[string]any{"actor": "ops", "event_id": eid, "resident_id": rid, "contact": "13800000000", "note": "想参加"}
}

// registerOK registers and returns the registration id, failing on error.
func registerOK(t *testing.T, a *app, eid, rid int) int {
	t.Helper()
	code, body := do(t, a, http.MethodPost, "/api/actions/register", regBody(eid, rid))
	if code != 201 {
		t.Fatalf("register %d: %d %v", rid, code, body)
	}
	return int(body["data"].(map[string]any)["id"].(float64))
}

// cancelReg cancels a registration by id.
func cancelReg(t *testing.T, a *app, regID int) {
	t.Helper()
	code, _ := do(t, a, http.MethodPost, "/api/actions/cancel_registration", map[string]any{"actor": "ops", "target_id": regID})
	if code != 200 {
		t.Fatalf("cancel reg %d: %d", regID, code)
	}
}

// fillEvent registers filler residents until the event reaches capacity, so
// waitlisting becomes allowed. Returns the filler registration ids.
func fillEvent(t *testing.T, a *app, eid, capacity int) []int {
	t.Helper()
	ids := []int{}
	for i := 0; i < capacity; i++ {
		rf := seedResident(t, a, "占位"+strconv.Itoa(i))
		ids = append(ids, registerOK(t, a, eid, rf))
	}
	return ids
}

func waitlistID(t *testing.T, a *app, eventID, residentID int) int {
	t.Helper()
	code, body := do(t, a, http.MethodPost, "/api/actions/waitlist", wlBody(eventID, residentID))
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
