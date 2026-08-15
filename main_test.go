package main

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
)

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
