package main

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestHelpdeskStatusMove(t *testing.T) {
	t.Setenv("ADMIN_USER", "helpdesk-admin")
	const move = `{"ticket_id":123,"from_status":10,"to_status":2}`

	tests := []struct {
		name          string
		body          string
		username      string
		passwordLogin bool
		crossOrigin   bool
		currentStatus int
		wrongAssignee bool
		putStatus     int
		wantCode      int
		wantCalls     []string
	}{
		{name: "save only status", body: move, passwordLogin: true, currentStatus: 10, wantCode: 204, wantCalls: []string{"GET", "PUT"}},
		{name: "already saved", body: move, passwordLogin: true, currentStatus: 2, wantCode: 204, wantCalls: []string{"GET"}},
		{name: "stale status", body: move, passwordLogin: true, currentStatus: 7, wantCode: 409, wantCalls: []string{"GET"}},
		{name: "reassigned", body: move, passwordLogin: true, currentStatus: 10, wrongAssignee: true, wantCode: 409, wantCalls: []string{"GET"}},
		{name: "rejected by Freshservice", body: move, passwordLogin: true, currentStatus: 10, putStatus: 422, wantCode: 422, wantCalls: []string{"GET", "PUT"}},
		{name: "same column leaves work in progress", body: `{"ticket_id":123,"from_status":9,"to_status":2}`, passwordLogin: true, wantCode: 204},
		{name: "status outside drop targets", body: `{"ticket_id":123,"from_status":10,"to_status":4}`, passwordLogin: true, wantCode: 400},
		{name: "legacy pending is a display status", body: `{"ticket_id":123,"from_status":10,"to_status":3}`, passwordLogin: true, wantCode: 400},
		{name: "kiosk API-key session denied", body: move, wantCode: 403},
		{name: "non-admin denied", body: move, username: "viewer", passwordLogin: true, wantCode: 403},
		{name: "cross-origin denied", body: move, passwordLogin: true, crossOrigin: true, wantCode: 403},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			calls := make(chan string, 2)
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls <- r.Method
				if r.URL.Path != "/api/v2/tickets/123" {
					t.Errorf("Freshservice path = %q", r.URL.Path)
				}
				if key, password, ok := r.BasicAuth(); !ok || key != "test-key" || password != "X" {
					t.Error("missing server-side Freshservice authentication")
				}
				ticket := helpdeskTicketState{ID: 123, Status: test.currentStatus, ResponderID: helpdeskAgentID, CreatedAt: time.Now().UTC()}
				if test.wrongAssignee {
					ticket.ResponderID++
				}
				if r.Method == http.MethodPut {
					body, err := io.ReadAll(r.Body)
					if err != nil || string(body) != `{"status":2}` {
						t.Errorf("Freshservice write = %q (%v), want only status 2", body, err)
					}
					if test.putStatus != 0 {
						w.WriteHeader(test.putStatus)
						return
					}
					ticket.Status = 2
				}
				if err := json.NewEncoder(w).Encode(map[string]helpdeskTicketState{"ticket": ticket}); err != nil {
					t.Errorf("write mock response: %v", err)
				}
			}))
			t.Cleanup(server.Close)
			previousKey, previousDomain, previousClient := fsAPIKey, fsDomain, http.DefaultClient
			t.Cleanup(func() { fsAPIKey, fsDomain, http.DefaultClient = previousKey, previousDomain, previousClient })
			fsAPIKey, fsDomain, http.DefaultClient = "test-key", strings.TrimPrefix(server.URL, "https://"), server.Client()

			username := test.username
			if username == "" {
				username = "helpdesk-admin"
			}
			cookie, err := createSessionCookie(1, username, test.passwordLogin)
			if err != nil {
				t.Fatal(err)
			}
			request := httptest.NewRequest(http.MethodPatch, "http://kanban.example/helpdesk/status", strings.NewReader(test.body))
			request.Header.Set("Content-Type", "application/json")
			if test.crossOrigin {
				request.Header.Set("Origin", "https://other.example")
			}
			request.AddCookie(cookie)
			response := httptest.NewRecorder()
			handler := authMiddleware(http.NewCrossOriginProtection().Handler(http.HandlerFunc(helpdeskStatusHandler)))
			handler.ServeHTTP(response, request)
			if response.Code != test.wantCode {
				t.Errorf("Kanban response = %d %s, want %d", response.Code, response.Body.String(), test.wantCode)
			}
			var gotCalls []string
			for len(calls) > 0 {
				gotCalls = append(gotCalls, <-calls)
			}
			if !slices.Equal(gotCalls, test.wantCalls) {
				t.Errorf("Freshservice calls = %v, want %v", gotCalls, test.wantCalls)
			}
		})
	}
}
