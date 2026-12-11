package main

import (
	"html/template"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestHelpdeskGroupsFreshserviceStatuses(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/api/v2/tickets/filter" {
			t.Errorf("unexpected Freshservice request: %s %s", r.Method, r.URL.Path)
		}
		query := r.URL.Query().Get("query")
		want := `"(status:2 OR status:9 OR status:3 OR status:10 OR status:6 OR status:7 OR status:8) AND agent_id:33000703321 AND created_at:>'`
		if !strings.HasPrefix(query, want) {
			t.Errorf("unexpected Freshservice filter: %s", query)
		}
		const responseBody = `{"tickets":[
			{"id":101,"status":3},
			{"id":102,"status":10},
			{"id":103,"status":6},
			{"id":104,"status":2},
			{"id":105,"status":7},
			{"id":106,"status":8},
			{"id":107,"status":9}
		]}`
		if _, err := io.WriteString(w, responseBody); err != nil {
			t.Errorf("write mock Freshservice response: %v", err)
		}
	}))
	t.Cleanup(server.Close)

	oldAPIKey, oldDomain, oldTemplate, oldTransport := fsAPIKey, fsDomain, tmpl, http.DefaultTransport
	t.Cleanup(func() {
		fsAPIKey, fsDomain, tmpl, http.DefaultTransport = oldAPIKey, oldDomain, oldTemplate, oldTransport
	})
	fsAPIKey = "test-key"
	fsDomain = strings.TrimPrefix(server.URL, "https://")
	http.DefaultTransport = server.Client().Transport
	tmpl = template.Must(template.New("helpdesk_row.html").Parse(`{{range .Columns}}{{.Name}}:{{range .Tickets}} {{.ID}}{{end}}
{{end}}`))

	response := httptest.NewRecorder()
	helpdeskFragmentHandler(response, httptest.NewRequest(http.MethodGet, "/helpdesk/fragment", nil))
	if response.Code != http.StatusOK {
		t.Fatalf("helpdesk returned HTTP %d: %s", response.Code, response.Body.String())
	}
	const want = `Open: 101 104 107
Pending Approval: 102
Pending Customer: 103
Pending Vendor: 105
On Hold: 106
`
	if got := response.Body.String(); got != want {
		t.Errorf("helpdesk columns = %q, want %q", got, want)
	}

	t.Setenv("ADMIN_USER", "helpdesk-admin")
	tmpl = template.Must(template.New("").Funcs(template.FuncMap{
		"isTicketOverdue": func(string) bool { return false },
		"truncate":        func(value string, _ int) string { return value },
	}).ParseFiles("templates/helpdesk_row.html"))
	handler := authMiddleware(http.HandlerFunc(helpdeskFragmentHandler))
	for _, test := range []struct {
		name          string
		passwordLogin bool
	}{
		{name: "older or kiosk session"},
		{name: "fresh admin session", passwordLogin: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			cookie, err := createSessionCookie(1, "helpdesk-admin", test.passwordLogin)
			if err != nil {
				t.Fatal(err)
			}
			req := httptest.NewRequest(http.MethodGet, "/helpdesk/fragment", nil)
			req.AddCookie(cookie)
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, req)
			if response.Code != http.StatusOK {
				t.Fatalf("helpdesk returned HTTP %d: %s", response.Code, response.Body.String())
			}
			body := response.Body.String()
			if strings.Contains(body, `href="/logout"`) == test.passwordLogin {
				t.Error("expected the sign-in prompt only on the read-only session")
			}
			if strings.Contains(body, "cursor-move") != test.passwordLogin ||
				strings.Contains(body, "data-helpdesk-ticket-id=") != test.passwordLogin {
				t.Error("expected the move cursor and drag attributes only on the fresh admin session")
			}
		})
	}
}
