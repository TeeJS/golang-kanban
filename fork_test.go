package main

// Tests for what this fork adds to upstream: rows, the JSON API, the sign-in,
// live updates, and the upgrade of a database written by the fork as it was
// before upstream's v2.

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"
)

func jsonReq(method, path, body string) *http.Request {
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	return req
}

func decode[T any](t *testing.T, rr *httptest.ResponseRecorder) T {
	t.Helper()
	var v T
	if err := json.Unmarshal(rr.Body.Bytes(), &v); err != nil {
		t.Fatalf("not JSON (%d): %s", rr.Code, rr.Body.String())
	}
	return v
}

// rowsBoard gives the board "main" the rows and columns the fork always had.
func rowsBoard(t *testing.T, s *store) Board {
	t.Helper()
	ctx := context.Background()
	b, err := s.boardBySlug(ctx, "main")
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"Work", "Personal"} {
		if _, err := s.addCategory(ctx, b.ID, name); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.addLane(ctx, b.ID, "Needs Feedback"); err != nil {
		t.Fatal(err)
	}
	return b
}

// The API answers with the field names and status codes it had before v2.
func TestForkAPI(t *testing.T) {
	forEachBackend(t, func(t *testing.T, s *store) {
		rowsBoard(t, s)
		a, err := newApp(s, "")
		if err != nil {
			t.Fatal(err)
		}

		rr := do(a, httptest.NewRequest("GET", "/api/statuses", nil))
		statuses := decode[[]map[string]any](t, rr)
		var slugs []string
		for _, st := range statuses {
			slugs = append(slugs, st["Slug"].(string))
			for _, key := range []string{"ID", "Name", "Slug", "ColOrder", "Locked"} {
				if _, ok := st[key]; !ok {
					t.Errorf("a status has no %s: %v", key, st)
				}
			}
		}
		if got := strings.Join(slugs, ","); got != "todo,inprogress,done,needs-feedback" {
			t.Errorf("statuses: %s", got)
		}

		rr = do(a, httptest.NewRequest("GET", "/api/categories", nil))
		cats := decode[[]map[string]any](t, rr)
		if len(cats) != 2 || cats[0]["Slug"] != "work" || cats[1]["Slug"] != "personal" || cats[0]["Name"] != "Work" {
			t.Errorf("categories: %v", cats)
		}
		for _, key := range []string{"ID", "Name", "Slug", "RowOrder", "Locked"} {
			if _, ok := cats[0][key]; !ok {
				t.Errorf("a category has no %s: %v", key, cats[0])
			}
		}

		// Created without a status or category: To Do, Work.
		rr = do(a, jsonReq("POST", "/api/cards", `{"title":"first","description":"d","subtasks":"0|a\n1|b","due_on":"2030-01-02"}`))
		if rr.Code != http.StatusCreated || rr.Header().Get("Content-Type") != "application/json" {
			t.Fatalf("create: %d %s", rr.Code, rr.Body.String())
		}
		first := decode[map[string]any](t, rr)
		for _, key := range []string{"ID", "Title", "Description", "Subtasks", "Status", "Category", "CardOrder", "CreatedAt", "UpdatedAt", "DueOn"} {
			if _, ok := first[key]; !ok {
				t.Errorf("a card has no %s: %v", key, first)
			}
		}
		if first["Status"] != "todo" || first["Category"] != "work" || first["Title"] != "first" || first["Subtasks"] != "0|a\n1|b" {
			t.Errorf("created card: %v", first)
		}
		due := first["DueOn"].(map[string]any)
		if due["Valid"] != true || !strings.HasPrefix(due["Time"].(string), "2030-01-02T") {
			t.Errorf("due date: %v", due)
		}
		if created, err := time.Parse(time.RFC3339, first["CreatedAt"].(string)); err != nil || time.Since(created) > time.Minute {
			t.Errorf("CreatedAt: %v", first["CreatedAt"])
		}
		id := itoa(int(first["ID"].(float64)))

		for body, want := range map[string]string{
			`{"title":"x","status":"nope"}`:        "Invalid status: nope",
			`{"title":"x","category":"nope"}`:      "Invalid category: nope",
			`{"title":" "}`:                        "Empty card not allowed",
			`{"title":"x","due_on":"01/02/2030"}`:  "invalid due_on (expected YYYY-MM-DD): 01/02/2030",
			`{"title":`:                            "Invalid JSON body",
			`{"title":"x","due_on":"2030-02-30"}`:  "invalid due_on (expected YYYY-MM-DD): 2030-02-30",
			`{"title":"x","status":"","due_on":1}`: "Invalid JSON body",
		} {
			rr = do(a, jsonReq("POST", "/api/cards", body))
			if msg := decode[map[string]string](t, rr)["error"]; rr.Code != http.StatusBadRequest || !strings.HasPrefix(msg, want) {
				t.Errorf("%s: got %d %q", body, rr.Code, msg)
			}
		}

		// Two more in the same cell, then the first one is put at the top again.
		for _, title := range []string{"second", "third"} {
			if rr = do(a, jsonReq("POST", "/api/cards", `{"title":"`+title+`","status":"todo","category":"work"}`)); rr.Code != http.StatusCreated {
				t.Fatal(rr.Body.String())
			}
		}
		rr = do(a, jsonReq("POST", "/api/cards", `{"title":"other row","category":"personal"}`))
		if rr.Code != http.StatusCreated {
			t.Fatal(rr.Body.String())
		}
		rr = do(a, jsonReq("PATCH", "/api/cards/"+id, `{"card_order":3}`))
		if rr.Code != http.StatusOK {
			t.Fatal(rr.Body.String())
		}
		titles := func() string {
			var out []string
			for _, c := range decode[[]map[string]any](t, do(a, httptest.NewRequest("GET", "/api/cards", nil))) {
				out = append(out, c["Category"].(string)+"/"+c["Status"].(string)+"/"+c["Title"].(string))
			}
			return strings.Join(out, " ")
		}
		if got := titles(); got != "personal/todo/other row work/todo/second work/todo/third work/todo/first" {
			t.Errorf("after card_order 3: %s", got)
		}

		// Moved to another column and row; the fields not named stay.
		rr = do(a, jsonReq("PATCH", "/api/cards/"+id, `{"status":"done","category":"personal","due_on":""}`))
		moved := decode[map[string]any](t, rr)
		if rr.Code != http.StatusOK || moved["Status"] != "done" || moved["Category"] != "personal" || moved["Description"] != "d" ||
			moved["DueOn"].(map[string]any)["Valid"] != false {
			t.Errorf("moved: %d %v", rr.Code, moved)
		}
		if rr = do(a, jsonReq("PATCH", "/api/cards/"+id, `{"status":"nope"}`)); rr.Code != http.StatusBadRequest {
			t.Errorf("a status that does not exist: %d", rr.Code)
		}
		if rr = do(a, jsonReq("PATCH", "/api/cards/999999", `{"title":"x"}`)); rr.Code != http.StatusNotFound || decode[map[string]string](t, rr)["error"] != "Card not found" {
			t.Errorf("a card that does not exist: %d %s", rr.Code, rr.Body.String())
		}

		// The board draws the card in the cell of its row and column.
		b, lanes := mustBoard(t, s, "main")
		rows, err := s.boardRows(context.Background(), b.ID, lanes)
		if err != nil || len(rows) != 2 {
			t.Fatal(err, rows)
		}
		var done Lane
		for _, l := range rows[1].Lanes {
			if l.Slug == "done" {
				done = l
			}
		}
		if len(done.Cards) != 1 || done.Cards[0].Title != "first" {
			t.Errorf("Personal / Done: %v", done.Cards)
		}
		page := do(a, httptest.NewRequest("GET", "/b/main", nil)).Body.String()
		if cell := `id="` + cellDomID(done.ID, rows[1].Category.ID) + `"`; !strings.Contains(page, cell) || !strings.Contains(page, `data-group="row-`) {
			t.Errorf("the board has no %s", cell)
		}

		// An archived card is not listed.
		if err := s.archiveCard(context.Background(), int(first["ID"].(float64)), time.Now()); err != nil {
			t.Fatal(err)
		}
		if got := titles(); strings.Contains(got, "first") {
			t.Errorf("an archived card is listed: %s", got)
		}

		rr = do(a, httptest.NewRequest("DELETE", "/api/cards/"+id, nil))
		if rr.Code != http.StatusOK || decode[map[string]string](t, rr)["status"] != "deleted" {
			t.Errorf("delete: %d %s", rr.Code, rr.Body.String())
		}
		if rr = do(a, httptest.NewRequest("DELETE", "/api/cards/"+id, nil)); rr.Code != http.StatusNotFound {
			t.Errorf("deleting it again: %d", rr.Code)
		}

		// Refresh intervals.
		if rr = do(a, postForm("/api/settings", url.Values{"helpdesk_refresh_interval": {"60"}})); rr.Code != http.StatusOK ||
			s.settingInt(context.Background(), "helpdesk_refresh_interval", 0) != 60 {
			t.Errorf("saving a setting: %d", rr.Code)
		}
		if rr = do(a, postForm("/api/settings", url.Values{"unassigned_refresh_interval": {"5"}})); rr.Code != http.StatusBadRequest {
			t.Errorf("an interval below 15: %d", rr.Code)
		}
	})
}

// A board without rows works through the API too: cards have no category.
func TestForkAPIWithoutRows(t *testing.T) {
	forEachBackend(t, func(t *testing.T, s *store) {
		a, err := newApp(s, "")
		if err != nil {
			t.Fatal(err)
		}
		rr := do(a, jsonReq("POST", "/api/cards", `{"title":"plain"}`))
		card := decode[map[string]any](t, rr)
		if rr.Code != http.StatusCreated || card["Category"] != "" || card["Status"] != "todo" {
			t.Errorf("%d %v", rr.Code, card)
		}
		if cats := decode[[]any](t, do(a, httptest.NewRequest("GET", "/api/categories", nil))); len(cats) != 0 {
			t.Errorf("categories: %v", cats)
		}
		if rr = do(a, httptest.NewRequest("GET", "/api/cards?board=nope", nil)); rr.Code != http.StatusNotFound {
			t.Errorf("a board that does not exist: %d", rr.Code)
		}
		if page := do(a, httptest.NewRequest("GET", "/?view=kiosk", nil)); page.Code != http.StatusOK ||
			!strings.Contains(page.Body.String(), `id="kiosk-section-board"`) || strings.Contains(page.Header().Get("Content-Security-Policy"), "frame-ancestors") {
			t.Errorf("kiosk: %d", page.Code)
		}
	})
}

func TestForkRows(t *testing.T) {
	forEachBackend(t, func(t *testing.T, s *store) {
		ctx := context.Background()
		b, lanes := mustBoard(t, s, "main")
		before := Card{LaneID: lanes[0].ID, Title: "before rows"}
		if err := insertCard(ctx, s.db, &before); err != nil {
			t.Fatal(err)
		}
		work, err := s.addCategory(ctx, b.ID, "Work")
		if err != nil {
			t.Fatal(err)
		}
		home, err := s.addCategory(ctx, b.ID, "Work")
		if err != nil || home.Slug != "work-2" {
			t.Fatalf("a second row with the same name: %v %v", home, err)
		}
		// The first row took the card the board already had.
		if c, err := s.getCard(ctx, before.ID); err != nil || c.CategoryID != work.ID {
			t.Errorf("the card is in row %d, want %d (%v)", c.CategoryID, work.ID, err)
		}
		// A new card goes in the first row unless it names one.
		second := Card{LaneID: lanes[0].ID, Title: "second", CategoryID: home.ID}
		if err := insertCard(ctx, s.db, &second); err != nil {
			t.Fatal(err)
		}
		if err := s.moveCategory(ctx, b.ID, home.ID, -1); err != nil {
			t.Fatal(err)
		}
		cats, _ := s.listCategories(ctx, b.ID)
		if len(cats) != 2 || cats[0].ID != home.ID || cats[0].Count != 1 {
			t.Errorf("after moving up: %v", cats)
		}
		if err := s.renameCategory(ctx, b.ID, home.ID, "Home"); err != nil {
			t.Fatal(err)
		}
		if c, _ := s.categoryOf(ctx, s.db, b.ID, home.ID); c.Name != "Home" || c.Slug != "work-2" {
			t.Errorf("a renamed row keeps its slug: %v", c)
		}

		// A row with cards is only deleted with somewhere for them to go.
		a, err := newApp(s, "")
		if err != nil {
			t.Fatal(err)
		}
		path := "/b/main/rows/" + itoa(home.ID) + "/delete"
		if rr := do(a, postForm(path, nil)); rr.Code != http.StatusConflict {
			t.Errorf("deleting a row with cards: %d", rr.Code)
		}
		if rr := do(a, postForm(path, url.Values{"move_to": {itoa(work.ID)}})); rr.Code != http.StatusSeeOther {
			t.Errorf("deleting it with a row to move to: %d %s", rr.Code, rr.Body.String())
		}
		if c, _ := s.getCard(ctx, second.ID); c.CategoryID != work.ID {
			t.Errorf("the card moved to row %d, want %d", c.CategoryID, work.ID)
		}
		// The last row goes without asking, and the cards stay on the board.
		if err := s.deleteCategory(ctx, b.ID, work.ID, 0); err != nil {
			t.Fatal(err)
		}
		if got := layout(t, s, "main"); got != "To Do: before rows,second | In Progress:  | Done: " {
			t.Errorf("after the last row: %s", got)
		}

		// A column with cards is deleted by moving them; a locked one is not.
		if _, err := s.db.ExecContext(ctx, "UPDATE lanes SET locked = TRUE WHERE id = "+itoa(lanes[2].ID)); err != nil {
			t.Fatal(err)
		}
		if rr := do(a, postForm("/b/main/columns/"+itoa(lanes[2].ID)+"/delete", nil)); rr.Code != http.StatusBadRequest {
			t.Errorf("deleting a locked column: %d", rr.Code)
		}
		if rr := do(a, postForm("/b/main/columns/"+itoa(lanes[2].ID)+"/rename", url.Values{"name": {"Finished"}})); rr.Code != http.StatusBadRequest {
			t.Errorf("renaming a locked column: %d", rr.Code)
		}
		if rr := do(a, postForm("/b/main/columns/"+itoa(lanes[0].ID)+"/delete", url.Values{"move_to": {itoa(lanes[1].ID)}})); rr.Code != http.StatusSeeOther {
			t.Errorf("deleting a column and moving its cards: %d %s", rr.Code, rr.Body.String())
		}
		if got := layout(t, s, "main"); got != "In Progress: before rows,second | Done: " {
			t.Errorf("after deleting To Do: %s", got)
		}
	})
}

// Rows, slugs, locks and dates survive an export and import.
func TestForkExportImport(t *testing.T) {
	forEachBackend(t, func(t *testing.T, s *store) {
		ctx := context.Background()
		rowsBoard(t, s)
		a, err := newApp(s, "")
		if err != nil {
			t.Fatal(err)
		}
		if rr := do(a, jsonReq("POST", "/api/cards", `{"title":"kept","status":"needs-feedback","category":"personal"}`)); rr.Code != http.StatusCreated {
			t.Fatal(rr.Body.String())
		}
		if _, err := s.db.ExecContext(ctx, "UPDATE lanes SET locked = TRUE WHERE slug = 'done'"); err != nil {
			t.Fatal(err)
		}
		if _, err := s.db.ExecContext(ctx, "UPDATE cards SET created_at = 1000, updated_at = 2000"); err != nil {
			t.Fatal(err)
		}
		var buf bytes.Buffer
		if err := s.export(ctx, &buf, ""); err != nil {
			t.Fatal(err)
		}
		snap, err := readSnapshot(&buf)
		if err != nil {
			t.Fatal(err)
		}
		if err := s.importSnapshot(ctx, snap, true); err != nil {
			t.Fatal(err)
		}
		cards := decode[[]map[string]any](t, do(a, httptest.NewRequest("GET", "/api/cards", nil)))
		if len(cards) != 1 || cards[0]["Status"] != "needs-feedback" || cards[0]["Category"] != "personal" ||
			cards[0]["CreatedAt"] != "1970-01-01T00:16:40Z" || cards[0]["UpdatedAt"] != "1970-01-01T00:33:20Z" {
			t.Errorf("after import: %v", cards)
		}
		b, _ := mustBoard(t, s, "main")
		if l, err := s.laneBySlug(ctx, s.db, b.ID, "done"); err != nil || !l.Locked {
			t.Errorf("the lock on Done: %v %v", l, err)
		}
	})
}

// With the fork's sign-in on, nothing but the sign-in page is served without
// a session cookie or an API key.
func TestForkSignIn(t *testing.T) {
	s := openTestSQLite(t)
	ctx := context.Background()
	if err := s.migrate(ctx); err != nil {
		t.Fatal(err)
	}
	a, err := newApp(s, "")
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("ADMIN_USER", "tester")
	t.Setenv("ADMIN_PASS", "correct horse")
	if err := a.enableAccounts(ctx, "a secret for the test"); err != nil {
		t.Fatal(err)
	}

	if rr := do(a, httptest.NewRequest("GET", "/b/main", nil)); rr.Code != http.StatusSeeOther || rr.Header().Get("Location") != "/login" {
		t.Errorf("a page without a session: %d", rr.Code)
	}
	if rr := do(a, httptest.NewRequest("GET", "/api/cards", nil)); rr.Code != http.StatusUnauthorized {
		t.Errorf("the API without a key: %d", rr.Code)
	}
	req := httptest.NewRequest("GET", "/api/cards", nil)
	req.Header.Set("X-API-Key", "wrong")
	if rr := do(a, req); rr.Code != http.StatusUnauthorized {
		t.Errorf("the API with a wrong key: %d", rr.Code)
	}
	for _, path := range []string{"/login", "/healthz", "/static/app.css"} {
		if rr := do(a, httptest.NewRequest("GET", path, nil)); rr.Code != http.StatusOK {
			t.Errorf("%s without a session: %d", path, rr.Code)
		}
	}

	if rr := do(a, postForm("/login", url.Values{"username": {"tester"}, "password": {"wrong"}})); rr.Code != http.StatusOK ||
		!strings.Contains(rr.Body.String(), "Invalid username or password") || len(rr.Result().Cookies()) != 0 {
		t.Errorf("a wrong password: %d", rr.Code)
	}
	rr := do(a, postForm("/login", url.Values{"username": {"tester"}, "password": {"correct horse"}}))
	cookies := rr.Result().Cookies()
	if rr.Code != http.StatusSeeOther || len(cookies) != 1 || cookies[0].Name != sessionCookie || !cookies[0].HttpOnly {
		t.Fatalf("signing in: %d %v", rr.Code, cookies)
	}
	withCookie := func(method, path string) *http.Request {
		req := httptest.NewRequest(method, path, nil)
		req.AddCookie(cookies[0])
		return req
	}
	if rr := do(a, withCookie("GET", "/b/main")); rr.Code != http.StatusOK {
		t.Errorf("the board with a session: %d", rr.Code)
	}

	// The settings page shows the account's key; the key opens the API, and
	// the kiosk opened with it hands out a session.
	acct, err := s.accountByUsername(ctx, "tester")
	if err != nil {
		t.Fatal(err)
	}
	key, err := s.accountAPIKey(ctx, acct.ID)
	if err != nil || key == "" {
		t.Fatal(err)
	}
	if rr := do(a, withCookie("GET", "/settings")); rr.Code != http.StatusOK || !strings.Contains(rr.Body.String(), key) {
		t.Errorf("the settings page: %d", rr.Code)
	}
	req = httptest.NewRequest("GET", "/?view=kiosk", nil)
	req.Header.Set("X-API-Key", key)
	if rr := do(a, req); rr.Code != http.StatusOK || len(rr.Result().Cookies()) != 1 || !strings.Contains(rr.Body.String(), `data-api-key="`+key+`"`) {
		t.Errorf("the kiosk with a key: %d", rr.Code)
	}
	rr = do(a, withCookie("POST", "/api/rotate-key"))
	rotated := decode[map[string]string](t, rr)["key"]
	if rr.Code != http.StatusOK || rotated == "" || rotated == key {
		t.Errorf("rotating: %d %s", rr.Code, rr.Body.String())
	}
	req = httptest.NewRequest("GET", "/api/cards", nil)
	req.Header.Set("X-API-Key", key)
	if rr := do(a, req); rr.Code != http.StatusUnauthorized {
		t.Errorf("the old key after rotating: %d", rr.Code)
	}
	req = httptest.NewRequest("GET", "/api/cards", nil)
	req.Header.Set("X-API-Key", rotated)
	if rr := do(a, req); rr.Code != http.StatusOK {
		t.Errorf("the new key: %d", rr.Code)
	}

	// A second start does not make a second account.
	if err := a.enableAccounts(ctx, "a secret for the test"); err != nil {
		t.Fatal(err)
	}
	if n, _ := s.countAccounts(ctx); n != 1 {
		t.Errorf("%d accounts", n)
	}
}

// A change tells the listening boards; a read or a refused change does not.
func TestForkLiveUpdates(t *testing.T) {
	s := openTestSQLite(t)
	if err := s.migrate(context.Background()); err != nil {
		t.Fatal(err)
	}
	a, err := newApp(s, "")
	if err != nil {
		t.Fatal(err)
	}
	ch := a.events.add()
	defer a.events.remove(ch)
	told := func() bool {
		select {
		case <-ch:
			return true
		default:
			return false
		}
	}
	do(a, httptest.NewRequest("GET", "/api/cards", nil))
	do(a, jsonReq("POST", "/api/cards", `{"title":" "}`))
	if told() {
		t.Error("told about a read or a refused change")
	}
	do(a, jsonReq("POST", "/api/cards", `{"title":"new"}`))
	if !told() {
		t.Error("not told about a new card")
	}

	// The stream itself starts, and ends with the request.
	ctx, cancel := context.WithCancel(context.Background())
	rr := httptest.NewRecorder()
	finished := make(chan struct{})
	go func() {
		a.routes().ServeHTTP(rr, httptest.NewRequest("GET", "/events", nil).WithContext(ctx))
		close(finished)
	}()
	time.Sleep(50 * time.Millisecond)
	cancel()
	select {
	case <-finished:
	case <-time.After(5 * time.Second):
		t.Fatal("the stream did not end")
	}
	if rr.Code != http.StatusOK || rr.Header().Get("Content-Type") != "text/event-stream" || rr.Header().Get("X-Accel-Buffering") != "no" {
		t.Errorf("the stream: %d %v", rr.Code, rr.Header())
	}
}

// legacyForkSchema is the database of the fork as it was before upstream's
// v2: db/init.sql, then what its main.go changed at every start.
const legacyForkSchema = `
	CREATE TABLE categories (
		id        SERIAL PRIMARY KEY,
		name      TEXT NOT NULL,
		slug      TEXT NOT NULL UNIQUE,
		row_order INTEGER NOT NULL DEFAULT 0,
		locked    BOOLEAN NOT NULL DEFAULT false
	);
	CREATE TABLE statuses (
		id        SERIAL PRIMARY KEY,
		name      TEXT NOT NULL,
		slug      TEXT NOT NULL UNIQUE,
		col_order INTEGER NOT NULL DEFAULT 0,
		locked    BOOLEAN NOT NULL DEFAULT false
	);
	CREATE TABLE cards (
		id          SERIAL PRIMARY KEY,
		title       TEXT NOT NULL,
		description TEXT,
		subtasks    TEXT,
		status      VARCHAR(50) NOT NULL DEFAULT 'todo',
		category    VARCHAR(50) NOT NULL DEFAULT 'work',
		card_order  INTEGER NOT NULL DEFAULT 0
	);
	INSERT INTO categories (name, slug, row_order, locked) VALUES
		('Work', 'work', 1, false), ('Personal', 'personal', 2, false), ('Other', 'other', 3, false);
	INSERT INTO statuses (name, slug, col_order, locked) VALUES
		('Tomorrow', 'tomorrow', 1, false), ('To Do', 'todo', 2, true), ('In Progress', 'inprogress', 3, false),
		('Needs Feedback', 'needsfeedback', 4, false), ('Done', 'done', 5, true);
	ALTER TABLE cards ADD COLUMN IF NOT EXISTS created_at TIMESTAMPTZ NOT NULL DEFAULT NOW();
	ALTER TABLE cards ADD COLUMN IF NOT EXISTS updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW();
	ALTER TABLE cards ADD COLUMN IF NOT EXISTS due_on DATE;
	CREATE TABLE settings (key TEXT PRIMARY KEY, value TEXT NOT NULL);
	INSERT INTO settings (key, value) VALUES ('helpdesk_refresh_interval', '120'), ('unassigned_refresh_interval', '300');
	CREATE TABLE users (
		id            SERIAL PRIMARY KEY,
		username      VARCHAR(50) UNIQUE NOT NULL,
		password_hash VARCHAR(255) NOT NULL,
		created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
		updated_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
	);
	ALTER TABLE users ADD COLUMN IF NOT EXISTS api_key VARCHAR(64);`

// A database of the fork from before upstream's v2 opens under this code with
// everything where it was: rows, all five columns with their locks, cards in
// their order with their dates, the settings, and the account with its key.
func TestForkLegacyUpgrade(t *testing.T) {
	s := openTestPostgres(t)
	ctx := context.Background()
	if _, err := s.db.ExecContext(ctx, legacyForkSchema); err != nil {
		t.Fatal(err)
	}
	if _, err := s.db.ExecContext(ctx, `
		INSERT INTO statuses (name, slug, col_order, locked) VALUES ('Waiting', 'waiting', 6, false);
		INSERT INTO cards (title, description, subtasks, status, category, card_order, created_at, updated_at, due_on) VALUES
			('w-todo-2', 'desc', 'true|a
0|b', 'todo', 'work', 2, '2026-01-02T03:04:05Z', '2026-02-03T04:05:06Z', '2026-12-24'),
			('w-todo-1', NULL, NULL, 'todo', 'work', 1, '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z', NULL),
			('p-todo-1', NULL, NULL, 'todo', 'personal', 1, NOW(), NOW(), NULL),
			('w-tomorrow', NULL, NULL, 'tomorrow', 'work', 1, NOW(), NOW(), NULL),
			('p-feedback', NULL, NULL, 'needsfeedback', 'personal', 1, NOW(), NOW(), NULL),
			('o-doing', NULL, NULL, 'inprogress', 'other', 1, NOW(), NOW(), NULL),
			('w-done', NULL, NULL, 'done', 'work', 1, NOW(), NOW(), NULL),
			('w-waiting', NULL, NULL, 'waiting', 'work', 1, NOW(), NOW(), NULL),
			('lost-status', NULL, NULL, 'gone', 'work', 5, NOW(), NOW(), NULL),
			('lost-row', NULL, NULL, 'done', 'gone', 5, NOW(), NOW(), NULL);
		INSERT INTO users (username, password_hash, api_key) VALUES ('admin', 'hash', 'the-key')`); err != nil {
		t.Fatal(err)
	}

	if err := s.migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if err := s.migrate(ctx); err != nil {
		t.Fatalf("a second start: %v", err)
	}

	a, err := newApp(s, "")
	if err != nil {
		t.Fatal(err)
	}
	var statuses []string
	for _, st := range decode[[]apiStatus](t, do(a, httptest.NewRequest("GET", "/api/statuses", nil))) {
		lock := ""
		if st.Locked {
			lock = "*"
		}
		statuses = append(statuses, st.Slug+lock+"="+st.Name)
	}
	if got := strings.Join(statuses, " "); got != "tomorrow=Tomorrow todo*=To Do inprogress=In Progress needsfeedback=Needs Feedback done*=Done waiting=Waiting" {
		t.Errorf("columns: %s", got)
	}
	var cats []string
	for _, c := range decode[[]apiCategory](t, do(a, httptest.NewRequest("GET", "/api/categories", nil))) {
		cats = append(cats, c.Slug+"="+c.Name)
	}
	if got := strings.Join(cats, " "); got != "work=Work personal=Personal other=Other" {
		t.Errorf("rows: %s", got)
	}

	cards := decode[[]apiCard](t, do(a, httptest.NewRequest("GET", "/api/cards", nil)))
	var got []string
	byTitle := map[string]apiCard{}
	for _, c := range cards {
		got = append(got, c.Category+"/"+c.Status+"/"+c.Title)
		byTitle[c.Title] = c
	}
	want := "other/inprogress/o-doing personal/needsfeedback/p-feedback personal/todo/p-todo-1 " +
		"work/done/w-done work/done/lost-row work/todo/w-todo-1 work/todo/w-todo-2 work/todo/lost-status " +
		"work/tomorrow/w-tomorrow work/waiting/w-waiting"
	if strings.Join(got, " ") != want {
		t.Errorf("cards:\n got %s\nwant %s", strings.Join(got, " "), want)
	}
	c := byTitle["w-todo-2"]
	if c.Description != "desc" || c.Subtasks != "true|a\n0|b" || !c.DueOn.Valid || c.DueOn.Time.Format(dateLayout) != "2026-12-24" ||
		c.CreatedAt.Format(time.RFC3339) != "2026-01-02T03:04:05Z" || c.UpdatedAt.Format(time.RFC3339) != "2026-02-03T04:05:06Z" {
		t.Errorf("w-todo-2: %+v", c)
	}
	// The old spelling of a ticked subtask still counts as ticked.
	if card, err := s.getCard(ctx, c.ID); err != nil || len(card.SubtaskList()) != 2 || !card.SubtaskList()[0].Done || card.SubtaskList()[1].Done {
		t.Errorf("subtasks of w-todo-2: %v %v", card.SubtaskList(), err)
	}
	if byTitle["w-todo-1"].DueOn.Valid {
		t.Error("w-todo-1 has a due date")
	}

	if n := s.settingInt(ctx, "helpdesk_refresh_interval", 0); n != 120 {
		t.Errorf("helpdesk_refresh_interval: %d", n)
	}
	acct, err := s.accountByAPIKey(ctx, "the-key")
	if err != nil || acct.Username != "admin" {
		t.Errorf("the account: %v %v", acct, err)
	}
	if acct, err := s.accountByUsername(ctx, "admin"); err != nil || acct.PasswordHash != "hash" {
		t.Errorf("the password: %v %v", acct, err)
	}
	for _, table := range []string{"statuses"} {
		if exists, err := s.tableExists(ctx, s.db, table); err != nil || exists {
			t.Errorf("table %s is still there (%v)", table, err)
		}
	}
	for _, column := range []string{"status", "category", "due_on", "fork_status"} {
		if exists, err := s.columnExists(ctx, s.db, "cards", column); err != nil || exists {
			t.Errorf("cards.%s is still there (%v)", column, err)
		}
	}

	// The board works: a new card through the API, a new account table entry,
	// a new row and column, and the page itself.
	if rr := do(a, jsonReq("POST", "/api/cards", `{"title":"after"}`)); rr.Code != http.StatusCreated {
		t.Errorf("a new card: %d %s", rr.Code, rr.Body.String())
	}
	if err := s.insertAccount(ctx, "second", "hash"); err != nil {
		t.Errorf("a second account: %v", err)
	}
	b, _ := mustBoard(t, s, "main")
	if _, err := s.addCategory(ctx, b.ID, "New Row"); err != nil {
		t.Errorf("a new row: %v", err)
	}
	if err := s.addLane(ctx, b.ID, "New Column"); err != nil {
		t.Errorf("a new column: %v", err)
	}
	if err := rememberUser(ctx, s.db, "someone@example.com"); err != nil {
		t.Errorf("upstream's users table: %v", err)
	}
	if rr := do(a, httptest.NewRequest("GET", "/b/main", nil)); rr.Code != http.StatusOK || !strings.Contains(rr.Body.String(), "w-todo-2") {
		t.Errorf("the board page: %d", rr.Code)
	}
	if rr := do(a, httptest.NewRequest("GET", "/?view=kiosk", nil)); rr.Code != http.StatusOK || !strings.Contains(rr.Body.String(), `id="kiosk-section-work"`) {
		t.Errorf("the kiosk: %d", rr.Code)
	}
}
