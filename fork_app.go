package main

// What this fork adds to upstream's pages: rows on a board, the kiosk view,
// the Freshservice rows, the settings page, and the routes of fork_api.go,
// fork_auth.go and fork_events.go.

import (
	"errors"
	"html/template"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// forkRoutes adds the fork's routes to upstream's.
func (a *app) forkRoutes(mux *http.ServeMux) {
	mux.HandleFunc("GET /login", a.loginPageHandler)
	mux.HandleFunc("POST /login", a.loginHandler)
	mux.HandleFunc("/logout", a.logoutHandler)

	mux.HandleFunc("GET /api/cards", a.apiListCardsHandler)
	mux.HandleFunc("POST /api/cards", a.apiCreateCardHandler)
	mux.HandleFunc("PATCH /api/cards/{id}", a.apiUpdateCardHandler)
	mux.HandleFunc("DELETE /api/cards/{id}", a.apiDeleteCardHandler)
	mux.HandleFunc("GET /api/categories", a.apiCategoriesHandler)
	mux.HandleFunc("GET /api/statuses", a.apiStatusesHandler)
	mux.HandleFunc("POST /api/settings", a.saveSettingsHandler)
	mux.HandleFunc("POST /api/rotate-key", a.rotateAPIKeyHandler)

	mux.HandleFunc("GET /events", a.eventsHandler)
	mux.HandleFunc("GET /helpdesk/fragment", a.helpdeskFragmentHandler)
	mux.HandleFunc("GET /unassigned/fragment", a.unassignedFragmentHandler)
	mux.HandleFunc("GET /settings", a.settingsHandler)

	mux.HandleFunc("POST /b/{board}/rows", a.addCategoryHandler)
	mux.HandleFunc("POST /b/{board}/rows/{row}/rename", a.renameCategoryHandler)
	mux.HandleFunc("POST /b/{board}/rows/{row}/move", a.moveCategoryHandler)
	mux.HandleFunc("POST /b/{board}/rows/{row}/delete", a.deleteCategoryHandler)
}

// forkMiddleware wraps upstream's handler: the sign-in on the outside, and
// inside it the notice to listening boards that something changed.
func (a *app) forkMiddleware(next http.Handler) http.Handler {
	return a.requireAccount(a.notifyChanges(next))
}

// laneIcons are the icons the fork drew next to its well-known columns.
var laneIcons = map[string]string{
	"tomorrow":      "bi-calendar-day lane-icon-tomorrow",
	"todo":          "bi-clock lane-icon-todo",
	"inprogress":    "bi-arrow-repeat lane-icon-inprogress",
	"needsfeedback": "bi-chat-left-dots lane-icon-needsfeedback",
	"done":          "bi-check-circle lane-icon-done",
}

// cellView is one column of one row: where a list of cards is drawn. On a
// board without rows the row is the zero Category.
type cellView struct {
	Lane
	Category Category
	First    bool   // the column a phone shows first
	DomID    string // id of the element that holds the cards
}

func cellDomID(laneID, categoryID int) string {
	id := "lane-" + strconv.Itoa(laneID)
	if categoryID != 0 {
		id += "-" + strconv.Itoa(categoryID)
	}
	return id
}

// cells is a template function: the columns of one row, or with no row given
// the columns of a board without rows.
func cells(lanes []Lane, row ...Category) []cellView {
	var cat Category
	if len(row) > 0 {
		cat = row[0]
	}
	out := make([]cellView, len(lanes))
	for i, l := range lanes {
		out[i] = cellView{Lane: l, Category: cat, First: i == 0, DomID: cellDomID(l.ID, cat.ID)}
	}
	return out
}

func (a *app) forkFuncs(funcs template.FuncMap) {
	funcs["cells"] = cells
	// addLane is the column the big Add button adds to: To Do, as the fork
	// always did, or the first column of a board without one.
	funcs["addLane"] = func(lanes []Lane) int {
		for _, l := range lanes {
			if l.Slug == "todo" {
				return l.ID
			}
		}
		if len(lanes) == 0 {
			return 0
		}
		return lanes[0].ID
	}
	funcs["laneIcon"] = func(slug string) string { return laneIcons[slug] }
	// hasBody is whether a card has anything to fold away.
	funcs["hasBody"] = func(c Card) bool { return strings.TrimSpace(c.Description) != "" || len(c.SubtaskList()) > 0 }
	// subtaskState is "" without subtasks, else "done" or "open".
	funcs["subtaskState"] = func(c Card) string {
		list := c.SubtaskList()
		if len(list) == 0 {
			return ""
		}
		for _, s := range list {
			if !s.Done {
				return "open"
			}
		}
		return "done"
	}
	funcs["day"] = func(unix int64) string { return time.Unix(unix, 0).Format("Jan 2, 2006") }
	funcs["truncate"] = func(s string, n int) string {
		r := []rune(s)
		if len(r) <= n {
			return s
		}
		return string(r[:n]) + "…"
	}
	funcs["isTicketOverdue"] = func(dueBy string) bool {
		if dueBy == "" {
			return false
		}
		t, err := time.Parse(time.RFC3339, dueBy)
		if err != nil {
			return false
		}
		return !t.After(time.Now().Truncate(24 * time.Hour))
	}
}

// forkBoard is what the fork adds to upstream's boardView.
type forkBoard struct {
	Rows       []boardRow // nil on a board without rows
	Categories []Category
	// Freshservice is whether the Helpdesk and Unassigned rows are shown.
	Freshservice              bool
	HelpdeskRefreshInterval   int
	UnassignedRefreshInterval int
	// APIKey is only set on the kiosk page opened with an X-API-Key header.
	APIKey string
}

func (a *app) forkBoardData(r *http.Request, b Board, lanes []Lane) (forkBoard, error) {
	var f forkBoard
	var err error
	if f.Rows, err = a.store.boardRows(r.Context(), b.ID, lanes); err != nil {
		return f, err
	}
	for _, row := range f.Rows {
		f.Categories = append(f.Categories, row.Category)
	}
	f.Freshservice = freshserviceConfigured()
	f.HelpdeskRefreshInterval = a.store.settingInt(r.Context(), "helpdesk_refresh_interval", 300)
	f.UnassignedRefreshInterval = a.store.settingInt(r.Context(), "unassigned_refresh_interval", 300)
	return f, nil
}

// kioskHandler draws a board for the 1920x480 touch screen: one row at a
// time, picked from buttons on the left. When the page is opened with an
// X-API-Key header (a dashboard that embeds it), it also gets a session
// cookie, so everything the page then loads is signed in.
func (a *app) kioskHandler(w http.ResponseWriter, r *http.Request, b Board) {
	lanes, err := a.store.boardLanes(r.Context(), b.ID, false)
	if err != nil {
		serverError(w, r, err)
		return
	}
	v := boardView{User: currentUser(r), Board: b, Lanes: lanes}
	if v.forkBoard, err = a.forkBoardData(r, b, lanes); err != nil {
		serverError(w, r, err)
		return
	}
	if session := sessionOf(r); session != nil && r.Header.Get("X-API-Key") != "" {
		v.APIKey = r.Header.Get("X-API-Key")
		if cookie, err := a.newSessionCookie(session.UserID, session.Username); err == nil {
			http.SetCookie(w, cookie)
		}
	}
	// The kiosk may be shown inside another page (a wall dashboard), as it
	// could before upstream's v2; every other page still refuses to be framed.
	w.Header().Set("Content-Security-Policy", strings.Replace(csp, "; frame-ancestors 'none'", "", 1))
	a.render(w, r, "kiosk.html", v)
}

// isKiosk is whether the request asks for the kiosk view, ?view=kiosk.
func isKiosk(r *http.Request) bool { return r.URL.Query().Get("view") == "kiosk" }

// rootKiosk serves /?view=kiosk, the address the fork's kiosk always had: the
// board "main", or ?board=<slug>.
func (a *app) rootKiosk(w http.ResponseWriter, r *http.Request) {
	var b Board
	var err error
	if slug := r.URL.Query().Get("board"); slug != "" {
		b, err = a.store.boardBySlug(r.Context(), slug)
	} else {
		b, err = a.store.defaultBoard(r.Context())
	}
	if err != nil {
		storeError(w, r, err)
		return
	}
	a.kioskHandler(w, r, b)
}

// --- Rows

func (a *app) categoryAction(w http.ResponseWriter, r *http.Request, fn func(b Board, id int) error) {
	if !parseForm(w, r) {
		return
	}
	b, ok := a.board(w, r)
	if !ok {
		return
	}
	id := 0
	if v := r.PathValue("row"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil {
			http.NotFound(w, r)
			return
		}
		id = n
	}
	if err := fn(b, id); err != nil {
		var has errHasCards
		if errors.As(err, &has) {
			http.Error(w, err.Error(), http.StatusConflict)
			return
		}
		storeError(w, r, err)
		return
	}
	http.Redirect(w, r, "/b/"+b.Slug+"/columns", http.StatusSeeOther)
}

func (a *app) addCategoryHandler(w http.ResponseWriter, r *http.Request) {
	a.categoryAction(w, r, func(b Board, _ int) error {
		_, err := a.store.addCategory(r.Context(), b.ID, r.PostForm.Get("name"))
		return err
	})
}

func (a *app) renameCategoryHandler(w http.ResponseWriter, r *http.Request) {
	a.categoryAction(w, r, func(b Board, id int) error {
		return a.store.renameCategory(r.Context(), b.ID, id, r.PostForm.Get("name"))
	})
}

func (a *app) moveCategoryHandler(w http.ResponseWriter, r *http.Request) {
	a.categoryAction(w, r, func(b Board, id int) error {
		delta := 1
		if r.PostForm.Get("dir") == "up" {
			delta = -1
		}
		return a.store.moveCategory(r.Context(), b.ID, id, delta)
	})
}

func (a *app) deleteCategoryHandler(w http.ResponseWriter, r *http.Request) {
	a.categoryAction(w, r, func(b Board, id int) error {
		moveTo, _ := strconv.Atoi(r.PostForm.Get("move_to"))
		return a.store.deleteCategory(r.Context(), b.ID, id, moveTo)
	})
}

// --- Settings

type settingsView struct {
	User                      string
	Freshservice              bool
	HelpdeskRefreshInterval   int
	UnassignedRefreshInterval int
	// Account is the signed-in user name; empty when the sign-in is off.
	Account string
	APIKey  string
}

func (a *app) settingsHandler(w http.ResponseWriter, r *http.Request) {
	v := settingsView{
		User:                      currentUser(r),
		Freshservice:              freshserviceConfigured(),
		HelpdeskRefreshInterval:   a.store.settingInt(r.Context(), "helpdesk_refresh_interval", 300),
		UnassignedRefreshInterval: a.store.settingInt(r.Context(), "unassigned_refresh_interval", 300),
	}
	if session := sessionOf(r); session != nil {
		key, err := a.store.accountAPIKey(r.Context(), session.UserID)
		if err != nil {
			storeError(w, r, err)
			return
		}
		v.Account, v.APIKey = session.Username, key
	}
	a.render(w, r, "settings.html", v)
}

// saveSettingsHandler saves the refresh intervals of the Freshservice rows.
// A plain form (it has a "next" field) is sent back to its page.
func (a *app) saveSettingsHandler(w http.ResponseWriter, r *http.Request) {
	if !parseForm(w, r) {
		return
	}
	for _, key := range []string{"helpdesk_refresh_interval", "unassigned_refresh_interval"} {
		val := r.PostForm.Get(key)
		if val == "" {
			continue
		}
		n, err := strconv.Atoi(val)
		if err != nil || n < 15 || n > 900 {
			http.Error(w, "Invalid value: must be 15–900", http.StatusBadRequest)
			return
		}
		if err := a.store.setSettingInt(r.Context(), key, n); err != nil {
			serverError(w, r, err)
			return
		}
	}
	if redirectBack(w, r) {
		return
	}
	w.WriteHeader(http.StatusOK)
}
