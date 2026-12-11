package main

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"html/template"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	_ "github.com/lib/pq"
	"golang.org/x/crypto/bcrypt"
)

// ---------------------------------------------------------------------------
// Domain types
// ---------------------------------------------------------------------------

type Card struct {
	ID          int
	Title       string
	Description string
	Subtasks    string
	Status      string
	Category    string
	CardOrder   int
	CreatedAt   time.Time
	UpdatedAt   time.Time
	DueOn       sql.NullTime
}

type Subtask struct {
	Completed bool
	Text      string
}

type Category struct {
	ID       int
	Name     string
	Slug     string
	RowOrder int
	Locked   bool
}

type Status struct {
	ID       int
	Name     string
	Slug     string
	ColOrder int
	Locked   bool
}

type StatusColumn struct {
	Status Status
	Cards  []Card
}

type CategoryRow struct {
	Category Category
	Columns  []StatusColumn
	ColCount int
}

type BoardTemplateData struct {
	Rows                      []CategoryRow
	Categories                []Category
	Statuses                  []Status
	HelpdeskRefreshInterval   int
	UnassignedRefreshInterval int
	APIKey                    string
}

type FreshserviceTicket struct {
	ID      int    `json:"id"`
	Subject string `json:"subject"`
	Status  int    `json:"status"`
	GroupID int    `json:"group_id"`
	DueBy   string `json:"due_by"`
}

type FreshserviceResponse struct {
	Tickets []FreshserviceTicket `json:"tickets"`
}

// ---------------------------------------------------------------------------
// Auth types
// ---------------------------------------------------------------------------

type contextKey string

const contextKeyUser contextKey = "user"

type User struct {
	ID           int
	Username     string
	PasswordHash string
}

type SessionData struct {
	UserID                int    `json:"u"`
	Username              string `json:"n"`
	Expires               int64  `json:"e"`
	PasswordAuthenticated bool   `json:"p,omitempty"`
}

type TicketTask struct {
	ID      int    `json:"id"`
	Status  int    `json:"status"`
	DueDate string `json:"due_date"`
	GroupID int    `json:"group_id"`
	Deleted bool   `json:"deleted"`
}

type TicketTasksResponse struct {
	Tasks []TicketTask `json:"tasks"`
}

type UnassignedCard struct {
	TicketID int
	Subject  string
	GroupID  int
	DueBy    string
	IsTask   bool
}

type HelpdeskColumn struct {
	Name       string
	DropStatus int
	Tickets    []FreshserviceTicket
}

type OrderUpdatePayload struct {
	Category string `json:"category"`
	Status   string `json:"status"`
	Order    []int  `json:"order"`
}

type SlugOrderPayload struct {
	Order []string `json:"order"`
}

// ---------------------------------------------------------------------------
// Globals
// ---------------------------------------------------------------------------

var db *sql.DB
var tmpl *template.Template
var fsAPIKey string
var fsDomain string
var sessionSecret []byte

// SSE broadcaster
var sseClients = make(map[chan string]struct{})
var sseMu sync.Mutex

func broadcastBoardUpdate() {
	sseMu.Lock()
	defer sseMu.Unlock()
	for ch := range sseClients {
		select {
		case ch <- "board-updated":
		default:
		}
	}
}

// ---------------------------------------------------------------------------
// Startup
// ---------------------------------------------------------------------------

// waitForDatabase blocks until Postgres answers, so Kanban can start even when Postgres
// comes up after it. Each try gets 5 s; the wait between tries starts at 1 s and doubles
// up to 30 s (1, 2, 4, 8, 16, 30, 30, ...). It never gives up.
func waitForDatabase(host, port string) {
	const (
		tryTimeout = 5 * time.Second
		maxDelay   = 30 * time.Second
	)
	delay := time.Second
	for attempt := 1; ; attempt++ {
		ctx, cancel := context.WithTimeout(context.Background(), tryTimeout)
		err := db.PingContext(ctx)
		cancel()
		if err == nil {
			if attempt > 1 {
				log.Printf("Database ready after %d attempts", attempt)
			}
			return
		}
		log.Printf("Waiting for database at %s:%s (attempt %d, retrying in %s): %v", host, port, attempt, delay, err)
		time.Sleep(delay)
		delay = min(delay*2, maxDelay)
	}
}

func main() {
	dbUser := getEnv("DB_USER", "user")
	dbPass := getEnv("DB_PASS", "password")
	dbHost := getEnv("DB_HOST", "postgres")
	dbPort := getEnv("DB_PORT", "5432")
	dbName := getEnv("DB_NAME", "kanban")

	connStr := "postgres://" + dbUser + ":" + dbPass + "@" + dbHost + ":" + dbPort + "/" + dbName + "?sslmode=disable"

	var err error
	db, err = sql.Open("postgres", connStr)
	if err != nil {
		log.Fatal(err)
	}

	db.SetMaxOpenConns(5)
	db.SetMaxIdleConns(1)

	defer func() {
		if err := db.Close(); err != nil {
			log.Printf("Error closing database: %v", err)
		}
	}()

	waitForDatabase(dbHost, dbPort)

	if err := runMigrations(); err != nil {
		log.Fatalf("Migration failed: %v", err)
	}

	// Session secret
	secret := getEnv("SESSION_SECRET", "")
	if secret == "" {
		log.Println("WARNING: SESSION_SECRET not set — sessions will not survive restarts. Set SESSION_SECRET in your environment.")
		sessionSecret = make([]byte, 32)
		if _, err := rand.Read(sessionSecret); err != nil {
			log.Fatalf("Failed to generate session secret: %v", err)
		}
	} else {
		sessionSecret = []byte(secret)
	}

	seedAdminUser()

	fsAPIKey = getEnv("FRESHSERVICE_APIKEY", "")
	fsDomain = getEnv("FRESHSERVICE_DOMAIN", "")

	funcMap := template.FuncMap{
		"truncate": func(s string, n int) string {
			r := []rune(s)
			if len(r) <= n {
				return s
			}
			return string(r[:n]) + "…"
		},
		"split": func(s, sep string) []string {
			s = strings.TrimSpace(s)
			if s == "" {
				return nil
			}
			return strings.Split(s, sep)
		},
		"trim":                strings.TrimSpace,
		"parseSubtasks":       parseSubtasks,
		"hasSubtasks":         hasSubtasks,
		"allSubtasksComplete": allSubtasksComplete,
		"isOverdue": func(d sql.NullTime) bool {
			if !d.Valid {
				return false
			}
			today := time.Now().Truncate(24 * time.Hour)
			return d.Time.Before(today)
		},
		"isTicketOverdue": func(dueBy string) bool {
			if dueBy == "" {
				return false
			}
			t, err := time.Parse(time.RFC3339, dueBy)
			if err != nil {
				return false
			}
			today := time.Now().Truncate(24 * time.Hour)
			return !t.After(today)
		},
		"colGridClass": func(n int) string {
			switch {
			case n <= 2:
				return "grid-cols-1 md:grid-cols-2"
			case n == 3:
				return "grid-cols-1 md:grid-cols-3"
			case n == 4:
				return "grid-cols-1 md:grid-cols-2 xl:grid-cols-4"
			default:
				return "grid-cols-1 md:grid-cols-2 xl:grid-cols-5"
			}
		},
	}

	tmpl = template.Must(template.New("").Funcs(funcMap).ParseGlob("templates/*.html"))

	http.HandleFunc("/favicon.ico", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})

	http.HandleFunc("/login", loginHandler)
	http.HandleFunc("/logout", logoutHandler)

	http.HandleFunc("/", indexHandler)
	http.HandleFunc("/board", boardHandler)
	http.HandleFunc("/card", createCardHandler)
	http.HandleFunc("/card/", cardRouter)
	http.HandleFunc("/card/order", updateOrderHandler)
	http.HandleFunc("/category", createCategoryHandler)
	http.HandleFunc("/category/", categoryRouter)
	http.HandleFunc("/status", createStatusHandler)
	http.HandleFunc("/status/", statusRouter)
	http.HandleFunc("/api/cards", apiCardsHandler)
	http.HandleFunc("/api/cards/", apiCardRouter)
	http.HandleFunc("/api/categories", apiCategoriesHandler)
	http.HandleFunc("/api/statuses", apiStatusesHandler)
	http.HandleFunc("/api/settings", settingsHandler)
	http.HandleFunc("/api/rotate-key", rotateApiKeyHandler)
	http.HandleFunc("/helpdesk/fragment", helpdeskFragmentHandler)
	http.Handle("/helpdesk/status", http.NewCrossOriginProtection().Handler(http.HandlerFunc(helpdeskStatusHandler)))
	http.HandleFunc("/unassigned/fragment", unassignedFragmentHandler)
	http.HandleFunc("/events", sseHandler)

	serverPort := getEnv("SERVER_PORT", "17808")
	log.Println("Server started on :" + serverPort)
	log.Fatal(http.ListenAndServe(":"+serverPort, authMiddleware(http.DefaultServeMux)))
}

func runMigrations() error {
	migrations := []string{
		`CREATE TABLE IF NOT EXISTS categories (
			id        SERIAL PRIMARY KEY,
			name      TEXT NOT NULL,
			slug      TEXT NOT NULL UNIQUE,
			row_order INTEGER NOT NULL DEFAULT 0,
			locked    BOOLEAN NOT NULL DEFAULT false
		)`,
		`CREATE TABLE IF NOT EXISTS statuses (
			id        SERIAL PRIMARY KEY,
			name      TEXT NOT NULL,
			slug      TEXT NOT NULL UNIQUE,
			col_order INTEGER NOT NULL DEFAULT 0,
			locked    BOOLEAN NOT NULL DEFAULT false
		)`,
		`ALTER TABLE cards ADD COLUMN IF NOT EXISTS category VARCHAR(50) NOT NULL DEFAULT 'work'`,
		`ALTER TABLE cards ALTER COLUMN status TYPE VARCHAR(50)`,
		`INSERT INTO categories (name, slug, row_order, locked) VALUES
			('Work',     'work',     1, false),
			('Personal', 'personal', 2, false),
			('Other',    'other',    3, false)
		ON CONFLICT (slug) DO NOTHING`,
		`INSERT INTO statuses (name, slug, col_order, locked) VALUES
			('Tomorrow',       'tomorrow',      1, false),
			('To Do',          'todo',          2, true),
			('In Progress',    'inprogress',    3, false),
			('Needs Feedback', 'needsfeedback', 4, false),
			('Done',           'done',          5, true)
		ON CONFLICT (slug) DO NOTHING`,
		// Migrate any legacy stardom cards to other
		`UPDATE cards SET category = 'other' WHERE category = 'stardom'`,
		`ALTER TABLE cards ADD COLUMN IF NOT EXISTS created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()`,
		`ALTER TABLE cards ADD COLUMN IF NOT EXISTS updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()`,
		`ALTER TABLE cards ADD COLUMN IF NOT EXISTS due_on DATE`,
		`CREATE TABLE IF NOT EXISTS settings (
			key   TEXT PRIMARY KEY,
			value TEXT NOT NULL
		)`,
		`INSERT INTO settings (key, value) VALUES ('helpdesk_refresh_interval', '300') ON CONFLICT (key) DO NOTHING`,
		`INSERT INTO settings (key, value) VALUES ('unassigned_refresh_interval', '300') ON CONFLICT (key) DO NOTHING`,
		`CREATE TABLE IF NOT EXISTS users (
			id            SERIAL PRIMARY KEY,
			username      VARCHAR(50) UNIQUE NOT NULL,
			password_hash VARCHAR(255) NOT NULL,
			created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
			updated_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
		)`,
		`ALTER TABLE users ADD COLUMN IF NOT EXISTS api_key VARCHAR(64)`,
	}

	for _, m := range migrations {
		if _, err := db.Exec(m); err != nil {
			return err
		}
	}
	return nil
}

func getEnv(key, def string) string {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	return v
}

func generateApiKey() string {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		log.Fatalf("Failed to generate API key: %v", err)
	}
	return base64.RawURLEncoding.EncodeToString(b)
}

func getUserApiKey(userID int) string {
	var key sql.NullString
	if err := db.QueryRow(`SELECT api_key FROM users WHERE id=$1`, userID).Scan(&key); err != nil {
		return ""
	}
	if key.Valid && key.String != "" {
		return key.String
	}
	newKey := generateApiKey()
	if _, err := db.Exec(`UPDATE users SET api_key=$1 WHERE id=$2`, newKey, userID); err != nil {
		return ""
	}
	return newKey
}

func getSettingInt(key string, defaultVal int) int {
	var val string
	err := db.QueryRow(`SELECT value FROM settings WHERE key=$1`, key).Scan(&val)
	if err != nil {
		return defaultVal
	}
	n, err := strconv.Atoi(val)
	if err != nil {
		return defaultVal
	}
	return n
}

func setSettingInt(key string, val int) error {
	_, err := db.Exec(`UPDATE settings SET value=$1 WHERE key=$2`, strconv.Itoa(val), key)
	return err
}

// ---------------------------------------------------------------------------
// DB helpers
// ---------------------------------------------------------------------------

func getCategories() ([]Category, error) {
	rows, err := db.Query(`SELECT id, name, slug, row_order, locked FROM categories ORDER BY row_order, id`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	var cats []Category
	for rows.Next() {
		var c Category
		if err := rows.Scan(&c.ID, &c.Name, &c.Slug, &c.RowOrder, &c.Locked); err != nil {
			return nil, err
		}
		cats = append(cats, c)
	}
	return cats, nil
}

func getStatuses() ([]Status, error) {
	rows, err := db.Query(`SELECT id, name, slug, col_order, locked FROM statuses ORDER BY col_order, id`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	var statuses []Status
	for rows.Next() {
		var s Status
		if err := rows.Scan(&s.ID, &s.Name, &s.Slug, &s.ColOrder, &s.Locked); err != nil {
			return nil, err
		}
		statuses = append(statuses, s)
	}
	return statuses, nil
}

func isValidCategory(slug string) bool {
	var exists bool
	err := db.QueryRow(`SELECT EXISTS(SELECT 1 FROM categories WHERE slug=$1)`, slug).Scan(&exists)
	return err == nil && exists
}

func isValidStatus(slug string) bool {
	var exists bool
	err := db.QueryRow(`SELECT EXISTS(SELECT 1 FROM statuses WHERE slug=$1)`, slug).Scan(&exists)
	return err == nil && exists
}

func getCardByID(id int) (*Card, error) {
	var card Card
	err := db.QueryRow(
		`SELECT id, title, description, subtasks, status, category, card_order, created_at, updated_at, due_on FROM cards WHERE id=$1`,
		id,
	).Scan(&card.ID, &card.Title, &card.Description, &card.Subtasks, &card.Status, &card.Category, &card.CardOrder, &card.CreatedAt, &card.UpdatedAt, &card.DueOn)
	if err != nil {
		return nil, err
	}
	return &card, nil
}

func buildBoardData() (*BoardTemplateData, error) {
	cats, err := getCategories()
	if err != nil {
		return nil, err
	}

	statuses, err := getStatuses()
	if err != nil {
		return nil, err
	}

	// Build index maps for fast lookup
	catIndex := make(map[string]int, len(cats))
	for i, c := range cats {
		catIndex[c.Slug] = i
	}
	statusIndex := make(map[string]int, len(statuses))
	for i, s := range statuses {
		statusIndex[s.Slug] = i
	}

	// Build rows skeleton
	rows := make([]CategoryRow, len(cats))
	for i, cat := range cats {
		cols := make([]StatusColumn, len(statuses))
		for j, st := range statuses {
			cols[j] = StatusColumn{Status: st}
		}
		rows[i] = CategoryRow{Category: cat, Columns: cols, ColCount: len(cols)}
	}

	// Query cards
	cardRows, err := db.Query(`
		SELECT id, title, description, subtasks, status, category, card_order, created_at, updated_at, due_on
		FROM cards
		ORDER BY card_order, id
	`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = cardRows.Close() }()

	for cardRows.Next() {
		var c Card
		if err := cardRows.Scan(&c.ID, &c.Title, &c.Description, &c.Subtasks, &c.Status, &c.Category, &c.CardOrder, &c.CreatedAt, &c.UpdatedAt, &c.DueOn); err != nil {
			continue
		}
		catI, okCat := catIndex[c.Category]
		stI, okSt := statusIndex[c.Status]
		if !okCat || !okSt {
			continue
		}
		rows[catI].Columns[stI].Cards = append(rows[catI].Columns[stI].Cards, c)
	}

	return &BoardTemplateData{
		Rows:                    rows,
		Categories:              cats,
		Statuses:                statuses,
		HelpdeskRefreshInterval:   getSettingInt("helpdesk_refresh_interval", 300),
		UnassignedRefreshInterval: getSettingInt("unassigned_refresh_interval", 300),
	}, nil
}

// ---------------------------------------------------------------------------
// Subtask helpers
// ---------------------------------------------------------------------------

func parseSubtasks(raw string) []Subtask {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil
	}

	lines := strings.Split(raw, "\n")
	subtasks := make([]Subtask, 0, len(lines))

	for _, line := range lines {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}

		parts := strings.SplitN(line, "|", 2)
		completed := false
		text := line

		if len(parts) == 2 {
			completed = isCompletedValue(parts[0])
			text = strings.TrimSpace(parts[1])
		}

		if text == "" {
			continue
		}

		subtasks = append(subtasks, Subtask{Completed: completed, Text: text})
	}

	if len(subtasks) == 0 {
		return nil
	}
	return subtasks
}

func isCompletedValue(value string) bool {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "1", "true", "yes", "y", "checked", "done", "complete", "completed", "x":
		return true
	default:
		return false
	}
}

func hasSubtasks(raw string) bool {
	return len(parseSubtasks(raw)) > 0
}

func allSubtasksComplete(raw string) bool {
	subtasks := parseSubtasks(raw)
	if len(subtasks) == 0 {
		return false
	}
	for _, s := range subtasks {
		if !s.Completed {
			return false
		}
	}
	return true
}

// ---------------------------------------------------------------------------
// Slug utilities
// ---------------------------------------------------------------------------

var nonAlnum = regexp.MustCompile(`[^a-z0-9]+`)

func slugify(name string) string {
	s := strings.ToLower(strings.TrimSpace(name))
	s = nonAlnum.ReplaceAllString(s, "-")
	s = strings.Trim(s, "-")
	return s
}

func uniqueSlug(base string) (string, error) {
	slug := base
	for i := 2; ; i++ {
		var exists bool
		err := db.QueryRow(
			`SELECT EXISTS(SELECT 1 FROM categories WHERE slug=$1 UNION SELECT 1 FROM statuses WHERE slug=$1)`,
			slug,
		).Scan(&exists)
		if err != nil {
			return "", err
		}
		if !exists {
			return slug, nil
		}
		slug = base + "-" + strconv.Itoa(i)
	}
}

// ---------------------------------------------------------------------------
// Page handlers
// ---------------------------------------------------------------------------

func indexHandler(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/" {
		http.NotFound(w, r)
		return
	}

	data, err := buildBoardData()
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	if session, ok := r.Context().Value(contextKeyUser).(*SessionData); ok && session != nil {
		data.APIKey = getUserApiKey(session.UserID)
	}

	templateName := "index.html"
	if r.URL.Query().Get("view") == "kiosk" {
		templateName = "kiosk.html"
		// When the kiosk page is loaded via X-API-Key header (e.g. a dashboard widget),
		// issue a session cookie so all subsequent HTMX/fetch/SSE requests from the page
		// are authenticated without needing the header on every call.
		if r.Header.Get("X-API-Key") != "" {
			if session, ok := r.Context().Value(contextKeyUser).(*SessionData); ok && session != nil {
				if cookie, err := createSessionCookie(session.UserID, session.Username, false); err == nil {
					http.SetCookie(w, cookie)
				}
			}
		}
	}

	if err := tmpl.ExecuteTemplate(w, templateName, data); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
	}
}

// boardHandler renders only the board section (used by HTMX after settings changes)
func boardHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
		return
	}

	data, err := buildBoardData()
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	if err := tmpl.ExecuteTemplate(w, "board_fragment.html", data); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
	}
}

// ---------------------------------------------------------------------------
// Card handlers
// ---------------------------------------------------------------------------

func createCardHandler(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/card" || r.Method != http.MethodPost {
		http.NotFound(w, r)
		return
	}

	title := r.FormValue("title")
	description := r.FormValue("description")
	subtasks := r.FormValue("subtasks")
	status := r.FormValue("status")
	category := r.FormValue("category")

	if !isValidStatus(status) {
		status = "todo"
	}
	if !isValidCategory(category) {
		category = "work"
	}

	if strings.TrimSpace(title) == "" && strings.TrimSpace(description) == "" && strings.TrimSpace(subtasks) == "" {
		http.Error(w, "Empty card not allowed", http.StatusBadRequest)
		return
	}

	var maxOrder int
	err := db.QueryRow(
		`SELECT COALESCE(MAX(card_order), 0) FROM cards WHERE category=$1 AND status=$2`,
		category, status,
	).Scan(&maxOrder)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	maxOrder++

	var newID int
	err = db.QueryRow(
		`INSERT INTO cards (title, description, subtasks, status, category, card_order) VALUES ($1, $2, $3, $4, $5, $6) RETURNING id`,
		title, description, subtasks, status, category, maxOrder,
	).Scan(&newID)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	card := Card{
		ID: newID, Title: title, Description: description,
		Subtasks: subtasks, Status: status, Category: category, CardOrder: maxOrder,
	}

	broadcastBoardUpdate()

	if r.Header.Get("HX-Request") != "" {
		if err := tmpl.ExecuteTemplate(w, "card_fragment.html", card); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
		}
		return
	}

	http.Redirect(w, r, "/", http.StatusSeeOther)
}

func cardRouter(w http.ResponseWriter, r *http.Request) {
	parts := strings.Split(r.URL.Path, "/")
	if len(parts) < 4 {
		http.NotFound(w, r)
		return
	}

	id, err := strconv.Atoi(parts[2])
	if err != nil {
		http.NotFound(w, r)
		return
	}

	action := parts[3]

	switch action {
	case "move":
		moveCardHandler(w, r, id)
	case "edit":
		editCardHandler(w, r, id)
	case "update":
		updateCardHandler(w, r, id)
	case "delete":
		deleteCardHandler(w, r, id)
	case "view":
		viewCardHandler(w, r, id)
	case "subtask":
		if len(parts) < 5 {
			http.NotFound(w, r)
			return
		}
		index, err := strconv.Atoi(parts[4])
		if err != nil {
			http.NotFound(w, r)
			return
		}
		toggleSubtaskHandler(w, r, id, index)
	default:
		http.NotFound(w, r)
	}
}

func moveCardHandler(w http.ResponseWriter, r *http.Request, id int) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
		return
	}

	newStatus := r.FormValue("status")
	newCategory := r.FormValue("category")

	if !isValidStatus(newStatus) {
		http.Error(w, "Invalid status", http.StatusBadRequest)
		return
	}
	if !isValidCategory(newCategory) {
		http.Error(w, "Invalid category", http.StatusBadRequest)
		return
	}

	newOrder, err := strconv.Atoi(r.FormValue("order"))
	if err != nil {
		http.Error(w, "Invalid order", http.StatusBadRequest)
		return
	}

	_, err = db.Exec(`UPDATE cards SET category=$1, status=$2, card_order=$3 WHERE id=$4`, newCategory, newStatus, newOrder, id)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	_, err = db.Exec(`
		WITH OrderedCards AS (
			SELECT id, ROW_NUMBER() OVER (ORDER BY card_order, id) AS new_order
			FROM cards
			WHERE category = $1 AND status = $2
		)
		UPDATE cards SET card_order = OrderedCards.new_order
		FROM OrderedCards WHERE cards.id = OrderedCards.id
	`, newCategory, newStatus)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	broadcastBoardUpdate()

	if _, err := w.Write([]byte("OK")); err != nil {
		log.Printf("Error writing response: %v", err)
	}
}

func editCardHandler(w http.ResponseWriter, r *http.Request, id int) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
		return
	}

	card, err := getCardByID(id)
	if err != nil {
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	}

	statuses, err := getStatuses()
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	data := struct {
		*Card
		Statuses []Status
	}{card, statuses}

	if err := tmpl.ExecuteTemplate(w, "card_edit_fragment.html", data); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
	}
}

func updateCardHandler(w http.ResponseWriter, r *http.Request, id int) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
		return
	}

	card, err := getCardByID(id)
	if err != nil {
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	}

	title := r.FormValue("title")
	description := r.FormValue("description")
	subtasks := r.FormValue("subtasks")
	dueDateStr := r.FormValue("due_on")
	newStatus := r.FormValue("status")

	var dueOn sql.NullTime
	if dueDateStr != "" {
		if t, err := time.Parse("2006-01-02", dueDateStr); err == nil {
			dueOn = sql.NullTime{Time: t, Valid: true}
		}
	}

	_, err = db.Exec(`UPDATE cards SET title=$1, description=$2, subtasks=$3, updated_at=NOW(), due_on=$4 WHERE id=$5`, title, description, subtasks, dueOn, id)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	if newStatus != "" && newStatus != card.Status {
		if !isValidStatus(newStatus) {
			http.Error(w, "Invalid status", http.StatusBadRequest)
			return
		}
		var maxOrder int
		if err := db.QueryRow(
			`SELECT COALESCE(MAX(card_order), 0) FROM cards WHERE category=$1 AND status=$2`,
			card.Category, newStatus,
		).Scan(&maxOrder); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		if _, err := db.Exec(`UPDATE cards SET status=$1, card_order=$2 WHERE id=$3`, newStatus, maxOrder+1, id); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		broadcastBoardUpdate()
	}

	updated, err := getCardByID(id)
	if err != nil {
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	}

	if err := tmpl.ExecuteTemplate(w, "card_fragment.html", updated); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
	}
}

func deleteCardHandler(w http.ResponseWriter, r *http.Request, id int) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
		return
	}

	_, err := db.Exec(`DELETE FROM cards WHERE id=$1`, id)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	if _, err := w.Write([]byte("OK")); err != nil {
		log.Printf("Error writing response: %v", err)
	}
}

func viewCardHandler(w http.ResponseWriter, r *http.Request, id int) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
		return
	}

	card, err := getCardByID(id)
	if err != nil {
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	}

	if err := tmpl.ExecuteTemplate(w, "card_fragment.html", card); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
	}
}

func toggleSubtaskHandler(w http.ResponseWriter, r *http.Request, id int, index int) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
		return
	}

	card, err := getCardByID(id)
	if err != nil {
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	}

	subtasks := parseSubtasks(card.Subtasks)
	if index < 0 || index >= len(subtasks) {
		http.Error(w, "Invalid subtask index", http.StatusBadRequest)
		return
	}

	subtasks[index].Completed = !subtasks[index].Completed

	lines := make([]string, len(subtasks))
	for i, s := range subtasks {
		completed := "0"
		if s.Completed {
			completed = "1"
		}
		lines[i] = completed + "|" + s.Text
	}

	newSubtasks := strings.Join(lines, "\n")
	if _, err := db.Exec(`UPDATE cards SET subtasks=$1 WHERE id=$2`, newSubtasks, id); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	card.Subtasks = newSubtasks
	if err := tmpl.ExecuteTemplate(w, "card_fragment.html", card); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
	}
}

func updateOrderHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
		return
	}

	var payload OrderUpdatePayload
	if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
		http.Error(w, "Invalid JSON", http.StatusBadRequest)
		return
	}

	if !isValidCategory(payload.Category) {
		http.Error(w, "Invalid category", http.StatusBadRequest)
		return
	}
	if !isValidStatus(payload.Status) {
		http.Error(w, "Invalid status", http.StatusBadRequest)
		return
	}

	for index, cardID := range payload.Order {
		_, err := db.Exec(
			`UPDATE cards SET category=$1, status=$2, card_order=$3 WHERE id=$4`,
			payload.Category, payload.Status, index+1, cardID,
		)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
	}

	_, err := db.Exec(`
		WITH OrderedCards AS (
			SELECT id, ROW_NUMBER() OVER (ORDER BY card_order, id) AS new_order
			FROM cards
			WHERE category = $1 AND status = $2
		)
		UPDATE cards SET card_order = OrderedCards.new_order
		FROM OrderedCards WHERE cards.id = OrderedCards.id
	`, payload.Category, payload.Status)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	broadcastBoardUpdate()

	if _, err := w.Write([]byte("OK")); err != nil {
		log.Printf("Error writing response: %v", err)
	}
}

// ---------------------------------------------------------------------------
// Category handlers
// ---------------------------------------------------------------------------

func createCategoryHandler(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/category" || r.Method != http.MethodPost {
		http.NotFound(w, r)
		return
	}

	name := strings.TrimSpace(r.FormValue("name"))
	if name == "" {
		http.Error(w, "Name required", http.StatusBadRequest)
		return
	}

	base := slugify(name)
	if base == "" {
		http.Error(w, "Invalid name", http.StatusBadRequest)
		return
	}

	slug, err := uniqueSlug(base)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	var maxOrder int
	if err := db.QueryRow(`SELECT COALESCE(MAX(row_order), 0) FROM categories`).Scan(&maxOrder); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	_, err = db.Exec(`INSERT INTO categories (name, slug, row_order, locked) VALUES ($1, $2, $3, false)`,
		name, slug, maxOrder+1)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	if r.Header.Get("HX-Request") != "" {
		boardHandler(w, r)
		return
	}
	http.Redirect(w, r, "/", http.StatusSeeOther)
}

func categoryRouter(w http.ResponseWriter, r *http.Request) {
	// /category/order  OR  /category/{slug}/{action}
	parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")

	if len(parts) == 2 && parts[1] == "order" {
		reorderCategoriesHandler(w, r)
		return
	}

	if len(parts) < 3 {
		http.NotFound(w, r)
		return
	}

	slug := parts[1]
	action := parts[2]

	switch action {
	case "rename":
		renameCategoryHandler(w, r, slug)
	case "delete":
		deleteCategoryHandler(w, r, slug)
	default:
		http.NotFound(w, r)
	}
}

func renameCategoryHandler(w http.ResponseWriter, r *http.Request, slug string) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
		return
	}

	name := strings.TrimSpace(r.FormValue("name"))
	if name == "" {
		http.Error(w, "Name required", http.StatusBadRequest)
		return
	}

	res, err := db.Exec(`UPDATE categories SET name=$1 WHERE slug=$2 AND locked=false`, name, slug)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if n, _ := res.RowsAffected(); n == 0 {
		http.Error(w, "Category not found or locked", http.StatusBadRequest)
		return
	}

	if r.Header.Get("HX-Request") != "" {
		boardHandler(w, r)
		return
	}
	http.Redirect(w, r, "/", http.StatusSeeOther)
}

func deleteCategoryHandler(w http.ResponseWriter, r *http.Request, slug string) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
		return
	}

	// Check locked
	var locked bool
	err := db.QueryRow(`SELECT locked FROM categories WHERE slug=$1`, slug).Scan(&locked)
	if err == sql.ErrNoRows {
		http.Error(w, "Category not found", http.StatusNotFound)
		return
	}
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if locked {
		http.Error(w, "Category is locked", http.StatusBadRequest)
		return
	}

	// Count cards
	var count int
	if err := db.QueryRow(`SELECT COUNT(*) FROM cards WHERE category=$1`, slug).Scan(&count); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	moveTo := strings.TrimSpace(r.FormValue("move_to"))

	if count > 0 {
		if moveTo == "" {
			// Return 409 with card count so frontend can prompt
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusConflict)
			_ = json.NewEncoder(w).Encode(map[string]int{"count": count})
			return
		}
		if !isValidCategory(moveTo) {
			http.Error(w, "Invalid move_to category", http.StatusBadRequest)
			return
		}
		if _, err := db.Exec(`UPDATE cards SET category=$1 WHERE category=$2`, moveTo, slug); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
	}

	if _, err := db.Exec(`DELETE FROM categories WHERE slug=$1`, slug); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	if r.Header.Get("HX-Request") != "" {
		boardHandler(w, r)
		return
	}
	http.Redirect(w, r, "/", http.StatusSeeOther)
}

func reorderCategoriesHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
		return
	}

	var payload SlugOrderPayload
	if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
		http.Error(w, "Invalid JSON", http.StatusBadRequest)
		return
	}

	for i, slug := range payload.Order {
		if _, err := db.Exec(`UPDATE categories SET row_order=$1 WHERE slug=$2`, i+1, slug); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
	}

	if _, err := w.Write([]byte("OK")); err != nil {
		log.Printf("Error writing response: %v", err)
	}
}

// ---------------------------------------------------------------------------
// Status handlers
// ---------------------------------------------------------------------------

func createStatusHandler(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/status" || r.Method != http.MethodPost {
		http.NotFound(w, r)
		return
	}

	name := strings.TrimSpace(r.FormValue("name"))
	if name == "" {
		http.Error(w, "Name required", http.StatusBadRequest)
		return
	}

	base := slugify(name)
	if base == "" {
		http.Error(w, "Invalid name", http.StatusBadRequest)
		return
	}

	slug, err := uniqueSlug(base)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	var maxOrder int
	if err := db.QueryRow(`SELECT COALESCE(MAX(col_order), 0) FROM statuses`).Scan(&maxOrder); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	// Insert before "done" — place at maxOrder (done is always last)
	_, err = db.Exec(`INSERT INTO statuses (name, slug, col_order, locked) VALUES ($1, $2, $3, false)`,
		name, slug, maxOrder)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	if r.Header.Get("HX-Request") != "" {
		boardHandler(w, r)
		return
	}
	http.Redirect(w, r, "/", http.StatusSeeOther)
}

func statusRouter(w http.ResponseWriter, r *http.Request) {
	// /status/order  OR  /status/{slug}/{action}
	parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")

	if len(parts) == 2 && parts[1] == "order" {
		reorderStatusesHandler(w, r)
		return
	}

	if len(parts) < 3 {
		http.NotFound(w, r)
		return
	}

	slug := parts[1]
	action := parts[2]

	switch action {
	case "rename":
		renameStatusHandler(w, r, slug)
	case "delete":
		deleteStatusHandler(w, r, slug)
	default:
		http.NotFound(w, r)
	}
}

func renameStatusHandler(w http.ResponseWriter, r *http.Request, slug string) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
		return
	}

	name := strings.TrimSpace(r.FormValue("name"))
	if name == "" {
		http.Error(w, "Name required", http.StatusBadRequest)
		return
	}

	res, err := db.Exec(`UPDATE statuses SET name=$1 WHERE slug=$2 AND locked=false`, name, slug)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if n, _ := res.RowsAffected(); n == 0 {
		http.Error(w, "Status not found or locked", http.StatusBadRequest)
		return
	}

	if r.Header.Get("HX-Request") != "" {
		boardHandler(w, r)
		return
	}
	http.Redirect(w, r, "/", http.StatusSeeOther)
}

func deleteStatusHandler(w http.ResponseWriter, r *http.Request, slug string) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
		return
	}

	var locked bool
	err := db.QueryRow(`SELECT locked FROM statuses WHERE slug=$1`, slug).Scan(&locked)
	if err == sql.ErrNoRows {
		http.Error(w, "Status not found", http.StatusNotFound)
		return
	}
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if locked {
		http.Error(w, "Status is locked", http.StatusBadRequest)
		return
	}

	var count int
	if err := db.QueryRow(`SELECT COUNT(*) FROM cards WHERE status=$1`, slug).Scan(&count); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	moveTo := strings.TrimSpace(r.FormValue("move_to"))

	if count > 0 {
		if moveTo == "" {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusConflict)
			_ = json.NewEncoder(w).Encode(map[string]int{"count": count})
			return
		}
		if !isValidStatus(moveTo) {
			http.Error(w, "Invalid move_to status", http.StatusBadRequest)
			return
		}
		if _, err := db.Exec(`UPDATE cards SET status=$1 WHERE status=$2`, moveTo, slug); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
	}

	if _, err := db.Exec(`DELETE FROM statuses WHERE slug=$1`, slug); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	if r.Header.Get("HX-Request") != "" {
		boardHandler(w, r)
		return
	}
	http.Redirect(w, r, "/", http.StatusSeeOther)
}

func reorderStatusesHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
		return
	}

	var payload SlugOrderPayload
	if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
		http.Error(w, "Invalid JSON", http.StatusBadRequest)
		return
	}

	for i, slug := range payload.Order {
		if _, err := db.Exec(`UPDATE statuses SET col_order=$1 WHERE slug=$2`, i+1, slug); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
	}

	if _, err := w.Write([]byte("OK")); err != nil {
		log.Printf("Error writing response: %v", err)
	}
}

// ---------------------------------------------------------------------------
// JSON API endpoints (for MCP / external integrations)
// ---------------------------------------------------------------------------

func sseHandler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")

	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "Streaming unsupported", http.StatusInternalServerError)
		return
	}

	ch := make(chan string, 1)
	sseMu.Lock()
	sseClients[ch] = struct{}{}
	sseMu.Unlock()

	defer func() {
		sseMu.Lock()
		delete(sseClients, ch)
		sseMu.Unlock()
	}()

	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-r.Context().Done():
			return
		case msg := <-ch:
			_, _ = fmt.Fprintf(w, "event: %s\ndata: {}\n\n", msg)
			flusher.Flush()
		case <-ticker.C:
			_, _ = fmt.Fprintf(w, ": keepalive\n\n")
			flusher.Flush()
		}
	}
}

// ---------------------------------------------------------------------------

func rotateApiKeyHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
		return
	}
	session, ok := r.Context().Value(contextKeyUser).(*SessionData)
	if !ok || session == nil {
		http.Error(w, "Unauthorized", http.StatusUnauthorized)
		return
	}
	newKey := generateApiKey()
	if _, err := db.Exec(`UPDATE users SET api_key=$1 WHERE id=$2`, newKey, session.UserID); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(map[string]string{"key": newKey}); err != nil {
		log.Printf("Error encoding JSON response: %v", err)
	}
}

func apiCardsHandler(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		// fall through to list below
	case http.MethodPost:
		apiCreateCardHandler(w, r)
		return
	default:
		http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
		return
	}

	rows, err := db.Query(`SELECT id, title, description, subtasks, status, category, card_order, created_at, updated_at, due_on FROM cards ORDER BY category, status, card_order`)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	defer func() { _ = rows.Close() }()

	cards := []Card{}
	for rows.Next() {
		var c Card
		if err := rows.Scan(&c.ID, &c.Title, &c.Description, &c.Subtasks, &c.Status, &c.Category, &c.CardOrder, &c.CreatedAt, &c.UpdatedAt, &c.DueOn); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		cards = append(cards, c)
	}

	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(cards); err != nil {
		log.Printf("Error encoding JSON response: %v", err)
	}
}

func apiCategoriesHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
		return
	}

	rows, err := db.Query(`SELECT id, name, slug, row_order, locked FROM categories ORDER BY row_order`)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	defer func() { _ = rows.Close() }()

	cats := []Category{}
	for rows.Next() {
		var c Category
		if err := rows.Scan(&c.ID, &c.Name, &c.Slug, &c.RowOrder, &c.Locked); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		cats = append(cats, c)
	}

	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(cats); err != nil {
		log.Printf("Error encoding JSON response: %v", err)
	}
}

func apiStatusesHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
		return
	}

	rows, err := db.Query(`SELECT id, name, slug, col_order, locked FROM statuses ORDER BY col_order`)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	defer func() { _ = rows.Close() }()

	statuses := []Status{}
	for rows.Next() {
		var s Status
		if err := rows.Scan(&s.ID, &s.Name, &s.Slug, &s.ColOrder, &s.Locked); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		statuses = append(statuses, s)
	}

	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(statuses); err != nil {
		log.Printf("Error encoding JSON response: %v", err)
	}
}

// ---------------------------------------------------------------------------
// JSON write endpoints for cards (POST/PATCH/DELETE under /api/cards)
// ---------------------------------------------------------------------------

type cardPayload struct {
	Title       *string `json:"title"`
	Description *string `json:"description"`
	Subtasks    *string `json:"subtasks"`
	Status      *string `json:"status"`
	Category    *string `json:"category"`
	CardOrder   *int    `json:"card_order"`
	DueOn       *string `json:"due_on"` // "YYYY-MM-DD"; empty string clears the due date
}

func writeJSON(w http.ResponseWriter, status int, v interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(v); err != nil {
		log.Printf("Error encoding JSON response: %v", err)
	}
}

func writeJSONError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}

func strVal(p *string) string {
	if p == nil {
		return ""
	}
	return *p
}

func parseDueOn(p *string) (sql.NullTime, error) {
	if p == nil || *p == "" {
		return sql.NullTime{}, nil
	}
	t, err := time.Parse("2006-01-02", *p)
	if err != nil {
		return sql.NullTime{}, fmt.Errorf("invalid due_on (expected YYYY-MM-DD): %s", *p)
	}
	return sql.NullTime{Time: t, Valid: true}, nil
}

func apiCreateCardHandler(w http.ResponseWriter, r *http.Request) {
	var p cardPayload
	if err := json.NewDecoder(r.Body).Decode(&p); err != nil {
		writeJSONError(w, http.StatusBadRequest, "Invalid JSON body: "+err.Error())
		return
	}

	title := strVal(p.Title)
	description := strVal(p.Description)
	subtasks := strVal(p.Subtasks)

	status := strVal(p.Status)
	if status == "" {
		status = "todo"
	} else if !isValidStatus(status) {
		writeJSONError(w, http.StatusBadRequest, "Invalid status: "+status)
		return
	}

	category := strVal(p.Category)
	if category == "" {
		category = "work"
	} else if !isValidCategory(category) {
		writeJSONError(w, http.StatusBadRequest, "Invalid category: "+category)
		return
	}

	if strings.TrimSpace(title) == "" && strings.TrimSpace(description) == "" && strings.TrimSpace(subtasks) == "" {
		writeJSONError(w, http.StatusBadRequest, "Empty card not allowed")
		return
	}

	dueOn, err := parseDueOn(p.DueOn)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}

	var maxOrder int
	if err := db.QueryRow(
		`SELECT COALESCE(MAX(card_order), 0) FROM cards WHERE category=$1 AND status=$2`,
		category, status,
	).Scan(&maxOrder); err != nil {
		writeJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	maxOrder++

	var newID int
	if err := db.QueryRow(
		`INSERT INTO cards (title, description, subtasks, status, category, card_order, due_on) VALUES ($1, $2, $3, $4, $5, $6, $7) RETURNING id`,
		title, description, subtasks, status, category, maxOrder, dueOn,
	).Scan(&newID); err != nil {
		writeJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}

	card, err := getCardByID(newID)
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}

	broadcastBoardUpdate()
	writeJSON(w, http.StatusCreated, card)
}

func apiCardRouter(w http.ResponseWriter, r *http.Request) {
	idStr := strings.TrimPrefix(r.URL.Path, "/api/cards/")
	id, err := strconv.Atoi(idStr)
	if err != nil {
		writeJSONError(w, http.StatusNotFound, "Invalid card id")
		return
	}

	switch r.Method {
	case http.MethodPatch:
		apiUpdateCardHandler(w, r, id)
	case http.MethodDelete:
		apiDeleteCardHandler(w, r, id)
	default:
		writeJSONError(w, http.StatusMethodNotAllowed, "Method Not Allowed")
	}
}

func apiUpdateCardHandler(w http.ResponseWriter, r *http.Request, id int) {
	card, err := getCardByID(id)
	if err != nil {
		if err == sql.ErrNoRows {
			writeJSONError(w, http.StatusNotFound, "Card not found")
		} else {
			writeJSONError(w, http.StatusInternalServerError, err.Error())
		}
		return
	}

	var p cardPayload
	if err := json.NewDecoder(r.Body).Decode(&p); err != nil {
		writeJSONError(w, http.StatusBadRequest, "Invalid JSON body: "+err.Error())
		return
	}

	if p.Title != nil {
		card.Title = *p.Title
	}
	if p.Description != nil {
		card.Description = *p.Description
	}
	if p.Subtasks != nil {
		card.Subtasks = *p.Subtasks
	}

	moved := false
	if p.Status != nil && *p.Status != card.Status {
		if !isValidStatus(*p.Status) {
			writeJSONError(w, http.StatusBadRequest, "Invalid status: "+*p.Status)
			return
		}
		card.Status = *p.Status
		moved = true
	}
	if p.Category != nil && *p.Category != card.Category {
		if !isValidCategory(*p.Category) {
			writeJSONError(w, http.StatusBadRequest, "Invalid category: "+*p.Category)
			return
		}
		card.Category = *p.Category
		moved = true
	}
	if p.CardOrder != nil {
		card.CardOrder = *p.CardOrder
		moved = true
	} else if moved {
		// No explicit position given — place at the end of the destination column
		var maxOrder int
		if err := db.QueryRow(
			`SELECT COALESCE(MAX(card_order), 0) FROM cards WHERE category=$1 AND status=$2`,
			card.Category, card.Status,
		).Scan(&maxOrder); err != nil {
			writeJSONError(w, http.StatusInternalServerError, err.Error())
			return
		}
		card.CardOrder = maxOrder + 1
	}

	if p.DueOn != nil {
		dueOn, err := parseDueOn(p.DueOn)
		if err != nil {
			writeJSONError(w, http.StatusBadRequest, err.Error())
			return
		}
		card.DueOn = dueOn
	}

	if _, err := db.Exec(
		`UPDATE cards SET title=$1, description=$2, subtasks=$3, status=$4, category=$5, card_order=$6, due_on=$7, updated_at=NOW() WHERE id=$8`,
		card.Title, card.Description, card.Subtasks, card.Status, card.Category, card.CardOrder, card.DueOn, id,
	); err != nil {
		writeJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}

	if moved {
		// Renormalize the destination column, same as moveCardHandler
		if _, err := db.Exec(`
			WITH OrderedCards AS (
				SELECT id, ROW_NUMBER() OVER (ORDER BY card_order, id) AS new_order
				FROM cards
				WHERE category = $1 AND status = $2
			)
			UPDATE cards SET card_order = OrderedCards.new_order
			FROM OrderedCards WHERE cards.id = OrderedCards.id
		`, card.Category, card.Status); err != nil {
			writeJSONError(w, http.StatusInternalServerError, err.Error())
			return
		}
	}

	updated, err := getCardByID(id)
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}

	broadcastBoardUpdate()
	writeJSON(w, http.StatusOK, updated)
}

func apiDeleteCardHandler(w http.ResponseWriter, r *http.Request, id int) {
	res, err := db.Exec(`DELETE FROM cards WHERE id=$1`, id)
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if n, raErr := res.RowsAffected(); raErr == nil && n == 0 {
		writeJSONError(w, http.StatusNotFound, "Card not found")
		return
	}

	broadcastBoardUpdate()
	writeJSON(w, http.StatusOK, map[string]string{"status": "deleted"})
}

// ---------------------------------------------------------------------------
// Settings handler
// ---------------------------------------------------------------------------

func settingsHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
		return
	}
	if err := r.ParseForm(); err != nil {
		http.Error(w, "Bad Request", http.StatusBadRequest)
		return
	}
	if val := r.FormValue("helpdesk_refresh_interval"); val != "" {
		n, err := strconv.Atoi(val)
		if err != nil || n < 15 || n > 900 {
			http.Error(w, "Invalid value: must be 15–900", http.StatusBadRequest)
			return
		}
		if err := setSettingInt("helpdesk_refresh_interval", n); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
	}
	if val := r.FormValue("unassigned_refresh_interval"); val != "" {
		n, err := strconv.Atoi(val)
		if err != nil || n < 15 || n > 900 {
			http.Error(w, "Invalid value: must be 15–900", http.StatusBadRequest)
			return
		}
		if err := setSettingInt("unassigned_refresh_interval", n); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
	}
	w.WriteHeader(http.StatusOK)
}

// ---------------------------------------------------------------------------
// Freshservice / Helpdesk handlers
// ---------------------------------------------------------------------------

const (
	helpdeskAgentID                   = 33000703321
	freshserviceWorkInProgressStatus  = 9
	freshservicePendingApprovalStatus = 10
)

// The first status in each column is the status written when a ticket is dropped there.
var helpdeskColumns = []struct {
	Name      string
	StatusIDs []int
}{
	{"Open", []int{2, freshserviceWorkInProgressStatus, 3}},
	{"Pending Approval", []int{freshservicePendingApprovalStatus}},
	{"Pending Customer", []int{6}},
	{"Pending Vendor", []int{7}},
	{"On Hold", []int{8}},
}

func helpdeskCutoff() time.Time {
	return time.Now().UTC().AddDate(0, -6, 0).Truncate(24 * time.Hour)
}

func fetchFreshserviceTickets() ([]FreshserviceTicket, error) {
	if fsAPIKey == "" || fsDomain == "" {
		return nil, fmt.Errorf("freshservice not configured")
	}

	var statusFilters []string
	for _, column := range helpdeskColumns {
		for _, statusID := range column.StatusIDs {
			statusFilters = append(statusFilters, "status:"+strconv.Itoa(statusID))
		}
	}

	query := fmt.Sprintf(
		`(%s) AND agent_id:%d AND created_at:>'%s'`,
		strings.Join(statusFilters, " OR "),
		helpdeskAgentID,
		helpdeskCutoff().Format("2006-01-02"),
	)

	params := url.Values{}
	params.Set("query", `"`+query+`"`)
	params.Set("per_page", "100")
	apiURL := fmt.Sprintf("https://%s/api/v2/tickets/filter?%s", fsDomain, params.Encode())

	req, err := http.NewRequest("GET", apiURL, nil)
	if err != nil {
		return nil, err
	}
	req.SetBasicAuth(fsAPIKey, "X")
	req.Header.Set("Content-Type", "application/json")

	client := &http.Client{Timeout: 10 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("freshservice API returned %d", resp.StatusCode)
	}

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}

	var fsResp FreshserviceResponse
	if err := json.Unmarshal(body, &fsResp); err != nil {
		return nil, err
	}

	return fsResp.Tickets, nil
}

func helpdeskFragmentHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
		return
	}

	tickets, err := fetchFreshserviceTickets()
	if err != nil {
		log.Printf("Freshservice fetch error: %v", err)
		tickets = []FreshserviceTicket{}
	}

	cols := make([]HelpdeskColumn, len(helpdeskColumns))
	for i, column := range helpdeskColumns {
		cols[i] = HelpdeskColumn{Name: column.Name, DropStatus: column.StatusIDs[0]}
		for _, ticket := range tickets {
			if slices.Contains(column.StatusIDs, ticket.Status) {
				cols[i].Tickets = append(cols[i].Tickets, ticket)
			}
		}
	}

	canMove := canMoveHelpdeskTickets(r)
	data := struct {
		Columns     []HelpdeskColumn
		Domain      string
		CanMove     bool
		NeedsSignIn bool
	}{
		Columns:     cols,
		Domain:      fsDomain,
		CanMove:     canMove,
		NeedsSignIn: !canMove && fsAPIKey != "" && fsDomain != "",
	}

	if err := tmpl.ExecuteTemplate(w, "helpdesk_row.html", data); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
	}
}

func fetchUnassignedTickets() ([]FreshserviceTicket, error) {
	if fsAPIKey == "" || fsDomain == "" {
		return nil, fmt.Errorf("freshservice not configured")
	}

	sixMonthsAgo := time.Now().AddDate(0, -6, 0).Format("2006-01-02")
	query := fmt.Sprintf(
		`(status:2 OR status:3 OR status:6 OR status:7) AND (group_id:33000158516 OR group_id:33000158515) AND agent_id:null AND created_at:>'%s'`,
		sixMonthsAgo,
	)

	params := url.Values{}
	params.Set("query", `"`+query+`"`)
	params.Set("per_page", "100")
	apiURL := fmt.Sprintf("https://%s/api/v2/tickets/filter?%s", fsDomain, params.Encode())

	req, err := http.NewRequest("GET", apiURL, nil)
	if err != nil {
		return nil, err
	}
	req.SetBasicAuth(fsAPIKey, "X")
	req.Header.Set("Content-Type", "application/json")

	client := &http.Client{Timeout: 10 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("freshservice API returned %d", resp.StatusCode)
	}

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}

	var fsResp FreshserviceResponse
	if err := json.Unmarshal(body, &fsResp); err != nil {
		return nil, err
	}

	return fsResp.Tickets, nil
}

func unassignedFragmentHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
		return
	}

	cards := getUnassignedCards()

	data := struct {
		Cards  []UnassignedCard
		Domain string
	}{
		Cards:  cards,
		Domain: fsDomain,
	}

	if err := tmpl.ExecuteTemplate(w, "unassigned_row.html", data); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
	}
}

// ---------------------------------------------------------------------------
// Unassigned view: shared cache + Freshservice rate-limit handling
//
// Freshservice limits API calls per minute for the whole account. Building the
// Unassigned view takes 2 ticket searches plus one tasks call per open ticket,
// so every browser doing that on its own quickly gets HTTP 429. Instead, one
// refresh is shared by all browsers and reused for unassignedCacheTTL.
// ---------------------------------------------------------------------------

const (
	unassignedCacheTTL = 60 * time.Second
	maxRetryWait       = 15 * time.Second // longest Retry-After we are willing to sit out
	defaultRetryWait   = 2 * time.Second  // used when a 429 carries no Retry-After
)

// errPassStopped marks tickets skipped because Freshservice kept returning 429.
var errPassStopped = errors.New("skipped: freshservice rate limit hit earlier in this refresh")

// rateLimitError is returned by fetchTicketTasks on HTTP 429.
type rateLimitError struct {
	RetryAfter time.Duration
}

func (e *rateLimitError) Error() string {
	return "freshservice tasks API returned 429"
}

// fsRateInfo holds the rate-limit counters Freshservice reports in response headers.
type fsRateInfo struct {
	Total     int
	Remaining int
	Seen      bool
}

func parseRateInfo(h http.Header) fsRateInfo {
	total, errT := strconv.Atoi(strings.TrimSpace(h.Get("X-RateLimit-Total")))
	remaining, errR := strconv.Atoi(strings.TrimSpace(h.Get("X-RateLimit-Remaining")))
	if errT != nil || errR != nil {
		return fsRateInfo{}
	}
	return fsRateInfo{Total: total, Remaining: remaining, Seen: true}
}

// parseRetryAfter reads a Retry-After header given in whole seconds; 0 if absent or unreadable.
func parseRetryAfter(v string) time.Duration {
	secs, err := strconv.Atoi(strings.TrimSpace(v))
	if err != nil || secs < 0 {
		return 0
	}
	return time.Duration(secs) * time.Second
}

var unassignedState struct {
	mu        sync.Mutex
	cards     []UnassignedCard
	tasks     map[int][]TicketTask // last-known tasks per ticket, used when a call fails
	fetchedAt time.Time            // when the last refresh ran, even if it failed
	haveGood  bool                 // a refresh has fully succeeded at least once
}

// getUnassignedCards returns the Unassigned view cards. Concurrent callers wait
// on the lock, so only one refresh runs at a time and the rest reuse its result.
func getUnassignedCards() []UnassignedCard {
	unassignedState.mu.Lock()
	defer unassignedState.mu.Unlock()

	if !unassignedState.fetchedAt.IsZero() && time.Since(unassignedState.fetchedAt) < unassignedCacheTTL {
		return unassignedState.cards
	}

	cards, tasks, complete := buildUnassignedCards(unassignedState.tasks)
	// Stamp even after a failure so a struggling Freshservice is retried at most once per TTL.
	unassignedState.fetchedAt = time.Now()
	if !complete && unassignedState.haveGood {
		// A ticket search failed: keep showing the last good list.
		return unassignedState.cards
	}
	unassignedState.cards = cards
	unassignedState.tasks = tasks
	unassignedState.haveGood = complete
	return cards
}

// buildUnassignedCards queries Freshservice. prev holds last-known tasks per ticket; a
// ticket whose tasks cannot be fetched keeps showing those. complete is false when
// either ticket search failed.
func buildUnassignedCards(prev map[int][]TicketTask) (cards []UnassignedCard, next map[int][]TicketTask, complete bool) {
	complete = true

	// Unassigned tickets
	tickets, err := fetchUnassignedTickets()
	if err != nil {
		log.Printf("Unassigned tickets fetch error: %v", err)
		complete = false
	}
	for _, t := range tickets {
		cards = append(cards, UnassignedCard{
			TicketID: t.ID,
			Subject:  t.Subject,
			GroupID:  t.GroupID,
			DueBy:    t.DueBy,
			IsTask:   false,
		})
	}

	// Unassigned tasks from open tickets created in the last month
	taskTickets, err := fetchRecentOpenTickets()
	if err != nil {
		log.Printf("Task tickets fetch error: %v", err)
		complete = false
	}

	pass := &taskPass{}
	results := make([][]TicketTask, len(taskTickets))
	have := make([]bool, len(taskTickets))
	var wg sync.WaitGroup
	sem := make(chan struct{}, 3)
	for i, tt := range taskTickets {
		wg.Add(1)
		go func(i, ticketID int) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			tasks, err := pass.fetch(ticketID)
			if err == nil {
				results[i], have[i] = tasks, true
				return
			}
			old, carried := prev[ticketID]
			if carried {
				results[i], have[i] = old, true
			}
			pass.recordFailure(err, carried)
		}(i, tt.ID)
	}
	wg.Wait()

	next = make(map[int][]TicketTask, len(taskTickets))
	for i, tt := range taskTickets {
		if !have[i] {
			continue
		}
		next[tt.ID] = results[i]
		for _, task := range results[i] {
			if task.Deleted {
				continue
			}
			if (task.Status == 1 || task.Status == 2) &&
				(task.GroupID == 33000158516 || task.GroupID == 33000158515) {
				cards = append(cards, UnassignedCard{
					TicketID: tt.ID,
					Subject:  tt.Subject,
					GroupID:  task.GroupID,
					DueBy:    task.DueDate,
					IsTask:   true,
				})
			}
		}
	}

	if len(taskTickets) > 0 {
		pass.logSummary(len(taskTickets))
	}
	return cards, next, complete
}

// taskPass coordinates the per-ticket task calls of one refresh: it pauses every worker
// when Freshservice returns 429, retries each call at most once, gives up on the rest of
// the refresh if that retry is also rate-limited, and tallies one summary for the log.
type taskPass struct {
	mu       sync.Mutex
	until    time.Time // no calls before this time (set by a 429)
	stopped  bool      // stop calling Freshservice for the rest of this refresh
	calls    int
	rateHits int
	failed   int
	carried  int
	firstErr error
	rate     fsRateInfo // lowest "remaining" seen
}

func (p *taskPass) waitTurn() bool {
	p.mu.Lock()
	wait := time.Until(p.until)
	p.mu.Unlock()
	if wait > 0 {
		time.Sleep(wait)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return !p.stopped
}

func (p *taskPass) fetch(ticketID int) ([]TicketTask, error) {
	for attempt := 1; ; attempt++ {
		if !p.waitTurn() {
			return nil, errPassStopped
		}
		tasks, rate, err := fetchTicketTasks(ticketID)

		p.mu.Lock()
		p.calls++
		if rate.Seen && (!p.rate.Seen || rate.Remaining < p.rate.Remaining) {
			p.rate = rate
		}
		p.mu.Unlock()

		var rl *rateLimitError
		if !errors.As(err, &rl) {
			return tasks, err
		}

		wait := rl.RetryAfter
		if wait <= 0 {
			wait = defaultRetryWait
		}
		p.mu.Lock()
		p.rateHits++
		if attempt >= 2 || wait > maxRetryWait {
			p.stopped = true
		} else if t := time.Now().Add(wait); t.After(p.until) {
			p.until = t
		}
		stopped := p.stopped
		p.mu.Unlock()
		if stopped {
			return nil, err
		}
	}
}

func (p *taskPass) recordFailure(err error, carried bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.failed++
	if carried {
		p.carried++
	}
	if p.firstErr == nil && !errors.Is(err, errPassStopped) {
		p.firstErr = err
	}
}

func (p *taskPass) logSummary(tickets int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	rate := "rate-limit headers not seen"
	if p.rate.Seen {
		rate = fmt.Sprintf("lowest rate-limit remaining %d of %d", p.rate.Remaining, p.rate.Total)
	}
	msg := fmt.Sprintf("Unassigned refresh: %d tickets, %d task calls, %d failed (%d kept last-known), %d rate-limited (429), %s",
		tickets, p.calls, p.failed, p.carried, p.rateHits, rate)
	if p.stopped {
		msg += "; stopped early after repeated 429"
	}
	if p.firstErr != nil {
		msg += fmt.Sprintf("; first error: %v", p.firstErr)
	}
	log.Print(msg)
}

func fetchRecentOpenTickets() ([]FreshserviceTicket, error) {
	if fsAPIKey == "" || fsDomain == "" {
		return nil, fmt.Errorf("freshservice not configured")
	}

	oneMonthAgo := time.Now().AddDate(0, -1, 0).Format("2006-01-02")
	query := fmt.Sprintf(`(status:2 OR status:3 OR status:6 OR status:7) AND created_at:>'%s'`, oneMonthAgo)

	params := url.Values{}
	params.Set("query", `"`+query+`"`)
	params.Set("per_page", "100")
	apiURL := fmt.Sprintf("https://%s/api/v2/tickets/filter?%s", fsDomain, params.Encode())

	req, err := http.NewRequest("GET", apiURL, nil)
	if err != nil {
		return nil, err
	}
	req.SetBasicAuth(fsAPIKey, "X")
	req.Header.Set("Content-Type", "application/json")

	client := &http.Client{Timeout: 10 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("freshservice API returned %d", resp.StatusCode)
	}

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}

	var fsResp FreshserviceResponse
	if err := json.Unmarshal(body, &fsResp); err != nil {
		return nil, err
	}

	return fsResp.Tickets, nil
}

func fetchTicketTasks(ticketID int) ([]TicketTask, fsRateInfo, error) {
	if fsAPIKey == "" || fsDomain == "" {
		return nil, fsRateInfo{}, fmt.Errorf("freshservice not configured")
	}

	apiURL := fmt.Sprintf("https://%s/api/v2/tickets/%d/tasks", fsDomain, ticketID)
	req, err := http.NewRequest("GET", apiURL, nil)
	if err != nil {
		return nil, fsRateInfo{}, err
	}
	req.SetBasicAuth(fsAPIKey, "X")
	req.Header.Set("Content-Type", "application/json")

	client := &http.Client{Timeout: 10 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return nil, fsRateInfo{}, err
	}
	defer func() { _ = resp.Body.Close() }()

	rate := parseRateInfo(resp.Header)

	if resp.StatusCode == http.StatusTooManyRequests {
		return nil, rate, &rateLimitError{RetryAfter: parseRetryAfter(resp.Header.Get("Retry-After"))}
	}
	if resp.StatusCode != http.StatusOK {
		return nil, rate, fmt.Errorf("freshservice tasks API returned %d", resp.StatusCode)
	}

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, rate, err
	}

	var tr TicketTasksResponse
	if err := json.Unmarshal(body, &tr); err != nil {
		return nil, rate, err
	}

	return tr.Tasks, rate, nil
}

// ---------------------------------------------------------------------------
// Auth helpers
// ---------------------------------------------------------------------------

func generatePassword(n int) string {
	const chars = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		log.Fatalf("Failed to generate random password: %v", err)
	}
	for i := range b {
		b[i] = chars[int(b[i])%len(chars)]
	}
	return string(b)
}

func seedAdminUser() {
	var count int
	if err := db.QueryRow(`SELECT COUNT(*) FROM users`).Scan(&count); err != nil {
		log.Printf("Auth: could not count users: %v", err)
		return
	}
	if count > 0 {
		return
	}

	username := getEnv("ADMIN_USER", "admin")
	password := getEnv("ADMIN_PASS", "")
	if password == "" {
		password = generatePassword(8)
		log.Printf("AUTH SETUP: No ADMIN_PASS set and no users exist. Created user '%s' with password: %s", username, password)
	}

	hash, err := bcrypt.GenerateFromPassword([]byte(password), bcrypt.DefaultCost)
	if err != nil {
		log.Fatalf("Auth: failed to hash admin password: %v", err)
	}

	if _, err := db.Exec(`INSERT INTO users (username, password_hash) VALUES ($1, $2)`, username, string(hash)); err != nil {
		log.Printf("Auth: failed to seed admin user: %v", err)
	} else {
		log.Printf("Auth: seeded admin user '%s'", username)
	}
}

func signSession(payload string) string {
	mac := hmac.New(sha256.New, sessionSecret)
	mac.Write([]byte(payload))
	return base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
}

func createSessionCookie(userID int, username string, passwordAuthenticated bool) (*http.Cookie, error) {
	data := SessionData{
		UserID:                userID,
		Username:              username,
		Expires:               time.Now().Add(24 * time.Hour).Unix(),
		PasswordAuthenticated: passwordAuthenticated,
	}
	jsonBytes, err := json.Marshal(data)
	if err != nil {
		return nil, err
	}
	payload := base64.RawURLEncoding.EncodeToString(jsonBytes)
	sig := signSession(payload)
	value := payload + "." + sig

	return &http.Cookie{
		Name:     "kanban_session",
		Value:    value,
		Path:     "/",
		HttpOnly: true,
		SameSite: http.SameSiteLaxMode,
		MaxAge:   86400,
	}, nil
}

func validateSessionCookie(r *http.Request) *SessionData {
	cookie, err := r.Cookie("kanban_session")
	if err != nil {
		return nil
	}
	parts := strings.SplitN(cookie.Value, ".", 2)
	if len(parts) != 2 {
		return nil
	}
	payload, sig := parts[0], parts[1]
	if sig != signSession(payload) {
		return nil
	}
	jsonBytes, err := base64.RawURLEncoding.DecodeString(payload)
	if err != nil {
		return nil
	}
	var data SessionData
	if err := json.Unmarshal(jsonBytes, &data); err != nil {
		return nil
	}
	if time.Now().Unix() > data.Expires {
		return nil
	}
	return &data
}

func authMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Public paths
		if r.URL.Path == "/login" || r.URL.Path == "/logout" || r.URL.Path == "/favicon.ico" {
			next.ServeHTTP(w, r)
			return
		}
		// API key bypass
		if key := r.Header.Get("X-API-Key"); key != "" {
			var userID int
			var username string
			if err := db.QueryRow(`SELECT id, username FROM users WHERE api_key=$1`, key).Scan(&userID, &username); err == nil {
				ctx := context.WithValue(r.Context(), contextKeyUser, &SessionData{
					UserID:   userID,
					Username: username,
					Expires:  time.Now().Add(24 * time.Hour).Unix(),
				})
				next.ServeHTTP(w, r.WithContext(ctx))
				return
			}
			http.Error(w, "Unauthorized", http.StatusUnauthorized)
			return
		}
		session := validateSessionCookie(r)
		if session == nil {
			http.Redirect(w, r, "/login", http.StatusSeeOther)
			return
		}
		ctx := context.WithValue(r.Context(), contextKeyUser, session)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

func loginHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodGet {
		// Already logged in? Redirect home.
		if validateSessionCookie(r) != nil {
			http.Redirect(w, r, "/", http.StatusSeeOther)
			return
		}
		if err := tmpl.ExecuteTemplate(w, "login.html", nil); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
		}
		return
	}

	if r.Method != http.MethodPost {
		http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
		return
	}

	username := strings.TrimSpace(r.FormValue("username"))
	password := r.FormValue("password")

	var user User
	err := db.QueryRow(`SELECT id, username, password_hash FROM users WHERE username=$1`, username).
		Scan(&user.ID, &user.Username, &user.PasswordHash)
	if err != nil {
		if err := tmpl.ExecuteTemplate(w, "login.html", map[string]string{"Error": "Invalid username or password."}); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
		}
		return
	}

	if err := bcrypt.CompareHashAndPassword([]byte(user.PasswordHash), []byte(password)); err != nil {
		if err := tmpl.ExecuteTemplate(w, "login.html", map[string]string{"Error": "Invalid username or password."}); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
		}
		return
	}

	cookie, err := createSessionCookie(user.ID, user.Username, true)
	if err != nil {
		http.Error(w, "Internal Server Error", http.StatusInternalServerError)
		return
	}
	http.SetCookie(w, cookie)
	http.Redirect(w, r, "/", http.StatusSeeOther)
}

func logoutHandler(w http.ResponseWriter, r *http.Request) {
	http.SetCookie(w, &http.Cookie{
		Name:     "kanban_session",
		Value:    "",
		Path:     "/",
		MaxAge:   -1,
		HttpOnly: true,
	})
	http.Redirect(w, r, "/login", http.StatusSeeOther)
}
