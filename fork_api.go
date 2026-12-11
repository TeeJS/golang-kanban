package main

// The JSON API the fork's MCP server (cmd/kanban-mcp) and other scripts use.
// Its routes, field names and status codes are the ones the fork had before
// upstream's v2; only the storage underneath is new:
//
//	GET    /api/cards        every card on the board, as a JSON array
//	POST   /api/cards        create a card
//	PATCH  /api/cards/{id}   change a card, or move it
//	DELETE /api/cards/{id}   delete a card for good
//	GET    /api/categories   the board's rows
//	GET    /api/statuses     the board's columns
//
// A card names its column by the column's slug ("status") and its row by the
// row's slug ("category"). All of them work on the board "main" unless the
// request says ?board=<slug>.

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// apiCard is a card as the API has always shown it. The field names are the
// Go names because the old fork encoded its struct without JSON tags, and
// clients read them that way.
type apiCard struct {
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

type apiCategory struct {
	ID       int
	Name     string
	Slug     string
	RowOrder int
	Locked   bool
}

type apiStatus struct {
	ID       int
	Name     string
	Slug     string
	ColOrder int
	Locked   bool
}

type cardPayload struct {
	Title       *string `json:"title"`
	Description *string `json:"description"`
	Subtasks    *string `json:"subtasks"`
	Status      *string `json:"status"`
	Category    *string `json:"category"`
	CardOrder   *int    `json:"card_order"`
	DueOn       *string `json:"due_on"` // "YYYY-MM-DD"; empty string clears the due date
}

const apiCardSelect = `
	SELECT c.id, c.title, COALESCE(c.description, ''), COALESCE(c.subtasks, ''), l.slug, COALESCE(g.slug, ''),
		c.card_order, COALESCE(c.created_at, 0), COALESCE(c.updated_at, 0), COALESCE(c.due, '')
	FROM cards c JOIN lanes l ON l.id = c.lane_id LEFT JOIN categories g ON g.id = c.category_id`

func scanAPICard(s scanner) (apiCard, error) {
	var c apiCard
	var created, updated int64
	var due string
	err := s.Scan(&c.ID, &c.Title, &c.Description, &c.Subtasks, &c.Status, &c.Category, &c.CardOrder, &created, &updated, &due)
	c.CreatedAt = time.Unix(created, 0).UTC()
	c.UpdatedAt = time.Unix(updated, 0).UTC()
	if t, perr := time.Parse(dateLayout, due); perr == nil {
		c.DueOn = sql.NullTime{Time: t, Valid: true}
	}
	return c, err
}

func apiCardByID(ctx context.Context, q querier, id int) (apiCard, error) {
	c, err := scanAPICard(q.QueryRowContext(ctx, apiCardSelect+" WHERE c.id = $1", id))
	if errors.Is(err, sql.ErrNoRows) {
		return c, errNotFound
	}
	return c, err
}

// apiCards lists the cards on a board, archived ones left out, in the order
// the API always used: by row, then column, then position.
func (s *store) apiCards(ctx context.Context, boardID int) ([]apiCard, error) {
	rows, err := s.db.QueryContext(ctx, apiCardSelect+`
		WHERE l.board_id = $1 AND c.archived_at IS NULL
		ORDER BY COALESCE(g.slug, ''), l.slug, c.card_order, c.id`, boardID)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	cards := []apiCard{}
	for rows.Next() {
		c, err := scanAPICard(rows)
		if err != nil {
			return nil, err
		}
		cards = append(cards, c)
	}
	return cards, rows.Err()
}

// apiLane finds the column a status slug names; empty means "todo", or the
// first column on a board that has no column with that slug.
func (s *store) apiLane(ctx context.Context, q querier, boardID int, slug string) (Lane, error) {
	if slug != "" {
		l, err := s.laneBySlug(ctx, q, boardID, slug)
		if errors.Is(err, errNotFound) {
			return l, invalid("Invalid status: %s", slug)
		}
		return l, err
	}
	l, err := s.laneBySlug(ctx, q, boardID, "todo")
	if !errors.Is(err, errNotFound) {
		return l, err
	}
	lanes, err := listLanes(ctx, q, boardID)
	if err != nil {
		return l, err
	}
	if len(lanes) == 0 {
		return l, invalid("the board has no columns")
	}
	return lanes[0], nil
}

// apiCategory finds the row a category slug names; empty means "work", or the
// first row on a board without one called that, or no row at all (0) on a
// board without rows.
func (s *store) apiCategory(ctx context.Context, q querier, boardID int, slug string) (int, error) {
	if slug != "" {
		c, err := s.categoryBySlug(ctx, q, boardID, slug)
		if errors.Is(err, errNotFound) {
			return 0, invalid("Invalid category: %s", slug)
		}
		return c.ID, err
	}
	c, err := s.categoryBySlug(ctx, q, boardID, "work")
	if !errors.Is(err, errNotFound) {
		return c.ID, err
	}
	cats, err := listCategories(ctx, q, boardID)
	if err != nil || len(cats) == 0 {
		return 0, err
	}
	return cats[0].ID, nil
}

func parseAPIDue(p *string) (string, error) {
	if p == nil || *p == "" {
		return "", nil
	}
	if _, err := time.Parse(dateLayout, *p); err != nil {
		return "", invalid("invalid due_on (expected YYYY-MM-DD): %s", *p)
	}
	return *p, nil
}

func strVal(p *string) string {
	if p == nil {
		return ""
	}
	return *p
}

func (s *store) apiCreateCard(ctx context.Context, boardID int, p cardPayload) (apiCard, error) {
	c := Card{Title: strVal(p.Title), Description: strVal(p.Description), Subtasks: strVal(p.Subtasks)}
	var out apiCard
	err := s.inTx(ctx, func(tx *sql.Tx) error {
		lane, err := s.apiLane(ctx, tx, boardID, strVal(p.Status))
		if err != nil {
			return err
		}
		c.LaneID = lane.ID
		if c.CategoryID, err = s.apiCategory(ctx, tx, boardID, strVal(p.Category)); err != nil {
			return err
		}
		if strings.TrimSpace(c.Title) == "" && strings.TrimSpace(c.Description) == "" && strings.TrimSpace(c.Subtasks) == "" {
			return invalid("Empty card not allowed")
		}
		if c.Due, err = parseAPIDue(p.DueOn); err != nil {
			return err
		}
		if err := insertCard(ctx, tx, &c); err != nil {
			return err
		}
		out, err = apiCardByID(ctx, tx, c.ID)
		return err
	})
	return out, err
}

// apiUpdateCard changes the fields the payload names and leaves the others.
// A card whose column or row changes goes to the end of where it lands,
// unless card_order says which place it takes there (1 is the top).
func (s *store) apiUpdateCard(ctx context.Context, id int, p cardPayload) (apiCard, error) {
	var out apiCard
	err := s.inTx(ctx, func(tx *sql.Tx) error {
		c, err := getCard(ctx, tx, id, s.forUpdate())
		if err != nil {
			return err
		}
		var boardID int
		if err := tx.QueryRowContext(ctx, "SELECT board_id FROM lanes WHERE id = $1", c.LaneID).Scan(&boardID); err != nil {
			return err
		}
		if p.Title != nil {
			c.Title = *p.Title
		}
		if p.Description != nil {
			c.Description = *p.Description
		}
		if p.Subtasks != nil {
			c.Subtasks = *p.Subtasks
		}
		moved := false
		if p.Status != nil {
			lane, err := s.apiLane(ctx, tx, boardID, *p.Status)
			if err != nil {
				return err
			}
			if lane.ID != c.LaneID {
				c.LaneID, moved = lane.ID, true
			}
		}
		if p.Category != nil && *p.Category != "" {
			cat, err := s.apiCategory(ctx, tx, boardID, *p.Category)
			if err != nil {
				return err
			}
			if cat != c.CategoryID {
				c.CategoryID, moved = cat, true
			}
		}
		if p.DueOn != nil {
			if c.Due, err = parseAPIDue(p.DueOn); err != nil {
				return err
			}
		}
		if moved && p.CardOrder == nil {
			if err := tx.QueryRowContext(ctx, "SELECT COALESCE(MAX(card_order), 0) + 1 FROM cards WHERE lane_id = $1 AND id <> $2", c.LaneID, id).Scan(&c.CardOrder); err != nil {
				return err
			}
		}
		c.UpdatedAt = time.Now().Unix()
		if _, err := tx.ExecContext(ctx, `
			UPDATE cards SET title = $1, description = $2, subtasks = $3, due = $4, lane_id = $5, category_id = $6, card_order = $7, updated_at = $8
			WHERE id = $9`, c.Title, c.Description, c.Subtasks, nullable(c.Due), c.LaneID, nullableInt(c.CategoryID), c.CardOrder, c.UpdatedAt, id); err != nil {
			return err
		}
		if p.CardOrder != nil {
			if err := placeCard(ctx, tx, c, *p.CardOrder); err != nil {
				return err
			}
		}
		out, err = apiCardByID(ctx, tx, id)
		return err
	})
	return out, err
}

// placeCard puts c at position (1 is the top) among the cards that share its
// column and row, and numbers them 1, 2, 3, ... from the top.
func placeCard(ctx context.Context, q querier, c Card, position int) error {
	rows, err := q.QueryContext(ctx, `
		SELECT id FROM cards
		WHERE lane_id = $1 AND COALESCE(category_id, 0) = $2 AND archived_at IS NULL AND id <> $3
		ORDER BY card_order, id`, c.LaneID, c.CategoryID, c.ID)
	if err != nil {
		return err
	}
	var ids []int
	for rows.Next() {
		var id int
		if err := rows.Scan(&id); err != nil {
			_ = rows.Close()
			return err
		}
		ids = append(ids, id)
	}
	if err := rows.Close(); err != nil {
		return err
	}
	at := min(max(position-1, 0), len(ids))
	ids = append(ids[:at], append([]int{c.ID}, ids[at:]...)...)
	for i, id := range ids {
		if _, err := q.ExecContext(ctx, "UPDATE cards SET card_order = $1 WHERE id = $2", i+1, id); err != nil {
			return err
		}
	}
	return nil
}

func (s *store) apiDeleteCard(ctx context.Context, id int) error {
	res, err := s.db.ExecContext(ctx, "DELETE FROM cards WHERE id = $1", id)
	return mustAffect(res, err)
}

// --- Handlers

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(v); err != nil {
		slog.Warn("encoding a JSON response", "err", err)
	}
}

func writeJSONError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}

// apiError answers a store error as JSON: 404, 400 with the reason, or 500.
func apiError(w http.ResponseWriter, r *http.Request, err error, notFound string) {
	switch {
	case errors.Is(err, errNotFound):
		writeJSONError(w, http.StatusNotFound, notFound)
	case errors.Is(err, errInvalid):
		writeJSONError(w, http.StatusBadRequest, strings.TrimPrefix(err.Error(), errInvalid.Error()+": "))
	default:
		slog.Error("request failed", "method", r.Method, "path", r.URL.Path, "err", err)
		writeJSONError(w, http.StatusInternalServerError, "Internal Server Error")
	}
}

// defaultBoard is the board a request means when it names none: "main", the
// one board the fork had, or the oldest board if that one is gone.
func (s *store) defaultBoard(ctx context.Context) (Board, error) {
	b, err := s.boardBySlug(ctx, "main")
	if !errors.Is(err, errNotFound) {
		return b, err
	}
	boards, err := s.listBoards(ctx)
	if err != nil {
		return b, err
	}
	if len(boards) == 0 {
		return b, errNotFound
	}
	return boards[0], nil
}

// apiBoard is the board of an API request: ?board=<slug>, or the default.
func (a *app) apiBoard(w http.ResponseWriter, r *http.Request) (Board, bool) {
	var b Board
	var err error
	if slug := r.URL.Query().Get("board"); slug != "" {
		b, err = a.store.boardBySlug(r.Context(), slug)
	} else {
		b, err = a.store.defaultBoard(r.Context())
	}
	if err != nil {
		apiError(w, r, err, "Board not found")
		return b, false
	}
	return b, true
}

func (a *app) apiListCardsHandler(w http.ResponseWriter, r *http.Request) {
	b, ok := a.apiBoard(w, r)
	if !ok {
		return
	}
	cards, err := a.store.apiCards(r.Context(), b.ID)
	if err != nil {
		apiError(w, r, err, "Board not found")
		return
	}
	writeJSON(w, http.StatusOK, cards)
}

func (a *app) apiCreateCardHandler(w http.ResponseWriter, r *http.Request) {
	var p cardPayload
	if err := json.NewDecoder(r.Body).Decode(&p); err != nil {
		writeJSONError(w, http.StatusBadRequest, "Invalid JSON body: "+err.Error())
		return
	}
	b, ok := a.apiBoard(w, r)
	if !ok {
		return
	}
	card, err := a.store.apiCreateCard(r.Context(), b.ID, p)
	if err != nil {
		apiError(w, r, err, "Board not found")
		return
	}
	writeJSON(w, http.StatusCreated, card)
}

func apiCardID(w http.ResponseWriter, r *http.Request) (int, bool) {
	id, err := strconv.Atoi(r.PathValue("id"))
	if err != nil {
		writeJSONError(w, http.StatusNotFound, "Invalid card id")
		return 0, false
	}
	return id, true
}

func (a *app) apiUpdateCardHandler(w http.ResponseWriter, r *http.Request) {
	id, ok := apiCardID(w, r)
	if !ok {
		return
	}
	var p cardPayload
	if err := json.NewDecoder(r.Body).Decode(&p); err != nil {
		writeJSONError(w, http.StatusBadRequest, "Invalid JSON body: "+err.Error())
		return
	}
	card, err := a.store.apiUpdateCard(r.Context(), id, p)
	if err != nil {
		apiError(w, r, err, "Card not found")
		return
	}
	writeJSON(w, http.StatusOK, card)
}

func (a *app) apiDeleteCardHandler(w http.ResponseWriter, r *http.Request) {
	id, ok := apiCardID(w, r)
	if !ok {
		return
	}
	if err := a.store.apiDeleteCard(r.Context(), id); err != nil {
		apiError(w, r, err, "Card not found")
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "deleted"})
}

func (a *app) apiCategoriesHandler(w http.ResponseWriter, r *http.Request) {
	b, ok := a.apiBoard(w, r)
	if !ok {
		return
	}
	cats, err := a.store.listCategories(r.Context(), b.ID)
	if err != nil {
		apiError(w, r, err, "Board not found")
		return
	}
	out := []apiCategory{}
	for _, c := range cats {
		out = append(out, apiCategory{ID: c.ID, Name: c.Name, Slug: c.Slug, RowOrder: c.RowOrder, Locked: c.Locked})
	}
	writeJSON(w, http.StatusOK, out)
}

func (a *app) apiStatusesHandler(w http.ResponseWriter, r *http.Request) {
	b, ok := a.apiBoard(w, r)
	if !ok {
		return
	}
	lanes, err := a.store.listLanes(r.Context(), b.ID)
	if err != nil {
		apiError(w, r, err, "Board not found")
		return
	}
	out := []apiStatus{}
	for _, l := range lanes {
		out = append(out, apiStatus{ID: l.ID, Name: l.Name, Slug: l.Slug, ColOrder: l.Order, Locked: l.Locked})
	}
	writeJSON(w, http.StatusOK, out)
}
