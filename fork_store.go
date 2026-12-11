package main

// Storage for what this fork adds to upstream's boards: rows (categories), a
// slug and a lock on every column, settings, and login accounts. The JSON API
// for cards is in fork_api.go.

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/base64"
	"errors"
	"fmt"
	"strconv"
	"strings"
)

const (
	maxCategoryName = 50
	maxCategories   = 20
)

// isDoneFlag reads the flag in front of a subtask line. The board writes "1"
// and "0"; the old fork also took these other spellings from the API, and
// cards written that way must keep their ticks.
func isDoneFlag(flag string) bool {
	switch strings.ToLower(strings.TrimSpace(flag)) {
	case "1", "true", "yes", "y", "checked", "done", "complete", "completed", "x":
		return true
	}
	return false
}

func nullableInt(n int) any {
	if n == 0 {
		return nil
	}
	return n
}

// defaultSlugs are the slugs of the columns a new board starts with. They are
// the ones the fork always had, which API clients already use.
var defaultSlugs = map[string]string{"To Do": "todo", "In Progress": "inprogress", "Done": "done"}

func slugFor(name, fallback string) string {
	if slug, ok := defaultSlugs[strings.TrimSpace(name)]; ok {
		return slug
	}
	slug := slugify(name)
	if slug == "board" && !strings.EqualFold(strings.TrimSpace(name), "board") {
		slug = fallback // slugify's own fallback for a name without letters or digits
	}
	return slug
}

// uniqueSlug numbers base until no row of table on this board has it. table
// is a constant of this file, never input.
func uniqueSlug(ctx context.Context, q querier, table string, boardID int, base string) (string, error) {
	for i := 1; ; i++ {
		slug := base
		if i > 1 {
			slug = base + "-" + strconv.Itoa(i)
		}
		var n int
		if err := q.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+table+" WHERE board_id = $1 AND slug = $2", boardID, slug).Scan(&n); err != nil {
			return "", err
		}
		if n == 0 {
			return slug, nil
		}
	}
}

func uniqueLaneSlug(ctx context.Context, q querier, boardID int, name string) (string, error) {
	return uniqueSlug(ctx, q, "lanes", boardID, slugFor(name, "column"))
}

// refuseLocked is errInvalid for a locked column, errNotFound for one that is
// not on this board.
func (s *store) refuseLocked(ctx context.Context, q querier, boardID, laneID int) error {
	var locked bool
	var name string
	err := q.QueryRowContext(ctx, "SELECT locked, name FROM lanes WHERE id = $1 AND board_id = $2", laneID, boardID).Scan(&locked, &name)
	if errors.Is(err, sql.ErrNoRows) {
		return errNotFound
	}
	if err != nil {
		return err
	}
	if locked {
		return invalid("column %q is locked", name)
	}
	return nil
}

// deleteLaneMoving deletes a column after moving its cards, archived ones
// included, to the end of another column of the same board.
func (s *store) deleteLaneMoving(ctx context.Context, boardID, id, moveTo int) error {
	if moveTo == id {
		return invalid("pick another column to move the cards to")
	}
	return s.inTx(ctx, func(tx *sql.Tx) error {
		if err := s.lockBoard(ctx, tx, boardID); err != nil {
			return err
		}
		if err := s.lockCards(ctx, tx, boardID, nil); err != nil {
			return err
		}
		if err := s.refuseLocked(ctx, tx, boardID, id); err != nil {
			return err
		}
		if _, err := s.laneOf(ctx, tx, boardID, moveTo); err != nil {
			return err
		}
		var top int
		if err := tx.QueryRowContext(ctx, "SELECT COALESCE(MAX(card_order), 0) FROM cards WHERE lane_id = $1", moveTo).Scan(&top); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, "UPDATE cards SET card_order = card_order + $1, lane_id = $2 WHERE lane_id = $3", top, moveTo, id); err != nil {
			return err
		}
		_, err := tx.ExecContext(ctx, "DELETE FROM lanes WHERE id = $1", id)
		return err
	})
}

// restoreLaneFork gives an imported column the slug and lock it was exported
// with.
func restoreLaneFork(ctx context.Context, q querier, laneID int, slug string, locked bool) error {
	if slug == "" {
		_, err := q.ExecContext(ctx, "UPDATE lanes SET locked = $1 WHERE id = $2", locked, laneID)
		return err
	}
	_, err := q.ExecContext(ctx, "UPDATE lanes SET slug = $1, locked = $2 WHERE id = $3", slug, locked, laneID)
	return err
}

func (s *store) laneBySlug(ctx context.Context, q querier, boardID int, slug string) (Lane, error) {
	var l Lane
	err := q.QueryRowContext(ctx, "SELECT id, board_id, name, lane_order, slug, locked FROM lanes WHERE board_id = $1 AND slug = $2", boardID, slug).
		Scan(&l.ID, &l.BoardID, &l.Name, &l.Order, &l.Slug, &l.Locked)
	if errors.Is(err, sql.ErrNoRows) {
		return l, errNotFound
	}
	return l, err
}

// --- Rows

// Category is a row of a board: a swimlane across its columns. The JSON API
// and the database call it a category, the pages call it a row.
type Category struct {
	ID       int
	BoardID  int
	Name     string
	Slug     string
	RowOrder int
	Locked   bool
	Count    int // cards in the row, archived ones included; only filled in by listCategories
}

func listCategories(ctx context.Context, q querier, boardID int) ([]Category, error) {
	rows, err := q.QueryContext(ctx, `
		SELECT g.id, g.board_id, g.name, g.slug, g.row_order, g.locked, COUNT(c.id)
		FROM categories g LEFT JOIN cards c ON c.category_id = g.id
		WHERE g.board_id = $1
		GROUP BY g.id, g.board_id, g.name, g.slug, g.row_order, g.locked
		ORDER BY g.row_order, g.id`, boardID)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	cats := []Category{}
	for rows.Next() {
		var c Category
		if err := rows.Scan(&c.ID, &c.BoardID, &c.Name, &c.Slug, &c.RowOrder, &c.Locked, &c.Count); err != nil {
			return nil, err
		}
		cats = append(cats, c)
	}
	return cats, rows.Err()
}

func (s *store) listCategories(ctx context.Context, boardID int) ([]Category, error) {
	return listCategories(ctx, s.db, boardID)
}

// defaultCategory fills in the row of a card that is about to be inserted
// without one: the first row of its board, or none on a board without rows.
// A row that is given has to be on the card's board.
func defaultCategory(ctx context.Context, q querier, c *Card) error {
	if c.CategoryID != 0 {
		var n int
		err := q.QueryRowContext(ctx, `
			SELECT COUNT(*) FROM categories g JOIN lanes l ON l.board_id = g.board_id
			WHERE g.id = $1 AND l.id = $2`, c.CategoryID, c.LaneID).Scan(&n)
		if err != nil {
			return err
		}
		if n == 0 {
			return invalid("that row is not on this board")
		}
		return nil
	}
	err := q.QueryRowContext(ctx, `
		SELECT g.id FROM categories g JOIN lanes l ON l.board_id = g.board_id
		WHERE l.id = $1 ORDER BY g.row_order, g.id LIMIT 1`, c.LaneID).Scan(&c.CategoryID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	return err
}

// addCategory adds a row at the bottom of the board. The first row a board
// gets takes every card the board already has.
func (s *store) addCategory(ctx context.Context, boardID int, name string) (Category, error) {
	name, err := cleanName("row", name, maxCategoryName)
	if err != nil {
		return Category{}, err
	}
	c := Category{BoardID: boardID, Name: name}
	err = s.inTx(ctx, func(tx *sql.Tx) error {
		if err := s.lockBoard(ctx, tx, boardID); err != nil {
			return err
		}
		c, err = insertCategory(ctx, tx, boardID, name, "", false)
		return err
	})
	return c, err
}

// insertCategory appends a row; slug is made from the name when empty.
func insertCategory(ctx context.Context, q querier, boardID int, name, slug string, locked bool) (Category, error) {
	c := Category{BoardID: boardID, Name: name, Locked: locked}
	var n int
	if err := q.QueryRowContext(ctx, "SELECT COUNT(*), COALESCE(MAX(row_order), 0) + 1 FROM categories WHERE board_id = $1", boardID).Scan(&n, &c.RowOrder); err != nil {
		return c, err
	}
	if n >= maxCategories {
		return c, invalid("a board has at most %d rows", maxCategories)
	}
	if slug == "" {
		slug = slugFor(name, "row")
	}
	var err error
	if c.Slug, err = uniqueSlug(ctx, q, "categories", boardID, slug); err != nil {
		return c, err
	}
	err = q.QueryRowContext(ctx, "INSERT INTO categories (board_id, name, slug, row_order, locked) VALUES ($1, $2, $3, $4, $5) RETURNING id",
		boardID, c.Name, c.Slug, c.RowOrder, c.Locked).Scan(&c.ID)
	if err != nil {
		return c, err
	}
	if n == 0 {
		_, err = q.ExecContext(ctx, "UPDATE cards SET category_id = $1 WHERE lane_id IN (SELECT id FROM lanes WHERE board_id = $2)", c.ID, boardID)
	}
	return c, err
}

func (s *store) categoryOf(ctx context.Context, q querier, boardID, id int) (Category, error) {
	var c Category
	err := q.QueryRowContext(ctx, "SELECT id, board_id, name, slug, row_order, locked FROM categories WHERE id = $1 AND board_id = $2", id, boardID).
		Scan(&c.ID, &c.BoardID, &c.Name, &c.Slug, &c.RowOrder, &c.Locked)
	if errors.Is(err, sql.ErrNoRows) {
		return c, errNotFound
	}
	return c, err
}

func (s *store) categoryBySlug(ctx context.Context, q querier, boardID int, slug string) (Category, error) {
	var c Category
	err := q.QueryRowContext(ctx, "SELECT id, board_id, name, slug, row_order, locked FROM categories WHERE board_id = $1 AND slug = $2", boardID, slug).
		Scan(&c.ID, &c.BoardID, &c.Name, &c.Slug, &c.RowOrder, &c.Locked)
	if errors.Is(err, sql.ErrNoRows) {
		return c, errNotFound
	}
	return c, err
}

// renameCategory changes the name and keeps the slug, so API clients that
// name the row by its slug keep working.
func (s *store) renameCategory(ctx context.Context, boardID, id int, name string) error {
	name, err := cleanName("row", name, maxCategoryName)
	if err != nil {
		return err
	}
	c, err := s.categoryOf(ctx, s.db, boardID, id)
	if err != nil {
		return err
	}
	if c.Locked {
		return invalid("row %q is locked", c.Name)
	}
	res, err := s.db.ExecContext(ctx, "UPDATE categories SET name = $1 WHERE id = $2 AND board_id = $3", name, id, boardID)
	return mustAffect(res, err)
}

// moveCategory swaps a row with its neighbour, delta -1 for up and +1 for
// down, and numbers the board's rows afresh.
func (s *store) moveCategory(ctx context.Context, boardID, id, delta int) error {
	return s.inTx(ctx, func(tx *sql.Tx) error {
		if err := s.lockBoard(ctx, tx, boardID); err != nil {
			return err
		}
		cats, err := listCategories(ctx, tx, boardID)
		if err != nil {
			return err
		}
		from := -1
		for i, c := range cats {
			if c.ID == id {
				from = i
			}
		}
		if from < 0 {
			return errNotFound
		}
		to := from + delta
		if to < 0 || to >= len(cats) {
			return nil // already at the edge
		}
		cats[from], cats[to] = cats[to], cats[from]
		for i, c := range cats {
			if _, err := tx.ExecContext(ctx, "UPDATE categories SET row_order = $1 WHERE id = $2", i+1, c.ID); err != nil {
				return err
			}
		}
		return nil
	})
}

// errHasCards is a row that cannot be deleted before its cards have somewhere
// to go.
type errHasCards struct{ Count int }

func (e errHasCards) Error() string {
	return fmt.Sprintf("the row still has %d cards; choose a row to move them to", e.Count)
}

// deleteCategory removes a row. Its cards, archived ones included, go to the
// row moveTo; without one, a row that has cards is refused with errHasCards.
// The last row of a board can always go: the board is then one without rows,
// and its cards stay.
func (s *store) deleteCategory(ctx context.Context, boardID, id, moveTo int) error {
	return s.inTx(ctx, func(tx *sql.Tx) error {
		if err := s.lockBoard(ctx, tx, boardID); err != nil {
			return err
		}
		if err := s.lockCards(ctx, tx, boardID, nil); err != nil {
			return err
		}
		cats, err := listCategories(ctx, tx, boardID)
		if err != nil {
			return err
		}
		var c *Category
		for i := range cats {
			if cats[i].ID == id {
				c = &cats[i]
			}
		}
		if c == nil {
			return errNotFound
		}
		if c.Locked {
			return invalid("row %q is locked", c.Name)
		}
		switch {
		case len(cats) == 1:
			if _, err := tx.ExecContext(ctx, "UPDATE cards SET category_id = NULL WHERE category_id = $1", id); err != nil {
				return err
			}
		case c.Count > 0:
			if moveTo == 0 {
				return errHasCards{c.Count}
			}
			if moveTo == id {
				return invalid("pick another row to move the cards to")
			}
			if _, err := s.categoryOf(ctx, tx, boardID, moveTo); err != nil {
				return err
			}
			if _, err := tx.ExecContext(ctx, "UPDATE cards SET category_id = $1 WHERE category_id = $2", moveTo, id); err != nil {
				return err
			}
		}
		_, err = tx.ExecContext(ctx, "DELETE FROM categories WHERE id = $1", id)
		return err
	})
}

// boardRow is one row of a board with its columns, each holding the cards of
// that row only.
type boardRow struct {
	Category Category
	Lanes    []Lane
}

// boardRows draws a board that has rows: every row with a copy of the
// columns, and in each the cards of that row. A card whose row is missing
// shows in the first row rather than nowhere. It returns nil for a board
// without rows.
func (s *store) boardRows(ctx context.Context, boardID int, lanes []Lane) ([]boardRow, error) {
	cats, err := s.listCategories(ctx, boardID)
	if err != nil || len(cats) == 0 {
		return nil, err
	}
	index := make(map[int]int, len(cats))
	rows := make([]boardRow, len(cats))
	for i, c := range cats {
		index[c.ID] = i
		rows[i].Category = c
		rows[i].Lanes = make([]Lane, len(lanes))
		for j, l := range lanes {
			l.Cards = []Card{}
			l.Count = 0
			rows[i].Lanes[j] = l
		}
	}
	for j, l := range lanes {
		for _, c := range l.Cards {
			i, ok := index[c.CategoryID]
			if !ok {
				i = 0
				c.CategoryID = cats[0].ID
			}
			rows[i].Lanes[j].Cards = append(rows[i].Lanes[j].Cards, c)
			rows[i].Lanes[j].Count++
		}
	}
	return rows, nil
}

// --- Settings

func (s *store) settingInt(ctx context.Context, key string, def int) int {
	var val string
	if err := s.db.QueryRowContext(ctx, "SELECT value FROM settings WHERE key = $1", key).Scan(&val); err != nil {
		return def
	}
	n, err := strconv.Atoi(val)
	if err != nil {
		return def
	}
	return n
}

func (s *store) setSettingInt(ctx context.Context, key string, val int) error {
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO settings (key, value) VALUES ($1, $2)
		ON CONFLICT (key) DO UPDATE SET value = excluded.value`, key, strconv.Itoa(val))
	return err
}

// --- Login accounts. Upstream's "users" are the people a card can be
// assigned to; these are the fork's own user names and passwords.

type account struct {
	ID           int
	Username     string
	PasswordHash string
}

func (s *store) countAccounts(ctx context.Context) (int, error) {
	var n int
	err := s.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM accounts").Scan(&n)
	return n, err
}

func (s *store) insertAccount(ctx context.Context, username, passwordHash string) error {
	_, err := s.db.ExecContext(ctx, "INSERT INTO accounts (username, password_hash) VALUES ($1, $2)", username, passwordHash)
	return err
}

func (s *store) accountByUsername(ctx context.Context, username string) (account, error) {
	var a account
	err := s.db.QueryRowContext(ctx, "SELECT id, username, password_hash FROM accounts WHERE username = $1", username).
		Scan(&a.ID, &a.Username, &a.PasswordHash)
	if errors.Is(err, sql.ErrNoRows) {
		return a, errNotFound
	}
	return a, err
}

func (s *store) accountByAPIKey(ctx context.Context, key string) (account, error) {
	var a account
	if key == "" {
		return a, errNotFound
	}
	err := s.db.QueryRowContext(ctx, "SELECT id, username FROM accounts WHERE api_key = $1", key).Scan(&a.ID, &a.Username)
	if errors.Is(err, sql.ErrNoRows) {
		return a, errNotFound
	}
	return a, err
}

func newAPIKey() (string, error) {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(b), nil
}

// accountAPIKey returns the account's API key, making one the first time.
func (s *store) accountAPIKey(ctx context.Context, id int) (string, error) {
	var key sql.NullString
	err := s.db.QueryRowContext(ctx, "SELECT api_key FROM accounts WHERE id = $1", id).Scan(&key)
	if errors.Is(err, sql.ErrNoRows) {
		return "", errNotFound
	}
	if err != nil {
		return "", err
	}
	if key.Valid && key.String != "" {
		return key.String, nil
	}
	return s.rotateAPIKey(ctx, id)
}

func (s *store) rotateAPIKey(ctx context.Context, id int) (string, error) {
	key, err := newAPIKey()
	if err != nil {
		return "", err
	}
	res, err := s.db.ExecContext(ctx, "UPDATE accounts SET api_key = $1 WHERE id = $2", key, id)
	return key, mustAffect(res, err)
}
