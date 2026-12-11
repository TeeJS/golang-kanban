package main

// Schema work that belongs to this fork (TeeJS/golang-kanban), kept apart from
// upstream's migrations in store.go so the two lists can grow independently.
//
// There are two parts:
//
//   - forkPrepare runs before upstream's steps, and only on a PostgreSQL
//     database written by the fork as it was before upstream's v2 (one board,
//     rows in "categories", columns in "statuses", login accounts in "users").
//     It moves out of the way what upstream's steps would trip over or throw
//     away, so those steps then run unchanged.
//   - forkMigrate runs after upstream's steps, on every database. Its steps
//     are numbered on their own, in fork_migrations.

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"time"
)

func (s *store) tableExists(ctx context.Context, q querier, table string) (bool, error) {
	query := "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = current_schema() AND table_name = $1"
	if s.dialect == "sqlite" {
		query = "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = $1"
	}
	var n int
	err := q.QueryRowContext(ctx, query, table).Scan(&n)
	return n > 0, err
}

func (s *store) columnExists(ctx context.Context, q querier, table, column string) (bool, error) {
	query := "SELECT COUNT(*) FROM information_schema.columns WHERE table_schema = current_schema() AND table_name = $1 AND column_name = $2"
	if s.dialect == "sqlite" {
		query = "SELECT COUNT(*) FROM pragma_table_info($1) WHERE name = $2"
	}
	var n int
	err := q.QueryRowContext(ctx, query, table, column).Scan(&n)
	return n > 0, err
}

func execAll(ctx context.Context, q querier, stmts ...string) error {
	for _, stmt := range stmts {
		if _, err := q.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("%w (in: %s)", err, stmt)
		}
	}
	return nil
}

// isLegacyFork reports whether this is a database of the fork from before
// upstream's v2: it has the fork's statuses table and cards still carry the
// category they are in as text.
func (s *store) isLegacyFork(ctx context.Context, q querier) (bool, error) {
	if s.dialect != "postgres" {
		return false, nil // the old fork only ran on PostgreSQL
	}
	statuses, err := s.tableExists(ctx, q, "statuses")
	if err != nil || !statuses {
		return false, err
	}
	return s.columnExists(ctx, q, "cards", "category")
}

// forkPrepare gets a pre-v2 fork database ready for upstream's steps 1 to 3.
// Upstream's step 2 creates a table called users (people who can be assigned)
// and replaces cards.status by a column of the board; the fork already has a
// users table (login accounts) and more statuses than upstream knows about.
// So the accounts move to "accounts", and every card's status is kept in
// fork_status until forkMigrate has built the columns to put it in.
func (s *store) forkPrepare(ctx context.Context, tx *sql.Tx, upstreamVersion int) error {
	if upstreamVersion != 0 {
		return nil
	}
	legacy, err := s.isLegacyFork(ctx, tx)
	if err != nil || !legacy {
		return err
	}
	slog.Info("fork: found a database from before v2; converting it (rows, columns, cards, accounts and settings are kept)")

	// What the old fork created at every start, in case this database was
	// last opened by an older build of it. Table and column only, no seeds.
	if err := execAll(ctx, tx,
		`ALTER TABLE cards ALTER COLUMN status TYPE VARCHAR(50)`,
		`ALTER TABLE cards ADD COLUMN IF NOT EXISTS created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()`,
		`ALTER TABLE cards ADD COLUMN IF NOT EXISTS updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()`,
		`ALTER TABLE cards ADD COLUMN IF NOT EXISTS due_on DATE`,
		`CREATE TABLE IF NOT EXISTS settings (key TEXT PRIMARY KEY, value TEXT NOT NULL)`,
	); err != nil {
		return err
	}

	accounts, err := s.columnExists(ctx, tx, "users", "username")
	if err != nil {
		return err
	}
	if accounts {
		if err := execAll(ctx, tx,
			`ALTER TABLE users ADD COLUMN IF NOT EXISTS api_key VARCHAR(64)`,
			`ALTER TABLE users RENAME TO accounts`,
			// The names upstream's own users table is about to use.
			`ALTER INDEX IF EXISTS users_pkey RENAME TO accounts_pkey`,
			`ALTER INDEX IF EXISTS users_username_key RENAME TO accounts_username_key`,
			`ALTER SEQUENCE IF EXISTS users_id_seq RENAME TO accounts_id_seq`,
		); err != nil {
			return err
		}
	}
	return execAll(ctx, tx,
		`ALTER TABLE cards ADD COLUMN fork_status VARCHAR(50)`,
		`UPDATE cards SET fork_status = status`,
	)
}

// forkSteps are the fork's own schema steps, applied in order, each once.
// Never edit a step that has been released; add the next one.
var forkSteps = []func(ctx context.Context, s *store, tx *sql.Tx) error{
	forkStepRows,
}

func (s *store) forkMigrate(ctx context.Context, tx *sql.Tx) error {
	if _, err := tx.ExecContext(ctx, "CREATE TABLE IF NOT EXISTS fork_migrations (version INTEGER PRIMARY KEY)"); err != nil {
		return err
	}
	var current int
	if err := tx.QueryRowContext(ctx, "SELECT COALESCE(MAX(version), 0) FROM fork_migrations").Scan(&current); err != nil {
		return err
	}
	for i := current; i < len(forkSteps); i++ {
		if err := forkSteps[i](ctx, s, tx); err != nil {
			return fmt.Errorf("fork migration %d: %w", i+1, err)
		}
		if _, err := tx.ExecContext(ctx, "INSERT INTO fork_migrations (version) VALUES ($1)", i+1); err != nil {
			return err
		}
	}
	return nil
}

// forkStepRows is fork step 1: rows (categories) per board, a slug and a lock
// on every column, when a card was made and edited, login accounts and
// settings. On a pre-v2 fork database it also moves the old single board into
// this shape: its statuses become the columns of the board "main", its
// categories the rows of that board.
func forkStepRows(ctx context.Context, s *store, tx *sql.Tx) error {
	serial := "SERIAL PRIMARY KEY"
	if s.dialect == "sqlite" {
		serial = "INTEGER PRIMARY KEY AUTOINCREMENT"
	}
	legacy, err := s.columnExists(ctx, tx, "cards", "fork_status")
	if err != nil {
		return err
	}

	if err := execAll(ctx, tx,
		`ALTER TABLE lanes ADD COLUMN slug TEXT NOT NULL DEFAULT ''`,
		`ALTER TABLE lanes ADD COLUMN locked BOOLEAN NOT NULL DEFAULT false`,
		`CREATE TABLE IF NOT EXISTS settings (key TEXT PRIMARY KEY, value TEXT NOT NULL)`,
		`INSERT INTO settings (key, value) VALUES ('helpdesk_refresh_interval', '300') ON CONFLICT (key) DO NOTHING`,
		`INSERT INTO settings (key, value) VALUES ('unassigned_refresh_interval', '300') ON CONFLICT (key) DO NOTHING`,
		`CREATE TABLE IF NOT EXISTS accounts (
			id `+serial+`,
			username VARCHAR(50) UNIQUE NOT NULL,
			password_hash VARCHAR(255) NOT NULL,
			api_key VARCHAR(64)
		)`,
	); err != nil {
		return err
	}

	if legacy {
		if err := forkConvertLegacy(ctx, s, tx); err != nil {
			return err
		}
	} else {
		if err := execAll(ctx, tx,
			`CREATE TABLE categories (
				id `+serial+`,
				board_id INTEGER NOT NULL REFERENCES boards(id) ON DELETE CASCADE,
				name TEXT NOT NULL,
				slug TEXT NOT NULL,
				row_order INTEGER NOT NULL DEFAULT 0,
				locked BOOLEAN NOT NULL DEFAULT false
			)`,
			`ALTER TABLE cards ADD COLUMN category_id INTEGER REFERENCES categories(id) ON DELETE SET NULL`,
			`ALTER TABLE cards ADD COLUMN created_at BIGINT`,
			`ALTER TABLE cards ADD COLUMN updated_at BIGINT`,
		); err != nil {
			return err
		}
	}

	// Cards from before these columns existed: the best that can be said is
	// that they are at least as old as this upgrade.
	now := time.Now().Unix()
	if _, err := tx.ExecContext(ctx, "UPDATE cards SET created_at = $1 WHERE created_at IS NULL", now); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, "UPDATE cards SET updated_at = created_at WHERE updated_at IS NULL"); err != nil {
		return err
	}

	// Every column that has no slug yet gets one, unique on its board.
	rows, err := tx.QueryContext(ctx, "SELECT id, board_id, name FROM lanes WHERE slug = '' ORDER BY board_id, lane_order, id")
	if err != nil {
		return err
	}
	type bare struct {
		id, boardID int
		name        string
	}
	var todo []bare
	for rows.Next() {
		var b bare
		if err := rows.Scan(&b.id, &b.boardID, &b.name); err != nil {
			_ = rows.Close()
			return err
		}
		todo = append(todo, b)
	}
	if err := rows.Close(); err != nil {
		return err
	}
	for _, b := range todo {
		slug, err := uniqueLaneSlug(ctx, tx, b.boardID, b.name)
		if err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, "UPDATE lanes SET slug = $1 WHERE id = $2", slug, b.id); err != nil {
			return err
		}
	}
	return execAll(ctx, tx,
		`CREATE UNIQUE INDEX lanes_board_slug ON lanes (board_id, slug)`,
		`CREATE UNIQUE INDEX categories_board_slug ON categories (board_id, slug)`,
		`CREATE INDEX categories_board ON categories (board_id, row_order)`,
	)
}

// forkConvertLegacy finishes what forkPrepare started. Upstream's steps have
// by now made the board "main" with To Do, In Progress and Done, and put
// every card in one of the three. Here the board gets the columns the fork
// really had, every card goes to the column and row it was in, and the old
// status, category and due_on columns go.
func forkConvertLegacy(ctx context.Context, s *store, tx *sql.Tx) error {
	var boardID int
	if err := tx.QueryRowContext(ctx, "SELECT id FROM boards WHERE slug = 'main'").Scan(&boardID); err != nil {
		return fmt.Errorf("the board main: %w", err)
	}

	// --- Columns. The three upstream made are reused for the statuses they
	// stand for, so cards upstream already placed there stay put.
	defaults := map[string]int{"todo": 1, "inprogress": 2, "done": 3} // slug -> upstream's lane_order
	defaultLane := map[int]int{}                                      // upstream's lane_order -> lane id
	rows, err := tx.QueryContext(ctx, "SELECT id, lane_order FROM lanes WHERE board_id = $1", boardID)
	if err != nil {
		return err
	}
	for rows.Next() {
		var id, order int
		if err := rows.Scan(&id, &order); err != nil {
			_ = rows.Close()
			return err
		}
		defaultLane[order] = id
	}
	if err := rows.Close(); err != nil {
		return err
	}

	type status struct {
		name, slug string
		locked     bool
	}
	var statuses []status
	rows, err = tx.QueryContext(ctx, "SELECT name, slug, locked FROM statuses ORDER BY col_order, id")
	if err != nil {
		return err
	}
	for rows.Next() {
		var st status
		if err := rows.Scan(&st.name, &st.slug, &st.locked); err != nil {
			_ = rows.Close()
			return err
		}
		statuses = append(statuses, st)
	}
	if err := rows.Close(); err != nil {
		return err
	}

	used := map[int]bool{}
	for i, st := range statuses {
		if id, ok := defaultLane[defaults[st.slug]]; ok && !used[id] {
			used[id] = true
			if _, err := tx.ExecContext(ctx, "UPDATE lanes SET name = $1, slug = $2, locked = $3, lane_order = $4 WHERE id = $5",
				st.name, st.slug, st.locked, i+1, id); err != nil {
				return err
			}
			continue
		}
		if _, err := tx.ExecContext(ctx, "INSERT INTO lanes (board_id, name, lane_order, slug, locked) VALUES ($1, $2, $3, $4, $5)",
			boardID, st.name, i+1, st.slug, st.locked); err != nil {
			return err
		}
	}

	// Every card to the column its status named. A card whose status no
	// longer exists (the old board did not show those at all) stays in the
	// column upstream chose for it, To Do unless it said inprogress or done.
	if _, err := tx.ExecContext(ctx, `
		UPDATE cards SET lane_id = (SELECT l.id FROM lanes l WHERE l.board_id = $1 AND l.slug = cards.fork_status)
		WHERE EXISTS (SELECT 1 FROM lanes l WHERE l.board_id = $1 AND l.slug = cards.fork_status)`, boardID); err != nil {
		return err
	}

	// One of upstream's three columns that stands for no status of the fork
	// goes, unless cards ended up in it; then it stays, at the right end.
	next := len(statuses)
	for _, order := range []int{1, 2, 3} {
		id, ok := defaultLane[order]
		if !ok || used[id] {
			continue
		}
		var cards int
		if err := tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM cards WHERE lane_id = $1", id).Scan(&cards); err != nil {
			return err
		}
		if cards == 0 {
			if _, err := tx.ExecContext(ctx, "DELETE FROM lanes WHERE id = $1", id); err != nil {
				return err
			}
			continue
		}
		next++
		slog.Warn("fork: cards with a status that no longer exists were kept in their own column", "column_order", order, "cards", cards)
		if _, err := tx.ExecContext(ctx, "UPDATE lanes SET lane_order = $1 WHERE id = $2", next, id); err != nil {
			return err
		}
	}

	// --- Rows. The fork's categories become the rows of the board.
	if err := execAll(ctx, tx,
		`ALTER TABLE categories ADD COLUMN board_id INTEGER REFERENCES boards(id) ON DELETE CASCADE`,
		`ALTER TABLE categories DROP CONSTRAINT IF EXISTS categories_slug_key`,
		`ALTER TABLE cards ADD COLUMN category_id INTEGER REFERENCES categories(id) ON DELETE SET NULL`,
	); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, "UPDATE categories SET board_id = $1", boardID); err != nil {
		return err
	}
	if err := execAll(ctx, tx,
		`ALTER TABLE categories ALTER COLUMN board_id SET NOT NULL`,
		`UPDATE cards SET category_id = (SELECT c.id FROM categories c WHERE c.slug = cards.category)`,
	); err != nil {
		return err
	}
	// A card in a category that no longer exists (hidden by the old board)
	// goes to the first row, where it can be seen again.
	var first sql.NullInt64
	if err := tx.QueryRowContext(ctx, "SELECT MIN(id) FROM (SELECT id FROM categories ORDER BY row_order, id LIMIT 1) AS f").Scan(&first); err != nil {
		return err
	}
	if first.Valid {
		res, err := tx.ExecContext(ctx, "UPDATE cards SET category_id = $1 WHERE category_id IS NULL", first.Int64)
		if err != nil {
			return err
		}
		if n, _ := res.RowsAffected(); n > 0 {
			slog.Warn("fork: cards in a category that no longer exists were moved to the first row", "cards", n)
		}
	}

	// --- Dates. due_on (a DATE) becomes upstream's due (YYYY-MM-DD as
	// text); created_at and updated_at become unix seconds, the form both
	// databases share.
	return execAll(ctx, tx,
		`UPDATE cards SET due = to_char(due_on, 'YYYY-MM-DD') WHERE due_on IS NOT NULL`,
		`ALTER TABLE cards ALTER COLUMN created_at DROP DEFAULT`,
		`ALTER TABLE cards ALTER COLUMN created_at DROP NOT NULL`,
		`ALTER TABLE cards ALTER COLUMN created_at TYPE BIGINT USING FLOOR(EXTRACT(EPOCH FROM created_at))::BIGINT`,
		`ALTER TABLE cards ALTER COLUMN updated_at DROP DEFAULT`,
		`ALTER TABLE cards ALTER COLUMN updated_at DROP NOT NULL`,
		`ALTER TABLE cards ALTER COLUMN updated_at TYPE BIGINT USING FLOOR(EXTRACT(EPOCH FROM updated_at))::BIGINT`,
		`ALTER TABLE cards DROP COLUMN due_on`,
		`ALTER TABLE cards DROP COLUMN category`,
		`ALTER TABLE cards DROP COLUMN fork_status`,
		`DROP TABLE statuses`,
	)
}
