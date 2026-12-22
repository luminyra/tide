package tide

import (
	"context"
	"database/sql"
	"encoding/json/v2"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/luminyra/cask"
	"github.com/luminyra/dove"
	"github.com/luminyra/errs"
)

// Outbox stages messages in a SQL transaction. A
// github.com/luminyra/dove/outbox *Outbox implements it.
type Outbox interface {
	Publisher(tx *sql.Tx) dove.Publisher
	Wake()
}

// SQLConfig configures a [SQLStore].
type SQLConfig struct {
	// Table is the process table, optionally schema-qualified. Empty means
	// tide_process. Indexes are named after it.
	Table string
	// Outbox, when set, stages the messages of transitions in the
	// transition's transaction. Without it, a transition with messages fails
	// with ErrInvalid.
	Outbox Outbox
}

// SQLStore keeps processes in a table of a PostgreSQL or SQLite database
// reached through a github.com/luminyra/cask DB. PostgreSQL locks the row of
// each transition with SELECT ... FOR UPDATE, so concurrent transitions of
// one process queue up, and ClaimNext skips rows locked by other claims.
// SQLite serializes writers itself; use it with one connection, for tests
// and single-node programs.
//
// Calls join the cask transaction their context carries, and otherwise run
// in a cask transaction of their own.
type SQLStore struct {
	db       *cask.DB
	outbox   Outbox
	postgres bool
	table    string
	index    string
	cols     string
}

const columns = "id, kind, idempotency_key, subject, state, event, version, data, deadline, " +
	"lease_owner, lease_generation, lease_expires, attempts, progress, external_id, checkpoint, " +
	"result, reason, created_at, updated_at, ended_at, labels"

// NewSQLStore returns a store on db. Apply [SQLStore.Schema] before use.
func NewSQLStore(db *cask.DB, cfg SQLConfig) (*SQLStore, error) {
	if db == nil {
		return nil, invalid("nil cask DB")
	}
	s := &SQLStore{db: db, outbox: cfg.Outbox, table: cfg.Table, cols: columns}
	switch d := db.Dialect(); {
	case d.Is(cask.Postgres):
		s.postgres = true
	case d.Is(cask.SQLite):
	default:
		return nil, invalid("unsupported dialect %q", d.Name())
	}
	if s.table == "" {
		s.table = "tide_process"
	}
	parts := strings.Split(s.table, ".")
	if len(parts) > 2 {
		return nil, invalid("table name %q", s.table)
	}
	for _, p := range parts {
		if !identifier(p) {
			return nil, invalid("table name %q", s.table)
		}
	}
	s.index = parts[len(parts)-1]
	return s, nil
}

func identifier(s string) bool {
	if s == "" {
		return false
	}
	for i, c := range s {
		if c != '_' && (c < 'a' || c > 'z') && (c < 'A' || c > 'Z') && (i == 0 || c < '0' || c > '9') {
			return false
		}
	}
	return true
}

// Schema returns the statements that create the table and its indexes, if
// they do not exist. Run them one at a time, or put them in a migration.
func (s *SQLStore) Schema() []string {
	text, bigint, json, ts := "TEXT", "BIGINT", "JSONB", "TIMESTAMPTZ"
	if !s.postgres {
		bigint, json, ts = "INTEGER", "TEXT", "INTEGER"
	}
	t, i := s.table, s.index
	stmts := []string{
		`CREATE TABLE IF NOT EXISTS ` + t + ` (
	id ` + text + ` PRIMARY KEY,
	kind ` + text + ` NOT NULL,
	idempotency_key ` + text + ` NOT NULL,
	subject ` + text + ` NOT NULL DEFAULT '',
	state ` + text + ` NOT NULL,
	event ` + text + ` NOT NULL DEFAULT '',
	version ` + bigint + ` NOT NULL,
	data ` + json + ` NOT NULL,
	deadline ` + ts + `,
	lease_owner ` + text + ` NOT NULL DEFAULT '',
	lease_generation ` + bigint + ` NOT NULL DEFAULT 0,
	lease_expires ` + ts + `,
	attempts ` + bigint + ` NOT NULL DEFAULT 0,
	progress ` + json + `,
	external_id ` + text + ` NOT NULL DEFAULT '',
	checkpoint ` + text + ` NOT NULL DEFAULT '',
	result ` + json + `,
	reason ` + text + ` NOT NULL DEFAULT '',
	created_at ` + ts + ` NOT NULL,
	updated_at ` + ts + ` NOT NULL,
	ended_at ` + ts + `,
	labels ` + json + ` NOT NULL DEFAULT '[]',
	UNIQUE (kind, idempotency_key)
)`,
		`CREATE INDEX IF NOT EXISTS ` + i + `_state ON ` + t + ` (kind, state, id)`,
		`CREATE INDEX IF NOT EXISTS ` + i + `_subject ON ` + t + ` (kind, subject, id) WHERE subject <> ''`,
		`CREATE INDEX IF NOT EXISTS ` + i + `_open ON ` + t + ` (kind, subject, id) WHERE ended_at IS NULL AND subject <> ''`,
		`CREATE INDEX IF NOT EXISTS ` + i + `_deadline ON ` + t + ` (deadline) WHERE ended_at IS NULL AND deadline IS NOT NULL`,
		`CREATE INDEX IF NOT EXISTS ` + i + `_lease ON ` + t + ` (lease_expires) WHERE ended_at IS NULL AND lease_expires IS NOT NULL`,
		`CREATE INDEX IF NOT EXISTS ` + i + `_owner ON ` + t + ` (kind, lease_owner, id) WHERE lease_owner <> ''`,
	}
	if s.postgres {
		stmts = append(stmts, `CREATE INDEX IF NOT EXISTS `+i+`_labels ON `+t+` USING GIN (labels jsonb_path_ops) WHERE ended_at IS NULL`)
	}
	return stmts
}

func jsonArg(b []byte) any {
	if b == nil {
		return nil
	}
	return string(b)
}

type rowScanner interface{ Scan(dest ...any) error }

func scanRecord(row rowScanner) (record, error) {
	var r record
	var state string
	var tags []byte
	err := row.Scan(&r.ID, &r.Kind, &r.Key, &r.Subject, &state, &r.Event, &r.Version, &r.Data,
		cask.ScanTime(&r.Deadline), &r.LeaseOwner, &r.LeaseGeneration, cask.ScanTime(&r.LeaseExpires), &r.Attempts,
		&r.Progress, &r.ExternalID, &r.Checkpoint, &r.Result, &r.Reason,
		cask.ScanTime(&r.Created), cask.ScanTime(&r.Updated), cask.ScanTime(&r.Ended), &tags)
	r.State = State(state)
	if err == nil && len(tags) != 0 {
		if jerr := json.Unmarshal(tags, &r.Labels); jerr != nil {
			err = fmt.Errorf("tide: labels of %s: %w", r.ID, jerr)
		}
	}
	if len(r.Labels) == 0 {
		r.Labels = nil
	}
	return r, err
}

// labelsArg encodes labels as a JSON array, never null.
func labelsArg(ls []string) string {
	if len(ls) == 0 {
		return "[]"
	}
	b, _ := json.Marshal(ls) // a []string always encodes
	return string(b)
}

func (s *SQLStore) tx(ctx context.Context, fn func(context.Context, writer) error) error {
	return s.db.Tx(ctx, func(ctx context.Context) error {
		return fn(ctx, &sqlTx{s: s, tx: s.db.TxOf(ctx)})
	})
}

func (s *SQLStore) one(ctx context.Context, q cask.Querier, notFoundErr error, query string, args ...any) (record, error) {
	r, err := scanRecord(q.QueryRowContext(ctx, s.db.Dialect().Rebind(query), args...))
	if errors.Is(err, sql.ErrNoRows) {
		return record{}, notFoundErr
	}
	if err != nil {
		return record{}, errs.Wrap(err, "tide: read process")
	}
	return r, nil
}

func (s *SQLStore) get(ctx context.Context, kind, id string) (record, error) {
	return s.one(ctx, s.db.Conn(ctx), notFound(kind, id),
		"SELECT "+s.cols+" FROM "+s.table+" WHERE id = ? AND kind = ?", id, kind)
}

func (s *SQLStore) byKey(ctx context.Context, kind, key string) (record, error) {
	return s.byKeyOn(ctx, s.db.Conn(ctx), kind, key)
}

func (s *SQLStore) byKeyOn(ctx context.Context, q cask.Querier, kind, key string) (record, error) {
	return s.one(ctx, q, errs.Errorf("%w: %s with key %s", ErrNotFound, kind, key),
		"SELECT "+s.cols+" FROM "+s.table+" WHERE kind = ? AND idempotency_key = ?", kind, key)
}

func (s *SQLStore) list(ctx context.Context, kind string, q Query, after string, limit int) ([]record, error) {
	var b strings.Builder
	args := []any{kind, after}
	b.WriteString("SELECT " + s.cols + " FROM " + s.table + " WHERE kind = ? AND id > ?")
	if len(q.States) != 0 {
		b.WriteString(" AND state IN (" + placeholders(len(q.States)) + ")")
		for _, st := range q.States {
			args = append(args, string(st))
		}
	}
	if q.Subject != "" {
		b.WriteString(" AND subject = ?")
		args = append(args, q.Subject)
	}
	if q.LeaseOwner != "" {
		b.WriteString(" AND lease_owner = ?")
		args = append(args, q.LeaseOwner)
	}
	b.WriteString(" ORDER BY id LIMIT ?")
	args = append(args, limit)
	return s.many(ctx, s.db.Conn(ctx), b.String(), args...)
}

func (s *SQLStore) many(ctx context.Context, q cask.Querier, query string, args ...any) ([]record, error) {
	rows, err := q.QueryContext(ctx, s.db.Dialect().Rebind(query), args...)
	if err != nil {
		return nil, errs.Wrap(err, "tide: list processes")
	}
	defer rows.Close()
	out := []record{}
	for rows.Next() {
		r, err := scanRecord(rows)
		if err != nil {
			return nil, errs.Wrap(err, "tide: list processes")
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, errs.Wrap(err, "tide: list processes")
	}
	return out, nil
}

func placeholders(n int) string {
	return strings.TrimSuffix(strings.Repeat("?, ", n), ", ")
}

func (s *SQLStore) due(ctx context.Context, now time.Time, targets []target, after string, limit int) ([]ref, error) {
	var b strings.Builder
	var args []any
	b.WriteString("SELECT kind, id FROM " + s.table + " WHERE ended_at IS NULL AND id > ? AND (")
	args = append(args, after)
	for i, t := range targets {
		if i > 0 {
			b.WriteString(" OR ")
		}
		b.WriteString("(kind = ? AND (")
		args = append(args, t.kind)
		var conds []string
		if len(t.deadline) != 0 {
			conds = append(conds, "(deadline <= ? AND state IN ("+placeholders(len(t.deadline))+"))")
			args = append(args, s.db.Dialect().TimeArg(now))
			for _, st := range t.deadline {
				args = append(args, string(st))
			}
		}
		if len(t.expiry) != 0 {
			conds = append(conds, "(lease_expires <= ? AND state IN ("+placeholders(len(t.expiry))+"))")
			args = append(args, s.db.Dialect().TimeArg(now))
			for _, st := range t.expiry {
				args = append(args, string(st))
			}
		}
		b.WriteString(strings.Join(conds, " OR ") + "))")
	}
	b.WriteString(") ORDER BY id LIMIT ?")
	args = append(args, limit)
	rows, err := s.db.Conn(ctx).QueryContext(ctx, s.db.Dialect().Rebind(b.String()), args...)
	if err != nil {
		return nil, errs.Wrap(err, "tide: find due processes")
	}
	defer rows.Close()
	var out []ref
	for rows.Next() {
		var r ref
		if err := rows.Scan(&r.kind, &r.id); err != nil {
			return nil, errs.Wrap(err, "tide: find due processes")
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, errs.Wrap(err, "tide: find due processes")
	}
	return out, nil
}

// sqlTx is a writer on one SQL transaction.
type sqlTx struct {
	s     *SQLStore
	tx    *sql.Tx
	woken bool
}

func (w *sqlTx) forUpdate() string {
	if w.s.postgres {
		return " FOR UPDATE"
	}
	return ""
}

func (w *sqlTx) lock(ctx context.Context, kind, id string) (record, error) {
	return w.s.one(ctx, w.tx, notFound(kind, id),
		"SELECT "+w.s.cols+" FROM "+w.s.table+" WHERE id = ? AND kind = ?"+w.forUpdate(), id, kind)
}

func (w *sqlTx) insert(ctx context.Context, r record) (record, bool, error) {
	s := w.s
	res, err := w.tx.ExecContext(ctx, s.db.Dialect().Rebind("INSERT INTO "+s.table+" ("+s.cols+") VALUES ("+placeholders(21)+
		", "+s.jsonParam()+") ON CONFLICT DO NOTHING"),
		r.ID, r.Kind, r.Key, r.Subject, string(r.State), r.Event, r.Version, string(r.Data),
		s.db.Dialect().TimeArg(r.Deadline), r.LeaseOwner, r.LeaseGeneration, s.db.Dialect().TimeArg(r.LeaseExpires), r.Attempts,
		jsonArg(r.Progress), r.ExternalID, r.Checkpoint, jsonArg(r.Result), r.Reason,
		s.db.Dialect().TimeArg(r.Created), s.db.Dialect().TimeArg(r.Updated), s.db.Dialect().TimeArg(r.Ended), labelsArg(r.Labels))
	if err != nil {
		return record{}, false, errs.Wrap(err, "tide: insert process")
	}
	if n, err := res.RowsAffected(); err != nil {
		return record{}, false, errs.Wrap(err, "tide: insert process")
	} else if n == 1 {
		return r, true, nil
	}
	existing, err := s.byKeyOn(ctx, w.tx, r.Kind, r.Key)
	if errors.Is(err, ErrNotFound) {
		var one int
		err := w.tx.QueryRowContext(ctx, s.db.Dialect().Rebind("SELECT 1 FROM "+s.table+" WHERE id = ?"), r.ID).Scan(&one)
		if err == nil {
			return record{}, false, invalid("process ID %s already exists", r.ID)
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return record{}, false, errs.Wrap(err, "tide: insert process")
		}
		// A concurrent Start committed a process this snapshot cannot see.
		return record{}, false, errs.Errorf("%w: %s with key %s", ErrConflict, r.Kind, r.Key)
	}
	return existing, false, err
}

func (w *sqlTx) update(ctx context.Context, r record, prev int64) error {
	s := w.s
	res, err := w.tx.ExecContext(ctx, s.db.Dialect().Rebind("UPDATE "+s.table+" SET state = ?, event = ?, version = ?, data = ?, "+
		"deadline = ?, lease_owner = ?, lease_generation = ?, lease_expires = ?, attempts = ?, progress = ?, "+
		"external_id = ?, checkpoint = ?, result = ?, reason = ?, updated_at = ?, ended_at = ?, labels = "+s.jsonParam()+" "+
		"WHERE id = ? AND version = ?"),
		string(r.State), r.Event, r.Version, string(r.Data), s.db.Dialect().TimeArg(r.Deadline), r.LeaseOwner,
		r.LeaseGeneration, s.db.Dialect().TimeArg(r.LeaseExpires), r.Attempts, jsonArg(r.Progress), r.ExternalID,
		r.Checkpoint, jsonArg(r.Result), r.Reason, s.db.Dialect().TimeArg(r.Updated), s.db.Dialect().TimeArg(r.Ended), labelsArg(r.Labels), r.ID, prev)
	if err != nil {
		return errs.Wrap(err, "tide: update process")
	}
	n, err := res.RowsAffected()
	if err != nil {
		return errs.Wrap(err, "tide: update process")
	}
	if n != 1 {
		return errs.Errorf("%w: %s %s", ErrConflict, r.Kind, r.ID)
	}
	return nil
}

// jsonParam is a placeholder for a JSON text argument.
func (s *SQLStore) jsonParam() string {
	if s.postgres {
		return "CAST(? AS jsonb)"
	}
	return "?"
}

// claimable returns the conditions and arguments that select the processes
// of kind in states that no live lease holds and that sel admits, besides
// its subjects and cursor.
func (s *SQLStore) claimable(kind string, states []State, now time.Time, sel selector) (string, []any) {
	var b strings.Builder
	args := []any{kind}
	b.WriteString("kind = ? AND state IN (" + placeholders(len(states)) + ")")
	for _, st := range states {
		args = append(args, string(st))
	}
	b.WriteString(" AND (lease_owner = '' OR lease_expires <= ?)")
	args = append(args, s.db.Dialect().TimeArg(now))
	if sel.within != nil {
		if s.postgres {
			b.WriteString(" AND labels <@ CAST(? AS jsonb)")
		} else {
			b.WriteString(" AND NOT EXISTS (SELECT 1 FROM json_each(labels) l WHERE l.value NOT IN (SELECT value FROM json_each(?)))")
		}
		args = append(args, labelsArg(sel.within))
	}
	if len(sel.has) != 0 {
		if s.postgres {
			b.WriteString(" AND labels @> CAST(? AS jsonb)")
		} else {
			b.WriteString(" AND NOT EXISTS (SELECT 1 FROM json_each(?) h WHERE h.value NOT IN (SELECT value FROM json_each(labels)))")
		}
		args = append(args, labelsArg(sel.has))
	}
	if sel.skipOverdue {
		b.WriteString(" AND (deadline IS NULL OR deadline > ?)")
		args = append(args, s.db.Dialect().TimeArg(now))
	}
	return b.String(), args
}

// heads returns the query that reads the first limit processes after the
// cursor ID, in ID order, that meet cond and have one of subjects. It reads
// the head of each subject on its own from the open-process index, and merges
// them: a single subject IN (...) in ID order walks the backlog of every
// other subject.
func (s *SQLStore) heads(cond string, args []any, subjects []string, after string, limit int) (string, []any) {
	const order = " ORDER BY id LIMIT ?"
	var branches []string
	var all []any
	// A long list shares branches: SQLite caps the terms of a UNION.
	for group := range slices.Chunk(subjects, 1+len(subjects)/100) {
		// The literal conditions let the planner use the partial index.
		b := "SELECT * FROM (SELECT " + s.cols + " FROM " + s.table + " WHERE " + cond +
			" AND id > ? AND ended_at IS NULL AND subject IN (" + placeholders(len(group)) + ")"
		if !slices.Contains(group, "") {
			b += " AND subject <> ''"
		}
		branches = append(branches, b+order+") b")
		all = append(append(all, args...), after)
		for _, sub := range group {
			all = append(all, sub)
		}
		all = append(all, limit)
	}
	return strings.Join(branches, " UNION ALL ") + order, append(all, limit)
}

func (w *sqlTx) next(ctx context.Context, kind string, states []State, now time.Time, sel selector) (record, error) {
	s := w.s
	cond, args := s.claimable(kind, states, now, sel)
	from := "SELECT " + s.cols + " FROM " + s.table + " WHERE " + cond
	lock := ""
	if s.postgres {
		lock = " FOR UPDATE SKIP LOCKED"
	}
	noWork := errs.Errorf("%w: %s", ErrNoWork, kind)
	if sel.match == nil {
		query, args := from+" AND id > ?", append(args, sel.after)
		if len(sel.subjects) != 0 {
			query += " AND subject IN (" + placeholders(len(sel.subjects)) + ")"
			for _, sub := range sel.subjects {
				args = append(args, sub)
			}
		}
		return s.one(ctx, w.tx, noWork, query+" ORDER BY id LIMIT 1"+lock, args...)
	}
	// Read candidates without locking them, and lock only the one that
	// matches, checking again that it is still claimable.
	after := sel.after
	for examined := 0; examined < sel.scan; {
		limit := min(sel.scan-examined, 50)
		query, qargs := from+" AND id > ? ORDER BY id LIMIT ?", append(slices.Clip(args), after, limit)
		if len(sel.subjects) != 0 {
			query, qargs = s.heads(cond, args, sel.subjects, after, limit)
		}
		rows, err := s.many(ctx, w.tx, query, qargs...)
		if err != nil {
			return record{}, err
		}
		for _, r := range rows {
			examined++
			after = r.ID
			if ok, err := sel.match(r); err != nil || !ok {
				if err != nil {
					return record{}, err
				}
				continue
			}
			locked, err := s.one(ctx, w.tx, noWork, from+" AND id = ?"+lock, append(slices.Clip(args), r.ID)...)
			if errors.Is(err, ErrNoWork) {
				continue // claimed or locked by another transaction meanwhile
			}
			if err != nil {
				return record{}, err
			}
			if ok, err := sel.match(locked); err != nil || ok {
				return locked, err
			}
		}
		if len(rows) < limit {
			return record{}, noWork
		}
	}
	return record{}, &ScanError{After: after, err: noWork}
}

func (w *sqlTx) stage(ctx context.Context, msgs []dove.Message) error {
	if len(msgs) == 0 {
		return nil
	}
	if w.s.outbox == nil {
		return invalid("messages staged without an outbox")
	}
	if err := w.s.outbox.Publisher(w.tx).Publish(ctx, msgs...); err != nil {
		return errs.Wrap(err, "tide: stage messages")
	}
	if !w.woken {
		w.woken = true
		w.afterCommit(ctx, func(context.Context) { w.s.outbox.Wake() })
	}
	return nil
}

func (w *sqlTx) afterCommit(ctx context.Context, fn func(context.Context)) {
	w.s.db.AfterCommit(ctx, fn)
}
