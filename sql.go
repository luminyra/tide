package tide

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strconv"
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
// Calls join the cask transaction their context carries, or the *sql.Tx
// set with [WithTx], and otherwise run in a cask transaction of their own.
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
	"result, reason, created_at, updated_at, ended_at"

// NewSQLStore returns a store on db. Apply [SQLStore.Schema] before use.
func NewSQLStore(db *cask.DB, cfg SQLConfig) (*SQLStore, error) {
	if db == nil {
		return nil, invalid("nil cask DB")
	}
	s := &SQLStore{db: db, outbox: cfg.Outbox, table: cfg.Table, cols: columns}
	switch name := db.Dialect().Name(); name {
	case "postgresql":
		s.postgres = true
	case "sqlite":
	default:
		return nil, invalid("unsupported dialect %q", name)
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
	return []string{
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
	UNIQUE (kind, idempotency_key)
)`,
		`CREATE INDEX IF NOT EXISTS ` + i + `_state ON ` + t + ` (kind, state, id)`,
		`CREATE INDEX IF NOT EXISTS ` + i + `_subject ON ` + t + ` (kind, subject, id) WHERE subject <> ''`,
		`CREATE INDEX IF NOT EXISTS ` + i + `_deadline ON ` + t + ` (deadline) WHERE ended_at IS NULL AND deadline IS NOT NULL`,
		`CREATE INDEX IF NOT EXISTS ` + i + `_lease ON ` + t + ` (lease_expires) WHERE ended_at IS NULL AND lease_expires IS NOT NULL`,
	}
}

// rebind turns ? placeholders into $n on PostgreSQL. tide's statements hold
// no other question marks.
func (s *SQLStore) rebind(query string) string {
	if !s.postgres {
		return query
	}
	var b strings.Builder
	n := 0
	for _, c := range query {
		if c == '?' {
			n++
			b.WriteByte('$')
			b.WriteString(strconv.Itoa(n))
			continue
		}
		b.WriteRune(c)
	}
	return b.String()
}

func (s *SQLStore) timeArg(t time.Time) any {
	if t.IsZero() {
		return nil
	}
	if s.postgres {
		return t.UTC()
	}
	return t.UnixMicro()
}

func jsonArg(b []byte) any {
	if b == nil {
		return nil
	}
	return string(b)
}

// dbTime scans a TIMESTAMPTZ or a SQLite integer of microseconds.
type dbTime struct{ t *time.Time }

func (d dbTime) Scan(src any) error {
	switch v := src.(type) {
	case nil:
		*d.t = time.Time{}
	case time.Time:
		*d.t = v.UTC()
	case int64:
		*d.t = time.UnixMicro(v).UTC()
	default:
		return fmt.Errorf("tide: cannot scan %T into a time", src)
	}
	return nil
}

type rowScanner interface{ Scan(dest ...any) error }

func scanRecord(row rowScanner) (record, error) {
	var r record
	var state string
	err := row.Scan(&r.ID, &r.Kind, &r.Key, &r.Subject, &state, &r.Event, &r.Version, &r.Data,
		dbTime{&r.Deadline}, &r.LeaseOwner, &r.LeaseGeneration, dbTime{&r.LeaseExpires}, &r.Attempts,
		&r.Progress, &r.ExternalID, &r.Checkpoint, &r.Result, &r.Reason,
		dbTime{&r.Created}, dbTime{&r.Updated}, dbTime{&r.Ended})
	r.State = State(state)
	return r, err
}

func (s *SQLStore) querier(ctx context.Context) cask.Querier {
	if tx := s.db.TxOf(ctx); tx != nil {
		return tx
	}
	if tx := txFrom(ctx); tx != nil {
		return tx
	}
	return s.db.Pool()
}

func (s *SQLStore) tx(ctx context.Context, fn func(context.Context, writer) error) error {
	if tx := s.db.TxOf(ctx); tx != nil {
		return fn(ctx, &sqlTx{s: s, tx: tx, cask: true})
	}
	if tx := txFrom(ctx); tx != nil {
		w := &sqlTx{s: s, tx: tx}
		if err := fn(ctx, w); err != nil {
			return err
		}
		for _, f := range w.after {
			f(ctx)
		}
		return nil
	}
	return s.db.Tx(ctx, func(ctx context.Context) error {
		return fn(ctx, &sqlTx{s: s, tx: s.db.TxOf(ctx), cask: true})
	})
}

func (s *SQLStore) one(ctx context.Context, q cask.Querier, notFoundErr error, query string, args ...any) (record, error) {
	r, err := scanRecord(q.QueryRowContext(ctx, s.rebind(query), args...))
	if errors.Is(err, sql.ErrNoRows) {
		return record{}, notFoundErr
	}
	if err != nil {
		return record{}, errs.Wrap(err, "tide: read process")
	}
	return r, nil
}

func (s *SQLStore) get(ctx context.Context, kind, id string) (record, error) {
	return s.one(ctx, s.querier(ctx), notFound(kind, id),
		"SELECT "+s.cols+" FROM "+s.table+" WHERE id = ? AND kind = ?", id, kind)
}

func (s *SQLStore) byKey(ctx context.Context, kind, key string) (record, error) {
	return s.byKeyOn(ctx, s.querier(ctx), kind, key)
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
	b.WriteString(" ORDER BY id LIMIT ?")
	args = append(args, limit)
	return s.many(ctx, s.querier(ctx), b.String(), args...)
}

func (s *SQLStore) many(ctx context.Context, q cask.Querier, query string, args ...any) ([]record, error) {
	rows, err := q.QueryContext(ctx, s.rebind(query), args...)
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

func (s *SQLStore) due(ctx context.Context, now time.Time, targets []target, limit int) ([]ref, error) {
	var b strings.Builder
	var args []any
	b.WriteString("SELECT kind, id FROM " + s.table + " WHERE ended_at IS NULL AND (")
	for i, t := range targets {
		if i > 0 {
			b.WriteString(" OR ")
		}
		b.WriteString("(kind = ? AND (")
		args = append(args, t.kind)
		var conds []string
		if len(t.deadline) != 0 {
			conds = append(conds, "(deadline <= ? AND state IN ("+placeholders(len(t.deadline))+"))")
			args = append(args, s.timeArg(now))
			for _, st := range t.deadline {
				args = append(args, string(st))
			}
		}
		if len(t.expiry) != 0 {
			conds = append(conds, "(lease_expires <= ? AND state IN ("+placeholders(len(t.expiry))+"))")
			args = append(args, s.timeArg(now))
			for _, st := range t.expiry {
				args = append(args, string(st))
			}
		}
		b.WriteString(strings.Join(conds, " OR ") + "))")
	}
	b.WriteString(") ORDER BY id LIMIT ?")
	args = append(args, limit)
	rows, err := s.querier(ctx).QueryContext(ctx, s.rebind(b.String()), args...)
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
	cask  bool // the transaction is cask's, which runs afterCommit callbacks
	after []func(context.Context)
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
	res, err := w.tx.ExecContext(ctx, s.rebind("INSERT INTO "+s.table+" ("+s.cols+") VALUES ("+placeholders(21)+
		") ON CONFLICT (kind, idempotency_key) DO NOTHING"),
		r.ID, r.Kind, r.Key, r.Subject, string(r.State), r.Event, r.Version, string(r.Data),
		s.timeArg(r.Deadline), r.LeaseOwner, r.LeaseGeneration, s.timeArg(r.LeaseExpires), r.Attempts,
		jsonArg(r.Progress), r.ExternalID, r.Checkpoint, jsonArg(r.Result), r.Reason,
		s.timeArg(r.Created), s.timeArg(r.Updated), s.timeArg(r.Ended))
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
		// A concurrent Start committed a process this snapshot cannot see.
		return record{}, false, errs.Errorf("%w: %s with key %s", ErrConflict, r.Kind, r.Key)
	}
	return existing, false, err
}

func (w *sqlTx) update(ctx context.Context, r record, prev int64) error {
	s := w.s
	res, err := w.tx.ExecContext(ctx, s.rebind("UPDATE "+s.table+" SET state = ?, event = ?, version = ?, data = ?, "+
		"deadline = ?, lease_owner = ?, lease_generation = ?, lease_expires = ?, attempts = ?, progress = ?, "+
		"external_id = ?, checkpoint = ?, result = ?, reason = ?, updated_at = ?, ended_at = ? "+
		"WHERE id = ? AND version = ?"),
		string(r.State), r.Event, r.Version, string(r.Data), s.timeArg(r.Deadline), r.LeaseOwner,
		r.LeaseGeneration, s.timeArg(r.LeaseExpires), r.Attempts, jsonArg(r.Progress), r.ExternalID,
		r.Checkpoint, jsonArg(r.Result), r.Reason, s.timeArg(r.Updated), s.timeArg(r.Ended), r.ID, prev)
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

func (w *sqlTx) next(ctx context.Context, kind string, states []State, now time.Time) (record, error) {
	s := w.s
	args := []any{kind}
	for _, st := range states {
		args = append(args, string(st))
	}
	args = append(args, s.timeArg(now))
	lock := ""
	if s.postgres {
		lock = " FOR UPDATE SKIP LOCKED"
	}
	return s.one(ctx, w.tx, errs.Errorf("%w: %s", ErrNoWork, kind),
		"SELECT "+s.cols+" FROM "+s.table+" WHERE kind = ? AND state IN ("+placeholders(len(states))+
			") AND (lease_owner = '' OR lease_expires <= ?) ORDER BY id LIMIT 1"+lock, args...)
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
	if w.cask {
		w.s.db.AfterCommit(ctx, fn)
		return
	}
	w.after = append(w.after, fn)
}
