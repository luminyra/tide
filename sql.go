package tide

import (
	"cmp"
	"context"
	"database/sql"
	"encoding/json/v2"
	"errors"
	"slices"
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
// Calls join the cask transaction their context carries, and otherwise run
// in a cask transaction of their own.
type SQLStore struct {
	db       *cask.DB
	outbox   Outbox
	postgres bool
	table    string
	index    string
}

const columns = "id, kind, idempotency_key, subject, state, event, version, data, deadline, " +
	"lease_owner, lease_generation, lease_expires, attempts, progress, external_id, checkpoint, " +
	"result, reason, created_at, updated_at, ended_at, labels"

// NewSQLStore returns a store on db. Create its table with
// [SQLStore.CreateTables], or add [SQLStore.Schema] to your migrations.
func NewSQLStore(db *cask.DB, cfg SQLConfig) (*SQLStore, error) {
	if db == nil {
		return nil, invalid("nil cask DB")
	}
	s := &SQLStore{db: db, outbox: cfg.Outbox, table: cmp.Or(cfg.Table, "tide_process")}
	switch d := db.Dialect(); {
	case d.Is(cask.Postgres):
		s.postgres = true
	case d.Is(cask.SQLite):
	default:
		return nil, invalid("unsupported dialect %q", d.Name())
	}
	_, base, err := cask.SplitName(s.table, 0)
	if err != nil {
		return nil, invalid("table: %v", err)
	}
	s.index = base
	return s, nil
}

// Schema returns the statements that create the table and its indexes, if
// they do not exist, one per element. Put them in a migration, or run
// [SQLStore.CreateTables].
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

// CreateTables runs the statements of [SQLStore.Schema], in the transaction
// in ctx if there is one. Prefer a migration in production: processes that
// create the table at the same moment can fail on PostgreSQL.
func (s *SQLStore) CreateTables(ctx context.Context) error {
	for _, stmt := range s.Schema() {
		if _, err := s.db.Exec(ctx, stmt); err != nil {
			return errs.Wrap(err, "tide: create tables")
		}
	}
	return nil
}

func jsonArg(b []byte) any {
	if b == nil {
		return nil
	}
	return string(b)
}

type processRow struct {
	ID, Kind, IdempotencyKey, Subject string
	State                             State
	Event                             string
	Version                           int64
	Data                              []byte
	Deadline                          cask.Time
	LeaseOwner                        string
	LeaseGeneration                   int64
	LeaseExpires                      cask.Time
	Attempts                          int
	Progress                          []byte
	ExternalID, Checkpoint            string
	Result                            []byte
	Reason                            string
	CreatedAt, UpdatedAt, EndedAt     cask.Time
	Labels                            cask.JSON[[]string]
}

func (r processRow) record() record {
	return record{ID: r.ID, Kind: r.Kind, Key: r.IdempotencyKey, Subject: r.Subject, Labels: r.Labels.V, State: r.State, Event: r.Event,
		Version: r.Version, Data: r.Data, Deadline: r.Deadline.Time, LeaseOwner: r.LeaseOwner, LeaseGeneration: r.LeaseGeneration,
		LeaseExpires: r.LeaseExpires.Time, Attempts: r.Attempts, Progress: r.Progress, ExternalID: r.ExternalID, Checkpoint: r.Checkpoint,
		Result: r.Result, Reason: r.Reason, Created: r.CreatedAt.Time, Updated: r.UpdatedAt.Time, Ended: r.EndedAt.Time}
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

func (s *SQLStore) one(ctx context.Context, notFoundErr error, query string, args cask.Args) (record, error) {
	r, err := s.db.Get[processRow](ctx, query, args)
	if errors.Is(err, cask.ErrNotFound) {
		return record{}, notFoundErr
	}
	if err != nil {
		return record{}, errs.Wrap(err, "tide: read process")
	}
	return r.record(), nil
}

func (s *SQLStore) get(ctx context.Context, kind, id string) (record, error) {
	return s.byID(ctx, kind, id, "")
}

func (s *SQLStore) byID(ctx context.Context, kind, id, lock string) (record, error) {
	return s.one(ctx, notFound(kind, id),
		"SELECT "+columns+" FROM "+s.table+" WHERE id = @id AND kind = @kind"+lock, cask.Args{"id": id, "kind": kind})
}

func (s *SQLStore) byKey(ctx context.Context, kind, key string) (record, error) {
	return s.one(ctx, errs.Errorf("%w: %s with key %s", ErrNotFound, kind, key),
		"SELECT "+columns+" FROM "+s.table+" WHERE kind = @kind AND idempotency_key = @key", cask.Args{"kind": kind, "key": key})
}

func (s *SQLStore) list(ctx context.Context, kind string, q Query, after string, limit int) ([]record, error) {
	query := "SELECT " + columns + " FROM " + s.table + " WHERE kind = @kind AND id > @after"
	if len(q.States) != 0 {
		query += " AND state IN (@states)"
	}
	if q.Subject != "" {
		query += " AND subject = @subject"
	}
	if q.LeaseOwner != "" {
		query += " AND lease_owner = @owner"
	}
	if !q.LeaseExpiresBy.IsZero() {
		query += " AND lease_expires <= @expires"
	}
	return s.many(ctx, query+" ORDER BY id LIMIT @limit", cask.Args{
		"expires": cask.Time{Time: q.LeaseExpiresBy},
		"kind":    kind, "after": after, "states": q.States, "subject": q.Subject, "owner": q.LeaseOwner, "limit": limit,
	})
}

func (s *SQLStore) many(ctx context.Context, query string, args cask.Args) ([]record, error) {
	rows, err := s.db.List[processRow](ctx, query, args)
	if err != nil {
		return nil, errs.Wrap(err, "tide: list processes")
	}
	out := make([]record, len(rows))
	for i, r := range rows {
		out[i] = r.record()
	}
	return out, nil
}

func placeholders(n int) string {
	return strings.TrimSuffix(strings.Repeat("?, ", n), ", ")
}

func (s *SQLStore) due(ctx context.Context, now time.Time, targets []target, after string, limit int) ([]ref, error) {
	args := cask.Args{"after": after, "now": cask.Time{Time: now}, "limit": limit}
	var kinds []string
	for i, t := range targets {
		n := strconv.Itoa(i)
		args["kind"+n], args["deadline"+n], args["expiry"+n] = t.kind, t.deadline, t.expiry
		var conds []string
		if len(t.deadline) != 0 {
			conds = append(conds, "(deadline <= @now AND state IN (@deadline"+n+"))")
		}
		if len(t.expiry) != 0 {
			conds = append(conds, "(lease_expires <= @now AND state IN (@expiry"+n+"))")
		}
		kinds = append(kinds, "(kind = @kind"+n+" AND ("+strings.Join(conds, " OR ")+"))")
	}
	type row struct{ Kind, ID string }
	rows, err := s.db.List[row](ctx, "SELECT kind, id FROM "+s.table+" WHERE ended_at IS NULL AND id > @after AND ("+
		strings.Join(kinds, " OR ")+") ORDER BY id LIMIT @limit", args)
	if err != nil {
		return nil, errs.Wrap(err, "tide: find due processes")
	}
	out := make([]ref, len(rows))
	for i, r := range rows {
		out[i] = ref{r.Kind, r.ID}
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
	return w.s.byID(ctx, kind, id, w.forUpdate())
}

func (w *sqlTx) insert(ctx context.Context, r record) (record, bool, error) {
	s := w.s
	res, err := w.tx.ExecContext(ctx, s.db.Dialect().Rebind("INSERT INTO "+s.table+" ("+columns+") VALUES ("+placeholders(21)+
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
	existing, err := s.byKey(ctx, r.Kind, r.Key)
	if errors.Is(err, ErrNotFound) {
		_, err := s.db.Get[int](ctx, "SELECT 1 FROM "+s.table+" WHERE id = @id", cask.Args{"id": r.ID})
		if err == nil {
			return record{}, false, invalid("process ID %s already exists", r.ID)
		}
		if !errors.Is(err, cask.ErrNotFound) {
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
func (s *SQLStore) claimable(kind string, states []State, now time.Time, sel selector) (string, cask.Args) {
	args := cask.Args{"kind": kind, "states": states, "now": cask.Time{Time: now}}
	cond := "kind = @kind AND state IN (@states) AND (lease_owner = '' OR lease_expires <= @now)"
	if sel.within != nil {
		if s.postgres {
			cond += " AND labels <@ CAST(@within AS jsonb)"
		} else {
			cond += " AND NOT EXISTS (SELECT 1 FROM json_each(labels) l WHERE l.value NOT IN (SELECT value FROM json_each(@within)))"
		}
		args["within"] = labelsArg(sel.within)
	}
	if len(sel.has) != 0 {
		if s.postgres {
			cond += " AND labels @> CAST(@has AS jsonb)"
		} else {
			cond += " AND NOT EXISTS (SELECT 1 FROM json_each(@has) h WHERE h.value NOT IN (SELECT value FROM json_each(labels)))"
		}
		args["has"] = labelsArg(sel.has)
	}
	if sel.skipOverdue {
		cond += " AND (deadline IS NULL OR deadline > @now)"
	}
	return cond, args
}

// heads returns the query that reads the first @limit processes after the
// cursor ID @after, in ID order, that meet cond and have one of subjects,
// which it adds to args. It reads the head of each subject on its own from
// the open-process index, and merges them: a single subject IN (...) in ID
// order walks the backlog of every other subject.
func (s *SQLStore) heads(cond string, args cask.Args, subjects []string) string {
	const order = " ORDER BY id LIMIT @limit"
	var branches []string
	// A long list shares branches: SQLite caps the terms of a UNION.
	for group := range slices.Chunk(subjects, 1+len(subjects)/100) {
		name := "subjects" + strconv.Itoa(len(branches))
		args[name] = group
		// The literal conditions let the planner use the partial index.
		b := "SELECT * FROM (SELECT " + columns + " FROM " + s.table + " WHERE " + cond +
			" AND id > @after AND ended_at IS NULL AND subject IN (@" + name + ")"
		if !slices.Contains(group, "") {
			b += " AND subject <> ''"
		}
		branches = append(branches, b+order+") b")
	}
	return strings.Join(branches, " UNION ALL ") + order
}

func (w *sqlTx) next(ctx context.Context, kind string, states []State, now time.Time, sel selector) (record, error) {
	s := w.s
	cond, args := s.claimable(kind, states, now, sel)
	from := "SELECT " + columns + " FROM " + s.table + " WHERE " + cond
	lock := ""
	if s.postgres {
		lock = " FOR UPDATE SKIP LOCKED"
	}
	noWork := errs.Errorf("%w: %s", ErrNoWork, kind)
	args["after"] = sel.after
	if sel.match == nil {
		query := from + " AND id > @after"
		if len(sel.subjects) != 0 {
			query += " AND subject IN (@subjects)"
			args["subjects"] = sel.subjects
		}
		return s.one(ctx, noWork, query+" ORDER BY id LIMIT 1"+lock, args)
	}
	// Read candidates without locking them, and lock only the one that
	// matches, checking again that it is still claimable.
	query := from + " AND id > @after ORDER BY id LIMIT @limit"
	if len(sel.subjects) != 0 {
		query = s.heads(cond, args, sel.subjects)
	}
	after := sel.after
	for examined := 0; examined < sel.scan; {
		limit := min(sel.scan-examined, 50)
		args["after"], args["limit"] = after, limit
		rows, err := s.many(ctx, query, args)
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
			args["id"] = r.ID
			locked, err := s.one(ctx, noWork, from+" AND id = @id"+lock, args)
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
