package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync/atomic"
	"time"
)

// ---- placements ----

type sqlitePlacements struct{ db *sql.DB }

func (s *sqlitePlacements) Upsert(ctx context.Context, p Placement) error {
	_, err := s.db.ExecContext(ctx,
		`INSERT INTO model_placements(node_id, model_id, status, last_seen, cold)
		 VALUES(?,?,?,?,?)
		 ON CONFLICT(node_id, model_id) DO UPDATE SET
		   status=excluded.status,
		   last_seen=excluded.last_seen,
		   cold=excluded.cold`,
		p.NodeID, p.ModelID, p.Status, p.LastSeen.Unix(), boolToInt(p.Cold))
	return err
}

func (s *sqlitePlacements) GetByModel(ctx context.Context, modelID string) ([]Placement, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT node_id, model_id, status, last_seen, cold FROM model_placements
		 WHERE model_id = ? AND status = 'ready'`, modelID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanPlacements(rows)
}

func (s *sqlitePlacements) Holders(ctx context.Context, modelID string) ([]Holder, error) {
	ps, err := s.GetByModel(ctx, modelID)
	if err != nil {
		return nil, err
	}
	out := make([]Holder, 0, len(ps))
	for _, p := range ps {
		h := Holder{NodeID: p.NodeID}
		// A row that cannot be read is a node nobody may be sent to, as one that is gone.
		if n, err := (&sqliteNodes{db: s.db}).Get(ctx, p.NodeID); err == nil && n != nil {
			h.node = new(atomic.Pointer[Node])
			h.node.Store(n)
		}
		out = append(out, h)
	}
	return out, nil
}

func (s *sqlitePlacements) All(ctx context.Context) ([]Placement, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT node_id, model_id, status, last_seen, cold FROM model_placements`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanPlacements(rows)
}

func (s *sqlitePlacements) GetByNode(ctx context.Context, nodeID string) ([]Placement, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT node_id, model_id, status, last_seen, cold FROM model_placements
		 WHERE node_id = ?`, nodeID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanPlacements(rows)
}

// PlacementDraining marks a placement the leader is taking out of rotation:
// GetByModel does not return it, so the router sends it nothing new, while
// requests already on it finish.
const PlacementDraining = "draining"

// PlacementReleased marks a placement the leader unloaded from a worker
// whose engine keeps the weights installed (a finished model move off such a
// worker): the worker still lists the model, and the leader must not route
// to it — the engine would load it again on the first request. Unlike a
// drain it is not tied to one leader process, so a leader start does not
// lift it. It ends by itself: ReplaceForNode carries it only while the worker
// reports the model as not in memory (Placement.Cold), so a deliberate load
// there, from anyone, makes the row `ready` again; and it goes with the row
// when the weights are removed.
const PlacementReleased = "released"

// ReplaceForNode atomically replaces the placement set for a node — what a
// worker reports as loaded on every heartbeat — with one thing carried over:
// a row marked PlacementDraining keeps that mark while its model stays in the
// set. The mark is the leader's word (SetStatus), not something a worker
// reports, so the report must not erase it; it ends when SetStatus sets the
// row back, or when the model leaves the worker's report and the row goes
// with it. Read and write share one transaction, so a mark set a moment
// before a heartbeat is never lost to it. A PlacementReleased mark is carried
// the same way, but only onto a row the worker reports as cold.
func (s *sqlitePlacements) ReplaceForNode(ctx context.Context, nodeID string, ps []Placement) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	marked := map[string]string{} // model → the leader's mark on its row
	if len(ps) > 0 {
		rows, err := tx.QueryContext(ctx,
			`SELECT model_id, status FROM model_placements WHERE node_id = ? AND status IN (?, ?)`,
			nodeID, PlacementDraining, PlacementReleased)
		if err != nil {
			return err
		}
		for rows.Next() {
			var id, mark string
			if err := rows.Scan(&id, &mark); err != nil {
				_ = rows.Close()
				return err
			}
			marked[id] = mark
		}
		if err := rows.Close(); err != nil {
			return err
		}
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM model_placements WHERE node_id = ?`, nodeID); err != nil {
		return err
	}
	for _, p := range ps {
		status := carriedStatus(marked[p.ModelID], p)
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO model_placements(node_id, model_id, status, last_seen, cold) VALUES(?,?,?,?,?)
			 ON CONFLICT(node_id, model_id) DO UPDATE SET
			   status=excluded.status, last_seen=excluded.last_seen, cold=excluded.cold`,
			p.NodeID, p.ModelID, status, p.LastSeen.Unix(), boolToInt(p.Cold)); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// carriedStatus is the status a worker's report p gets when the row it
// replaces carried the leader's mark ("" = none).
func carriedStatus(mark string, p Placement) string {
	if mark == PlacementDraining || mark == PlacementReleased && p.Cold {
		return mark
	}
	return p.Status
}

func (s *sqlitePlacements) Delete(ctx context.Context, nodeID, modelID string) error {
	_, err := s.db.ExecContext(ctx,
		`DELETE FROM model_placements WHERE node_id = ? AND model_id = ?`, nodeID, modelID)
	return err
}

func (s *sqlitePlacements) SetStatus(ctx context.Context, nodeID, modelID, status string) error {
	res, err := s.db.ExecContext(ctx,
		`UPDATE model_placements SET status = ?, last_seen = ? WHERE node_id = ? AND model_id = ?`,
		status, time.Now().Unix(), nodeID, modelID)
	if err != nil {
		return fmt.Errorf("set placement status: %w", err)
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return fmt.Errorf("no placement for %s on %s", modelID, nodeID)
	}
	return nil
}

func (s *sqlitePlacements) ResetStatus(ctx context.Context, from, to string) (int64, error) {
	res, err := s.db.ExecContext(ctx, `UPDATE model_placements SET status = ? WHERE status = ?`, to, from)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

func scanPlacements(rows *sql.Rows) ([]Placement, error) {
	var out []Placement
	for rows.Next() {
		var p Placement
		var ts, cold int64
		if err := rows.Scan(&p.NodeID, &p.ModelID, &p.Status, &ts, &cold); err != nil {
			return nil, err
		}
		p.LastSeen = time.Unix(ts, 0)
		p.Cold = cold != 0
		out = append(out, p)
	}
	return out, rows.Err()
}

// ---- desired placements ----

type sqliteDesiredPlacements struct{ db *sql.DB }

func (s *sqliteDesiredPlacements) Upsert(ctx context.Context, d DesiredPlacement) error {
	if d.CreatedAt.IsZero() {
		d.CreatedAt = time.Now()
	}
	_, err := s.db.ExecContext(ctx,
		`INSERT INTO desired_placements(node_id, model_id, priority, pinned, created_at)
		 VALUES(?,?,?,?,?)
		 ON CONFLICT(node_id, model_id) DO UPDATE SET
		   priority=excluded.priority,
		   pinned=excluded.pinned`,
		d.NodeID, d.ModelID, d.Priority, boolToInt(d.Pinned), d.CreatedAt.Unix())
	if err != nil {
		return fmt.Errorf("upsert desired placement: %w", err)
	}
	return nil
}

func (s *sqliteDesiredPlacements) Get(ctx context.Context, nodeID, modelID string) (*DesiredPlacement, error) {
	row := s.db.QueryRowContext(ctx,
		`SELECT node_id, model_id, priority, pinned, created_at
		 FROM desired_placements WHERE node_id = ? AND model_id = ?`, nodeID, modelID)
	var d DesiredPlacement
	var pinned int
	var created int64
	if err := row.Scan(&d.NodeID, &d.ModelID, &d.Priority, &pinned, &created); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		return nil, fmt.Errorf("scan desired placement: %w", err)
	}
	d.Pinned = pinned != 0
	d.CreatedAt = time.Unix(created, 0)
	return &d, nil
}

func (s *sqliteDesiredPlacements) ListByNode(ctx context.Context, nodeID string) ([]DesiredPlacement, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT node_id, model_id, priority, pinned, created_at
		 FROM desired_placements WHERE node_id = ?
		 ORDER BY priority DESC, created_at ASC`, nodeID)
	if err != nil {
		return nil, fmt.Errorf("query desired placements: %w", err)
	}
	defer rows.Close()
	var out []DesiredPlacement
	for rows.Next() {
		var d DesiredPlacement
		var pinned int
		var created int64
		if err := rows.Scan(&d.NodeID, &d.ModelID, &d.Priority, &pinned, &created); err != nil {
			return nil, fmt.Errorf("scan desired placement: %w", err)
		}
		d.Pinned = pinned != 0
		d.CreatedAt = time.Unix(created, 0)
		out = append(out, d)
	}
	return out, rows.Err()
}

func (s *sqliteDesiredPlacements) Delete(ctx context.Context, nodeID, modelID string) error {
	_, err := s.db.ExecContext(ctx,
		`DELETE FROM desired_placements WHERE node_id = ? AND model_id = ?`, nodeID, modelID)
	return err
}
