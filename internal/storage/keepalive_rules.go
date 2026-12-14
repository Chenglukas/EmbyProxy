package storage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
)

// KeepaliveRuleState records the last execution of one keepalive rule on one
// node. Rules are configured per node (Node.KeepaliveRules) while the run
// history lives here so that renaming or reordering rules never loses progress.
type KeepaliveRuleState struct {
	Node       string `json:"node"`
	RuleID     string `json:"ruleId"`
	LastRunTS  int64  `json:"lastRunTs"`
	LastStatus string `json:"lastStatus"` // ok | failed | skipped
	LastError  string `json:"lastError,omitempty"`
	LastDetail string `json:"lastDetail,omitempty"`
}

func keepaliveRuleStateKey(node, ruleID string) string {
	return node + "\x00" + ruleID
}

// ListKeepaliveRuleStates returns every stored rule state keyed by
// node + NUL + ruleID.
func (s *Store) ListKeepaliveRuleStates(ctx context.Context) (map[string]KeepaliveRuleState, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT node, rule_id, last_run_ts, last_status, last_error, last_detail FROM keepalive_rule_state`)
	if err != nil {
		return nil, fmt.Errorf("list keepalive rule states: %w", err)
	}
	defer rows.Close()
	out := map[string]KeepaliveRuleState{}
	for rows.Next() {
		var st KeepaliveRuleState
		if err := rows.Scan(&st.Node, &st.RuleID, &st.LastRunTS, &st.LastStatus, &st.LastError, &st.LastDetail); err != nil {
			return nil, fmt.Errorf("scan keepalive rule state: %w", err)
		}
		out[keepaliveRuleStateKey(st.Node, st.RuleID)] = st
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate keepalive rule states: %w", err)
	}
	return out, nil
}

// SetKeepaliveRuleState upserts one rule result.
func (s *Store) SetKeepaliveRuleState(ctx context.Context, st KeepaliveRuleState) error {
	_, err := s.db.ExecContext(ctx, `
INSERT INTO keepalive_rule_state (node, rule_id, last_run_ts, last_status, last_error, last_detail)
VALUES (?, ?, ?, ?, ?, ?)
ON CONFLICT(node, rule_id) DO UPDATE SET
	last_run_ts = excluded.last_run_ts,
	last_status = excluded.last_status,
	last_error = excluded.last_error,
	last_detail = excluded.last_detail`,
		st.Node, st.RuleID, st.LastRunTS, st.LastStatus, st.LastError, st.LastDetail)
	if err != nil {
		return fmt.Errorf("set keepalive rule state: %w", err)
	}
	return nil
}

// DeleteKeepaliveRuleStates drops the history of rules that no longer exist on
// a node, so a deleted rule cannot keep showing up in the UI.
func (s *Store) DeleteKeepaliveRuleStates(ctx context.Context, node string, keep []string) error {
	existing, err := s.ListKeepaliveRuleStates(ctx)
	if err != nil {
		return err
	}
	keepSet := map[string]struct{}{}
	for _, id := range keep {
		keepSet[id] = struct{}{}
	}
	for _, st := range existing {
		if st.Node != node {
			continue
		}
		if _, ok := keepSet[st.RuleID]; ok {
			continue
		}
		if _, err := s.db.ExecContext(ctx, `DELETE FROM keepalive_rule_state WHERE node = ? AND rule_id = ?`, node, st.RuleID); err != nil && !errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("delete keepalive rule state: %w", err)
		}
	}
	return nil
}
