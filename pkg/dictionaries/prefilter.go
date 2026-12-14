package dictionaries

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"slices"

	"bifract/pkg/sqlquote"
)

// A REGEXP_TREE runs every (?i) expression through RE2 on every row; a pattern
// list ClickHouse can compile for multiMatchAny is screened with one Hyperscan
// pass first. pattern_prefilter records that the list's own key compiled and
// pattern_prefilter_keys which regex key columns did; pattern_rev, bumped by
// every write, keeps a probe from vouching for rows it did not see.

// patternArraySQL is a scalar subquery for a pattern list's expressions, read
// from the same rows its dictionary loads.
func (m *Manager) patternArraySQL(id, keyCol string) string {
	return fmt.Sprintf("(SELECT groupArray(%s) %s)", sqlquote.Ident(keyCol), m.liveRows(id, keyCol))
}

// probeSQL compiles the expressions in one of a list's key columns. Where
// replicas can lag, it reads every replica: a query reads any one of them, and
// any subset of a list that compiles also compiles.
func (m *Manager) probeSQL(dict *Dictionary, keyCol string) string {
	if !m.replicated {
		return "SELECT multiMatchAny('', " + m.patternArraySQL(dict.ID, keyCol) + ")"
	}
	from := m.ch.Topology().FanoutSystemTableArgs(sqlquote.Ident(m.chDB), sqlquote.Ident(chTableName(dict.ID)))
	return fmt.Sprintf("SELECT multiMatchAny('', (SELECT groupUniqArray(%s) FROM %s WHERE notEmpty(%s)))",
		sqlquote.Ident(keyCol), from, sqlquote.Ident(keyCol))
}

// invalidatePrefilter withdraws a pattern list's screen before its expressions
// change.
func (m *Manager) invalidatePrefilter(ctx context.Context, dict *Dictionary) error {
	if NormalizeKind(dict.Kind) != KindPattern {
		return nil
	}
	if _, err := m.pg.Exec(ctx, `UPDATE dictionaries SET pattern_prefilter = false, pattern_prefilter_keys = '[]', pattern_rev = pattern_rev + 1 WHERE id = $1`, dict.ID); err != nil {
		return fmt.Errorf("failed to withdraw the pattern prefilter: %w", err)
	}
	return nil
}

// refreshPrefilter asks ClickHouse, in the background, to compile each of a
// pattern list's regex key columns and records which it could. A large list
// takes tens of seconds to compile; the rev check makes a late verdict harmless.
func (m *Manager) refreshPrefilter(ctx context.Context, dict *Dictionary) {
	if NormalizeKind(dict.Kind) != KindPattern || dict.KeyColumn == "" {
		return
	}
	d := *dict
	d.Columns = slices.Clone(dict.Columns)
	m.background(func() { m.probePrefilter(context.WithoutCancel(ctx), &d) })
}

// probePrefilter is refreshPrefilter's work. Best effort: without a verdict the
// list is only slower.
func (m *Manager) probePrefilter(ctx context.Context, dict *Dictionary) {
	var rev int64
	if err := m.pg.QueryRow(ctx, `SELECT pattern_rev FROM dictionaries WHERE id = $1`, dict.ID).Scan(&rev); err != nil {
		log.Printf("[Dictionaries] prefilter %s: %v", dict.ID, err)
		return
	}
	compiles := func(keyCol string) bool {
		if _, err := m.ch.QuerySchema(ctx, m.probeSQL(dict, keyCol)); err != nil {
			log.Printf("[Dictionaries] %s: no Hyperscan prefilter on %q, lookups use the dictionary alone: %v", dict.ID, keyCol, err)
			return false
		}
		return true
	}
	primary := compiles(dict.KeyColumn)
	keys := []string{}
	for _, c := range regexKeyColumns(dict.Kind, dict.KeyColumn, dict.Columns) {
		if compiles(c) {
			keys = append(keys, c)
		}
	}
	keysJSON, _ := json.Marshal(keys)
	if _, err := m.pg.Exec(ctx, `UPDATE dictionaries SET pattern_prefilter = $2, pattern_prefilter_keys = $3 WHERE id = $1 AND pattern_rev = $4`,
		dict.ID, primary, keysJSON, rev); err != nil {
		log.Printf("[Dictionaries] prefilter %s: %v", dict.ID, err)
	}
}
