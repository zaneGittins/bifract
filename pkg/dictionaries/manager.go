package dictionaries

import (
	"context"
	"database/sql"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"regexp"
	"slices"
	"strings"
	"time"

	"bifract/pkg/sqlquote"
	"bifract/pkg/storage"
)

// Manager handles dictionary CRUD and ClickHouse dictionary lifecycle.
type Manager struct {
	pg   *storage.PostgresClient
	ch   *storage.ClickHouseClient
	chDB string // ClickHouse database name

	// distributed and ddlCluster come from the deployment topology, which is fixed
	// at construction. They decide whether rows go through a Distributed companion.
	distributed bool
	ddlCluster  string
	// replicated marks shards whose replicas can lag one another.
	replicated bool
	// background runs work that must not hold up the request; tests run it inline.
	background func(func())
}

// NewManager creates a new dictionary manager. The database comes from the client
// rather than a literal: CLICKHOUSE_DB is configurable, and every dictionary source
// query and reload names its database explicitly.
func NewManager(pg *storage.PostgresClient, ch *storage.ClickHouseClient) *Manager {
	m := &Manager{pg: pg, ch: ch, background: func(f func()) { go f() }}
	if ch != nil {
		m.chDB = ch.LogsDatabase()
		m.distributed = ch.Topology().DistributedTables
		m.ddlCluster = ch.Topology().DDLCluster
		m.replicated = ch.Topology().ReplicatedEngines && ch.Topology().FanoutCluster != ""
	}
	return m
}

// invalidInput marks a failure the caller can fix. The handler turns it into a 400
// carrying the reason, instead of a generic 500 the editor can only render as
// "something failed".
type invalidInput struct{ msg string }

func (e invalidInput) Error() string { return e.msg }

func badInput(format string, a ...interface{}) error {
	return invalidInput{fmt.Sprintf(format, a...)}
}

// IsInvalidInput reports whether err is a caller-fixable validation failure.
func IsInvalidInput(err error) bool {
	var e invalidInput
	return errors.As(err, &e)
}

// seqColumn holds each row's position in the editor. The backing table is a
// ReplacingMergeTree sorted by the key column, so without an explicit ordinal a new
// row lands wherever its key happens to sort rather than where the user added it.
const seqColumn = "_bf_seq"

// reservedColumn reports whether a name belongs to Bifract's own bookkeeping.
func reservedColumn(name string) bool {
	return strings.HasPrefix(strings.ToLower(name), "_bf_")
}

// chTableName returns the ClickHouse backing table name for a dictionary ID.
func chTableName(id string) string {
	return "dict_" + strings.ReplaceAll(id, "-", "_")
}

// chDictName returns the primary ClickHouse dictionary object name for a dictionary ID.
func chDictName(id string) string {
	return "lookup_" + strings.ReplaceAll(id, "-", "_")
}

// chDistTableName returns the Distributed companion of a dictionary's backing table.
func chDistTableName(id string) string {
	return chTableName(id) + "_distributed"
}

// chColDictName returns the ClickHouse dictionary name for a secondary key column.
func chColDictName(id, colName string) string {
	return "lookup_" + strings.ReplaceAll(id, "-", "_") + "_by_" + sanitizeColForCH(colName)
}

// sanitizeColForCH converts a column name to a safe ClickHouse identifier component.
func sanitizeColForCH(s string) string {
	var b strings.Builder
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '_' {
			b.WriteRune(r)
		} else {
			b.WriteRune('_')
		}
	}
	return b.String()
}

// ---- List / Get ----

// ListDictionaries returns all dictionaries for a fractal or prism (pass one, leave other empty).
// Global dictionaries (is_global=true) are always included regardless of scope.
func (m *Manager) ListDictionaries(ctx context.Context, fractalID, prismID string) ([]*Dictionary, error) {
	var q string
	var arg string
	if prismID != "" {
		q = `SELECT ` + dictColumns + `
		     FROM dictionaries WHERE prism_id = $1 OR is_global = true ORDER BY name ASC`
		arg = prismID
	} else {
		q = `SELECT ` + dictColumns + `
		     FROM dictionaries WHERE fractal_id = $1 OR is_global = true ORDER BY name ASC`
		arg = fractalID
	}
	rows, err := m.pg.Query(ctx, q, arg)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var dicts []*Dictionary
	for rows.Next() {
		d, err := scanDictionary(rows)
		if err != nil {
			return nil, err
		}
		dicts = append(dicts, d)
	}
	return dicts, rows.Err()
}

// GetDictionary returns a single dictionary by ID.
func (m *Manager) GetDictionary(ctx context.Context, id string) (*Dictionary, error) {
	return scanDictionary(m.pg.QueryRow(ctx, `SELECT `+dictColumns+` FROM dictionaries WHERE id = $1`, id))
}

// dictColumns is the column list EVERY dictionary read selects, in the order
// scanDictionary expects. One constant and one scanner, so a new column cannot
// reach one read and miss another.
const dictColumns = `id, name, description, COALESCE(fractal_id::text, ''), COALESCE(prism_id::text, ''), is_global, COALESCE((SELECT f.name FROM fractals f WHERE f.id = dictionaries.fractal_id), (SELECT p.name FROM prisms p WHERE p.id = dictionaries.prism_id), ''), key_column, columns, row_count, case_insensitive_keys, COALESCE(kind, 'value'), COALESCE(created_by, ''), created_at, updated_at, source, source_status`

type rowScanner interface {
	Scan(dest ...any) error
}

// scanDictionary reads one row selected with dictColumns.
func scanDictionary(row rowScanner) (*Dictionary, error) {
	d := &Dictionary{}
	var colsJSON, sourceJSON, statusJSON []byte
	if err := row.Scan(&d.ID, &d.Name, &d.Description, &d.FractalID, &d.PrismID, &d.IsGlobal, &d.HomeName, &d.KeyColumn,
		&colsJSON, &d.RowCount, &d.CaseInsensitiveKeys, &d.Kind, &d.CreatedBy, &d.CreatedAt, &d.UpdatedAt,
		&sourceJSON, &statusJSON); err != nil {
		return nil, err
	}
	if err := json.Unmarshal(colsJSON, &d.Columns); err != nil {
		d.Columns = []DictionaryColumn{}
	}
	if len(sourceJSON) > 0 {
		d.Source = &Source{}
		if err := json.Unmarshal(sourceJSON, d.Source); err != nil {
			return nil, fmt.Errorf("dictionary %s has an unreadable source: %w", d.ID, err)
		}
		d.SourceStatus = &SourceStatus{}
		if len(statusJSON) > 0 {
			_ = json.Unmarshal(statusJSON, d.SourceStatus)
		}
	}
	d.CHTableName = chTableName(d.ID)
	d.CHDictName = chDictName(d.ID)
	return d, nil
}

// GetDictionaryByName returns a dictionary by name within a fractal or prism scope.
// Pass fractalID or prismID (not both). The matching scope column is used for the lookup.

// dictByNameFractalSQL and dictByNamePrismSQL resolve a dictionary by name within
// a scope. Both admit globals, matching ListDictionaryMappings (which match() uses)
// so the two paths agree on what is visible, and the ORDER BY makes a scope-owned
// dictionary shadow a global of the same name.
//
// Two things the SQL has to get right, both of which failed silently in review:
//
//   - The scope id is compared as text on BOTH sides. Using the parameter as a uuid
//     in the WHERE and as text in the ORDER BY leaves its type ambiguous, and
//     Postgres rejects the whole statement at Parse time with "operator does not
//     exist: uuid = text" (lib/pq sends no parameter type OIDs).
//   - The sort key is COALESCEd. A global dictionary is owned by a fractal, so its
//     prism_id is NULL and the comparison yields NULL; DESC defaults to NULLS FIRST,
//     which would sort the global ahead of the scope's own and invert the shadowing.
const dictByNameFractalSQL = `SELECT ` + dictColumns + `
	FROM dictionaries WHERE name = $2 AND (fractal_id::text = $1 OR is_global = true)
	ORDER BY COALESCE(fractal_id::text = $1, false) DESC, created_at ASC LIMIT 1`

const dictByNamePrismSQL = `SELECT ` + dictColumns + `
	FROM dictionaries WHERE name = $2 AND (prism_id::text = $1 OR is_global = true)
	ORDER BY COALESCE(prism_id::text = $1, false) DESC, created_at ASC LIMIT 1`

// The owned-only variants resolve a name WITHOUT the global fallback, for callers
// that write. A global dictionary is owned by one scope and read by all, so
// resolving a name to someone else's global and then writing to it is destructive
// across the fractal boundary: ExecuteDictionaryAction rebuilds the schema and
// TRUNCATEs before refilling, which would wipe the owner's data and hand every
// reader of that global this scope's rows instead.
const dictOwnedByNameFractalSQL = `SELECT ` + dictColumns + `
	FROM dictionaries WHERE name = $2 AND fractal_id::text = $1
	ORDER BY created_at ASC LIMIT 1`

const dictOwnedByNamePrismSQL = `SELECT ` + dictColumns + `
	FROM dictionaries WHERE name = $2 AND prism_id::text = $1
	ORDER BY created_at ASC LIMIT 1`

// GetDictionaryByName resolves a dictionary by name, including one shared globally
// from another scope. Read-only callers want this: a global is meant to be visible
// everywhere. Callers that WRITE must use GetOwnedDictionaryByName instead.
func (m *Manager) GetDictionaryByName(ctx context.Context, fractalID, prismID, name string) (*Dictionary, error) {
	return m.dictionaryByName(ctx, fractalID, prismID, name, dictByNameFractalSQL, dictByNamePrismSQL)
}

// GetOwnedDictionaryByName resolves a dictionary by name within the given scope
// only, never falling back to a global owned elsewhere. Use this before any write:
// see the comment on dictOwnedByNameFractalSQL.
func (m *Manager) GetOwnedDictionaryByName(ctx context.Context, fractalID, prismID, name string) (*Dictionary, error) {
	return m.dictionaryByName(ctx, fractalID, prismID, name, dictOwnedByNameFractalSQL, dictOwnedByNamePrismSQL)
}

func (m *Manager) dictionaryByName(ctx context.Context, fractalID, prismID, name, fractalSQL, prismSQL string) (*Dictionary, error) {
	var q string
	var arg string
	// A global dictionary is owned by one fractal but visible from every scope, so
	// resolution by name has to consider it. Without this a global dictionary was
	// reachable through match() (see ListDictionaryMappings, which has always had
	// the is_global clause) but not by name, so any by-name caller failed with a
	// bare "no rows in result set" from anywhere but the owning fractal.
	//
	// A scope-owned dictionary wins over a global of the same name: ORDER BY puts
	// the exact match first so the local definition shadows the shared one.
	if prismID != "" {
		q = prismSQL
		arg = prismID
	} else {
		q = fractalSQL
		arg = fractalID
	}
	return scanDictionary(m.pg.QueryRow(ctx, q, arg, name))
}

// ---- Create / Update / Delete ----

// CreateDictionary creates a new dictionary scoped to a fractal or prism (pass one, leave other empty).
// If columns is empty, the dictionary starts with no columns and no CH objects; the first column
// added via AddColumn becomes the key and triggers CH table/dictionary creation.
// CreateOptions is what a new dictionary is made from. A struct rather than a
// parameter list: the list had reached nine, and a tenth positional argument is
// how a caller silently passes the wrong one.
type CreateOptions struct {
	FractalID   string
	PrismID     string
	Name        string
	Description string
	KeyColumn   string
	Columns     []DictionaryColumn
	CreatedBy   string
	IsGlobal    bool
	// Kind is KindValue, KindNetwork or KindPattern; empty means a value list.
	Kind string
	// Source, when set, fills the list from a URL. Its columns come from the
	// first load, which CreateDictionary runs before it returns.
	Source *Source
}

func (m *Manager) CreateDictionary(ctx context.Context, opts CreateOptions) (*Dictionary, error) {
	fractalID, prismID := opts.FractalID, opts.PrismID
	name, description := opts.Name, opts.Description
	keyColumn, columns, createdBy, isGlobal := opts.KeyColumn, opts.Columns, opts.CreatedBy, opts.IsGlobal

	kind := NormalizeKind(opts.Kind)
	if !ValidKind(kind) {
		return nil, badInput("unknown list kind %q; expected %q, %q or %q", opts.Kind, KindValue, KindNetwork, KindPattern)
	}
	if err := ValidateColumnsFor(kind, opts.Columns); err != nil {
		return nil, badInput("%s", err.Error())
	}
	var sourceJSON, statusJSON any
	if opts.Source != nil {
		if len(opts.Columns) > 0 {
			return nil, badInput("a list filled from a URL takes its columns from the file")
		}
		if err := opts.Source.normalize(kind); err != nil {
			return nil, err
		}
		sourceJSON, _ = json.Marshal(opts.Source)
		// Marked checked so the scheduler leaves the first load to this call.
		now := time.Now().UTC()
		statusJSON, _ = json.Marshal(SourceStatus{CheckedAt: &now})
	}

	// When columns are provided (e.g. from ExecuteDictionaryAction), ensure the key column is set.
	if len(columns) > 0 {
		if keyColumn == "" {
			keyColumn = columns[0].Name
		}
		hasKey := false
		for _, c := range columns {
			if c.Name == keyColumn {
				hasKey = true
				break
			}
		}
		if !hasKey {
			columns = append([]DictionaryColumn{{Name: keyColumn, Type: "string"}}, columns...)
		}
	}

	colsJSON, err := json.Marshal(columns)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal columns: %w", err)
	}

	var fractalIDPtr, prismIDPtr interface{}
	if prismID != "" {
		prismIDPtr = prismID
	} else {
		fractalIDPtr = fractalID
	}

	var id string
	err = m.pg.QueryRow(ctx,
		`INSERT INTO dictionaries (name, description, fractal_id, prism_id, key_column, columns, is_global, kind, created_by, source, source_status)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11) RETURNING id`,
		name, description, fractalIDPtr, prismIDPtr, keyColumn, colsJSON, isGlobal, kind, storage.NullableUser(createdBy), sourceJSON, statusJSON).Scan(&id)
	if err != nil {
		return nil, fmt.Errorf("failed to insert dictionary: %w", err)
	}

	if opts.Source != nil {
		// errSourceLoading travels with the list: it exists, and fills in the background.
		loadErr := m.firstLoad(ctx, id)
		if loadErr != nil && !errors.Is(loadErr, errSourceLoading) {
			return nil, loadErr
		}
		dict, err := m.GetDictionary(ctx, id)
		if err != nil {
			return nil, err
		}
		return dict, loadErr
	}

	dict, err := m.GetDictionary(ctx, id)
	if err != nil {
		return nil, err
	}

	// Only create CH objects if we have columns. Empty dictionaries get CH objects
	// created when the first column is added.
	if len(columns) > 0 {
		if err := m.createCHObjects(ctx, dict); err != nil {
			_, _ = m.pg.Exec(ctx, `DELETE FROM dictionaries WHERE id = $1`, id)
			return nil, fmt.Errorf("failed to create ClickHouse objects: %w", err)
		}
	}

	return dict, nil
}

// UpdateDictionary updates dictionary metadata (name, description, is_global).
func (m *Manager) UpdateDictionary(ctx context.Context, id, name, description string, isGlobal bool) (*Dictionary, error) {
	_, err := m.pg.Exec(ctx,
		`UPDATE dictionaries SET name = $1, description = $2, is_global = $3 WHERE id = $4`,
		name, description, isGlobal, id)
	if err != nil {
		return nil, err
	}
	return m.GetDictionary(ctx, id)
}

// DeleteDictionary deletes a dictionary and drops its ClickHouse objects. It
// holds the list's source lock, so it never runs under a refresh that would go
// on writing to the tables it drops.
func (m *Manager) DeleteDictionary(ctx context.Context, id string) error {
	return m.withSourceLock(ctx, id, func() error {
		dict, err := m.GetDictionary(ctx, id)
		if err != nil {
			return err
		}
		return m.deleteDictionary(ctx, dict)
	})
}

func (m *Manager) deleteDictionary(ctx context.Context, dict *Dictionary) error {
	_ = m.dropCHObjects(ctx, dict)
	_, err := m.pg.Exec(ctx, `DELETE FROM dictionaries WHERE id = $1`, dict.ID)
	return err
}

// ---- Columns ----

// AddColumn adds a new column to a dictionary.
// If this is the first column, it becomes the key column and CH objects are created.
func (m *Manager) AddColumn(ctx context.Context, id, colName string) (*Dictionary, error) {
	dict, err := m.GetDictionary(ctx, id)
	if err != nil {
		return nil, err
	}
	if err := requireEditable(dict); err != nil {
		return nil, err
	}
	return m.addColumn(ctx, dict, colName)
}

func (m *Manager) addColumn(ctx context.Context, dict *Dictionary, colName string) (*Dictionary, error) {
	id := dict.ID
	for _, c := range dict.Columns {
		if c.Name == colName {
			return nil, badInput("column %q already exists", colName)
		}
	}

	if !isValidIdentifier(colName) || reservedColumn(colName) {
		return nil, badInput("invalid column name %q: must start with a letter or underscore, contain only alphanumeric, underscore, or hyphen characters, and not begin with _bf_", colName)
	}
	if err := ValidateColumnsFor(dict.Kind, []DictionaryColumn{{Name: colName}}); err != nil {
		return nil, badInput("%s", err.Error())
	}

	isFirstColumn := len(dict.Columns) == 0

	dict.Columns = append(dict.Columns, DictionaryColumn{Name: colName, Type: "string"})
	colsJSON, _ := json.Marshal(dict.Columns)

	if isFirstColumn {
		// First column becomes the key. Set key_column and create CH objects from scratch.
		dict.KeyColumn = colName
		if _, err := m.pg.Exec(ctx, `UPDATE dictionaries SET key_column = $1, columns = $2 WHERE id = $3`,
			colName, colsJSON, id); err != nil {
			return nil, err
		}
		dict.CHTableName = chTableName(dict.ID)
		dict.CHDictName = chDictName(dict.ID)
		if err := m.createCHObjects(ctx, dict); err != nil {
			return nil, fmt.Errorf("failed to create ClickHouse objects: %w", err)
		}
	} else {
		if _, err := m.pg.Exec(ctx, `UPDATE dictionaries SET columns = $1 WHERE id = $2`, colsJSON, id); err != nil {
			return nil, err
		}

		alterSQL := m.ch.InjectOnCluster(fmt.Sprintf("ALTER TABLE %s ADD COLUMN IF NOT EXISTS %s String DEFAULT ''",
			sqlquote.Ident(dict.CHTableName), sqlquote.Ident(colName)))
		if err := m.ch.ExecSchema(ctx, alterSQL); err != nil {
			return nil, fmt.Errorf("failed to alter ClickHouse table: %w", err)
		}
		if err := m.ensureDistTable(ctx, dict); err != nil {
			return nil, fmt.Errorf("failed to refresh distributed table: %w", err)
		}

		if err := m.recreateAllCHDictionaries(ctx, dict, dict.Columns); err != nil {
			return nil, fmt.Errorf("failed to recreate ClickHouse dictionaries: %w", err)
		}
	}
	return m.GetDictionary(ctx, id)
}

// RemoveColumn removes a column from a dictionary.
func (m *Manager) RemoveColumn(ctx context.Context, id, colName string) (*Dictionary, error) {
	dict, err := m.GetDictionary(ctx, id)
	if err != nil {
		return nil, err
	}
	if err := requireEditable(dict); err != nil {
		return nil, err
	}
	return m.removeColumn(ctx, dict, colName)
}

func (m *Manager) removeColumn(ctx context.Context, dict *Dictionary, colName string) (*Dictionary, error) {
	id := dict.ID
	if colName == dict.KeyColumn {
		return nil, badInput("cannot remove the key column")
	}
	if !isValidIdentifier(colName) {
		return nil, badInput("invalid column name %q", colName)
	}

	newCols := make([]DictionaryColumn, 0, len(dict.Columns))
	var wasKey bool
	found := false
	for _, c := range dict.Columns {
		if c.Name == colName {
			found = true
			wasKey = c.IsKey
			continue
		}
		newCols = append(newCols, c)
	}
	if !found {
		return nil, badInput("column %q not found", colName)
	}

	// Drop secondary key dict before altering the table
	if wasKey {
		_ = m.ch.ExecSchema(ctx, m.ch.InjectOnCluster(fmt.Sprintf("DROP DICTIONARY IF EXISTS %s", sqlquote.Ident(chColDictName(id, colName)))))
	}

	colsJSON, _ := json.Marshal(newCols)
	if _, err := m.pg.Exec(ctx, `UPDATE dictionaries SET columns = $1 WHERE id = $2`, colsJSON, id); err != nil {
		return nil, err
	}

	dropSQL := m.ch.InjectOnCluster(fmt.Sprintf("ALTER TABLE %s DROP COLUMN IF EXISTS %s",
		sqlquote.Ident(dict.CHTableName), sqlquote.Ident(colName)))
	if err := m.ch.ExecSchema(ctx, dropSQL); err != nil {
		return nil, fmt.Errorf("failed to drop column: %w", err)
	}
	if err := m.ensureDistTable(ctx, dict); err != nil {
		return nil, fmt.Errorf("failed to refresh distributed table: %w", err)
	}

	dict.Columns = newCols
	if err := m.recreateAllCHDictionaries(ctx, dict, newCols); err != nil {
		return nil, fmt.Errorf("failed to recreate ClickHouse dictionaries: %w", err)
	}
	return m.GetDictionary(ctx, id)
}

// SetColumnKey makes a column a secondary lookup key with its own ClickHouse
// DICTIONARY, or switches the match of one that already is. match is
// KeyMatchExact, the default, or on a pattern list KeyMatchRegex.
func (m *Manager) SetColumnKey(ctx context.Context, id, colName, match string) (*Dictionary, error) {
	dict, err := m.GetDictionary(ctx, id)
	if err != nil {
		return nil, err
	}
	switch match {
	case "", KeyMatchExact:
		match = ""
	case KeyMatchRegex:
		if NormalizeKind(dict.Kind) != KindPattern {
			return nil, badInput("only a Patterns list can match a key column as regular expressions")
		}
	default:
		return nil, badInput("unknown key match %q; expected %q or %q", match, KeyMatchExact, KeyMatchRegex)
	}
	if colName == dict.KeyColumn {
		return dict, nil // primary key needs no extra dictionary
	}
	i := slices.IndexFunc(dict.Columns, func(c DictionaryColumn) bool { return c.Name == colName })
	if i < 0 {
		return nil, badInput("column %q not found", colName)
	}
	prev := dict.Columns[i]
	if prev.IsKey && prev.KeyMatch == match {
		return dict, nil
	}
	if match == KeyMatchRegex {
		if err := m.checkRegexColumn(ctx, dict, colName); err != nil {
			return nil, err
		}
	}
	// The screen of the column's old object must not outlive it.
	if err := m.invalidatePrefilter(ctx, dict); err != nil {
		return nil, err
	}

	// ClickHouse first: a key Postgres names must already have its object.
	dict.Columns[i].IsKey, dict.Columns[i].KeyMatch = true, match
	if err := m.createCHDictionaryForKey(ctx, dict, colName, dict.Columns); err != nil {
		return nil, fmt.Errorf("failed to create secondary key dictionary: %w", err)
	}
	colsJSON, _ := json.Marshal(dict.Columns)
	if _, err := m.pg.Exec(ctx, `UPDATE dictionaries SET columns = $1 WHERE id = $2`, colsJSON, id); err != nil {
		dict.Columns[i] = prev
		if prev.IsKey {
			_ = m.createCHDictionaryForKey(ctx, dict, colName, dict.Columns)
		} else {
			_ = m.ch.ExecSchema(ctx, m.ch.InjectOnCluster(fmt.Sprintf("DROP DICTIONARY IF EXISTS %s", sqlquote.Ident(chColDictName(dict.ID, colName)))))
		}
		return nil, err
	}
	m.refreshPrefilter(ctx, dict)
	return m.GetDictionary(ctx, id)
}

// maxRegexOffenders bounds how many bad values a refusal names.
const maxRegexOffenders = 5

// checkRegexColumn refuses a column holding a value a REGEXP_TREE cannot
// compile: one such value keeps the whole tree from loading.
func (m *Manager) checkRegexColumn(ctx context.Context, dict *Dictionary, colName string) error {
	rows, err := m.ch.QuerySchema(ctx, fmt.Sprintf("SELECT DISTINCT %s AS v FROM %s FINAL WHERE %s != ''",
		sqlquote.Ident(colName), sqlquote.Ident(m.rowTable(dict.ID)), sqlquote.Ident(colName)))
	if err != nil {
		return fmt.Errorf("read column %q: %w", colName, err)
	}
	var bad []string
	n := 0
	for _, r := range rows {
		v, _ := r["v"].(string)
		if ValidateRegexKeyValue(v) == nil {
			continue
		}
		if n++; len(bad) < maxRegexOffenders {
			bad = append(bad, fmt.Sprintf("%q", v))
		}
	}
	if n == 0 {
		return nil
	}
	more := ""
	if n > len(bad) {
		more = fmt.Sprintf(" and %d more", n-len(bad))
	}
	return badInput("column %q holds values that are not valid regular expressions: %s%s. Fix or clear them, then try again",
		colName, strings.Join(bad, ", "), more)
}

// KeyCollision is one lowercased key that more than one stored key maps to.
type KeyCollision struct {
	Column string   `json:"column"`
	Key    string   `json:"key"`
	Stored []string `json:"stored"`
}

// KeyCollisionReport is what turning case-insensitivity on would cost.
type KeyCollisionReport struct {
	CaseInsensitiveKeys bool           `json:"case_insensitive_keys"`
	Collisions          int            `json:"collisions"`
	Samples             []KeyCollision `json:"samples"`
	// CollisionsCapped reports that counting stopped at maxCollisionCount, so
	// Collisions is a floor rather than a total.
	CollisionsCapped bool `json:"collisions_capped"`
}

// maxCollisionSamples bounds the preview. The samples are there to show what kind of
// duplicate it is, not to list them all.
const maxCollisionSamples = 10

// maxCollisionCount caps the count so the scan stops once the answer is no longer in
// doubt. CollisionsCapped says whether the number is exact or a floor.
const maxCollisionCount = 1000

// collisionScanSettings bounds the scan in the server rather than trusting the cap
// alone: the GROUP BY still reads the table, and a user is waiting on a checkbox.
const collisionScanSettings = " SETTINGS max_execution_time = 15"

// KeyCollisions reports the keys that stop being distinct once case is ignored.
// A HASHED dictionary keeps one row per key, so each collision is a row whose
// attributes become unreachable, and which one survives is not defined. Every key
// column is checked: each one becomes its own dictionary object.
func (m *Manager) KeyCollisions(ctx context.Context, id string) (*KeyCollisionReport, error) {
	dict, err := m.GetDictionary(ctx, id)
	if err != nil {
		return nil, err
	}
	report := &KeyCollisionReport{CaseInsensitiveKeys: dict.CaseInsensitiveKeys}
	if dict.KeyColumn == "" {
		return report, nil
	}

	table := m.rowTable(dict.ID)
	for _, col := range m.keyColumns(dict) {
		c := col
		// Bounded: this runs synchronously on the toggle request, over a dictionary
		// that can hold millions of rows, and what the caller needs is whether any
		// key collides plus enough examples to judge it. Counting past the cap would
		// block the request to refine a number nobody reads.
		countSQL := fmt.Sprintf(
			"SELECT count() FROM (SELECT lower(%s) AS k FROM %s FINAL WHERE notEmpty(%s) GROUP BY k HAVING uniqExact(%s) > 1 LIMIT %d)%s",
			sqlquote.Ident(c), sqlquote.Ident(table), sqlquote.Ident(c), sqlquote.Ident(c), maxCollisionCount, collisionScanSettings)
		rows, err := m.ch.QuerySchema(ctx, countSQL)
		if err != nil {
			return nil, err
		}
		if len(rows) > 0 {
			for _, v := range rows[0] {
				n := int(toInt64(v))
				if n >= maxCollisionCount {
					report.CollisionsCapped = true
				}
				report.Collisions += n
			}
		}

		if len(report.Samples) >= maxCollisionSamples {
			continue
		}
		sampleSQL := fmt.Sprintf(
			"SELECT lower(%s) AS k, groupUniqArray(%s) AS stored FROM %s FINAL WHERE notEmpty(%s) GROUP BY k HAVING uniqExact(%s) > 1 ORDER BY k LIMIT %d%s",
			sqlquote.Ident(c), sqlquote.Ident(c), sqlquote.Ident(table), sqlquote.Ident(c), sqlquote.Ident(c), maxCollisionSamples-len(report.Samples), collisionScanSettings)
		sampleRows, err := m.ch.QuerySchema(ctx, sampleSQL)
		if err != nil {
			return nil, err
		}
		for _, r := range sampleRows {
			key, _ := r["k"].(string)
			report.Samples = append(report.Samples, KeyCollision{Column: col, Key: key, Stored: toStrings(r["stored"])})
		}
	}
	return report, nil
}

// SetCaseInsensitiveKeys turns case-insensitive lookups on or off and rebuilds the
// ClickHouse dictionary objects over the new key expression. The stored rows are
// untouched, so the toggle is reversible.
//
// Turning it on where keys collide silently drops rows from the lookup, so that needs
// confirming: KeyCollisions is what the caller confirms against.
func (m *Manager) SetCaseInsensitiveKeys(ctx context.Context, id string, enabled, confirmCollisions bool) (*Dictionary, error) {
	dict, err := m.GetDictionary(ctx, id)
	if err != nil {
		return nil, err
	}
	if dict.CaseInsensitiveKeys == enabled {
		return dict, nil
	}
	if enabled && NormalizeKind(dict.Kind) != KindValue {
		return nil, badInput("ignoring case applies to a Values list only: a CIDR range has no casing, and a pattern says it for itself with (?i)")
	}

	if enabled && !confirmCollisions {
		report, err := m.KeyCollisions(ctx, id)
		if err != nil {
			return nil, err
		}
		if report.Collisions > 0 {
			return nil, badInput("%d key(s) stop being distinct when case is ignored, and only one row per key would stay reachable. Re-send with confirm_collisions to apply anyway", report.Collisions)
		}
	}

	// ClickHouse first, Postgres second. The flag is what makes match() probe with
	// lower(), and ListDictionaryMappings reads it per query with no cache, so
	// committing it before the objects are rebuilt would leave every search and
	// alert evaluation in that window probing a lowercased value against keys still
	// hashed on exact bytes: no hit, no error, a silently missed detection. The
	// other order is safe -- the objects accept both spellings until the flag turns
	// the probe on, so the window is one of nothing changing rather than of misses.
	dict.CaseInsensitiveKeys = enabled

	// Every key column has its own dictionary object, and a half-applied change
	// would leave some lookups case-sensitive and some not.
	if err := m.recreateAllCHDictionaries(ctx, dict, dict.Columns); err != nil {
		// The primary is rebuilt before the secondaries, so a failure part way
		// through leaves some objects on the new key expression. Putting the flag
		// back alone would leave lookups probing the wrong way round, so the
		// objects are rebuilt on the old expression first and the flag follows
		// only if that succeeds.
		// Postgres still holds the old value, so nothing has changed for a reader.
		// Put the objects back the way that flag describes.
		dict.CaseInsensitiveKeys = !enabled
		if rbErr := m.recreateAllCHDictionaries(ctx, dict, dict.Columns); rbErr != nil {
			log.Printf("[Dictionaries] %s: rebuild failed (%v) and could not be undone (%v); restart to reconcile from Postgres", id, err, rbErr)
			return nil, fmt.Errorf("failed to rebuild dictionary objects and could not undo it, restart to reconcile: %w", err)
		}
		m.reloadDictionaries(ctx, dict)
		return nil, fmt.Errorf("failed to rebuild dictionary objects: %w", err)
	}

	// Objects are in place; now make lookups use them.
	if _, err := m.pg.Exec(ctx, `UPDATE dictionaries SET case_insensitive_keys = $1 WHERE id = $2`, enabled, id); err != nil {
		return nil, fmt.Errorf("dictionary objects rebuilt but the setting could not be saved: %w", err)
	}
	m.reloadDictionaries(ctx, dict)
	return m.GetDictionary(ctx, id)
}

// keyColumns is every column a lookup can be made against: the primary key plus
// any column promoted to a key.
func (m *Manager) keyColumns(dict *Dictionary) []string {
	cols := []string{dict.KeyColumn}
	for _, c := range dict.Columns {
		if c.IsKey && c.Name != dict.KeyColumn {
			cols = append(cols, c.Name)
		}
	}
	return cols
}

func toInt64(v any) int64 {
	switch n := v.(type) {
	case uint64:
		return int64(n)
	case int64:
		return n
	case uint32:
		return int64(n)
	case int32:
		return int64(n)
	}
	return 0
}

func toStrings(v any) []string {
	vals, ok := v.([]string)
	if ok {
		return vals
	}
	anys, ok := v.([]any)
	if !ok {
		return nil
	}
	out := make([]string, 0, len(anys))
	for _, a := range anys {
		if s, ok := a.(string); ok {
			out = append(out, s)
		}
	}
	return out
}

// UnsetColumnKey removes the secondary lookup key status from a column and drops
// the associated ClickHouse DICTIONARY.
func (m *Manager) UnsetColumnKey(ctx context.Context, id, colName string) (*Dictionary, error) {
	dict, err := m.GetDictionary(ctx, id)
	if err != nil {
		return nil, err
	}
	if colName == dict.KeyColumn {
		return nil, badInput("cannot unset the primary key column")
	}

	found := false
	for i, c := range dict.Columns {
		if c.Name == colName {
			if !c.IsKey {
				return dict, nil // already not a key
			}
			dict.Columns[i].IsKey, dict.Columns[i].KeyMatch = false, ""
			found = true
			break
		}
	}
	if !found {
		return nil, badInput("column %q not found", colName)
	}

	colsJSON, _ := json.Marshal(dict.Columns)
	if _, err := m.pg.Exec(ctx, `UPDATE dictionaries SET columns = $1 WHERE id = $2`, colsJSON, id); err != nil {
		return nil, err
	}

	_ = m.ch.ExecSchema(ctx, m.ch.InjectOnCluster(fmt.Sprintf("DROP DICTIONARY IF EXISTS %s", sqlquote.Ident(chColDictName(dict.ID, colName)))))
	return m.GetDictionary(ctx, id)
}

// ---- Data (rows) ----

// GetRows returns rows from the ClickHouse backing table with optional search.
func (m *Manager) GetRows(ctx context.Context, id, search string, limit, offset int) ([]DictionaryRow, int64, error) {
	dict, err := m.GetDictionary(ctx, id)
	if err != nil {
		return nil, 0, err
	}
	if len(dict.Columns) == 0 {
		return nil, 0, nil
	}

	countSQL, querySQL := m.rowsQueries(dict, search, limit, offset)
	countRows, err := m.ch.QuerySchema(ctx, countSQL)
	if err != nil {
		return nil, 0, fmt.Errorf("failed to count rows: %w", err)
	}
	var total int64
	if len(countRows) > 0 {
		for _, v := range countRows[0] {
			switch n := v.(type) {
			case uint64:
				total = int64(n)
			case int64:
				total = n
			}
			break
		}
	}

	dataRows, err := m.ch.QuerySchema(ctx, querySQL)
	if err != nil {
		return nil, 0, fmt.Errorf("failed to query rows: %w", err)
	}

	var result []DictionaryRow
	for _, row := range dataRows {
		result = append(result, editorRow(row, dict.KeyColumn))
	}
	return result, total, nil
}

// rowsQueries renders the editor's count and page queries. A search matches any
// column, ignoring case. FINAL collapses the superseded copies an edit leaves
// behind: without it the editor shows both versions of a row until the parts
// happen to merge.
func (m *Manager) rowsQueries(dict *Dictionary, search string, limit, offset int) (countSQL, querySQL string) {
	var colRefs []string
	for _, c := range dict.Columns {
		colRefs = append(colRefs, sqlquote.Ident(c.Name))
	}

	where := ""
	if search != "" {
		var searchClauses []string
		for _, c := range dict.Columns {
			searchClauses = append(searchClauses, fmt.Sprintf("positionCaseInsensitive(%s, %s) > 0",
				sqlquote.Ident(c.Name), sqlquote.String(search)))
		}
		where = "WHERE (" + strings.Join(searchClauses, " OR ") + ")"
	}

	table := m.rowTable(dict.ID)
	countSQL = fmt.Sprintf("SELECT count() FROM %s FINAL %s", sqlquote.Ident(table), where)
	querySQL = fmt.Sprintf("SELECT %s, %s FROM %s FINAL %s ORDER BY %s ASC, %s ASC LIMIT %d OFFSET %d",
		strings.Join(colRefs, ", "), sqlquote.Ident(seqColumn), sqlquote.Ident(table), where,
		sqlquote.Ident(seqColumn), sqlquote.Ident(dict.KeyColumn), limit, offset)
	return countSQL, querySQL
}

// editorRow turns a row read back from ClickHouse into what the editor shows:
// every column as text, without Bifract's ordinal.
func editorRow(row map[string]interface{}, keyColumn string) DictionaryRow {
	dr := DictionaryRow{Fields: make(map[string]string, len(row))}
	for k, v := range row {
		if k == seqColumn {
			continue
		}
		s := fmt.Sprintf("%v", v)
		dr.Fields[k] = s
		if k == keyColumn {
			dr.Key = s
		}
	}
	return dr
}

// UpsertRows upserts rows into the ClickHouse backing table.
func (m *Manager) UpsertRows(ctx context.Context, id string, rows []DictionaryRow) error {
	dict, err := m.GetDictionary(ctx, id)
	if err != nil {
		return err
	}
	if err := requireEditable(dict); err != nil {
		return err
	}
	if len(rows) == 0 || len(dict.Columns) == 0 {
		return nil
	}

	// A blank key is not addressable: it cannot be looked up (the dictionary source
	// drops it) or deleted, so it would only ever be a junk row in the editor.
	if err := validateRowKeys(dict, rows); err != nil {
		return err
	}

	seqs, err := m.assignSeq(ctx, dict, rows)
	if err != nil {
		return err
	}
	if err := m.batchInsertRows(ctx, dict, rows, seqs); err != nil {
		return err
	}

	// A row whose key column was edited is a rename, not a second row: the caller
	// sends the key the row had, so drop the copy it left behind.
	for _, row := range rows {
		if row.Key != "" && row.Key != row.Fields[dict.KeyColumn] {
			if err := m.deleteRowByKey(ctx, dict, row.Key); err != nil {
				return err
			}
		}
	}

	m.reloadDictionaries(ctx, dict)
	m.updateRowCount(ctx, dict)
	return nil
}

// maxSeqLookup bounds the key set assignSeq will look up in one statement. A bulk
// load past it is ordered by its own sequence, which is what a re-import means.
const maxSeqLookup = 1000

// maxSeq is the highest editor ordinal in the table, 0 when it is empty.
func (m *Manager) maxSeq(ctx context.Context, dict *Dictionary) (uint64, error) {
	rows, err := m.ch.QuerySchema(ctx, fmt.Sprintf("SELECT max(%s) FROM %s", sqlquote.Ident(seqColumn), sqlquote.Ident(m.rowTable(dict.ID))))
	if err != nil {
		return 0, fmt.Errorf("failed to read dictionary row order: %w", err)
	}
	for _, v := range rows[0] {
		return toUint64(v), nil
	}
	return 0, nil
}

// validateRowKeys applies the key rules a list's kind carries to every row about
// to be written. Called from every path that writes rows, not just the editor: an
// IP_TRIE silently drops a range it cannot read, and a REGEXP_TREE fails to load
// on one expression it cannot compile, taking every lookup against the list with
// it. Refusing the row is where the author can see which one.
func validateRowKeys(dict *Dictionary, rows []DictionaryRow) error {
	regexCols := regexKeyColumns(dict.Kind, dict.KeyColumn, dict.Columns)
	for _, row := range rows {
		key := row.Fields[dict.KeyColumn]
		if key == "" {
			return badInput("column %q is the key and cannot be empty", dict.KeyColumn)
		}
		if err := ValidateKeyFor(dict.Kind, key); err != nil {
			return badInput("%s", err.Error())
		}
		for _, c := range regexCols {
			if err := ValidateRegexKeyValue(row.Fields[c]); err != nil {
				return badInput("column %q is a regex key: %s", c, err.Error())
			}
		}
	}
	return nil
}

// assignSeq returns each row's ordinal: a key already in the table keeps the position
// it has, so editing a row never moves it; anything new is appended in the order given.
func (m *Manager) assignSeq(ctx context.Context, dict *Dictionary, rows []DictionaryRow) ([]uint64, error) {
	next, err := m.maxSeq(ctx, dict)
	if err != nil {
		return nil, err
	}

	existing := map[string]uint64{}
	if q := m.seqLookupQuery(dict, rows); q != "" {
		found, err := m.ch.QuerySchema(ctx, q)
		if err != nil {
			return nil, fmt.Errorf("failed to read dictionary row order: %w", err)
		}
		for _, r := range found {
			k, _ := r[dict.KeyColumn].(string)
			existing[k] = toUint64(r[seqColumn])
		}
	}
	return planSeqs(dict.KeyColumn, rows, existing, next), nil
}

// seqLookupQuery reads the ordinals of every key the rows touch: the key each
// row carries and, for a rename, the key it had. Empty when there is nothing to
// look up, or more than maxSeqLookup rows to look up.
func (m *Manager) seqLookupQuery(dict *Dictionary, rows []DictionaryRow) string {
	if len(rows) > maxSeqLookup {
		return ""
	}
	keys := make([]string, 0, len(rows))
	for _, row := range rows {
		for _, k := range []string{row.Key, row.Fields[dict.KeyColumn]} {
			if k != "" {
				keys = append(keys, sqlquote.String(k))
			}
		}
	}
	if len(keys) == 0 {
		return ""
	}
	return fmt.Sprintf("SELECT %s, %s FROM %s FINAL WHERE %s IN (%s)",
		sqlquote.Ident(dict.KeyColumn), sqlquote.Ident(seqColumn), sqlquote.Ident(m.rowTable(dict.ID)),
		sqlquote.Ident(dict.KeyColumn), strings.Join(keys, ", "))
}

// planSeqs gives each row the ordinal its key already holds in existing, else
// the one of the key it is renamed from, else the next one after last.
func planSeqs(keyColumn string, rows []DictionaryRow, existing map[string]uint64, last uint64) []uint64 {
	seqs := make([]uint64, len(rows))
	for i, row := range rows {
		// A rename keeps the position of the row it replaces.
		seq := existing[row.Fields[keyColumn]]
		if seq == 0 && row.Key != "" {
			seq = existing[row.Key]
		}
		if seq == 0 {
			last++
			seq = last
		}
		seqs[i] = seq
	}
	return seqs
}

func toUint64(v interface{}) uint64 {
	switch n := v.(type) {
	case uint64:
		return n
	case int64:
		if n > 0 {
			return uint64(n)
		}
	case uint32:
		return uint64(n)
	}
	return 0
}

// DeleteRow deletes a row by key from the ClickHouse backing table.
func (m *Manager) DeleteRow(ctx context.Context, id, key string) error {
	if key == "" {
		return badInput("row key is required")
	}
	dict, err := m.GetDictionary(ctx, id)
	if err != nil {
		return err
	}
	if err := requireEditable(dict); err != nil {
		return err
	}
	found, err := m.ch.QuerySchema(ctx, fmt.Sprintf("SELECT count() FROM %s FINAL WHERE %s = %s",
		sqlquote.Ident(m.rowTable(dict.ID)), sqlquote.Ident(dict.KeyColumn), sqlquote.String(key)))
	if err != nil {
		return fmt.Errorf("failed to look up row: %w", err)
	}
	if len(found) > 0 {
		for _, v := range found[0] {
			if toUint64(v) == 0 {
				return badInput("no row with key %q", key)
			}
			break
		}
	}

	if err := m.deleteRowByKey(ctx, dict, key); err != nil {
		return err
	}
	m.reloadDictionaries(ctx, dict)
	m.updateRowCount(ctx, dict)
	return nil
}

// deleteRowByKey removes one row and waits for the mutation. ALTER DELETE is
// asynchronous by default, so without the wait the caller's next read still returns
// the row it just deleted.
func (m *Manager) deleteRowByKey(ctx context.Context, dict *Dictionary, key string) error {
	return m.deleteRowsByKeys(ctx, dict, []string{sqlquote.String(key)}, "")
}

// deleteRowsByKeys mutates the local table, not the Distributed companion, which does
// not accept mutations. ON CLUSTER makes it reach every shard. extra narrows the
// predicate further; it is already-escaped SQL, never user input.
func (m *Manager) deleteRowsByKeys(ctx context.Context, dict *Dictionary, quotedKeys []string, extra string) error {
	if len(quotedKeys) == 0 {
		return nil
	}
	if extra != "" {
		extra = " AND " + extra
	}
	return m.deleteRowsWhere(ctx, dict, fmt.Sprintf("%s IN (%s)%s",
		sqlquote.Ident(dict.KeyColumn), strings.Join(quotedKeys, ", "), extra))
}

// deleteRowsWhere deletes the rows matching predicate, already-escaped SQL, and
// waits for the mutation.
func (m *Manager) deleteRowsWhere(ctx context.Context, dict *Dictionary, predicate string) error {
	sync := 1
	if m.ch.Topology().ReplicatedEngines {
		sync = 2
	}
	deleteSQL := fmt.Sprintf("ALTER TABLE %s DELETE WHERE %s SETTINGS mutations_sync = %d",
		sqlquote.Ident(dict.CHTableName), predicate, sync)
	if err := m.ch.ExecSchema(ctx, m.ch.InjectOnCluster(deleteSQL)); err != nil {
		return fmt.Errorf("failed to delete rows: %w", err)
	}
	return nil
}

// reloadDictionaries pushes a row change into the live dictionary objects. Their
// LIFETIME would pick it up within five minutes; a query run right after an edit
// should not have to wait that long. Best effort: the data is already committed.
func (m *Manager) reloadDictionaries(ctx context.Context, dict *Dictionary) {
	names := []string{dict.CHDictName}
	for _, col := range m.keyColumns(dict) {
		if col != dict.KeyColumn {
			names = append(names, chColDictName(dict.ID, col))
		}
	}
	for _, n := range names {
		if err := m.ch.ExecSchema(ctx, m.reloadSQL(n)); err != nil {
			log.Printf("[Dictionaries] reload %s: %v", n, err)
		}
	}
	m.refreshPrefilter(ctx, dict)
}

const csvImportBatchSize = 1000

// ImportOptions tunes a CSV load.
type ImportOptions struct {
	// DeferReload skips the live-dictionary refresh and the row-count update. A
	// caller loading one file as a series of requests sets it on every request
	// and finishes with ReloadDictionary, which does both once: a reload reads
	// the whole table back, so paying for it per chunk is quadratic.
	DeferReload bool
}

// ImportCSV loads rows from a CSV, whose first record is the header. Rows are
// inserted in batches as the file is read, so a file of any size costs one batch
// of memory rather than the whole file. Returns the number of rows imported,
// including on failure, since a partial load has already been committed.
func (m *Manager) ImportCSV(ctx context.Context, id string, r io.Reader, opts ImportOptions) (int, error) {
	dict, err := m.GetDictionary(ctx, id)
	if err != nil {
		return 0, err
	}
	if err := requireEditable(dict); err != nil {
		return 0, err
	}

	reader, headers, err := newCSVImport(r)
	if err != nil {
		return 0, err
	}
	if dict, err = m.addMissingColumns(ctx, dict, headers); err != nil {
		return 0, err
	}

	// New rows append after whatever the dictionary already holds, so a file
	// loaded in several requests keeps the order it was written in.
	next, err := m.maxSeq(ctx, dict)
	if err != nil {
		return 0, err
	}

	imported, err := streamCSVBatches(reader, headers, dict.KeyColumn, next, csvImportBatchSize,
		func(batch []DictionaryRow, seqs []uint64) error {
			// An imported row reaches the same table the editor writes to, so it
			// meets the same key rule. Without this a CSV was the way around it.
			if err := validateRowKeys(dict, batch); err != nil {
				return err
			}
			return m.batchInsertRows(ctx, dict, batch, seqs)
		})
	if err != nil {
		return imported, err
	}

	if imported > 0 && !opts.DeferReload {
		m.reloadDictionaries(ctx, dict)
		m.updateRowCount(ctx, dict)
	}
	return imported, nil
}

// newCSVImport starts a reader on the header record.
func newCSVImport(r io.Reader) (*csv.Reader, []string, error) {
	reader := csv.NewReader(r)
	// A short record pads and a long one is truncated to the header. One ragged
	// line in a million-row file should cost that line, not the whole load.
	reader.FieldsPerRecord = -1
	reader.ReuseRecord = true
	headers, err := reader.Read()
	if err != nil {
		return nil, nil, badInput("failed to read CSV headers: %v", err)
	}
	return reader, slices.Clone(headers), nil
}

// streamCSVBatches reads records and hands them to insert in batches, numbering
// them from firstSeq+1. It returns the number of rows insert accepted, which on
// a parse error part way through a file is what is already committed.
func streamCSVBatches(reader *csv.Reader, headers []string, keyColumn string, firstSeq uint64, batchSize int,
	insert func([]DictionaryRow, []uint64) error) (int, error) {

	b := newRowBatcher(firstSeq, batchSize, insert)
	for line := 1; ; line++ {
		record, err := reader.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			// Whatever is in hand is real data, so commit it before reporting.
			_ = b.flush()
			return b.inserted, badInput("CSV parse error at row %d: %v", line, err)
		}

		fields := make(map[string]string, len(headers))
		for i, h := range headers {
			if i < len(record) {
				fields[h] = record[i]
			}
		}
		// A row with no key is not addressable, so it would only ever be junk.
		if fields[keyColumn] == "" {
			continue
		}
		if err := b.add(DictionaryRow{Key: fields[keyColumn], Fields: fields}); err != nil {
			return b.inserted, err
		}
	}
	err := b.flush()
	return b.inserted, err
}

// rowBatcher numbers rows on from an ordinal and hands them to insert in
// batches, so a load of any size costs one batch of memory.
type rowBatcher struct {
	insert   func([]DictionaryRow, []uint64) error
	size     int
	seq      uint64
	rows     []DictionaryRow
	seqs     []uint64
	inserted int
}

func newRowBatcher(lastSeq uint64, size int, insert func([]DictionaryRow, []uint64) error) *rowBatcher {
	return &rowBatcher{insert: insert, size: size, seq: lastSeq,
		rows: make([]DictionaryRow, 0, size), seqs: make([]uint64, 0, size)}
}

func (b *rowBatcher) add(row DictionaryRow) error {
	b.seq++
	b.rows, b.seqs = append(b.rows, row), append(b.seqs, b.seq)
	if len(b.rows) == b.size {
		return b.flush()
	}
	return nil
}

func (b *rowBatcher) flush() error {
	if len(b.rows) == 0 {
		return nil
	}
	if err := b.insert(b.rows, b.seqs); err != nil {
		return err
	}
	b.inserted += len(b.rows)
	b.rows, b.seqs = b.rows[:0], b.seqs[:0]
	return nil
}

// maxImportColumns bounds how wide an import may make a dictionary. Adding a
// column alters the table and recreates its ClickHouse dictionaries, so a file
// with a header per row is otherwise an expensive way to stall the cluster.
const maxImportColumns = 256

// addMissingColumns adds any header the dictionary has no column for, and
// returns the definition that results.
func (m *Manager) addMissingColumns(ctx context.Context, dict *Dictionary, headers []string) (*Dictionary, error) {
	known := make(map[string]bool, len(dict.Columns))
	for _, c := range dict.Columns {
		known[c.Name] = true
	}
	for _, h := range headers {
		if known[h] {
			continue
		}
		if len(known) >= maxImportColumns {
			return nil, badInput("a dictionary holds at most %d columns, and this file needs more", maxImportColumns)
		}
		added, err := m.addColumn(ctx, dict, h)
		if err != nil {
			return nil, fmt.Errorf("failed to add column %q: %w", h, err)
		}
		known[h] = true
		dict = added
	}
	return dict, nil
}

// batchInsertRows inserts rows in batches of csvImportBatchSize using multi-row INSERT
// statements. seqs carries each row's editor ordinal, parallel to rows.
func (m *Manager) batchInsertRows(ctx context.Context, dict *Dictionary, rows []DictionaryRow, seqs []uint64) (err error) {
	if len(dict.Columns) == 0 {
		return nil
	}
	// Before, so no reload loads these rows under the old verdict; after, even
	// when the insert fails or the caller leaves, so a probe that read the table
	// before they landed cannot record its verdict.
	if err := m.invalidatePrefilter(ctx, dict); err != nil {
		return err
	}
	defer func() {
		if ierr := m.invalidatePrefilter(context.WithoutCancel(ctx), dict); err == nil {
			err = ierr
		}
	}()
	for i := 0; i < len(rows); i += csvImportBatchSize {
		end := min(i+csvImportBatchSize, len(rows))
		insertSQL, args := m.insertStatement(dict, rows[i:end], seqs[i:end])
		if err := m.ch.ExecSchemaArgs(ctx, insertSQL, args...); err != nil {
			return fmt.Errorf("failed to batch insert rows: %w", err)
		}
	}
	return nil
}

// insertStatement renders one multi-row INSERT and its arguments: every
// declared column of each row in declaration order, then its ordinal. A column
// a row does not carry is inserted empty.
func (m *Manager) insertStatement(dict *Dictionary, rows []DictionaryRow, seqs []uint64) (string, []interface{}) {
	colNames := make([]string, 0, len(dict.Columns)+1)
	for _, c := range dict.Columns {
		colNames = append(colNames, sqlquote.Ident(c.Name))
	}
	colNames = append(colNames, sqlquote.Ident(seqColumn))

	rowPlaceholder := "(" + strings.TrimSuffix(strings.Repeat("?, ", len(colNames)), ", ") + ")"
	placeholders := make([]string, len(rows))
	args := make([]interface{}, 0, len(rows)*len(colNames))
	for j, row := range rows {
		placeholders[j] = rowPlaceholder
		for _, c := range dict.Columns {
			args = append(args, row.Fields[c.Name])
		}
		args = append(args, seqs[j])
	}

	insertSQL := fmt.Sprintf("INSERT INTO %s (%s)%s VALUES %s",
		sqlquote.Ident(m.rowTable(dict.ID)), strings.Join(colNames, ", "), m.insertSettings(), strings.Join(placeholders, ", "))
	return insertSQL, args
}

// ExportCSV writes all rows of a dictionary as CSV to w. First row is column headers.
func (m *Manager) ExportCSV(ctx context.Context, id string, w io.Writer) error {
	dict, err := m.GetDictionary(ctx, id)
	if err != nil {
		return err
	}
	if len(dict.Columns) == 0 {
		return nil
	}

	var colRefs []string
	var colNames []string
	for _, c := range dict.Columns {
		colRefs = append(colRefs, sqlquote.Ident(c.Name))
		colNames = append(colNames, c.Name)
	}

	querySQL := fmt.Sprintf("SELECT %s FROM %s FINAL ORDER BY %s ASC, %s ASC",
		strings.Join(colRefs, ", "), sqlquote.Ident(m.rowTable(dict.ID)), sqlquote.Ident(seqColumn), sqlquote.Ident(dict.KeyColumn))

	dataRows, err := m.ch.QuerySchema(ctx, querySQL)
	if err != nil {
		return fmt.Errorf("failed to query rows for export: %w", err)
	}

	writer := csv.NewWriter(w)
	if err := writer.Write(colNames); err != nil {
		return err
	}
	for _, row := range dataRows {
		record := make([]string, len(colNames))
		for i, col := range colNames {
			record[i] = fmt.Sprintf("%v", row[col])
		}
		if err := writer.Write(record); err != nil {
			return err
		}
	}
	writer.Flush()
	return writer.Error()
}

// reloadSQL renders a cluster-aware SYSTEM RELOAD DICTIONARY. Every node keeps its
// own copy, so reloading only the one this connection landed on leaves the rest stale.
func (m *Manager) reloadSQL(name string) string {
	return fmt.Sprintf("SYSTEM RELOAD DICTIONARY%s %s.%s", m.ch.OnClusterSQL(), sqlquote.Ident(m.chDB), sqlquote.Ident(name))
}

// ReloadDictionary forces ClickHouse to reload the dictionary from its source table.
func (m *Manager) ReloadDictionary(ctx context.Context, id string) error {
	dict, err := m.GetDictionary(ctx, id)
	if err != nil {
		return err
	}
	m.reloadDictionaries(ctx, dict)
	// Also the finalizer for a deferred bulk load, which leaves the stored count
	// behind the table it just wrote.
	m.updateRowCount(ctx, dict)
	return nil
}

// ---- ClickHouse object lifecycle ----

// ReconcileDictionaries rebuilds every dictionary's ClickHouse objects from the
// Postgres definitions, which are the source of truth. A lookup_* dictionary that a
// restore, a half-applied DDL, or a node added after the fact left missing or stale
// surfaces only when a query runs, as a BAD_ARGUMENTS (code 36) from dictGet; this
// converges that state at startup instead. Every statement is idempotent.
func (m *Manager) ReconcileDictionaries(ctx context.Context) (int, error) {
	// kind is read here, not defaulted: it decides the layout and the source query,
	// so omitting it rebuilt every IP_TRIE and REGEXP_TREE as a plain HASHED list.
	// A pattern list then failed every match() with code 36, and a network list did
	// something worse, comparing the probe to the range as a string and matching
	// nothing at all with no error to say a detection had stopped working.
	rows, err := m.pg.Query(ctx, `SELECT id, COALESCE(key_column, ''), columns, case_insensitive_keys,
	       COALESCE(kind, 'value') FROM dictionaries`)
	if err != nil {
		return 0, err
	}
	var dicts []*Dictionary
	for rows.Next() {
		d := &Dictionary{}
		var colsJSON []byte
		if err := rows.Scan(&d.ID, &d.KeyColumn, &colsJSON, &d.CaseInsensitiveKeys, &d.Kind); err != nil {
			rows.Close()
			return 0, err
		}
		if err := json.Unmarshal(colsJSON, &d.Columns); err != nil {
			continue
		}
		// A dictionary with no key column has no ClickHouse objects yet: the first
		// column added creates them.
		if d.KeyColumn == "" || len(d.Columns) == 0 {
			continue
		}
		d.CHTableName = chTableName(d.ID)
		d.CHDictName = chDictName(d.ID)
		dicts = append(dicts, d)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, err
	}

	reconciled := 0
	for _, dict := range dicts {
		if err := m.createCHTable(ctx, dict); err != nil {
			log.Printf("[Dictionaries] reconcile %s: backing table: %v", dict.ID, err)
			continue
		}
		// The table may predate a column that was added while this node was down.
		alterSeq := m.ch.InjectOnCluster(fmt.Sprintf("ALTER TABLE %s ADD COLUMN IF NOT EXISTS %s UInt64 DEFAULT 0",
			sqlquote.Ident(dict.CHTableName), sqlquote.Ident(seqColumn)))
		if err := m.ch.ExecSchema(ctx, alterSeq); err != nil {
			log.Printf("[Dictionaries] reconcile %s: row order column: %v", dict.ID, err)
		}
		for _, c := range dict.Columns {
			alterSQL := m.ch.InjectOnCluster(fmt.Sprintf("ALTER TABLE %s ADD COLUMN IF NOT EXISTS %s String DEFAULT ''",
				sqlquote.Ident(dict.CHTableName), sqlquote.Ident(c.Name)))
			if err := m.ch.ExecSchema(ctx, alterSQL); err != nil {
				log.Printf("[Dictionaries] reconcile %s: column %q: %v", dict.ID, c.Name, err)
			}
		}
		// Creates the Distributed companion on an install that predates it, and
		// realigns its columns with the ALTERs above.
		if err := m.ensureDistTable(ctx, dict); err != nil {
			log.Printf("[Dictionaries] reconcile %s: distributed table: %v", dict.ID, err)
			continue
		}
		if err := m.consolidateShards(ctx, dict); err != nil {
			log.Printf("[Dictionaries] reconcile %s: consolidate shards: %v", dict.ID, err)
			continue
		}
		if err := m.recreateAllCHDictionaries(ctx, dict, dict.Columns); err != nil {
			log.Printf("[Dictionaries] reconcile %s: %v", dict.ID, err)
			continue
		}
		reconciled++
	}
	if n, err := m.DropOrphans(ctx); err != nil {
		log.Printf("[Dictionaries] reconcile: orphans: %v", err)
	} else if n > 0 {
		log.Printf("[Dictionaries] reconcile: dropped %d orphaned list(s)", n)
	}
	return reconciled, nil
}

var (
	orphanTableRe = regexp.MustCompile(`^dict_([0-9a-f]{8}_[0-9a-f]{4}_[0-9a-f]{4}_[0-9a-f]{4}_[0-9a-f]{12})(_distributed)?$`)
	orphanDictRe  = regexp.MustCompile(`^lookup_([0-9a-f]{8}_[0-9a-f]{4}_[0-9a-f]{4}_[0-9a-f]{4}_[0-9a-f]{12})(_by_[A-Za-z0-9_]+)?$`)
)

// DropOrphans drops the ClickHouse objects of lists that no longer have a
// Postgres row. Deleting a fractal or prism cascades its lists' rows without
// touching ClickHouse, so this is what reclaims their tables and dictionaries.
// It returns the number of lists swept.
//
// ClickHouse is listed before Postgres: a list is inserted into Postgres before
// its objects are created, so one being created concurrently is never mistaken
// for an orphan.
func (m *Manager) DropOrphans(ctx context.Context) (int, error) {
	// system.tables lists DDL dictionaries too, with engine Dictionary.
	q := fmt.Sprintf(`SELECT DISTINCT name FROM %s WHERE database = %s AND (startsWith(name, 'dict_') OR startsWith(name, 'lookup_'))`,
		m.ch.Topology().FanoutSystemTable("system.tables"), sqlquote.String(m.chDB))
	found, err := m.ch.QuerySchema(ctx, q)
	if err != nil {
		return 0, fmt.Errorf("list lookup objects: %w", err)
	}
	tables := map[string][]string{}
	dicts := map[string][]string{}
	for _, r := range found {
		name, _ := r["name"].(string)
		if mt := orphanTableRe.FindStringSubmatch(name); mt != nil {
			tables[mt[1]] = append(tables[mt[1]], name)
		} else if md := orphanDictRe.FindStringSubmatch(name); md != nil {
			dicts[md[1]] = append(dicts[md[1]], name)
		}
	}
	if len(tables) == 0 && len(dicts) == 0 {
		return 0, nil
	}

	rows, err := m.pg.Query(ctx, `SELECT id FROM dictionaries`)
	if err != nil {
		return 0, err
	}
	live := map[string]bool{}
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return 0, err
		}
		live[strings.ReplaceAll(id, "-", "_")] = true
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, err
	}

	ids := map[string]bool{}
	for id := range tables {
		ids[id] = true
	}
	for id := range dicts {
		ids[id] = true
	}
	swept := 0
	for id := range ids {
		if live[id] {
			continue
		}
		// Dictionaries read from the tables, and the companion from the local
		// table, so drop in that order.
		for _, name := range dicts[id] {
			_ = m.ch.ExecSchema(ctx, m.ch.InjectOnCluster(fmt.Sprintf("DROP DICTIONARY IF EXISTS %s", sqlquote.Ident(name))))
		}
		slices.SortFunc(tables[id], func(a, b string) int { return len(b) - len(a) })
		for _, name := range tables[id] {
			_ = m.ch.ExecSchema(ctx, m.ch.InjectOnCluster(fmt.Sprintf("DROP TABLE IF EXISTS %s SYNC SETTINGS max_table_size_to_drop = 0", sqlquote.Ident(name))))
		}
		swept++
	}
	return swept, nil
}

// writeShardNum is the shard every dictionary row lands on. The Distributed
// companion's sharding key is the constant 0, which resolves to the first shard.
const writeShardNum = 1

// consolidation is the set of rows to rewrite onto the write shard, in key order.
type consolidation struct {
	rows []DictionaryRow
	seqs []uint64
	keys []string
}

// planConsolidation picks, for every key with a copy off the write shard, the copy to
// keep. The copy on the write shard wins, since that is where every later edit lands;
// a key held only off-shard keeps its lowest-numbered copy, so the choice does not
// depend on scan order. Keys already wholly on the write shard are left alone.
func planConsolidation(cols []DictionaryColumn, keyColumn string, found []map[string]interface{}) consolidation {
	type candidate struct {
		row   DictionaryRow
		seq   uint64
		shard uint64
	}
	best := map[string]candidate{}
	stray := map[string]bool{}
	var keyOrder []string

	for _, r := range found {
		key, _ := r[keyColumn].(string)
		if key == "" {
			continue
		}
		shard := toUint64(r["_shard_num"])
		if shard != writeShardNum {
			stray[key] = true
		}
		cur, seen := best[key]
		if !seen {
			keyOrder = append(keyOrder, key)
		} else if cur.shard == writeShardNum || (shard != writeShardNum && cur.shard <= shard) {
			continue
		}
		row := DictionaryRow{Key: key, Fields: make(map[string]string, len(cols))}
		for _, c := range cols {
			row.Fields[c.Name] = fmt.Sprintf("%v", r[c.Name])
		}
		best[key] = candidate{row: row, seq: toUint64(r[seqColumn]), shard: shard}
	}

	var out consolidation
	for _, k := range keyOrder {
		if !stray[k] {
			continue
		}
		out.rows = append(out.rows, best[k].row)
		out.seqs = append(out.seqs, best[k].seq)
		out.keys = append(out.keys, k)
	}
	return out
}

// consolidateShards gathers rows that an older release scattered across shards onto
// the write shard. Those rows went to whichever shard answered the pooled connection,
// so one key can hold a different value on two shards, and FINAL cannot collapse
// copies that live on different shards: the dictionary loads whichever the scan
// returned last. No-op once nothing is off-shard, which is always true of a dictionary
// written by this release.
//
// The rewrite comes before the delete, and never the other way round: a delete that
// ran first would take out rows whose replacement then failed to land. Failing partway
// through therefore leaves the duplicates that were already there for the next
// reconcile to retry, and loses nothing.
func (m *Manager) consolidateShards(ctx context.Context, dict *Dictionary) error {
	if !m.distributed || len(dict.Columns) == 0 {
		return nil
	}
	colRefs := make([]string, 0, len(dict.Columns))
	for _, c := range dict.Columns {
		colRefs = append(colRefs, sqlquote.Ident(c.Name))
	}
	found, err := m.ch.QuerySchema(ctx, fmt.Sprintf("SELECT %s, %s, _shard_num FROM %s FINAL",
		strings.Join(colRefs, ", "), sqlquote.Ident(seqColumn), sqlquote.Ident(chDistTableName(dict.ID))))
	if err != nil {
		return fmt.Errorf("read rows: %w", err)
	}
	plan := planConsolidation(dict.Columns, dict.KeyColumn, found)
	if len(plan.rows) == 0 {
		return nil
	}

	// The delete runs ON CLUSTER and cannot name a shard, so it keys on the ordinal
	// instead: writing the surviving copies above every ordinal already in the table
	// is what makes them addressable separately from the copies they replace.
	maxSeq, err := m.maxSeq(ctx, dict)
	if err != nil {
		return err
	}
	threshold := maxSeq + 1
	staged := make([]uint64, len(plan.rows))
	for i := range staged {
		staged[i] = threshold + uint64(i)
	}
	if err := m.batchInsertRows(ctx, dict, plan.rows, staged); err != nil {
		return err
	}

	quoted := make([]string, 0, len(plan.keys))
	for _, k := range plan.keys {
		quoted = append(quoted, sqlquote.String(k))
	}
	below := fmt.Sprintf("%s < %d", sqlquote.Ident(seqColumn), threshold)
	for i := 0; i < len(quoted); i += csvImportBatchSize {
		end := i + csvImportBatchSize
		if end > len(quoted) {
			end = len(quoted)
		}
		if err := m.deleteRowsByKeys(ctx, dict, quoted[i:end], below); err != nil {
			return err
		}
	}

	// Restore the ordinals the rows had, so consolidation does not reorder the editor.
	// Only the write shard holds them now, so this supersedes the staged copies the
	// way any other edit does. A failure here leaves correct data at staged ordinals.
	if err := m.batchInsertRows(ctx, dict, plan.rows, plan.seqs); err != nil {
		return err
	}
	log.Printf("[Dictionaries] %s: moved %d off-shard row(s) onto shard %d", dict.ID, len(plan.rows), writeShardNum)
	return nil
}

func (m *Manager) createCHObjects(ctx context.Context, dict *Dictionary) error {
	if err := m.invalidatePrefilter(ctx, dict); err != nil {
		return err
	}
	if err := m.createCHTable(ctx, dict); err != nil {
		return err
	}
	if err := m.ensureDistTable(ctx, dict); err != nil {
		return err
	}
	return m.createCHDictionary(ctx, dict, dict.Columns)
}

func (m *Manager) dropCHObjects(ctx context.Context, dict *Dictionary) error {
	_ = m.ch.ExecSchema(ctx, m.ch.InjectOnCluster(fmt.Sprintf("DROP DICTIONARY IF EXISTS %s", sqlquote.Ident(dict.CHDictName))))
	for _, c := range dict.Columns {
		if c.IsKey {
			_ = m.ch.ExecSchema(ctx, m.ch.InjectOnCluster(fmt.Sprintf("DROP DICTIONARY IF EXISTS %s", sqlquote.Ident(chColDictName(dict.ID, c.Name)))))
		}
	}
	_ = m.ch.ExecSchema(ctx, m.ch.InjectOnCluster(fmt.Sprintf("DROP TABLE IF EXISTS %s", sqlquote.Ident(chDistTableName(dict.ID)))))
	// SYNC clears the replica's Keeper path now rather than after the Atomic drop
	// delay. A rebuild re-creates the table under the same name, and would
	// otherwise attach to the old replica metadata and its old columns.
	_ = m.ch.ExecSchema(ctx, m.ch.InjectOnCluster(fmt.Sprintf("DROP TABLE IF EXISTS %s SYNC SETTINGS max_table_size_to_drop = 0", sqlquote.Ident(dict.CHTableName))))
	return nil
}

// dictSourceQuery is what a dictionary reads from its backing table.
//
// FINAL is required: an edit is an insert of a superseding row, so until the parts
// merge the table holds both copies and a HASHED layout would load whichever came
// last. notEmpty drops blank keys, which would otherwise match every log whose
// lookup field is absent.
func (m *Manager) dictSourceQuery(dict *Dictionary, keyCol string, cols []DictionaryColumn) string {
	// ClickHouse maps a source query's columns onto the dictionary's structure by
	// position, not by name, so this list must mirror the declaration exactly: the
	// key first, then the attributes in the order they were declared. Selecting the
	// same columns in any other order silently loads the values into the wrong
	// attributes, and every lookup misses.
	refs := make([]string, 0, len(cols)+1)
	// A HASHED dictionary probes exact bytes, so ignoring case has to happen when the
	// keys are hashed: lower() here is what makes lower() at lookup time hit. An
	// IP_TRIE parses its key as a range, where case does not arise.
	if dict.CaseInsensitiveKeys && NormalizeKind(dict.Kind) != KindNetwork {
		refs = append(refs, fmt.Sprintf("lower(%s)", sqlquote.Ident(keyCol)))
	} else {
		refs = append(refs, sqlquote.Ident(keyCol))
	}
	for _, c := range cols {
		if c.Name == keyCol {
			continue
		}
		refs = append(refs, sqlquote.Ident(c.Name))
	}
	q := fmt.Sprintf("SELECT %s %s", strings.Join(refs, ", "), m.liveRows(dict.ID, keyCol))
	return q
}

// rowTable is the table every row read and write goes through.
//
// On a cluster the backing table is Replicated per shard, so rows written through the
// load-balanced pool land on whichever shard answered and every other shard's copy of
// the dictionary loads empty: logs on those shards enrich to the empty string with no error. Reads
// and writes therefore go through a Distributed companion whose sharding key is the
// constant 0, which pins every row to the first shard. That keeps the table free of
// cross-shard duplicates, which FINAL cannot collapse, so an edit still supersedes the
// row it replaces, and lets each shard's dictionary load the full set.
func (m *Manager) rowTable(id string) string {
	if m.distributed {
		return chDistTableName(id)
	}
	return chTableName(id)
}

// liveRows is the FROM and WHERE every read of a list's current keys shares: the
// dictionary sources and the pattern prefilter must see exactly the same rows.
func (m *Manager) liveRows(id, keyCol string) string {
	return fmt.Sprintf("FROM %s.%s FINAL WHERE notEmpty(%s)", sqlquote.Ident(m.chDB), sqlquote.Ident(m.rowTable(id)), sqlquote.Ident(keyCol))
}

// insertSettings makes a Distributed insert synchronous. The editor reads a row back
// immediately after writing it (row order, row count, dictionary reload), and the
// default background forwarding has not delivered it yet at that point.
func (m *Manager) insertSettings() string {
	if m.distributed {
		return " SETTINGS distributed_foreground_insert = 1"
	}
	return ""
}

// ensureDistTable creates or replaces the Distributed companion for a dictionary's
// backing table. CREATE OR REPLACE rather than IF NOT EXISTS: the companion is created
// "AS <local>", which snapshots the column list, so a later ADD/DROP COLUMN on the
// local table leaves it stale. It holds no data, so replacing it costs nothing.
func (m *Manager) ensureDistTable(ctx context.Context, dict *Dictionary) error {
	if !m.distributed {
		return nil
	}
	// The Distributed engine takes its table argument as a string literal, not as a
	// quoted identifier, so that one is escaped for a string. Both escapers are the
	// identity on the UUID-derived names used here (see chTableName), so this is
	// about using the right one for the context rather than a behaviour change.
	sql := fmt.Sprintf(
		"CREATE OR REPLACE TABLE %s AS %s ENGINE = Distributed(%s, currentDatabase(), %s, 0)",
		sqlquote.Ident(chDistTableName(dict.ID)), sqlquote.Ident(dict.CHTableName),
		sqlquote.String(m.ddlCluster), sqlquote.String(dict.CHTableName))
	if err := m.ch.ExecSchema(ctx, m.ch.InjectOnCluster(sql)); err != nil && !storage.IsDDLTimeout(err) {
		return err
	}
	return nil
}

func (m *Manager) createCHTable(ctx context.Context, dict *Dictionary) error {
	var colDefs []string
	for _, c := range dict.Columns {
		colDefs = append(colDefs, fmt.Sprintf("%s String DEFAULT ''", sqlquote.Ident(c.Name)))
	}
	colDefs = append(colDefs, fmt.Sprintf("%s UInt64 DEFAULT 0", sqlquote.Ident(seqColumn)))
	createSQL := fmt.Sprintf(
		"CREATE TABLE IF NOT EXISTS %s (%s) ENGINE = ReplacingMergeTree() ORDER BY (%s)",
		sqlquote.Ident(dict.CHTableName), strings.Join(colDefs, ", "), sqlquote.Ident(dict.KeyColumn))
	createSQL = m.ch.RewriteEngine(m.ch.InjectOnCluster(createSQL))
	return m.ch.ExecSchema(ctx, createSQL)
}

func (m *Manager) createCHDictionary(ctx context.Context, dict *Dictionary, cols []DictionaryColumn) error {
	return m.ch.ExecSchema(ctx, m.primaryDictionaryDDL(dict, cols))
}

// primaryDictionaryDDL declares a list's own dictionary: keyed by the list's key
// column, laid out by its kind. A pattern list carries the match marker first,
// which is where patternSourceQuery puts it.
func (m *Manager) primaryDictionaryDDL(dict *Dictionary, cols []DictionaryColumn) string {
	attrs := keyAttrs(dict.KeyColumn, cols, NormalizeKind(dict.Kind) == KindPattern)
	return m.dictionaryDDL(dict.CHDictName, dict.KeyColumn, attrs, m.primarySourceQuery(dict, cols), dictLayout(dict.Kind))
}

// keyDictionaryDDL declares the dictionary behind a secondary key column: a
// REGEXP_TREE for a regex key, HASHED for any other, whatever the list's own
// layout.
func (m *Manager) keyDictionaryDDL(dict *Dictionary, colName string, cols []DictionaryColumn) string {
	name := chColDictName(dict.ID, colName)
	if slices.Contains(regexKeyColumns(dict.Kind, dict.KeyColumn, cols), colName) {
		return m.dictionaryDDL(name, colName, keyAttrs(colName, cols, true), m.patternSourceQuery(dict, colName, cols), "REGEXP_TREE")
	}
	return m.dictionaryDDL(name, colName, keyAttrs(colName, cols, false), m.dictSourceQuery(dict, colName, cols), "HASHED()")
}

// keyAttrs is every column but keyCol, after the match marker when marker is set.
func keyAttrs(keyCol string, cols []DictionaryColumn, marker bool) []string {
	var attrs []string
	if marker {
		attrs = append(attrs, PatternMatchAttr)
	}
	for _, c := range cols {
		if c.Name != keyCol {
			attrs = append(attrs, c.Name)
		}
	}
	return attrs
}

// dictionaryDDL renders CREATE OR REPLACE DICTIONARY. The attributes must be in
// the order the source query selects them after the key: ClickHouse maps the
// source's columns by position.
func (m *Manager) dictionaryDDL(name, keyCol string, attrs []string, sourceQuery, layout string) string {
	var attrsStr string
	for _, a := range attrs {
		attrsStr += fmt.Sprintf(",\n    %s String DEFAULT ''", sqlquote.Ident(a))
	}
	createSQL := fmt.Sprintf(
		"CREATE OR REPLACE DICTIONARY %s (\n    %s String%s\n)\nPRIMARY KEY %s\nSOURCE(CLICKHOUSE(USER %s PASSWORD %s QUERY %s))\nLIFETIME(MIN 0 MAX 300)\nLAYOUT(%s)",
		sqlquote.Ident(name),
		sqlquote.Ident(keyCol),
		attrsStr,
		sqlquote.Ident(keyCol),
		sqlquote.String(m.ch.User),
		sqlquote.String(m.ch.Password),
		sqlquote.String(sourceQuery),
		layout,
	)
	return m.ch.InjectOnCluster(createSQL)
}

// recreateAllCHDictionaries drops and recreates the primary dictionary and any secondary
// key column dictionaries after a schema change.
func (m *Manager) recreateAllCHDictionaries(ctx context.Context, dict *Dictionary, cols []DictionaryColumn) error {
	if err := m.invalidatePrefilter(ctx, dict); err != nil {
		return err
	}
	_ = m.ch.ExecSchema(ctx, m.ch.InjectOnCluster(fmt.Sprintf("DROP DICTIONARY IF EXISTS %s", sqlquote.Ident(dict.CHDictName))))
	if err := m.createCHDictionary(ctx, dict, cols); err != nil {
		return err
	}
	for _, c := range cols {
		if c.IsKey {
			_ = m.ch.ExecSchema(ctx, m.ch.InjectOnCluster(fmt.Sprintf("DROP DICTIONARY IF EXISTS %s", sqlquote.Ident(chColDictName(dict.ID, c.Name)))))
			if err := m.createCHDictionaryForKey(ctx, dict, c.Name, cols); err != nil {
				return fmt.Errorf("failed to recreate secondary key dictionary for %q: %w", c.Name, err)
			}
		}
	}
	m.refreshPrefilter(ctx, dict)
	return nil
}

// createCHDictionaryForKey creates a ClickHouse DICTIONARY using colName as the PRIMARY KEY,
// enabling match(column=colName, ...) lookups against this dictionary.
func (m *Manager) createCHDictionaryForKey(ctx context.Context, dict *Dictionary, colName string, cols []DictionaryColumn) error {
	return m.ch.ExecSchema(ctx, m.keyDictionaryDDL(dict, colName, cols))
}

// primarySourceQuery is the source for a list's own dictionary. A pattern list
// needs the shape REGEXP_TREE reads; every other kind reads its columns straight.
func (m *Manager) primarySourceQuery(dict *Dictionary, cols []DictionaryColumn) string {
	if NormalizeKind(dict.Kind) != KindPattern {
		return m.dictSourceQuery(dict, dict.KeyColumn, cols)
	}
	return m.patternSourceQuery(dict, dict.KeyColumn, cols)
}

// patternSourceQuery projects a list's rows into the five columns REGEXP_TREE
// reads, with keyCol as the expression: an id, a parent, the expression, and the
// attribute names and values as parallel arrays.
//
// The id is the row's own sequence, so the order rows were added is the order
// patterns are tried, and the first match wins. parent_id is 0 throughout: the
// list is flat, not a hierarchy.
func (m *Manager) patternSourceQuery(dict *Dictionary, keyCol string, cols []DictionaryColumn) string {
	keys := []string{quoteCHStr(PatternMatchAttr)}
	values := []string{quoteCHStr("1")}
	for _, c := range cols {
		if c.Name == keyCol {
			continue
		}
		keys = append(keys, quoteCHStr(c.Name))
		values = append(values, sqlquote.Ident(c.Name))
	}
	q := fmt.Sprintf(
		"SELECT %s AS id, toUInt64(0) AS parent_id, %s AS regexp, [%s] AS keys, [%s] AS values %s ORDER BY %s",
		sqlquote.Ident(seqColumn), sqlquote.Ident(keyCol),
		strings.Join(keys, ", "), strings.Join(values, ", "),
		m.liveRows(dict.ID, keyCol), sqlquote.Ident(seqColumn))
	return q
}

// quoteCHStr renders a Go string as a ClickHouse string literal.
func quoteCHStr(s string) string {
	return sqlquote.String(s)
}

// dictLayout is the ClickHouse layout a kind is built with. A network list is an
// IP_TRIE, whose key is a CIDR range and whose lookup resolves an address to the
// longest range containing it. Anything else probes the key byte for byte.
func dictLayout(kind string) string {
	switch NormalizeKind(kind) {
	case KindNetwork:
		return "IP_TRIE()"
	case KindPattern:
		return "REGEXP_TREE"
	}
	return "HASHED()"
}

func (m *Manager) updateRowCount(ctx context.Context, dict *Dictionary) {
	countSQL := fmt.Sprintf("SELECT count() FROM %s FINAL", sqlquote.Ident(m.rowTable(dict.ID)))
	rows, err := m.ch.QuerySchema(ctx, countSQL)
	if err != nil || len(rows) == 0 {
		return
	}
	for _, v := range rows[0] {
		var count int64
		switch n := v.(type) {
		case uint64:
			count = int64(n)
		case int64:
			count = n
		}
		_, _ = m.pg.Exec(ctx, `UPDATE dictionaries SET row_count = $1 WHERE id = $2`, count, dict.ID)
		return
	}
}

// ListDictionaryMappings returns a map of dict name -> (key col -> CH dict name) for a fractal or prism,
// plus the set of dictionary names whose keys were hashed lowercased.
// The primary key column always maps to the main dictionary (lookup_<id>).
// Columns with IsKey=true map to their secondary dictionaries (lookup_<id>_by_<col>).
// Used by the query translator for match() resolution.
//
// Both come from one read: a lookup that used the wrong case-sensitivity for its
// dictionary object would silently miss, so the two cannot be allowed to disagree.
// Postgres is read per query rather than cached, so a toggle applies to every
// replica at once.
func (m *Manager) ListDictionaryMappings(ctx context.Context, fractalID, prismID string) (Scope, error) {
	var q string
	var arg string
	if prismID != "" {
		q = `SELECT id, name, key_column, columns, case_insensitive_keys, COALESCE(kind, 'value'), pattern_prefilter, pattern_prefilter_keys FROM dictionaries WHERE prism_id = $1 OR is_global = true`
		arg = prismID
	} else {
		q = `SELECT id, name, key_column, columns, case_insensitive_keys, COALESCE(kind, 'value'), pattern_prefilter, pattern_prefilter_keys FROM dictionaries WHERE fractal_id = $1 OR is_global = true`
		arg = fractalID
	}
	rows, err := m.pg.Query(ctx, q, arg)
	if err != nil {
		return Scope{}, err
	}
	defer rows.Close()

	scope := newScope()
	for rows.Next() {
		var id, name, keyCol, kind string
		var colsJSON, prefilterKeysJSON []byte
		var ci, prefilter bool
		if err := rows.Scan(&id, &name, &keyCol, &colsJSON, &ci, &kind, &prefilter, &prefilterKeysJSON); err != nil {
			return Scope{}, err
		}
		var cols []DictionaryColumn
		if err := json.Unmarshal(colsJSON, &cols); err != nil {
			cols = nil
		}
		scope.add(id, name, keyCol, cols, ci, kind)
		if prefilter && NormalizeKind(kind) == KindPattern {
			scope.Prefilter[chDictName(id)] = m.patternArraySQL(id, keyCol)
		}
		// Only a column still a regex key: a stale verdict must not screen a hashed object.
		var screened []string
		_ = json.Unmarshal(prefilterKeysJSON, &screened)
		for _, c := range regexKeyColumns(kind, keyCol, cols) {
			if slices.Contains(screened, c) {
				scope.Prefilter[chColDictName(id, c)] = m.patternArraySQL(id, c)
			}
		}
	}
	return scope, rows.Err()
}

func newScope() Scope {
	return Scope{
		Mappings:        make(map[string]map[string]string),
		CaseInsensitive: make(map[string]bool),
		Network:         make(map[string]bool),
		Pattern:         make(map[string]bool),
		Prefilter:       make(map[string]string),
	}
}

// add records one dictionary row. The primary key column maps to the list's own
// object and each promoted column to its secondary one.
func (s Scope) add(id, name, keyCol string, cols []DictionaryColumn, caseInsensitive bool, kind string) {
	inner := map[string]string{keyCol: chDictName(id)}
	for _, c := range cols {
		if c.IsKey && c.Name != keyCol {
			inner[c.Name] = chColDictName(id, c.Name)
		}
	}
	// Last write wins, and every field must come from the SAME row: a
	// scope-owned dictionary and a global can share a name, and a lookup that
	// probed the wrong shape would silently miss rather than fail.
	s.Mappings[name] = inner
	s.CaseInsensitive[name] = caseInsensitive
	// Both are keyed by the ClickHouse object, not the list: a secondary key
	// column gets an ordinary HASHED dictionary unless it is a regex key.
	switch NormalizeKind(kind) {
	case KindNetwork:
		s.Network[chDictName(id)] = true
	case KindPattern:
		s.Pattern[chDictName(id)] = true
		for _, c := range regexKeyColumns(kind, keyCol, cols) {
			s.Pattern[chColDictName(id, c)] = true
		}
	}
}

// ---- Dictionary Actions ----

// ListDictionaryActions returns dictionary actions scoped to the given fractal or prism.
// Pass exactly one of fractalID or prismID.
func (m *Manager) ListDictionaryActions(ctx context.Context, fractalID, prismID string) ([]*DictionaryAction, error) {
	base := `SELECT da.id, da.name, da.description, da.dictionary_name,
	               da.max_logs_per_trigger, da.enabled, COALESCE(da.created_by, ''), da.created_at, da.updated_at,
	               COALESCE(da.fractal_id::text, ''), COALESCE(da.prism_id::text, '')
	         FROM dictionary_actions da`
	var args []interface{}
	var where string
	if prismID != "" {
		where = " WHERE da.prism_id = $1"
		args = append(args, prismID)
	} else if fractalID != "" {
		where = " WHERE da.fractal_id = $1"
		args = append(args, fractalID)
	}
	rows, err := m.pg.Query(ctx, base+where+" ORDER BY da.name ASC", args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanDictionaryActions(rows)
}

// GetDictionaryAction returns a single dictionary action by ID.
func (m *Manager) GetDictionaryAction(ctx context.Context, id string) (*DictionaryAction, error) {
	a := &DictionaryAction{}
	err := m.pg.QueryRow(ctx,
		`SELECT da.id, da.name, da.description, da.dictionary_name,
		        da.max_logs_per_trigger, da.enabled, COALESCE(da.created_by, ''), da.created_at, da.updated_at,
		        COALESCE(da.fractal_id::text, ''), COALESCE(da.prism_id::text, '')
		 FROM dictionary_actions da
		 WHERE da.id = $1`, id).
		Scan(&a.ID, &a.Name, &a.Description, &a.DictionaryName,
			&a.MaxLogsPerTrigger, &a.Enabled,
			&a.CreatedBy, &a.CreatedAt, &a.UpdatedAt,
			&a.FractalID, &a.PrismID)
	if err != nil {
		return nil, err
	}
	return a, nil
}

// CreateDictionaryAction creates a new dictionary action scoped to the given fractal or prism.
// Pass exactly one of fractalID or prismID.
func (m *Manager) CreateDictionaryAction(ctx context.Context, name, description, dictName string, maxLogs int, enabled bool, createdBy, fractalID, prismID string) (*DictionaryAction, error) {
	if (fractalID == "") == (prismID == "") {
		return nil, fmt.Errorf("exactly one of fractal_id or prism_id must be set")
	}
	if maxLogs <= 0 {
		maxLogs = 1000
	}
	var fPtr, pPtr interface{}
	if fractalID != "" {
		fPtr = fractalID
	}
	if prismID != "" {
		pPtr = prismID
	}
	var id string
	err := m.pg.QueryRow(ctx,
		`INSERT INTO dictionary_actions (name, description, dictionary_name, max_logs_per_trigger, enabled, created_by, fractal_id, prism_id)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8) RETURNING id`,
		name, description, dictName, maxLogs, enabled, storage.NullableUser(createdBy), fPtr, pPtr).Scan(&id)
	if err != nil {
		return nil, err
	}
	return m.GetDictionaryAction(ctx, id)
}

// UpdateDictionaryAction updates an existing dictionary action.
func (m *Manager) UpdateDictionaryAction(ctx context.Context, id, name, description, dictName string, maxLogs int, enabled bool) (*DictionaryAction, error) {
	if maxLogs <= 0 {
		maxLogs = 1000
	}
	_, err := m.pg.Exec(ctx,
		`UPDATE dictionary_actions SET name=$1, description=$2, dictionary_name=$3,
		 max_logs_per_trigger=$4, enabled=$5 WHERE id=$6`,
		name, description, dictName, maxLogs, enabled, id)
	if err != nil {
		return nil, err
	}
	return m.GetDictionaryAction(ctx, id)
}

// DeleteDictionaryAction deletes a dictionary action.
func (m *Manager) DeleteDictionaryAction(ctx context.Context, id string) error {
	_, err := m.pg.Exec(ctx, `DELETE FROM dictionary_actions WHERE id = $1`, id)
	return err
}

// GetDictionaryActionsByAlertID returns all dictionary actions linked to an alert.
func (m *Manager) GetDictionaryActionsByAlertID(ctx context.Context, alertID string) ([]*DictionaryAction, error) {
	rows, err := m.pg.Query(ctx,
		`SELECT da.id, da.name, da.description, da.dictionary_name,
		        da.max_logs_per_trigger, da.enabled, COALESCE(da.created_by, ''), da.created_at, da.updated_at,
		        COALESCE(da.fractal_id::text, ''), COALESCE(da.prism_id::text, '')
		 FROM dictionary_actions da
		 JOIN alert_dictionary_actions ada ON ada.dictionary_action_id = da.id
		 WHERE ada.alert_id = $1`, alertID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanDictionaryActions(rows)
}

// ExecuteDictionaryAction replaces the target dictionary contents with data from log results.
// The dictionary is created automatically if it doesn't exist. All log fields become columns;
// the first field is used as the key. Existing data is completely overwritten.
// Pass fractalID or prismID (not both) to scope the dictionary.
func (m *Manager) ExecuteDictionaryAction(ctx context.Context, action *DictionaryAction, fractalID, prismID string, logs []map[string]interface{}) (int, error) {
	if action.DictionaryName == "" {
		return 0, fmt.Errorf("dictionary action %q has no target dictionary name", action.Name)
	}
	if fractalID == "" && prismID == "" {
		return 0, fmt.Errorf("fractal_id or prism_id is required to execute dictionary action")
	}

	limit := action.MaxLogsPerTrigger
	if limit <= 0 {
		limit = 1000
	}
	if len(logs) > limit {
		logs = logs[:limit]
	}
	if len(logs) == 0 {
		return 0, nil
	}

	// Collect all field names from logs and determine stable column order.
	// The first field of the first log becomes the key column.
	colOrder := collectLogColumns(logs)
	if len(colOrder) == 0 {
		return 0, nil
	}
	keyCol := colOrder[0]

	// Build rows from logs.
	var upsertRows []DictionaryRow
	for _, logEntry := range logs {
		keyVal := getLogField(logEntry, keyCol)
		if keyVal == "" {
			continue
		}
		fields := make(map[string]string)
		for _, col := range colOrder {
			fields[col] = getLogField(logEntry, col)
		}
		upsertRows = append(upsertRows, DictionaryRow{Key: keyVal, Fields: fields})
	}

	// Owned-only: this path rebuilds the schema and TRUNCATEs before refilling, so
	// resolving the name to a global owned by another scope would destroy that
	// scope's data and republish this scope's rows to every reader of it.
	dict, err := m.GetOwnedDictionaryByName(ctx, fractalID, prismID, action.DictionaryName)
	if err != nil {
		// Dictionary doesn't exist - create it.
		var cols []DictionaryColumn
		for _, c := range colOrder {
			cols = append(cols, DictionaryColumn{Name: c, Type: "string"})
		}
		creator := action.CreatedBy
		if creator == "" {
			creator = "admin"
		}
		dict, err = m.CreateDictionary(ctx, CreateOptions{
			FractalID: fractalID, PrismID: prismID, Name: action.DictionaryName,
			KeyColumn: keyCol, Columns: cols, CreatedBy: creator,
		})
		if err != nil {
			return 0, fmt.Errorf("failed to create dictionary %q: %w", action.DictionaryName, err)
		}
	} else {
		if err := requireEditable(dict); err != nil {
			return 0, err
		}
		// The rows must meet the list's key rule before anything is dropped: a
		// network or pattern list refusing them after the rebuild and TRUNCATE
		// below would be left empty with nothing written in its place.
		if err := validateRowKeys(&Dictionary{KeyColumn: keyCol, Kind: dict.Kind}, upsertRows); err != nil {
			return 0, err
		}
		// Dictionary exists - rebuild schema to match current log fields.
		if err := m.rebuildDictionarySchema(ctx, dict, keyCol, colOrder); err != nil {
			return 0, fmt.Errorf("failed to rebuild dictionary schema: %w", err)
		}
		// Refresh after schema change.
		dict, err = m.GetDictionary(ctx, dict.ID)
		if err != nil {
			return 0, err
		}
	}

	// Truncate existing data.
	truncSQL := m.ch.InjectOnCluster(fmt.Sprintf("TRUNCATE TABLE %s", sqlquote.Ident(dict.CHTableName)))
	if err := m.ch.ExecSchema(ctx, truncSQL); err != nil {
		return 0, fmt.Errorf("failed to truncate dictionary table: %w", err)
	}

	if len(upsertRows) == 0 {
		return 0, nil
	}

	if err := m.UpsertRows(ctx, dict.ID, upsertRows); err != nil {
		return 0, err
	}
	return len(upsertRows), nil
}

// rebuildDictionarySchema drops and recreates the CH table and dictionaries to match new columns.
func (m *Manager) rebuildDictionarySchema(ctx context.Context, dict *Dictionary, keyCol string, colOrder []string) error {
	// Drop all existing CH objects.
	_ = m.dropCHObjects(ctx, dict)

	// Update PG schema.
	var newCols []DictionaryColumn
	for _, c := range colOrder {
		newCols = append(newCols, DictionaryColumn{Name: c, Type: "string"})
	}
	colsJSON, _ := json.Marshal(newCols)
	_, err := m.pg.Exec(ctx,
		`UPDATE dictionaries SET key_column = $1, columns = $2 WHERE id = $3`,
		keyCol, colsJSON, dict.ID)
	if err != nil {
		return err
	}

	// Update dict in memory for CH object creation.
	dict.KeyColumn = keyCol
	dict.Columns = newCols
	dict.CHTableName = chTableName(dict.ID)
	dict.CHDictName = chDictName(dict.ID)

	return m.createCHObjects(ctx, dict)
}

// collectLogColumns returns a stable ordered list of all field names across logs.
// It preserves insertion order from the first log, then appends any extra fields from later logs.
func collectLogColumns(logs []map[string]interface{}) []string {
	seen := make(map[string]bool)
	var order []string

	for _, logEntry := range logs {
		// Check top-level keys (skip "fields" sub-map key itself).
		for k := range logEntry {
			if k == "fields" {
				continue
			}
			if !seen[k] {
				seen[k] = true
				order = append(order, k)
			}
		}
		// Check nested "fields" sub-map.
		if fields, ok := logEntry["fields"].(map[string]interface{}); ok {
			for k := range fields {
				if !seen[k] {
					seen[k] = true
					order = append(order, k)
				}
			}
		}
	}
	return order
}

// scanDictionaryActions scans sql.Rows into a slice of DictionaryAction.
// Expects SELECT columns in this order: id, name, description, dictionary_name,
// max_logs_per_trigger, enabled, created_by, created_at, updated_at, fractal_id, prism_id.
func scanDictionaryActions(rows *sql.Rows) ([]*DictionaryAction, error) {
	var actions []*DictionaryAction
	for rows.Next() {
		a := &DictionaryAction{}
		if err := rows.Scan(&a.ID, &a.Name, &a.Description, &a.DictionaryName,
			&a.MaxLogsPerTrigger, &a.Enabled,
			&a.CreatedBy, &a.CreatedAt, &a.UpdatedAt,
			&a.FractalID, &a.PrismID); err != nil {
			return nil, err
		}
		actions = append(actions, a)
	}
	return actions, rows.Err()
}

// getLogField extracts a string value from a log map, checking top-level and fields sub-map.
func getLogField(log map[string]interface{}, field string) string {
	if v, ok := log[field]; ok {
		return fmt.Sprintf("%v", v)
	}
	if fields, ok := log["fields"].(map[string]interface{}); ok {
		if v, ok := fields[field]; ok {
			return fmt.Sprintf("%v", v)
		}
	}
	return ""
}

var validIdentifierRe = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_\-]*$`)

func isValidIdentifier(s string) bool {
	return len(s) > 0 && len(s) <= 255 && validIdentifierRe.MatchString(s)
}

// GetKeys returns up to limit key-column values from a dictionary, unpaginated.
// Needle lists are read whole and compared in Go, so paging through GetRows (which
// also materialises every other column) would be wasted work.
func (m *Manager) GetKeys(ctx context.Context, id string, limit int) ([]string, error) {
	dict, err := m.GetDictionary(ctx, id)
	if err != nil {
		return nil, err
	}
	keyCol := dict.KeyColumn
	if keyCol == "" {
		return nil, fmt.Errorf("dictionary %q has no key column", dict.Name)
	}
	if limit <= 0 {
		limit = 1_000_000
	}
	sql := fmt.Sprintf("SELECT DISTINCT %s AS k FROM %s FINAL WHERE %s != '' LIMIT %d",
		sqlquote.Ident(keyCol), sqlquote.Ident(m.rowTable(dict.ID)), sqlquote.Ident(keyCol), limit)
	rows, err := m.ch.QuerySchema(ctx, sql)
	if err != nil {
		return nil, fmt.Errorf("read dictionary keys: %w", err)
	}
	keys := make([]string, 0, len(rows))
	for _, r := range rows {
		if s, ok := r["k"].(string); ok && s != "" {
			keys = append(keys, s)
		}
	}
	return keys, nil
}
