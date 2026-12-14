package parser

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
)

// strftimeHandler handles strftime(format, field=timestamp, timezone=UTC, as=_time)
type strftimeHandler struct{}

func (h *strftimeHandler) Declare(cmd CommandNode, ctx *CommandContext) error {
	p, err := strftimeParams(cmd)
	if err != nil {
		return nil
	}
	if p.format != "" {
		expr, err := timeFormatExpr(p.field, convertTimeFormat(p.format), p.timezone, ctx.Registry)
		if err != nil {
			return nil
		}
		ctx.Registry.Register(p.alias, FieldKindPerRow, expr, ctx.CmdIndex)
	} else {
		ctx.Registry.Register(p.alias, FieldKindPerRow, p.alias, ctx.CmdIndex)
	}
	return nil
}

func (h *strftimeHandler) Execute(cmd CommandNode, ctx *CommandContext) error {
	readsFrom := ctx.Registry.mark()
	p, err := strftimeParams(cmd)
	if err != nil {
		return err
	}
	if p.format == "" {
		return fmt.Errorf("strftime() requires a format string")
	}
	safeAlias, err := sanitizeIdentifier(p.alias)
	if err != nil {
		return fmt.Errorf("strftime(): invalid alias: %w", err)
	}
	formatted, err := timeFormatExpr(p.field, convertTimeFormat(p.format), p.timezone, ctx.Registry)
	if err != nil {
		return fmt.Errorf("strftime(): %w", err)
	}
	ctx.Plan.CurrentStage().Layer.UpsertSelect(SelectExpr{Expr: formatted, Alias: safeAlias})
	ctx.Registry.define(safeAlias, formatted, readsFrom)
	return nil
}

type strftimeArgs struct {
	format, timezone, alias string
	field                   Argument
}

// strftimeParams reads strftime()'s arguments once, so Declare and Execute agree.
func strftimeParams(cmd CommandNode) (strftimeArgs, error) {
	p := strftimeArgs{
		timezone: "UTC",
		alias:    "_time",
		field:    Argument{Kind: ArgLiteral, Text: "timestamp"},
	}
	b, err := BindCommand(cmd)
	if err != nil {
		return p, err
	}
	p.format = b.Str("format", "")
	if a, ok := b.First("field"); ok {
		p.field = a
	}
	p.timezone = b.Str("timezone", p.timezone)
	p.alias = b.Str("as", p.alias)
	return p, nil
}

// lowercaseHandler handles lowercase(field, output_field)
type lowercaseHandler struct{}

func (h *lowercaseHandler) Declare(cmd CommandNode, ctx *CommandContext) error {
	return declareCaseFold(cmd, ctx)
}

func (h *lowercaseHandler) Execute(cmd CommandNode, ctx *CommandContext) error {
	return executeCaseFold(cmd, ctx, "lowercase", "lower")
}

// uppercaseHandler handles uppercase(field, output_field)
type uppercaseHandler struct{}

func (h *uppercaseHandler) Declare(cmd CommandNode, ctx *CommandContext) error {
	return declareCaseFold(cmd, ctx)
}

func (h *uppercaseHandler) Execute(cmd CommandNode, ctx *CommandContext) error {
	return executeCaseFold(cmd, ctx, "uppercase", "upper")
}

// caseFoldOutput is the column lowercase()/uppercase() writes: the output= name
// when given, otherwise the input field rebound in place.
func caseFoldOutput(cmd CommandNode) (arg Argument, output string, ok bool) {
	b, err := BindCommand(cmd)
	if err != nil {
		return Argument{}, "", false
	}
	arg, ok = b.First("field")
	if !ok {
		return Argument{}, "", false
	}
	output = b.Str("output", arg.Value())
	return arg, output, output != ""
}

func declareCaseFold(cmd CommandNode, ctx *CommandContext) error {
	if _, output, ok := caseFoldOutput(cmd); ok {
		ctx.Registry.Register(output, FieldKindPerRow, output, ctx.CmdIndex)
	}
	return nil
}

func executeCaseFold(cmd CommandNode, ctx *CommandContext, name, chFunc string) error {
	readsFrom := ctx.Registry.mark()
	arg, output, ok := caseFoldOutput(cmd)
	if !ok {
		return nil
	}
	safeOutput, err := sanitizeIdentifier(output)
	if err != nil {
		return fmt.Errorf("%s(): invalid output field: %w", name, err)
	}
	var ref string
	if arg.FieldName() == "timestamp" {
		ref = "toString(" + ctx.Registry.Column("timestamp").sql + ")"
	} else {
		if ref, err = textArg(arg, ctx.Registry); err != nil {
			return fmt.Errorf("%s(): %w", name, err)
		}
	}
	expr := fmt.Sprintf("%s(%s)", chFunc, ref)
	ctx.Plan.CurrentStage().Layer.UpsertSelect(selectAs(expr, safeOutput))
	ctx.Registry.define(output, expr, readsFrom)
	return nil
}

// evalHandler handles eval(field = expression)
type evalHandler struct{}

func (h *evalHandler) Declare(cmd CommandNode, ctx *CommandContext) error {
	b, err := BindCommand(cmd)
	if err != nil {
		return nil
	}
	for _, a := range b.Positional() {
		name := a.Name
		if name == "" {
			if before, _, found := strings.Cut(a.Value(), "="); found {
				name = strings.TrimSpace(before)
			}
		}
		if name != "" {
			ctx.Registry.Register(name, FieldKindPerRow, name, ctx.CmdIndex)
		}
	}
	return nil
}

func (h *evalHandler) Execute(cmd CommandNode, ctx *CommandContext) error {
	b, err := BindCommand(cmd)
	if err != nil {
		return err
	}
	source := ctx.Plan.CurrentStage()
	for _, a := range b.Positional() {
		name := evalTarget(a)
		if name == "" {
			continue
		}
		// Each assignment reads only what its own expression references.
		fieldFrom := ctx.Registry.mark()
		// Assigning a column this stage already computes replaces that SELECT, so
		// a self-reference would end up pointing at itself. Inline what the column
		// currently is instead: eval(t = b*2) | eval(t = t*3) is (b*2)*3.
		if prior := stageSelectExpr(source, name); prior != "" {
			ctx.Registry.inline(name, prior, ctx.CmdIndex)
		}
		sqlExpr, exprType, err := evalAssignmentSQL(a, ctx.Registry)
		if err != nil {
			return fmt.Errorf("eval(): %w", err)
		}
		safeFieldName, err := sanitizeIdentifier(name)
		if err != nil {
			return fmt.Errorf("eval(): invalid field name: %w", err)
		}
		expr := sqlExpr
		source.Layer.UpsertSelect(selectAs(expr, safeFieldName))
		ctx.Registry.define(name, expr, fieldFrom)
		// A filter coerces text with textToNumber, which rejects a number.
		ctx.Registry.setType(name, exprType.valueType())
	}
	return nil
}

// evalTarget is the column one eval() assignment writes. eval(name = expr)
// parses as a named expression; eval("name = expr") is one quoted assignment,
// so its text is split here.
func evalTarget(a Argument) string {
	if a.Name != "" {
		return a.Name
	}
	name, _, found := strings.Cut(a.Value(), "=")
	if !found {
		return ""
	}
	return strings.TrimSpace(name)
}

// evalAssignmentSQL compiles the right-hand side of one eval() assignment.
func evalAssignmentSQL(a Argument, registry *FieldRegistry) (string, ExprType, error) {
	if a.Name != "" {
		if a.Kind == ArgExpr && a.Expr != nil && a.Expr.Kind != ExprField {
			return compileExpr(a.Expr, registry)
		}
		sql, err := ResolveArg(a, registry)
		if a.IsFieldName() && registry.isText(a.FieldName()) {
			return sql, TypeText, err
		}
		return sql, TypeAny, err
	}
	_, expression, found := strings.Cut(a.Value(), "=")
	if !found {
		return "", TypeAny, nil
	}
	return compileExpressionText(strings.TrimSpace(expression), registry)
}

// stageSelectExpr is the expression a stage already projects under alias, or ""
// when it projects none.
func stageSelectExpr(stage *QueryStage, alias string) string {
	for _, sel := range stage.Layer.Selects {
		if sel.Alias != "" && sel.Name() == alias {
			return sel.Expr
		}
	}
	return ""
}

// regexDefaultColumn holds the match when the pattern names no capture group
// and no as= was given.
const regexDefaultColumn = "_regex"

// regexHandler handles regex(pattern, field=norm_log)
type regexHandler struct{}

func (h *regexHandler) Declare(cmd CommandNode, ctx *CommandContext) error {
	p, err := regexParams(cmd)
	if err != nil || p.pattern == "" {
		return nil
	}
	names := NamedCaptureGroups(p.pattern)
	switch {
	case len(names) > 0:
		// Named capture groups take precedence over as=.
		for _, name := range names {
			ctx.Registry.Register(name, FieldKindPerRow, name, ctx.CmdIndex)
		}
	case p.asName != "":
		ctx.Registry.Register(p.asName, FieldKindPerRow, p.asName, ctx.CmdIndex)
	default:
		ctx.Registry.Register(regexDefaultColumn, FieldKindPerRow, regexDefaultColumn, ctx.CmdIndex)
	}
	return nil
}

func (h *regexHandler) Execute(cmd CommandNode, ctx *CommandContext) error {
	readsFrom := ctx.Registry.mark()
	p, err := regexParams(cmd)
	if err != nil {
		return err
	}
	if p.pattern == "" {
		if len(cmd.Args) == 0 {
			return nil
		}
		return fmt.Errorf("regex() requires a pattern")
	}

	fieldRef, err := contentFieldRef(p.field, ctx.Registry)
	if err != nil {
		return fmt.Errorf("regex(): %w", err)
	}

	sqlPattern, names := rewriteCaptureGroups(p.pattern)

	switch {
	case len(names) > 0:
		for i, name := range names {
			safeName, err := sanitizeIdentifier(name)
			if err != nil {
				return fmt.Errorf("regex(): invalid capture name %q: %w", name, err)
			}
			scalarExpr := fmt.Sprintf("extractAllGroups(%s, %s)[1][%d]", fieldRef, sqlString(sqlPattern), i+1)
			ctx.Plan.CurrentStage().Layer.UpsertSelect(SelectExpr{Expr: scalarExpr, Alias: safeName})
			ctx.Registry.define(safeName, scalarExpr, readsFrom)
		}
	case p.asName != "":
		// Single unnamed capture group aliased via as=. extract() returns the first
		// capturing group as a scalar string, matching the model materialized-view
		// semantics in pkg/models/ddl.go.
		safeName, err := sanitizeIdentifier(p.asName)
		if err != nil {
			return fmt.Errorf("regex(): invalid as name %q: %w", p.asName, err)
		}
		scalarExpr := fmt.Sprintf("extract(%s, %s)", fieldRef, sqlString(sqlPattern))
		ctx.Plan.CurrentStage().Layer.UpsertSelect(SelectExpr{Expr: scalarExpr, Alias: safeName})
		ctx.Registry.define(safeName, scalarExpr, readsFrom)
	default:
		// extractAllGroups requires at least one capturing group; without a name
		// or as= there is also nothing to call the output but _regex.
		if captureGroupCount(sqlPattern) == 0 {
			return fmt.Errorf("regex(): pattern has no capture group; wrap the part to extract in (?<name>...)")
		}
		scalarExpr := fmt.Sprintf("extractAllGroups(%s, %s)", fieldRef, sqlString(sqlPattern))
		ctx.Plan.CurrentStage().Layer.UpsertSelect(SelectExpr{Expr: scalarExpr, Alias: regexDefaultColumn})
		ctx.Registry.define(regexDefaultColumn, scalarExpr, readsFrom)
	}
	return nil
}

type regexArgs struct {
	pattern, asName string
	field           Argument
}

// regexParams reads regex()'s arguments once, so Declare and Execute agree on
// which columns the command produces.
func regexParams(cmd CommandNode) (regexArgs, error) {
	p := regexArgs{field: Argument{Kind: ArgLiteral, Text: normLogColumn}}
	b, err := BindCommand(cmd)
	if err != nil {
		return p, err
	}
	p.pattern = b.StrOf("pattern", "regex")
	if a, ok := b.First("field"); ok {
		p.field = a
	}
	p.asName = b.Str("as", "")
	return p, nil
}

// replaceHandler handles replace(regex, with, field, output_field)
type replaceHandler struct{}

func (h *replaceHandler) Declare(cmd CommandNode, ctx *CommandContext) error {
	b, err := BindCommand(cmd)
	if err != nil {
		return nil
	}
	if output := replaceOutput(b); output != "" && output != normLogColumn {
		ctx.Registry.Register(output, FieldKindPerRow, output, ctx.CmdIndex)
	}
	return nil
}

// replaceField is the column replace() reads, defaulting to the event text.
func replaceField(b *Bound) Argument {
	if a, ok := b.First("field"); ok {
		return a
	}
	return Argument{Kind: ArgLiteral, Text: normLogColumn}
}

// replaceOutput returns the column replace() writes: the one it was named, or
// the field it reads, rebound in place. A computed source has no name to rebind,
// so it gets a derived one.
func replaceOutput(b *Bound) string {
	if output := b.Str("as", ""); output != "" {
		return output
	}
	field := replaceField(b)
	if name := field.FieldName(); name != "" {
		return name
	}
	alias, err := ArgAlias(field)
	if err != nil {
		return normLogColumn
	}
	return strings.Trim(alias, "`")
}

// contentFieldRef resolves a field position whose default is the event text.
// timestamp is rendered as text because these commands match or rewrite strings.
func contentFieldRef(a Argument, registry *FieldRegistry) (string, error) {
	switch a.FieldName() {
	case normLogColumn:
		return registry.Column(normLogColumn).sql, nil
	case "timestamp":
		return "toString(" + registry.Column("timestamp").sql + ")", nil
	}
	return textArg(a, registry)
}

func (h *replaceHandler) Execute(cmd CommandNode, ctx *CommandContext) error {
	readsFrom := ctx.Registry.mark()
	b, err := BindCommand(cmd)
	if err != nil {
		return err
	}
	pattern, hasPattern := b.First("pattern")
	replacement, hasReplacement := b.First("replacement")
	if !hasPattern || !hasReplacement {
		return nil
	}
	outputField := replaceOutput(b)

	fieldRef, err := contentFieldRef(replaceField(b), ctx.Registry)
	if err != nil {
		return fmt.Errorf("replace(): %w", err)
	}

	safeOutput, err := sanitizeIdentifier(outputField)
	if err != nil {
		return fmt.Errorf("replace(): invalid output field: %w", err)
	}

	expr := fmt.Sprintf("replaceRegexpAll(%s, %s, %s)", fieldRef, sqlString(pattern.Value()), sqlString(replacement.Value()))
	ctx.Plan.CurrentStage().Layer.UpsertSelect(selectAs(expr, safeOutput))
	ctx.Registry.define(outputField, expr, readsFrom)
	return nil
}

// concatHandler handles concat([field1,field2,...], as=alias)
type concatHandler struct{}

func (h *concatHandler) Declare(cmd CommandNode, ctx *CommandContext) error {
	return declareFieldListAlias(cmd, ctx, "_concat")
}

func (h *concatHandler) Execute(cmd CommandNode, ctx *CommandContext) error {
	readsFrom := ctx.Registry.mark()
	alias, fields, err := fieldListArgs(cmd, ctx, "concat", "_concat")
	if err != nil {
		return err
	}
	safeOutput, err := sanitizeIdentifier(alias)
	if err != nil {
		return fmt.Errorf("concat(): invalid output field: %w", err)
	}
	expr := fmt.Sprintf("concat(%s)", strings.Join(fields, ", "))
	ctx.Plan.CurrentStage().Layer.UpsertSelect(selectAs(expr, safeOutput))
	ctx.Registry.define(alias, expr, readsFrom)
	return nil
}

// hashHandler handles hash(field1, field2, as=alias)
type hashHandler struct{}

func (h *hashHandler) Declare(cmd CommandNode, ctx *CommandContext) error {
	return declareFieldListAlias(cmd, ctx, "_hash")
}

func (h *hashHandler) Execute(cmd CommandNode, ctx *CommandContext) error {
	readsFrom := ctx.Registry.mark()
	alias, fields, err := fieldListArgs(cmd, ctx, "hash", "_hash")
	if err != nil {
		return err
	}
	safeAlias, err := sanitizeIdentifier(alias)
	if err != nil {
		return fmt.Errorf("hash(): invalid alias: %w", err)
	}
	sqlExpr := fmt.Sprintf("hex(cityHash64(%s))", strings.Join(fields, ", "))
	ctx.Plan.CurrentStage().Layer.UpsertSelect(SelectExpr{Expr: sqlExpr, Alias: safeAlias})
	ctx.Registry.define(safeAlias, sqlExpr, readsFrom)
	return nil
}

// declareFieldListAlias registers the single column a field-list command emits.
func declareFieldListAlias(cmd CommandNode, ctx *CommandContext, defaultAlias string) error {
	alias := defaultAlias
	if b, err := BindCommand(cmd); err == nil {
		alias = b.Str("as", defaultAlias)
	}
	ctx.Registry.Register(alias, FieldKindPerRow, alias, ctx.CmdIndex)
	return nil
}

// csvArguments splits a quoted comma-separated value into one argument per
// field. concat("a,b") has always meant two fields, not a field named "a,b".
func csvArguments(args []Argument) []Argument {
	var out []Argument
	for _, a := range args {
		if !a.Quoted || !strings.Contains(a.Text, ",") {
			out = append(out, a)
			continue
		}
		for _, part := range splitLegacyList(a.Text) {
			out = append(out, Argument{Kind: ArgLiteral, Text: part, Quoted: true, Pos: a.Pos})
		}
	}
	return out
}

// fieldListArgs reads the alias and resolved field references of a command that
// combines several fields into one column (concat, hash).
func fieldListArgs(cmd CommandNode, ctx *CommandContext, name, defaultAlias string) (string, []string, error) {
	b, err := BindCommand(cmd)
	if err != nil {
		return "", nil, err
	}
	args := csvArguments(b.Flat("fields"))
	if len(args) == 0 {
		return "", nil, fmt.Errorf("%s() requires at least one field", name)
	}
	for _, a := range args {
		if a.Value() == "" {
			return "", nil, fmt.Errorf("%s() requires at least one field", name)
		}
	}
	fields := make([]string, 0, len(args))
	for _, a := range args {
		if a.FieldName() == "timestamp" {
			fields = append(fields, "toString("+ctx.Registry.Column("timestamp").sql+")")
			continue
		}
		ref, err := ResolveArg(a, ctx.Registry)
		if err != nil {
			return "", nil, fmt.Errorf("%s(): %w", name, err)
		}
		fields = append(fields, ref)
	}
	return b.Str("as", defaultAlias), fields, nil
}

// nowHandler handles now(output_field)
type nowHandler struct{}

func (h *nowHandler) Declare(cmd CommandNode, ctx *CommandContext) error {
	outputField := "_now"
	if b, err := BindCommand(cmd); err == nil {
		outputField = b.Str("outputField", outputField)
	}
	ctx.Registry.Register(outputField, FieldKindPerRow, outputField, ctx.CmdIndex)
	return nil
}

func (h *nowHandler) Execute(cmd CommandNode, ctx *CommandContext) error {
	readsFrom := ctx.Registry.mark()
	b, err := BindCommand(cmd)
	if err != nil {
		return err
	}
	outputField := b.Str("outputField", "_now")
	safeOutput, err := sanitizeIdentifier(outputField)
	if err != nil {
		return fmt.Errorf("now(): invalid output field: %w", err)
	}
	expr := "now()"
	ctx.Plan.CurrentStage().Layer.UpsertSelect(selectAs(expr, safeOutput))
	ctx.Registry.define(outputField, expr, readsFrom)
	return nil
}

// caseOutputColumn is the column the bare-result form of case { ... } writes.
const caseOutputColumn = "_case"

// caseHandler handles case { condition | result ; ... }
type caseHandler struct{}

func (h *caseHandler) Declare(cmd CommandNode, ctx *CommandContext) error {
	outputField := caseOutputColumn
	ctx.Registry.Register(outputField, FieldKindPerRow, outputField, ctx.CmdIndex)

	compiled, err := compileCase(cmd.Branches, ctx.Registry, ctx.Opts)
	if err != nil {
		return err
	}
	for _, assignment := range compiled.assignments {
		ctx.Registry.Register(assignment.Field, FieldKindPerRow, assignment.Field, ctx.CmdIndex)
	}
	// Conditional aggregations (count()/sum()/... per branch) are aggregates of
	// the current stage; register them so downstream groupby/HAVING compose.
	for _, agg := range compiled.aggregates {
		ctx.Registry.Register(agg.alias, FieldKindAggregate, agg.alias, ctx.CmdIndex)
		ctx.Plan.IsAggregated = true
	}
	return nil
}

func (h *caseHandler) Execute(cmd CommandNode, ctx *CommandContext) error {
	readsFrom := ctx.Registry.mark()
	outputField := caseOutputColumn

	compiled, err := compileCase(cmd.Branches, ctx.Registry, ctx.Opts)
	if err != nil {
		return err
	}
	source := ctx.Plan.CurrentStage()

	// Per-row field assignments: each becomes a CASE ... END column.
	for _, col := range compiled.assignments {
		source.Layer.UpsertSelect(selectAs(col.SQL, col.Field))
		ctx.Registry.define(col.Field, col.SQL, readsFrom)
	}

	// Legacy bare-result form: a single output field.
	if len(compiled.whenClauses) > 0 {
		caseSQL := fmt.Sprintf("CASE %s", strings.Join(compiled.whenClauses, " "))
		if compiled.defaultClause != "" {
			caseSQL += fmt.Sprintf(" ELSE %s", compiled.defaultClause)
		} else {
			caseSQL += " ELSE NULL"
		}
		caseSQL += " END"
		source.Layer.UpsertSelect(selectAs(caseSQL, outputField))
		ctx.Registry.define(outputField, caseSQL, readsFrom)
	}

	// Conditional aggregations via -If combinators (single-pass, N per branch).
	for _, agg := range compiled.aggregates {
		source.Layer.UpsertSelect(SelectExpr{Expr: agg.expr, Alias: agg.alias})
		ctx.Registry.Register(agg.alias, FieldKindAggregate, agg.alias, ctx.CmdIndex)
		ctx.Registry.define(agg.alias, agg.alias, readsFrom)
		ctx.Plan.aggregationOutputs[agg.alias] = true
		ctx.Plan.IsAggregated = true
	}
	return nil
}

// lenHandler handles len(field) and len(field, as=name).
// Without as=, the result is the shared field _len; with as=, it is the given
// name, so multiple len() calls in one pipeline do not collide on _len.
type lenHandler struct{}

// lenArgs returns the source field and output name for a len() command.
func lenArgs(cmd CommandNode) (field Argument, outName string, ok bool) {
	b, err := BindCommand(cmd)
	if err != nil {
		return Argument{}, "_len", false
	}
	field, ok = b.First("field")
	return field, b.Str("as", "_len"), ok
}

func (h *lenHandler) Declare(cmd CommandNode, ctx *CommandContext) error {
	// The numeric SELECT alias is registered as FieldKindAssignment so condition
	// routing can reference it by name without wrapping in textToNumber.
	_, outName, _ := lenArgs(cmd)
	if outName != "" {
		ctx.Registry.Register(outName, FieldKindAssignment, outName, ctx.CmdIndex)
	}
	return nil
}

func (h *lenHandler) Execute(cmd CommandNode, ctx *CommandContext) error {
	readsFrom := ctx.Registry.mark()
	field, outName, ok := lenArgs(cmd)
	if ok && outName != "" {
		fieldRef, err := textArg(field, ctx.Registry)
		if err != nil {
			return fmt.Errorf("len(): %w", err)
		}
		safeName, err := sanitizeIdentifier(outName)
		if err != nil {
			return fmt.Errorf("len(): invalid as name %q: %w", outName, err)
		}
		expr := fmt.Sprintf("length(%s)", fieldRef)
		ctx.Plan.CurrentStage().Layer.UpsertSelect(selectAs(expr, safeName))
		ctx.Registry.define(safeName, fmt.Sprintf("length(%s)", fieldRef), readsFrom)
	}
	return nil
}

// logSizeHandler handles logSize() and logSize(field, as=name).
// With no field it measures the event via byteSize(norm_log); pass a
// field to size a specific column instead. The result is the shared field _size
// (or the as= name), so it can be summed/aggregated downstream to diagnose log
// growth, e.g. | logSize() | groupby(channel, function=sum(_size)).
type logSizeHandler struct{}

// logSizeArgs returns the source field and output name for a logSize() command.
// The field defaults to norm_log (the normalized event text).
func logSizeArgs(cmd CommandNode) (field Argument, outName string) {
	field = Argument{Kind: ArgLiteral, Text: normLogColumn}
	b, err := BindCommand(cmd)
	if err != nil {
		return field, "_size"
	}
	if a, ok := b.First("field"); ok {
		field = a
	}
	return field, b.Str("as", "_size")
}

func (h *logSizeHandler) Declare(cmd CommandNode, ctx *CommandContext) error {
	// Numeric SELECT alias, registered like _len so condition/aggregation routing
	// can reference it by name without re-wrapping in textToNumber.
	_, outName := logSizeArgs(cmd)
	if outName != "" {
		ctx.Registry.Register(outName, FieldKindAssignment, outName, ctx.CmdIndex)
	}
	return nil
}

func (h *logSizeHandler) Execute(cmd CommandNode, ctx *CommandContext) error {
	readsFrom := ctx.Registry.mark()
	field, outName := logSizeArgs(cmd)
	if outName == "" {
		return nil
	}
	fieldRef, err := ResolveArg(field, ctx.Registry)
	if err != nil {
		return fmt.Errorf("logSize(): %w", err)
	}
	safeName, err := sanitizeIdentifier(outName)
	if err != nil {
		return fmt.Errorf("logSize(): invalid as name %q: %w", outName, err)
	}
	// byteSize() returns the estimated uncompressed in-memory byte size per row.
	expr := fmt.Sprintf("byteSize(%s)", fieldRef)
	ctx.Plan.CurrentStage().Layer.UpsertSelect(selectAs(expr, safeName))
	ctx.Registry.define(safeName, fmt.Sprintf("byteSize(%s)", fieldRef), readsFrom)
	return nil
}

// levenshteinHandler handles levenshtein(field1, field2)
type levenshteinHandler struct{}

func (h *levenshteinHandler) Declare(cmd CommandNode, ctx *CommandContext) error {
	// _distance produces a numeric SELECT alias; same reasoning as _len.
	alias, err := transformAlias(cmd, "_distance")
	if err != nil {
		return nil
	}
	ctx.Registry.Register(alias, FieldKindAssignment, alias, ctx.CmdIndex)
	return nil
}

func (h *levenshteinHandler) Execute(cmd CommandNode, ctx *CommandContext) error {
	readsFrom := ctx.Registry.mark()
	b, err := BindCommand(cmd)
	if err != nil {
		return err
	}
	a1, ok1 := b.First("s1")
	a2, ok2 := b.First("s2")
	if ok1 && ok2 {
		ref1, err := levenshteinOperand(a1, ctx.Registry)
		if err != nil {
			return fmt.Errorf("levenshtein(): %w", err)
		}
		ref2, err := levenshteinOperand(a2, ctx.Registry)
		if err != nil {
			return fmt.Errorf("levenshtein(): %w", err)
		}
		alias, err := transformAlias(cmd, "_distance")
		if err != nil {
			return err
		}
		sqlExpr := fmt.Sprintf("damerauLevenshteinDistance(%s, %s)", ref1, ref2)
		ctx.Plan.CurrentStage().Layer.UpsertSelect(SelectExpr{Expr: sqlExpr, Alias: alias})
		ctx.Registry.define(alias, sqlExpr, readsFrom)
	}
	return nil
}

// levenshteinOperand resolves one side of levenshtein(): a quoted value is the
// string to compare against, anything else is a field or an expression over one.
func levenshteinOperand(a Argument, registry *FieldRegistry) (string, error) {
	if a.Quoted {
		return sqlString(a.Text), nil
	}
	return textArg(a, registry)
}

// base64decodeHandler handles base64decode(field)
type base64decodeHandler struct{}

func (h *base64decodeHandler) Declare(cmd CommandNode, ctx *CommandContext) error {
	alias, err := transformAlias(cmd, "_decoded")
	if err != nil {
		return nil
	}
	ctx.Registry.Register(alias, FieldKindPerRow, alias, ctx.CmdIndex)
	return nil
}

func (h *base64decodeHandler) Execute(cmd CommandNode, ctx *CommandContext) error {
	readsFrom := ctx.Registry.mark()
	_, arg, ok, err := firstFieldArg(cmd, "field")
	if err != nil {
		return err
	}
	if ok {
		fieldRef, err := textArg(arg, ctx.Registry)
		if err != nil {
			return err
		}
		alias, err := transformAlias(cmd, "_decoded")
		if err != nil {
			return err
		}
		sqlExpr := fmt.Sprintf("tryBase64Decode(%s)", fieldRef)
		ctx.Plan.CurrentStage().Layer.UpsertSelect(SelectExpr{Expr: sqlExpr, Alias: alias})
		ctx.Registry.define(alias, sqlExpr, readsFrom)
	}
	return nil
}

// splitHandler handles split(field, delimiter, index)
type splitHandler struct{}

func (h *splitHandler) Declare(cmd CommandNode, ctx *CommandContext) error {
	alias, err := transformAlias(cmd, "_split")
	if err != nil {
		return nil
	}
	ctx.Registry.Register(alias, FieldKindPerRow, alias, ctx.CmdIndex)
	return nil
}

func (h *splitHandler) Execute(cmd CommandNode, ctx *CommandContext) error {
	readsFrom := ctx.Registry.mark()
	b, arg, ok, err := firstFieldArg(cmd, "field")
	if err != nil {
		return err
	}
	if delimiter, indexStr := b.Str("delimiter", ""), b.Str("index", ""); ok && indexStr != "" {
		index, err := strconv.Atoi(indexStr)
		if err != nil {
			return fmt.Errorf("split(): index must be numeric, got %q", indexStr)
		}
		fieldRef, err := textArg(arg, ctx.Registry)
		if err != nil {
			return fmt.Errorf("split(): %w", err)
		}
		alias, err := transformAlias(cmd, "_split")
		if err != nil {
			return err
		}
		sqlExpr := fmt.Sprintf("splitByString(%s, %s)[%d]", sqlString(delimiter), fieldRef, index)
		ctx.Plan.CurrentStage().Layer.UpsertSelect(SelectExpr{Expr: sqlExpr, Alias: alias})
		ctx.Registry.define(alias, sqlExpr, readsFrom)
	}
	return nil
}

// substrHandler handles substr(field, start, length)
type substrHandler struct{}

func (h *substrHandler) Declare(cmd CommandNode, ctx *CommandContext) error {
	alias, err := transformAlias(cmd, "_substr")
	if err != nil {
		return nil
	}
	ctx.Registry.Register(alias, FieldKindPerRow, alias, ctx.CmdIndex)
	return nil
}

func (h *substrHandler) Execute(cmd CommandNode, ctx *CommandContext) error {
	readsFrom := ctx.Registry.mark()
	b, arg, ok, err := firstFieldArg(cmd, "field")
	if err != nil {
		return err
	}
	if startStr := b.Str("start", ""); ok && startStr != "" {
		start, err := strconv.Atoi(startStr)
		if err != nil {
			return fmt.Errorf("substr(): start must be numeric, got %q", startStr)
		}
		fieldRef, err := textArg(arg, ctx.Registry)
		if err != nil {
			return fmt.Errorf("substr(): %w", err)
		}
		var sqlExpr string
		if lengthStr := b.Str("length", ""); lengthStr != "" {
			length, err := strconv.Atoi(lengthStr)
			if err != nil {
				return fmt.Errorf("substr(): length must be numeric, got %q", lengthStr)
			}
			sqlExpr = fmt.Sprintf("substring(%s, %d, %d)", fieldRef, start, length)
		} else {
			sqlExpr = fmt.Sprintf("substring(%s, %d)", fieldRef, start)
		}
		alias, err := transformAlias(cmd, "_substr")
		if err != nil {
			return err
		}
		ctx.Plan.CurrentStage().Layer.UpsertSelect(SelectExpr{Expr: sqlExpr, Alias: alias})
		ctx.Registry.define(alias, sqlExpr, readsFrom)
	}
	return nil
}

// urldecodeHandler handles urldecode(field)
type urldecodeHandler struct{}

func (h *urldecodeHandler) Declare(cmd CommandNode, ctx *CommandContext) error {
	alias, err := transformAlias(cmd, "_urldecoded")
	if err != nil {
		return nil
	}
	ctx.Registry.Register(alias, FieldKindPerRow, alias, ctx.CmdIndex)
	return nil
}

func (h *urldecodeHandler) Execute(cmd CommandNode, ctx *CommandContext) error {
	readsFrom := ctx.Registry.mark()
	_, arg, ok, err := firstFieldArg(cmd, "field")
	if err != nil {
		return err
	}
	if ok {
		fieldRef, err := textArg(arg, ctx.Registry)
		if err != nil {
			return err
		}
		alias, err := transformAlias(cmd, "_urldecoded")
		if err != nil {
			return err
		}
		sqlExpr := fmt.Sprintf("decodeURLComponent(%s)", fieldRef)
		ctx.Plan.CurrentStage().Layer.UpsertSelect(SelectExpr{Expr: sqlExpr, Alias: alias})
		ctx.Registry.define(alias, sqlExpr, readsFrom)
	}
	return nil
}

// coalesceHandler handles coalesce(field1, field2, ...)
type coalesceHandler struct{}

func (h *coalesceHandler) Declare(cmd CommandNode, ctx *CommandContext) error {
	alias, err := transformAlias(cmd, "_coalesced")
	if err != nil {
		return nil
	}
	ctx.Registry.Register(alias, FieldKindPerRow, alias, ctx.CmdIndex)
	return nil
}

func (h *coalesceHandler) Execute(cmd CommandNode, ctx *CommandContext) error {
	readsFrom := ctx.Registry.mark()
	b, err := BindCommand(cmd)
	if err != nil {
		return err
	}
	if args := b.Flat("fields"); len(args) >= 2 {
		var conditions []string
		for _, a := range args {
			ref, err := textArg(a, ctx.Registry)
			if err != nil {
				return fmt.Errorf("coalesce(): %w", err)
			}
			conditions = append(conditions, fmt.Sprintf("%s != '' AND %s IS NOT NULL, %s", ref, ref, ref))
		}
		alias, err := transformAlias(cmd, "_coalesced")
		if err != nil {
			return err
		}
		sqlExpr := fmt.Sprintf("multiIf(%s, '')", strings.Join(conditions, ", "))
		ctx.Plan.CurrentStage().Layer.UpsertSelect(SelectExpr{Expr: sqlExpr, Alias: alias})
		ctx.Registry.define(alias, sqlExpr, readsFrom)
	}
	return nil
}

// sprintfHandler handles sprintf(format, field1, field2, ..., as=alias)
type sprintfHandler struct{}

func (h *sprintfHandler) Declare(cmd CommandNode, ctx *CommandContext) error {
	return declareFieldListAlias(cmd, ctx, "_sprintf")
}

func (h *sprintfHandler) Execute(cmd CommandNode, ctx *CommandContext) error {
	readsFrom := ctx.Registry.mark()
	b, err := BindCommand(cmd)
	if err != nil {
		return err
	}
	formatStr := b.Str("format", "")
	if formatStr == "" {
		return fmt.Errorf("sprintf() requires a format string")
	}
	alias := b.Str("as", "_sprintf")
	verbs := printfVerbs(formatStr)
	var fieldRefs []string
	for i, a := range b.Flat("fields") {
		ref, err := ResolveArg(a, ctx.Registry)
		if err != nil {
			return fmt.Errorf("sprintf(): %w", err)
		}
		verb := byte('s')
		if i < len(verbs) {
			verb = verbs[i]
		}
		fieldRefs = append(fieldRefs, printfArg(ref, verb))
	}
	safeAlias, err := sanitizeIdentifier(alias)
	if err != nil {
		return fmt.Errorf("sprintf(): invalid alias: %w", err)
	}
	var printfArgs string
	if len(fieldRefs) > 0 {
		printfArgs = sqlString(formatStr) + ", " + strings.Join(fieldRefs, ", ")
	} else {
		printfArgs = sqlString(formatStr)
	}
	expr := fmt.Sprintf("printf(%s)", printfArgs)
	ctx.Plan.CurrentStage().Layer.UpsertSelect(selectAs(expr, safeAlias))
	ctx.Registry.define(safeAlias, fmt.Sprintf("printf(%s)", printfArgs), readsFrom)
	return nil
}

// printfVerbs lists the conversions a format string asks for, in order, skipping
// the %% escape. Flags, width and precision sit between the % and the verb.
func printfVerbs(format string) []byte {
	var out []byte
	for i := 0; i < len(format); i++ {
		if format[i] != '%' {
			continue
		}
		j := i + 1
		for j < len(format) && strings.IndexByte("-+ #0123456789.", format[j]) >= 0 {
			j++
		}
		if j >= len(format) {
			break
		}
		if format[j] != '%' {
			out = append(out, format[j])
		}
		i = j
	}
	return out
}

// printfArg casts one argument to the type its conversion needs. Every field
// resolves to a String, and ClickHouse's printf rejects a String for a numeric
// conversion ("Bad format %d"), so a query using %d failed at the server for
// every row. OrZero rather than a plain cast: the value is whatever the log
// carried, and a non-numeric one has to print as 0 rather than fail the query.
func printfArg(ref string, verb byte) string {
	switch verb {
	case 'd', 'i', 'u', 'x', 'X', 'o', 'b', 'c':
		return fmt.Sprintf("toInt64OrZero(ifNull(toString(%s), ''))", ref)
	case 'f', 'F', 'e', 'E', 'g', 'G':
		return fmt.Sprintf("toFloat64OrZero(ifNull(toString(%s), ''))", ref)
	}
	return fmt.Sprintf("ifNull(%s, '')", ref)
}

// requireMatched reads whether a lookup keeps only the rows it matched. require=
// is the spelling, because it says what happens to a row that does not match;
// strict= is the original one and still parses, because saved queries carry it.
// Named the same on every command that has the setting, even where the default
// differs, so one word means one thing.
func requireMatched(b *Bound, def bool) bool {
	if b.Has("require") {
		return b.Flag("require", def)
	}
	return b.Flag("strict", def)
}

// matchFieldRef renders the value a dictionary lookup is made with. dictGet
// compares against a String key, so the reference is cast either way.
func matchFieldRef(a Argument, registry *FieldRegistry) string {
	if a.FieldName() == "timestamp" {
		return "toString(" + registry.Column("timestamp").sql + ")"
	}
	ref, err := ResolveArg(a, registry)
	if err != nil {
		return ""
	}
	return "toString(" + ref + ")"
}

// dictProbe is the value a lookup is made with, in the shape the dictionary's
// layout needs. The layout belongs to the ClickHouse object rather than to the
// list, because a secondary key column on a network or pattern list resolves to
// an ordinary HASHED dictionary unless it is a regex key; case-insensitivity is
// a property of the list, which hashes every one of its objects the same way.
func dictProbe(fieldRef, dictName, chLookupName string, isPattern bool, opts QueryOptions) string {
	if fieldRef == "" {
		return fieldRef
	}
	// A pattern is matched against the value as the log carries it. The
	// expressions are stored as written, so lowering the probe would stop every
	// one carrying an upper-case letter from ever matching; a pattern says it for
	// itself with (?i).
	if isPattern {
		return fieldRef
	}
	// A network list is an IP_TRIE, whose key is a range: it is probed with an
	// address, and the server rejects a string outright. OrDefault rather than a
	// plain cast, because the field is whatever the log carried and an
	// unparseable value has to miss rather than fail the query.
	if opts.NetworkDicts[chLookupName] {
		return "toIPv6OrDefault(" + fieldRef + ")"
	}
	if !opts.CaseInsensitiveDicts[dictName] {
		return fieldRef
	}
	return "lower(" + fieldRef + ")"
}

// dictMembershipSQL tests whether a lookup hits. A REGEXP_TREE has no dictHas,
// so a pattern list answers from the marker attribute set on every one of its
// rows, which an ordinary attribute holding an empty value could not do.
func dictMembershipSQL(dictRef, probeRef string, pattern bool) string {
	if pattern {
		return fmt.Sprintf("dictGetOrDefault(%s, %s, %s, '') = '1'", sqlString(dictRef), sqlString(PatternMatchAttr), probeRef)
	}
	return fmt.Sprintf("dictHas(%s, %s)", sqlString(dictRef), probeRef)
}

// lookupRef is a lookup key column resolved to the dictionary object match()
// probes.
type lookupRef struct {
	dict, object, ref string
	pattern           bool
	// prefilter is the pattern list's expressions as an array, or "" when it is
	// not screened (see QueryOptions.PatternPrefilters).
	prefilter string
	// attrs, when set, are the attributes read together in one tuple lookup,
	// the marker first (see reading).
	attrs []string
	opts  QueryOptions
}

// resolveLookup resolves a lookup and key column in opts' scope.
func resolveLookup(dictName, keyColumn string, opts QueryOptions) (lookupRef, error) {
	colMap, known := opts.Dictionaries[dictName]
	if !known {
		return lookupRef{}, fmt.Errorf("dictionary %q not found in this fractal or prism", dictName)
	}
	object := colMap[keyColumn]
	if object == "" {
		return lookupRef{}, fmt.Errorf("dictionary %q has no key column %q - enable that column as a key on the Lookups page", dictName, keyColumn)
	}
	l := lookupRef{dict: dictName, object: object, ref: dictRef(opts.DictionaryDatabase, object),
		pattern: opts.PatternDicts[object], opts: opts}
	if l.pattern {
		l.prefilter = opts.PatternPrefilters[object]
	}
	return l, nil
}

func (l lookupRef) probe(fieldRef string) string {
	return dictProbe(fieldRef, l.dict, l.object, l.pattern, l.opts)
}

// screen is the Hyperscan pass over every expression in the list, or "" when
// the list has none. It assumes Hyperscan matches whatever RE2 does, so a row it
// rejects matches no expression and and()/if() can skip the dictionary.
func (l lookupRef) screen(probeRef string) string {
	if l.prefilter == "" {
		return ""
	}
	return fmt.Sprintf("multiMatchAny(%s, %s)", probeRef, l.prefilter)
}

// reading returns l set to read cols. A REGEXP_TREE walks its expressions on
// every dictGet, so a pattern list reads the marker and every include column
// in one tuple lookup, spelled identically at each use so ClickHouse computes
// it once per row. A hashed lookup is cheap enough to keep per column.
func (l lookupRef) reading(cols []string, keyColumn string) lookupRef {
	if !l.pattern {
		return l
	}
	attrs := []string{PatternMatchAttr}
	for _, c := range cols {
		if c != keyColumn && !slices.Contains(attrs, c) {
			attrs = append(attrs, c)
		}
	}
	if len(attrs) > 1 {
		l.attrs = attrs
	}
	return l
}

// row is the tuple lookup of l.attrs. The screen wraps the whole tuple, since
// screening inside each tupleElement would run the lookup once per column.
// Without one, identity() stops optimize_dictget_tuple_element splitting the
// lookup back into one dictGet per column.
func (l lookupRef) row(probeRef string) string {
	names := make([]string, len(l.attrs))
	empty := make([]string, len(l.attrs))
	for i, a := range l.attrs {
		names[i] = sqlString(a)
		empty[i] = "''"
	}
	def := "(" + strings.Join(empty, ", ") + ")"
	get := fmt.Sprintf("dictGetOrDefault(%s, (%s), %s, %s)", sqlString(l.ref), strings.Join(names, ", "), probeRef, def)
	if s := l.screen(probeRef); s != "" {
		return fmt.Sprintf("if(%s, %s, %s)", s, get, def)
	}
	return "identity(" + get + ")"
}

// membership tests whether probeRef hits the lookup.
func (l lookupRef) membership(probeRef string) string {
	if l.attrs != nil {
		return fmt.Sprintf("tupleElement(%s, 1) = '1'", l.row(probeRef))
	}
	hit := dictMembershipSQL(l.ref, probeRef, l.pattern)
	if s := l.screen(probeRef); s != "" {
		return fmt.Sprintf("(%s AND %s)", s, hit)
	}
	return hit
}

// value returns one include column. The key column is not a dictionary
// attribute, so it echoes displayRef, the value as the log carries it, on a hit.
func (l lookupRef) value(col, keyColumn, probeRef, displayRef string) string {
	if col == keyColumn {
		return fmt.Sprintf("if(%s, %s, '')", l.membership(probeRef), displayRef)
	}
	if i := slices.Index(l.attrs, col); i >= 0 {
		return fmt.Sprintf("tupleElement(%s, %d)", l.row(probeRef), i+1)
	}
	get := fmt.Sprintf("dictGetOrDefault(%s, %s, %s, '')", sqlString(l.ref), sqlString(col), probeRef)
	if s := l.screen(probeRef); s != "" {
		return fmt.Sprintf("if(%s, %s, '')", s, get)
	}
	return get
}

// LookupMembership is match()'s membership test of fieldRef, a SQL expression,
// for a caller outside a query.
func LookupMembership(fieldRef, dictName, keyColumn string, opts QueryOptions) (string, error) {
	lk, err := resolveLookup(dictName, keyColumn, opts)
	if err != nil {
		return "", err
	}
	return lk.membership(lk.probe(fieldRef)), nil
}

// PatternMatchAttr mirrors dictionaries.PatternMatchAttr. Named here rather than
// imported because the parser cannot depend on the dictionary package without a
// cycle; pkg/query sees both and asserts they agree.
const PatternMatchAttr = "_match"

// matchHandler handles match(dict="name", field=logfield, column=keycolumn, include=[col1,col2])
type matchHandler struct{}

func (h *matchHandler) Declare(cmd CommandNode, ctx *CommandContext) error {
	b, err := BindCommand(cmd)
	if err != nil {
		return nil
	}
	fieldArg, hasField := b.First("field")
	keyColumn := b.Str("column", "")
	dictName := b.Str("dict", "")
	includeColumns := b.Strings("include")

	// Execute reports an unresolved lookup; here it only leaves the columns plain.
	lk, lkErr := resolveLookup(dictName, keyColumn, ctx.Opts)
	lk = lk.reading(includeColumns, keyColumn)
	fieldRef := matchFieldRef(fieldArg, ctx.Registry)

	for _, c := range includeColumns {
		if lkErr == nil && hasField && fieldRef != "" {
			expr := lk.value(c, keyColumn, lk.probe(fieldRef), fieldRef)
			ctx.Registry.Register(c, FieldKindPerRow, expr, ctx.CmdIndex)
		} else {
			ctx.Registry.Register(c, FieldKindPerRow, c, ctx.CmdIndex)
		}
	}
	return nil
}

func (h *matchHandler) Execute(cmd CommandNode, ctx *CommandContext) error {
	readsFrom := ctx.Registry.mark()
	b, err := BindCommand(cmd)
	if err != nil {
		return err
	}
	dictName := b.Str("dict", "")
	fieldArg, hasField := b.First("field")
	keyColumn := b.Str("column", "")
	includeColumns := b.Strings("include")
	strict := requireMatched(b, false)

	if dictName == "" {
		return fmt.Errorf("match() requires dict= parameter")
	}
	if !hasField {
		return fmt.Errorf("match() requires field= parameter")
	}
	if len(includeColumns) == 0 {
		return fmt.Errorf("match() include= names no columns: list at least one, or drop include= to keep only the rows the lookup holds")
	}
	if keyColumn == "" {
		return fmt.Errorf("match() requires column= parameter to specify the lookup key column")
	}

	if ctx.Opts.Dictionaries == nil {
		return fmt.Errorf("match() is not available here: this context has no dictionaries")
	}
	lk, err := resolveLookup(dictName, keyColumn, ctx.Opts)
	if err != nil {
		return err
	}
	lk = lk.reading(includeColumns, keyColumn)

	// Resolve through the registry so an earlier command that rewrote this field
	// (lowercase, eval, regex...) is what gets looked up, not the raw stored value.
	var fieldRef string
	probeReads, _ := ctx.Registry.track(func() error { fieldRef = matchFieldRef(fieldArg, ctx.Registry); return nil })
	probeRef := lk.probe(fieldRef)
	if lk.prefilter != "" {
		// The screen reads the list's expressions from its source table.
		ctx.Registry.Foreign(lk.dict)
	}
	for _, col := range includeColumns {
		safeCol, colErr := sanitizeIdentifier(col)
		if colErr != nil {
			return fmt.Errorf("match(): invalid include column: %w", colErr)
		}
		scalarExpr := lk.value(col, keyColumn, probeRef, fieldRef)
		ctx.Plan.CurrentStage().Layer.UpsertSelect(SelectExpr{Expr: scalarExpr, Alias: safeCol})
		ctx.Registry.define(col, scalarExpr, readsFrom)
	}

	if strict {
		// The stage it runs in: after an aggregation that is the grouped output.
		hit := atom(lk.membership(probeRef))
		hit.deps = probeReads.deps()
		if lk.prefilter != "" {
			hit.deps = hit.deps.and(deps{foreign: true})
		}
		ctx.Plan.CurrentStage().Layer.Where = append(ctx.Plan.CurrentStage().Layer.Where, hit)
	}
	return nil
}

// predicate compiles match() used as a row condition: the lookup holds the row's
// value, exactly the rows require=true keeps. NOT around it keeps the rest.
func (h *matchHandler) predicate(cmd CommandNode, ctx *CommandContext) (predicate, error) {
	b, err := BindCommand(cmd)
	if err != nil {
		return predicate{}, err
	}
	if b.Has("include") {
		return predicate{}, fmt.Errorf("match() as a condition only tests whether the lookup holds the value, so include= has no effect; drop it")
	}
	for _, name := range []string{"require", "strict"} {
		if b.Has(name) {
			return predicate{}, fmt.Errorf("match() without include= only tests whether the lookup holds the value, so %s= has no effect; drop it", name)
		}
	}
	fieldArg, _ := b.First("field")
	if ctx.Opts.Dictionaries == nil {
		return predicate{}, fmt.Errorf("match() is not available here: this context has no dictionaries")
	}
	lk, err := resolveLookup(b.Str("dict", ""), b.Str("column", ""), ctx.Opts)
	if err != nil {
		return predicate{}, err
	}
	if lk.prefilter != "" {
		ctx.Registry.Foreign(lk.dict)
	}
	return atom(lk.membership(lk.probe(matchFieldRef(fieldArg, ctx.Registry)))), nil
}

// projectsAsStep: with include= a bare match() is a projection, in a chain step
// one the step's own conditions read; without it, it is the membership test.
func (h *matchHandler) projectsAsStep(cmd CommandNode) bool {
	b, err := BindCommand(cmd)
	return err != nil || b.Has("include")
}

// lookupIPHandler handles lookupIP(field=src_ip, include=[country,city,asn,as_org])
// Enriches logs with GeoIP and ASN data from MaxMind GeoLite2 dictionaries.
type lookupIPHandler struct{}

var geoIPCityFields = map[string]string{
	"country":     "String",
	"city":        "String",
	"subdivision": "String",
	"continent":   "String",
	"timezone":    "String",
	"latitude":    "Float64",
	"longitude":   "Float64",
	"postal_code": "String",
}

var geoIPASNFields = map[string]string{
	"asn":    "UInt32",
	"as_org": "String",
}

func geoipDictName(field string) string {
	if _, ok := geoIPASNFields[field]; ok {
		return "geoip_asn_lookup"
	}
	return "geoip_city_lookup"
}

// geoipIsNumeric returns true if the field type is not String and needs toString() wrapping.
func geoipIsNumeric(field string) bool {
	if t, ok := geoIPASNFields[field]; ok && t != "String" {
		return true
	}
	if t, ok := geoIPCityFields[field]; ok && t != "String" {
		return true
	}
	return false
}

// geoipLookupExpr builds the lookup as a string. A numeric miss reads empty (not a
// number) instead of 0, so asn < 1000 does not match private or non-IPv4 addresses.
func geoipLookupExpr(db, field, fieldRef string) string {
	dictName := sqlString(dictRef(db, geoipDictName(field)))
	key := fmt.Sprintf("toIPv4OrDefault(%s)", fieldRef)
	if geoipIsNumeric(field) {
		return fmt.Sprintf("ifNull(toString(dictGetOrNull(%s, %s, %s)), '')", dictName, sqlString(field), key)
	}
	return fmt.Sprintf("dictGetOrDefault(%s, %s, %s, '')", dictName, sqlString(field), key)
}

func (h *lookupIPHandler) Declare(cmd CommandNode, ctx *CommandContext) error {
	b, err := BindCommand(cmd)
	if err != nil {
		return nil
	}
	ipField, hasField := b.First("field")
	includeColumns := b.Strings("include")

	var fieldRef string
	if hasField {
		// geoip wraps the value in IP functions (isIPv4String/IPv4StringToNum)
		// that reject a bare Dynamic subcolumn; ResolveArg casts to ::String.
		if ref, err := ResolveArg(ipField, ctx.Registry); err == nil {
			fieldRef = ref
		}
	}

	for _, c := range includeColumns {
		if fieldRef != "" && ctx.Opts.GeoIPEnabled {
			expr := geoipLookupExpr(ctx.Opts.DictionaryDatabase, c, fieldRef)
			ctx.Registry.Register(c, FieldKindPerRow, expr, ctx.CmdIndex)
		} else {
			ctx.Registry.Register(c, FieldKindPerRow, c, ctx.CmdIndex)
		}
	}
	return nil
}

func (h *lookupIPHandler) Execute(cmd CommandNode, ctx *CommandContext) error {
	readsFrom := ctx.Registry.mark()
	b, err := BindCommand(cmd)
	if err != nil {
		return err
	}
	ipField, hasField := b.First("field")
	includeColumns := b.Strings("include")

	if !hasField {
		return fmt.Errorf("lookupIP() requires field= parameter specifying the IP address field")
	}
	if len(includeColumns) == 0 {
		return fmt.Errorf("lookupIP() requires include= parameter with at least one column (country, city, asn, as_org, etc.)")
	}
	if !ctx.Opts.GeoIPEnabled {
		return fmt.Errorf("lookupIP() requires MaxMind GeoLite2 configuration (set MAXMIND_LICENSE_KEY and MAXMIND_ACCOUNT_ID)")
	}

	fieldRef, err := ResolveArg(ipField, ctx.Registry)
	if err != nil {
		return fmt.Errorf("lookupIP(): %w", err)
	}

	for _, col := range includeColumns {
		if _, okCity := geoIPCityFields[col]; !okCity {
			if _, okASN := geoIPASNFields[col]; !okASN {
				return fmt.Errorf("lookupIP(): unknown column %q (available: country, city, subdivision, continent, timezone, latitude, longitude, postal_code, asn, as_org)", col)
			}
		}

		safeCol, colErr := sanitizeIdentifier(col)
		if colErr != nil {
			return fmt.Errorf("lookupIP(): invalid include column: %w", colErr)
		}

		lookupExpr := geoipLookupExpr(ctx.Opts.DictionaryDatabase, col, fieldRef)
		expr := lookupExpr
		ctx.Plan.CurrentStage().Layer.UpsertSelect(selectAs(expr, safeCol))
		ctx.Registry.define(col, expr, readsFrom)
		// Every column is a String, never NULL: numeric ones are rendered as text.
		ctx.Registry.setType(col, typeText)
	}

	return nil
}

func init() {
	registerTransformCommand(&strftimeHandler{}, "strftime")
	registerTransformCommand(&lowercaseHandler{}, "lowercase")
	registerTransformCommand(&uppercaseHandler{}, "uppercase")
	registerTransformCommand(&evalHandler{}, "eval")
	registerTransformCommand(&regexHandler{}, "regex")
	registerTransformCommand(&replaceHandler{}, "replace")
	registerTransformCommand(&concatHandler{}, "concat")
	registerTransformCommand(&hashHandler{}, "hash")
	registerTransformCommand(&nowHandler{}, "now")
	registerTransformCommand(&caseHandler{}, "case")
	registerTransformCommand(&lenHandler{}, "len")
	registerTransformCommand(&logSizeHandler{}, "logsize")
	registerTransformCommand(&levenshteinHandler{}, "levenshtein")
	registerTransformCommand(&base64decodeHandler{}, "base64decode")
	registerTransformCommand(&splitHandler{}, "split")
	registerTransformCommand(&substrHandler{}, "substr")
	registerTransformCommand(&urldecodeHandler{}, "urldecode")
	registerTransformCommand(&coalesceHandler{}, "coalesce")
	registerTransformCommand(&sprintfHandler{}, "sprintf")
	registerTransformCommand(&matchHandler{}, "match")
	registerTransformCommand(&lookupIPHandler{}, "lookupIP", "lookupip", "geoip")
}

func init() {
	registerSpec(&CommandSpec{Name: "strftime", Params: []ParamSpec{
		reqLit("format"), namedField("field"), namedLit("timezone"), as(),
	}})
	// lowercase(field) and lowercase(field, output) rebind in place by default.
	registerSpec(&CommandSpec{Name: "lowercase", Params: []ParamSpec{reqField("field"), lit("output")}})
	registerSpec(&CommandSpec{Name: "uppercase", Params: []ParamSpec{reqField("field"), lit("output")}})
	// eval("name = expression") is one free-form assignment per argument.
	registerSpec(&CommandSpec{Name: "eval", FreeForm: true, Params: []ParamSpec{reqLit("expression")}})
	// Only the first positional is read as the pattern; a second was silently
	// ignored, so regex(commandline, "p") used commandline AS the pattern.
	// The pattern comes from the first positional, pattern= or regex=; the
	// handler reports the case where none is given.
	registerSpec(&CommandSpec{Name: "regex", Params: []ParamSpec{
		lit("pattern"), namedLit("regex"), namedField("field"), as(),
	}})
	// The field comes first, as it does in every other transform. as= names the
	// output column; without it the field is rewritten in place.
	registerSpec(&CommandSpec{Name: "replace", Params: []ParamSpec{
		reqField("field"), reqLit("pattern"), reqLit("replacement"), as(),
	}})
	registerSpec(&CommandSpec{Name: "concat", Params: []ParamSpec{fields("fields"), as()}})
	registerSpec(&CommandSpec{Name: "hash", Params: []ParamSpec{fields("fields"), as()}})
	registerSpec(&CommandSpec{Name: "now", Params: []ParamSpec{lit("outputField")}})
	registerSpec(&CommandSpec{Name: "len", Params: []ParamSpec{reqField("field"), as()}})
	registerSpec(&CommandSpec{Name: "logsize", Params: []ParamSpec{field("field"), as()}})
	registerSpec(&CommandSpec{Name: "levenshtein", Params: []ParamSpec{reqField("s1"), reqField("s2"), as()}})
	registerSpec(&CommandSpec{Name: "base64decode", Params: []ParamSpec{reqField("field"), as()}})
	registerSpec(&CommandSpec{Name: "split", Params: []ParamSpec{
		reqField("field"), reqLit("delimiter"), reqLit("index"), as(),
	}})
	registerSpec(&CommandSpec{Name: "substr", Params: []ParamSpec{
		reqField("field"), reqLit("start"), lit("length"), as(),
	}})
	registerSpec(&CommandSpec{Name: "urldecode", Params: []ParamSpec{reqField("field"), as()}})
	registerSpec(&CommandSpec{Name: "coalesce", Params: []ParamSpec{fields("fields"), as()}})
	registerSpec(&CommandSpec{Name: "sprintf", Params: []ParamSpec{
		reqLit("format"), fields("fields"), as(),
	}})
	registerSpec(&CommandSpec{Name: "match", Params: []ParamSpec{
		ParamSpec{Name: "dict", Kind: ParamLiteral, Required: true},
		ParamSpec{Name: "field", Kind: ParamField, Required: true},
		ParamSpec{Name: "column", Kind: ParamLiteral, Required: true},
		ParamSpec{Name: "include", Kind: ParamList},
		namedLit("require"), namedLit("strict"),
	}})
	registerSpec(&CommandSpec{Name: "lookupip", Params: []ParamSpec{
		ParamSpec{Name: "field", Kind: ParamField, Required: true},
		ParamSpec{Name: "include", Kind: ParamList, Required: true},
	}}, "lookupip", "lookupIP", "geoip")
}
