package localstore

import (
	"fmt"
	"strings"
	"unicode"
)

// sqlToken 表示去除注释与字符串字面量后的规范 SQL 词法单元。
type sqlToken struct {
	raw   string
	lower string
	kind  int // 0=ident/keyword, 1=punct
}

// tokenizeSQL 剥离 -- 行注释、/* */ 块注释与 '...' 字符串字面量，提取词法序列用于严格表归属校验。
func tokenizeSQL(sqlText string) []sqlToken {
	var out []sqlToken
	n := len(sqlText)
	i := 0
	for i < n {
		c := sqlText[i]
		if unicode.IsSpace(rune(c)) {
			i++
			continue
		}
		if c == '-' && i+1 < n && sqlText[i+1] == '-' {
			i += 2
			for i < n && sqlText[i] != '\n' {
				i++
			}
			continue
		}
		if c == '/' && i+1 < n && sqlText[i+1] == '*' {
			i += 2
			for i+1 < n && !(sqlText[i] == '*' && sqlText[i+1] == '/') {
				i++
			}
			if i+1 < n {
				i += 2
			} else {
				i = n
			}
			continue
		}
		if c == '\'' {
			i++
			for i < n {
				if sqlText[i] == '\'' {
					if i+1 < n && sqlText[i+1] == '\'' {
						i += 2
						continue
					}
					i++
					break
				}
				i++
			}
			out = append(out, sqlToken{raw: "''", lower: "''", kind: 1})
			continue
		}
		if c == '"' || c == '`' || c == '[' {
			endChar := c
			if c == '[' {
				endChar = ']'
			}
			start := i + 1
			i++
			for i < n && sqlText[i] != endChar {
				i++
			}
			val := sqlText[start:i]
			if i < n {
				i++
			}
			out = append(out, sqlToken{raw: val, lower: strings.ToLower(val), kind: 0})
			continue
		}
		if isIdentStart(c) {
			start := i
			i++
			for i < n && isIdentPart(sqlText[i]) {
				i++
			}
			val := sqlText[start:i]
			out = append(out, sqlToken{raw: val, lower: strings.ToLower(val), kind: 0})
			continue
		}
		out = append(out, sqlToken{raw: string(c), lower: string(c), kind: 1})
		i++
	}
	return out
}

func isIdentStart(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_'
}

func isIdentPart(c byte) bool {
	return isIdentStart(c) || (c >= '0' && c <= '9') || c == '$'
}

func isReservedOrSystemIdent(low string) bool {
	return strings.HasPrefix(low, "_localstore_") ||
		strings.HasPrefix(low, "_projection_") ||
		strings.HasPrefix(low, "sqlite_")
}

func belongsToScope(scopeLower, tableLower string) bool {
	return strings.HasPrefix(tableLower, scopeLower+"_")
}

func indexBelongsToScope(scopeLower, idxLower string) bool {
	return strings.HasPrefix(idxLower, scopeLower+"_") || strings.HasPrefix(idxLower, "idx_"+scopeLower+"_")
}

var forbiddenControlKeywords = map[string]bool{
	"pragma":    true,
	"attach":    true,
	"detach":    true,
	"vacuum":    true,
	"begin":     true,
	"commit":    true,
	"rollback":  true,
	"savepoint": true,
	"release":   true,
	"reindex":   true,
}

// splitSQLStatements 按顶层分号将词法序列切分为独立语句（避免跨语句 CTE 污染，P0-06）。
func splitSQLStatements(tokens []sqlToken) [][]sqlToken {
	var stmts [][]sqlToken
	var cur []sqlToken
	depth := 0
	for _, tk := range tokens {
		if tk.raw == "(" {
			depth++
		} else if tk.raw == ")" && depth > 0 {
			depth--
		}
		if tk.raw == ";" && depth == 0 {
			if len(cur) > 0 {
				stmts = append(stmts, cur)
				cur = nil
			}
			continue
		}
		cur = append(cur, tk)
	}
	if len(cur) > 0 {
		stmts = append(stmts, cur)
	}
	return stmts
}

// validateMigrationSQL 在迁移执行前结合既有物理表归属表强制校验所有对象归属、外键 REFERENCES 与关联查询（根治 P0-06）。
func validateMigrationSQL(scope, sqlText string, existingOwners map[string]string) ([]string, error) {
	scopeLow := strings.ToLower(scope)
	tokens := tokenizeSQL(sqlText)
	if len(tokens) == 0 {
		return nil, fmt.Errorf("%w: empty migration SQL for scope %q", ErrScopeViolation, scope)
	}

	effectiveOwners := make(map[string]string, len(existingOwners))
	for k, v := range existingOwners {
		effectiveOwners[strings.ToLower(k)] = strings.ToLower(v)
	}

	var ownedTables []string
	seen := make(map[string]bool)

	for _, stmt := range splitSQLStatements(tokens) {
		for i := 0; i < len(stmt); i++ {
			tk := stmt[i]
			if tk.kind != 0 {
				continue
			}
			if forbiddenControlKeywords[tk.lower] {
				return nil, fmt.Errorf("%w: migration for scope %q forbids keyword %q", ErrScopeViolation, scope, tk.raw)
			}
			if isReservedOrSystemIdent(tk.lower) {
				return nil, fmt.Errorf("%w: migration for scope %q forbids reserved object %q", ErrScopeViolation, scope, tk.raw)
			}

			switch tk.lower {
			case "create":
				j := i + 1
				for j < len(stmt) && stmt[j].kind == 0 &&
					(stmt[j].lower == "temp" || stmt[j].lower == "temporary" || stmt[j].lower == "unique" || stmt[j].lower == "virtual") {
					j++
				}
				if j >= len(stmt) || stmt[j].kind != 0 {
					return nil, fmt.Errorf("%w: invalid CREATE statement in scope %q", ErrScopeViolation, scope)
				}
				objKind := stmt[j].lower
				j++
				if j+2 < len(stmt) && stmt[j].lower == "if" && stmt[j+1].lower == "not" && stmt[j+2].lower == "exists" {
					j += 3
				}
				if j >= len(stmt) || stmt[j].kind != 0 {
					return nil, fmt.Errorf("%w: missing object name in CREATE %s for scope %q", ErrScopeViolation, objKind, scope)
				}
				name, _, nextIdx, err := readTableName(stmt, j, scope)
				if err != nil {
					return nil, err
				}
				switch objKind {
				case "table", "view":
					if !belongsToScope(scopeLow, name) {
						return nil, fmt.Errorf("%w: scope %q cannot create %s %q (must start with %q)", ErrScopeViolation, scope, objKind, name, scopeLow+"_")
					}
					if prev, ok := effectiveOwners[name]; ok && prev != scopeLow {
						return nil, fmt.Errorf("%w: %s %q already owned by scope %q", ErrScopeViolation, objKind, name, prev)
					}
					effectiveOwners[name] = scopeLow
					if !seen[name] {
						seen[name] = true
						ownedTables = append(ownedTables, name)
					}
				case "index":
					if !indexBelongsToScope(scopeLow, name) {
						return nil, fmt.Errorf("%w: scope %q cannot create index %q", ErrScopeViolation, scope, name)
					}
					for k := nextIdx; k < len(stmt); k++ {
						if stmt[k].kind == 0 && stmt[k].lower == "on" && k+1 < len(stmt) {
							tbl, _, _, err := readTableName(stmt, k+1, scope)
							if err != nil {
								return nil, err
							}
							if err := verifyPhysicalTableOwner(scopeLow, tbl, effectiveOwners, true); err != nil {
								return nil, err
							}
							break
						}
					}
				case "trigger":
					if !belongsToScope(scopeLow, name) {
						return nil, fmt.Errorf("%w: scope %q cannot create trigger %q", ErrScopeViolation, scope, name)
					}
					for k := nextIdx; k < len(stmt); k++ {
						if stmt[k].kind == 0 && stmt[k].lower == "on" && k+1 < len(stmt) {
							tbl, _, _, err := readTableName(stmt, k+1, scope)
							if err != nil {
								return nil, err
							}
							if err := verifyPhysicalTableOwner(scopeLow, tbl, effectiveOwners, true); err != nil {
								return nil, err
							}
							break
						}
					}
				default:
					return nil, fmt.Errorf("%w: unsupported CREATE %s in scope %q", ErrScopeViolation, objKind, scope)
				}

			case "drop", "alter":
				j := i + 1
				if j < len(stmt) && stmt[j].kind == 0 && (stmt[j].lower == "table" || stmt[j].lower == "index" || stmt[j].lower == "view" || stmt[j].lower == "trigger") {
					objKind := stmt[j].lower
					j++
					if j+1 < len(stmt) && stmt[j].lower == "if" && stmt[j+1].lower == "exists" {
						j += 2
					}
					if j < len(stmt) {
						name, _, nextIdx, err := readTableName(stmt, j, scope)
						if err != nil {
							return nil, err
						}
						if objKind == "index" {
							if !indexBelongsToScope(scopeLow, name) {
								return nil, fmt.Errorf("%w: scope %q cannot %s foreign index %q", ErrScopeViolation, scope, tk.lower, name)
							}
						} else if err := verifyPhysicalTableOwner(scopeLow, name, effectiveOwners, true); err != nil {
							return nil, err
						}
						// 检查 ALTER TABLE ... RENAME TO <new_table>
						if tk.lower == "alter" && objKind == "table" {
							for k := nextIdx; k+2 < len(stmt); k++ {
								if stmt[k].kind == 0 && stmt[k].lower == "rename" && stmt[k+1].kind == 0 && stmt[k+1].lower == "to" {
									newName, _, _, rerr := readTableName(stmt, k+2, scope)
									if rerr != nil {
										return nil, rerr
									}
									if !belongsToScope(scopeLow, newName) {
										return nil, fmt.Errorf("%w: scope %q cannot rename table to %q", ErrScopeViolation, scope, newName)
									}
									effectiveOwners[newName] = scopeLow
									if !seen[newName] {
										seen[newName] = true
										ownedTables = append(ownedTables, newName)
									}
									break
								}
							}
						}
					}
				}
			}
		}

		if err := validateStatementTableRefs(scopeLow, stmt, effectiveOwners, true); err != nil {
			return nil, err
		}
	}
	return ownedTables, nil
}

// validateScopedQuery 在 ScopedTx 执行前强制校验单语句、无 DDL/控制字、作用域隔离 CTE 与物理表归属（P0-06）。
func validateScopedQuery(scope, sqlText string, tableOwners map[string]string) error {
	scopeLow := strings.ToLower(scope)
	tokens := tokenizeSQL(sqlText)
	if len(tokens) == 0 {
		return fmt.Errorf("%w: empty SQL query in scope %q", ErrScopeViolation, scope)
	}
	stmts := splitSQLStatements(tokens)
	if len(stmts) != 1 {
		return fmt.Errorf("%w: multi-statement SQL forbidden in ScopedTx for scope %q", ErrScopeViolation, scope)
	}
	stmt := stmts[0]
	for _, tk := range stmt {
		if tk.kind != 0 {
			continue
		}
		if forbiddenControlKeywords[tk.lower] {
			return fmt.Errorf("%w: scope %q cannot execute %q", ErrScopeViolation, scope, tk.raw)
		}
		if tk.lower == "create" || tk.lower == "drop" || tk.lower == "alter" {
			return fmt.Errorf("%w: scope %q cannot execute DDL %q inside ScopedTx (use Migration)", ErrScopeViolation, scope, tk.raw)
		}
		if isReservedOrSystemIdent(tk.lower) {
			return fmt.Errorf("%w: scope %q cannot access reserved object %q", ErrScopeViolation, scope, tk.raw)
		}
	}
	return validateStatementTableRefs(scopeLow, stmt, tableOwners, false)
}

// validateReadOnlyQuery 强制 ReadTx 仅执行纯只读查询，彻底拒绝任何 INSERT/UPDATE/DELETE/REPLACE ... RETURNING 写入（P0-03）。
func validateReadOnlyQuery(scope, sqlText string, tableOwners map[string]string) error {
	if err := validateScopedQuery(scope, sqlText, tableOwners); err != nil {
		return err
	}
	tokens := tokenizeSQL(sqlText)
	for _, tk := range tokens {
		if tk.kind != 0 {
			continue
		}
		switch tk.lower {
		case "insert", "update", "delete", "replace":
			return fmt.Errorf("%w: mutating keyword %q forbidden in ReadTx for scope %q", ErrScopeViolation, tk.raw, scope)
		}
	}
	return nil
}

func verifyPhysicalTableOwner(scopeLow, name string, tableOwners map[string]string, isMigration bool) error {
	if isReservedOrSystemIdent(name) {
		return fmt.Errorf("%w: scope %q cannot access reserved table %q", ErrScopeViolation, scopeLow, name)
	}
	if !belongsToScope(scopeLow, name) {
		return fmt.Errorf("%w: scope %q cannot access foreign table %q", ErrScopeViolation, scopeLow, name)
	}
	if len(tableOwners) > 0 {
		owner, ok := tableOwners[name]
		if ok && owner != scopeLow {
			return fmt.Errorf("%w: table %q is owned by scope %q, not %q", ErrScopeViolation, name, owner, scopeLow)
		}
		if !isMigration && !ok {
			return fmt.Errorf("%w: unregistered physical table %q forbidden in scope %q", ErrScopeViolation, name, scopeLow)
		}
	}
	return nil
}

// scopedCTEDef 记录单个 CTE 的可见词法范围，彻底避免 CTE 跨子查询/跨语句泄露或遮蔽物理表（P0-06）。
type scopedCTEDef struct {
	name       string
	visibleBeg int
	visibleEnd int
}

// collectScopedCTEs 按括号块作用域精确收集本语句内的合法 CTE，并严禁 CTE 名称遮蔽保留名或外模块物理表。
func collectScopedCTEs(scopeLow string, tokens []sqlToken, tableOwners map[string]string) ([]scopedCTEDef, error) {
	blockEnd := make([]int, len(tokens))
	var stack []int
	for i, tk := range tokens {
		if tk.raw == "(" {
			stack = append(stack, i)
		} else if tk.raw == ")" {
			if len(stack) == 0 {
				return nil, fmt.Errorf("%w: unbalanced parenthesis in scope %q", ErrScopeViolation, scopeLow)
			}
			openIdx := stack[len(stack)-1]
			stack = stack[:len(stack)-1]
			blockEnd[openIdx] = i
		}
	}
	if len(stack) != 0 {
		return nil, fmt.Errorf("%w: unbalanced parenthesis in scope %q", ErrScopeViolation, scopeLow)
	}

	enclosingEnd := make([]int, len(tokens))
	var endStack []int
	for i, tk := range tokens {
		if tk.raw == "(" {
			endStack = append(endStack, blockEnd[i])
			enclosingEnd[i] = blockEnd[i]
		} else if tk.raw == ")" {
			enclosingEnd[i] = endStack[len(endStack)-1]
			endStack = endStack[:len(endStack)-1]
		} else if len(endStack) > 0 {
			enclosingEnd[i] = endStack[len(endStack)-1]
		} else {
			enclosingEnd[i] = len(tokens)
		}
	}

	var defs []scopedCTEDef
	for i := 0; i < len(tokens); i++ {
		if tokens[i].kind != 0 || tokens[i].lower != "with" {
			continue
		}
		scopeLimit := enclosingEnd[i]
		j := i + 1
		recursive := false
		if j < scopeLimit && tokens[j].kind == 0 && tokens[j].lower == "recursive" {
			recursive = true
			j++
		}
		for j < scopeLimit && tokens[j].kind == 0 {
			name := tokens[j].lower
			if isReservedOrSystemIdent(name) {
				return nil, fmt.Errorf("%w: CTE name %q cannot use reserved prefix in scope %q", ErrScopeViolation, name, scopeLow)
			}
			if owner, exists := tableOwners[name]; exists && owner != scopeLow {
				return nil, fmt.Errorf("%w: CTE name %q cannot shadow foreign table owned by %q", ErrScopeViolation, name, owner)
			}
			k := j + 1
			if k < scopeLimit && tokens[k].raw == "(" {
				end := findMatchingParen(tokens, k)
				if end < 0 || end >= scopeLimit {
					return nil, fmt.Errorf("%w: malformed CTE column list in scope %q", ErrScopeViolation, scopeLow)
				}
				k = end + 1
			}
			if k >= scopeLimit || tokens[k].kind != 0 || tokens[k].lower != "as" {
				break
			}
			k++
			if k < scopeLimit && tokens[k].kind == 0 && (tokens[k].lower == "materialized" || tokens[k].lower == "not") {
				k++
				if k < scopeLimit && tokens[k].kind == 0 && tokens[k].lower == "materialized" {
					k++
				}
			}
			if k >= scopeLimit || tokens[k].raw != "(" {
				return nil, fmt.Errorf("%w: malformed CTE body for %q in scope %q", ErrScopeViolation, name, scopeLow)
			}
			bodyEnd := findMatchingParen(tokens, k)
			if bodyEnd < 0 || bodyEnd >= scopeLimit {
				return nil, fmt.Errorf("%w: unbalanced CTE body for %q in scope %q", ErrScopeViolation, name, scopeLow)
			}
			visBeg := bodyEnd + 1
			if recursive {
				visBeg = k + 1
			}
			defs = append(defs, scopedCTEDef{
				name:       name,
				visibleBeg: visBeg,
				visibleEnd: scopeLimit,
			})
			if bodyEnd+1 < scopeLimit && tokens[bodyEnd+1].raw == "," {
				j = bodyEnd + 2
				continue
			}
			break
		}
	}
	return defs, nil
}

func isCTEVisibleAt(defs []scopedCTEDef, name string, pos int) bool {
	for _, d := range defs {
		if d.name == name && pos >= d.visibleBeg && pos < d.visibleEnd {
			return true
		}
	}
	return false
}

func validateStatementTableRefs(scopeLow string, tokens []sqlToken, tableOwners map[string]string, isMigration bool) error {
	cteDefs, err := collectScopedCTEs(scopeLow, tokens, tableOwners)
	if err != nil {
		return err
	}

	checkTable := func(name string, hasSchema bool, pos int) error {
		if !hasSchema && isCTEVisibleAt(cteDefs, name, pos) {
			return nil
		}
		return verifyPhysicalTableOwner(scopeLow, name, tableOwners, isMigration)
	}

	var validateFromClause func(startIdx, limitIdx int) (int, error)
	var validateTableSource func(idx, limitIdx int) (int, error)

	skipAliasAndIndexHint := func(j, limitIdx int) int {
		j = skipOptionalAlias(tokens, j)
		if j > limitIdx {
			j = limitIdx
		}
		// 跳过 SQLite 表修饰符 INDEXED BY <idx> 或 NOT INDEXED（防截断后续逗号/JOIN 表源，P0-06）。
		if j+2 < limitIdx && tokens[j].kind == 0 && tokens[j].lower == "indexed" && tokens[j+1].kind == 0 && tokens[j+1].lower == "by" {
			return j + 3
		}
		if j+1 < limitIdx && tokens[j].kind == 0 && tokens[j].lower == "not" && tokens[j+1].kind == 0 && tokens[j+1].lower == "indexed" {
			return j + 2
		}
		return j
	}

	validateTableSource = func(idx, limitIdx int) (int, error) {
		if idx >= limitIdx {
			return idx, fmt.Errorf("%w: missing table source in scope %q", ErrScopeViolation, scopeLow)
		}
		if tokens[idx].raw == "(" {
			end := findMatchingParen(tokens, idx)
			if end < 0 || end >= limitIdx {
				return limitIdx, fmt.Errorf("%w: unbalanced parenthesis in scope %q", ErrScopeViolation, scopeLow)
			}
			inner := idx + 1
			for inner < end && tokens[inner].raw == "(" {
				inner++
			}
			if inner < end && tokens[inner].kind == 0 &&
				(tokens[inner].lower == "select" || tokens[inner].lower == "with" || tokens[inner].lower == "values") {
				// 子查询内部由外层扫描所有 FROM/JOIN/REFERENCES 逐一校验。
				return end + 1, nil
			}
			// 非子查询括号表源：递归完整解析整个括号内复合表源链（逗号 + JOIN + ON/USING，P0-06）。
			if _, err := validateFromClause(idx+1, end); err != nil {
				return end + 1, err
			}
			return end + 1, nil
		}

		if tokens[idx].kind != 0 {
			return idx + 1, fmt.Errorf("%w: unexpected token %q in table source for scope %q", ErrScopeViolation, tokens[idx].raw, scopeLow)
		}
		name, hasSchema, nextIdx, err := readTableName(tokens, idx, scopeLow)
		if err != nil {
			return nextIdx, err
		}
		if nextIdx < limitIdx && tokens[nextIdx].raw == "(" {
			return nextIdx, fmt.Errorf("%w: table-valued function %q forbidden in scope %q", ErrScopeViolation, name, scopeLow)
		}
		if err := checkTable(name, hasSchema, idx); err != nil {
			return nextIdx, err
		}
		return nextIdx, nil
	}

	// validateFromClause 完整遍历 FROM 后的全部复合表源（含多段 JOIN ... ON/USING ... , extra_table，P0-06）。
	validateFromClause = func(startIdx, limitIdx int) (int, error) {
		j, err := validateTableSource(startIdx, limitIdx)
		if err != nil {
			return j, err
		}
		j = skipAliasAndIndexHint(j, limitIdx)

		for j < limitIdx {
			if tokens[j].raw == ")" {
				return j, nil
			}
			if tokens[j].raw == "," {
				j++
				j, err = validateTableSource(j, limitIdx)
				if err != nil {
					return j, err
				}
				j = skipAliasAndIndexHint(j, limitIdx)
				continue
			}
			if tokens[j].kind == 0 && isJoinKeyword(tokens[j].lower) {
				sawJoin := false
				for j < limitIdx && tokens[j].kind == 0 && isJoinKeyword(tokens[j].lower) {
					if tokens[j].lower == "join" {
						sawJoin = true
					}
					j++
				}
				if !sawJoin {
					return j, fmt.Errorf("%w: malformed JOIN clause in scope %q", ErrScopeViolation, scopeLow)
				}
				j, err = validateTableSource(j, limitIdx)
				if err != nil {
					return j, err
				}
				j = skipAliasAndIndexHint(j, limitIdx)
				// 跳过本段 JOIN 的 ON / USING 条件表达式（跳过平衡括号，绝不提前中断后续逗号或 JOIN 表源）。
				if j < limitIdx && tokens[j].kind == 0 && (tokens[j].lower == "on" || tokens[j].lower == "using") {
					j++
					for j < limitIdx {
						if tokens[j].raw == "(" {
							end := findMatchingParen(tokens, j)
							if end < 0 || end >= limitIdx {
								return limitIdx, fmt.Errorf("%w: unbalanced paren in JOIN condition for scope %q", ErrScopeViolation, scopeLow)
							}
							j = end + 1
							continue
						}
						if tokens[j].raw == ")" || tokens[j].raw == "," {
							break
						}
						if tokens[j].kind == 0 && (isJoinKeyword(tokens[j].lower) || isFromTerminator(tokens[j].lower)) {
							break
						}
						j++
					}
				}
				continue
			}
			if tokens[j].kind == 0 && isFromTerminator(tokens[j].lower) {
				return j, nil
			}
			return j, fmt.Errorf("%w: unexpected token %q in FROM clause for scope %q", ErrScopeViolation, tokens[j].raw, scopeLow)
		}
		return j, nil
	}

	for i := 0; i < len(tokens); i++ {
		tk := tokens[i]
		if tk.kind != 0 {
			continue
		}
		switch tk.lower {
		case "from":
			if _, err := validateFromClause(i+1, len(tokens)); err != nil {
				return err
			}

		case "join":
			if i+1 < len(tokens) {
				if _, err := validateTableSource(i+1, len(tokens)); err != nil {
					return err
				}
			}

		case "into":
			if i+1 < len(tokens) && tokens[i+1].kind == 0 {
				name, hasSchema, _, err := readTableName(tokens, i+1, scopeLow)
				if err != nil {
					return err
				}
				if err := checkTable(name, hasSchema, i+1); err != nil {
					return err
				}
			}

		case "update":
			if i > 0 && tokens[i-1].kind == 0 && tokens[i-1].lower == "do" {
				continue
			}
			j := i + 1
			if j+1 < len(tokens) && tokens[j].lower == "or" {
				j += 2
			}
			if j < len(tokens) && tokens[j].kind == 0 {
				name, hasSchema, _, err := readTableName(tokens, j, scopeLow)
				if err != nil {
					return err
				}
				if err := checkTable(name, hasSchema, j); err != nil {
					return err
				}
			}

		case "references":
			// P0-06 根治：禁止 DDL 外键（REFERENCES foreign_table）引用他模块或保留物理表！
			if i+1 >= len(tokens) || tokens[i+1].kind != 0 {
				return fmt.Errorf("%w: malformed REFERENCES clause in scope %q", ErrScopeViolation, scopeLow)
			}
			name, _, _, err := readTableName(tokens, i+1, scopeLow)
			if err != nil {
				return err
			}
			if err := verifyPhysicalTableOwner(scopeLow, name, tableOwners, isMigration); err != nil {
				return err
			}
		}
	}
	return nil
}

func findMatchingParen(tokens []sqlToken, openIdx int) int {
	depth := 0
	for i := openIdx; i < len(tokens); i++ {
		if tokens[i].raw == "(" {
			depth++
		} else if tokens[i].raw == ")" {
			depth--
			if depth == 0 {
				return i
			}
		}
	}
	return -1
}

func skipOptionalAlias(tokens []sqlToken, j int) int {
	if j < len(tokens) && tokens[j].kind == 0 && tokens[j].lower == "as" {
		return j + 2
	}
	if j < len(tokens) && tokens[j].kind == 0 &&
		!isClauseBoundary(tokens[j].lower) &&
		!isJoinKeyword(tokens[j].lower) &&
		tokens[j].lower != "indexed" &&
		tokens[j].lower != "not" {
		return j + 1
	}
	return j
}

func isJoinKeyword(low string) bool {
	switch low {
	case "join", "inner", "left", "right", "full", "outer", "cross", "natural":
		return true
	}
	return false
}

func isFromTerminator(low string) bool {
	switch low {
	case "where", "group", "having", "window", "order", "limit",
		"union", "except", "intersect", "returning", "set", "values":
		return true
	}
	return false
}

// readTableName 解析表名并保留是否显式带有 schema 限定（禁止 main 以外的任何 schema，P0-06）。
func readTableName(tokens []sqlToken, idx int, scope string) (name string, hasSchema bool, nextIdx int, err error) {
	if idx >= len(tokens) || tokens[idx].kind != 0 {
		return "", false, idx, fmt.Errorf("%w: expected table identifier in scope %q", ErrScopeViolation, scope)
	}
	first := tokens[idx].lower
	if idx+2 < len(tokens) && tokens[idx+1].raw == "." && tokens[idx+2].kind == 0 {
		if first != "main" {
			return "", true, idx + 3, fmt.Errorf("%w: scope %q forbids schema qualifier %q", ErrScopeViolation, scope, first)
		}
		return tokens[idx+2].lower, true, idx + 3, nil
	}
	return first, false, idx + 1, nil
}

func isClauseBoundary(low string) bool {
	switch low {
	case "where", "join", "inner", "left", "right", "full", "cross", "natural",
		"on", "using", "group", "order", "limit", "having", "union", "except",
		"intersect", "set", "values", "returning", "window":
		return true
	}
	return false
}
