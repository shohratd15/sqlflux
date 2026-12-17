package sqlparse

import (
	"strings"
	"testing"
)

func TestClassify(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		query         string
		wantKind      Kind
		wantHint      Hint
		wantUseMaster bool
	}{
		// Basic reads
		{name: "simple SELECT", query: "SELECT id, name FROM users WHERE id = $1", wantKind: KindRead, wantHint: HintNone, wantUseMaster: false},
		{name: "lowercase select with leading spaces", query: "  \n\t select 1", wantKind: KindRead, wantHint: HintNone, wantUseMaster: false},
		{name: "SELECT with trailing semicolon", query: "SELECT 1; -- done", wantKind: KindRead, wantHint: HintNone, wantUseMaster: false},
		{name: "VALUES query", query: "VALUES (1, 'a'), (2, 'b')", wantKind: KindRead, wantHint: HintNone, wantUseMaster: false},
		{name: "SHOW query", query: "SHOW server_version", wantKind: KindRead, wantHint: HintNone, wantUseMaster: false},
		{name: "DESCRIBE query", query: "DESCRIBE orders", wantKind: KindRead, wantHint: HintNone, wantUseMaster: false},
		{name: "DESC query", query: "DESC orders", wantKind: KindRead, wantHint: HintNone, wantUseMaster: false},

		// Comments and SQL hints
		{name: "leading line and block comments before SELECT", query: "-- comment\n/* block */ SELECT * FROM users", wantKind: KindRead, wantHint: HintNone, wantUseMaster: false},
		{name: "nested block comment before SELECT", query: "/* outer /* inner */ still comment */ SELECT 1", wantKind: KindRead, wantHint: HintNone, wantUseMaster: false},
		{name: "unclosed block comment defaults to write", query: "/* unclosed SELECT 1", wantKind: KindWrite, wantHint: HintNone, wantUseMaster: true},
		{name: "sqlflux:master hint forces SELECT to Master", query: "/* sqlflux:master */ SELECT custom_write_proc()", wantKind: KindRead, wantHint: HintMaster, wantUseMaster: true},
		{name: "sqlflux:master hint without spaces", query: "/*SQLFLUX:MASTER*/ SELECT my_proc()", wantKind: KindRead, wantHint: HintMaster, wantUseMaster: true},
		{name: "sqlflux:slave hint on SELECT", query: "/* sqlflux:slave */ SELECT * FROM analytics", wantKind: KindRead, wantHint: HintSlave, wantUseMaster: false},
		{name: "sqlflux:slave hint MUST NOT override INSERT", query: "/* sqlflux:slave */ INSERT INTO logs VALUES (1)", wantKind: KindWrite, wantHint: HintSlave, wantUseMaster: true},
		{name: "sqlflux:slave hint MUST NOT override FOR UPDATE", query: "/* sqlflux:slave */ SELECT * FROM t FOR UPDATE", wantKind: KindWrite, wantHint: HintSlave, wantUseMaster: true},

		// Writes and DDL
		{name: "INSERT", query: "INSERT INTO users (name) VALUES ('alice')", wantKind: KindWrite, wantHint: HintNone, wantUseMaster: true},
		{name: "UPDATE", query: "UPDATE users SET active = false WHERE id = 1", wantKind: KindWrite, wantHint: HintNone, wantUseMaster: true},
		{name: "DELETE", query: "DELETE FROM sessions WHERE expired = true", wantKind: KindWrite, wantHint: HintNone, wantUseMaster: true},
		{name: "MERGE", query: "MERGE INTO t USING s ON t.id = s.id WHEN MATCHED THEN UPDATE SET v = s.v", wantKind: KindWrite, wantHint: HintNone, wantUseMaster: true},
		{name: "REPLACE", query: "REPLACE INTO kv VALUES ('k', 'v')", wantKind: KindWrite, wantHint: HintNone, wantUseMaster: true},
		{name: "CREATE TABLE", query: "CREATE TABLE t (id INT)", wantKind: KindWrite, wantHint: HintNone, wantUseMaster: true},
		{name: "ALTER TABLE", query: "ALTER TABLE t ADD COLUMN c INT", wantKind: KindWrite, wantHint: HintNone, wantUseMaster: true},
		{name: "DROP TABLE", query: "DROP TABLE t", wantKind: KindWrite, wantHint: HintNone, wantUseMaster: true},
		{name: "TRUNCATE", query: "TRUNCATE TABLE logs", wantKind: KindWrite, wantHint: HintNone, wantUseMaster: true},
		{name: "SET session", query: "SET search_path TO tenant1", wantKind: KindWrite, wantHint: HintNone, wantUseMaster: true},
		{name: "empty query", query: "   ", wantKind: KindWrite, wantHint: HintNone, wantUseMaster: true},
		{name: "unknown verb", query: "CALL refresh_mv()", wantKind: KindWrite, wantHint: HintNone, wantUseMaster: true},

		// Locking reads
		{name: "SELECT FOR UPDATE", query: "SELECT * FROM accounts WHERE id = $1 FOR UPDATE", wantKind: KindWrite, wantHint: HintNone, wantUseMaster: true},
		{name: "SELECT FOR NO KEY UPDATE", query: "SELECT * FROM accounts WHERE id = $1 FOR NO KEY UPDATE", wantKind: KindWrite, wantHint: HintNone, wantUseMaster: true},
		{name: "SELECT FOR SHARE", query: "SELECT * FROM accounts WHERE id = $1 FOR SHARE", wantKind: KindWrite, wantHint: HintNone, wantUseMaster: true},
		{name: "SELECT FOR KEY SHARE", query: "SELECT * FROM accounts WHERE id = $1 FOR KEY SHARE", wantKind: KindWrite, wantHint: HintNone, wantUseMaster: true},
		{name: "MySQL LOCK IN SHARE MODE", query: "SELECT * FROM accounts WHERE id = ? LOCK IN SHARE MODE", wantKind: KindWrite, wantHint: HintNone, wantUseMaster: true},
		{name: "FOR UPDATE inside string literal stays Read", query: "SELECT 'FOR UPDATE' AS note FROM users", wantKind: KindRead, wantHint: HintNone, wantUseMaster: false},
		{name: "FOR UPDATE inside dollar-quoted string stays Read", query: "SELECT $$FOR UPDATE DELETE$$ FROM users", wantKind: KindRead, wantHint: HintNone, wantUseMaster: false},
		{name: "FOR UPDATE inside tagged dollar-quote stays Read", query: "SELECT $tag$FOR UPDATE$tag$ FROM users", wantKind: KindRead, wantHint: HintNone, wantUseMaster: false},
		{name: "FOR UPDATE inside comment stays Read", query: "SELECT id /* FOR UPDATE */ FROM users -- FOR SHARE", wantKind: KindRead, wantHint: HintNone, wantUseMaster: false},

		// SELECT INTO & multi-statement
		{name: "SELECT INTO table", query: "SELECT * INTO backup_users FROM users", wantKind: KindWrite, wantHint: HintNone, wantUseMaster: true},
		{name: "SELECT INTO OUTFILE", query: "SELECT * FROM users INTO OUTFILE '/tmp/u.csv'", wantKind: KindWrite, wantHint: HintNone, wantUseMaster: true},
		{name: "qualified column t.into stays Read", query: "SELECT t.into, t.from FROM transitions t", wantKind: KindRead, wantHint: HintNone, wantUseMaster: false},
		{name: "comma between for and update aliases stays Read", query: "SELECT a AS for, update FROM items", wantKind: KindRead, wantHint: HintNone, wantUseMaster: false},
		{name: "schema-qualified pg_catalog.nextval routes to Master", query: "SELECT pg_catalog.nextval('orders_id_seq')", wantKind: KindWrite, wantHint: HintNone, wantUseMaster: true},
		{name: "CTE selecting qualified cte.into stays Read", query: "WITH cte AS (SELECT id, into FROM transitions) SELECT cte.into FROM cte", wantKind: KindRead, wantHint: HintNone, wantUseMaster: false},
		{name: "multi-statement SELECT then DELETE", query: "SELECT 1; DELETE FROM users", wantKind: KindWrite, wantHint: HintNone, wantUseMaster: true},
		{name: "multi-statement SHOW then DROP", query: "SHOW TABLES; DROP TABLE users", wantKind: KindWrite, wantHint: HintNone, wantUseMaster: true},
		{name: "semicolon inside string literal stays Read", query: "SELECT 'a; DELETE FROM users' FROM t", wantKind: KindRead, wantHint: HintNone, wantUseMaster: false},

		// Security: cross-dialect backslash smuggling & MySQL executable comments
		{name: "ANSI backslash smuggling with DELETE MUST be Write", query: `SELECT '\' FROM t; DELETE FROM t; --'`, wantKind: KindWrite, wantHint: HintNone, wantUseMaster: true},
		{name: "MySQL backslash smuggling across quotes MUST be Write", query: `SELECT 'a\'', '; DELETE FROM t'`, wantKind: KindWrite, wantHint: HintNone, wantUseMaster: true},
		{name: "escaped backslash quote with read-only tail stays Read", query: `SELECT 'hello \'world\'' FROM t`, wantKind: KindRead, wantHint: HintNone, wantUseMaster: false},
		{name: "PostgreSQL E-string escape stays Read", query: `SELECT E'it\'s ok' FROM t`, wantKind: KindRead, wantHint: HintNone, wantUseMaster: false},
		{name: "MySQL executable comment FOR UPDATE MUST be Write", query: "SELECT * FROM accounts WHERE id = 1 /*! FOR UPDATE */", wantKind: KindWrite, wantHint: HintNone, wantUseMaster: true},
		{name: "MySQL versioned executable comment DELETE MUST be Write", query: "SELECT 1; /*!50000 DELETE FROM users */", wantKind: KindWrite, wantHint: HintNone, wantUseMaster: true},
		{name: "MySQL versioned executable comment SELECT stays Read", query: "/*!50000 SELECT * FROM users */", wantKind: KindRead, wantHint: HintNone, wantUseMaster: false},

		// Identifiers with '$', quoted identifiers, and MySQL double-quote backslash smuggling
		{name: "identifier containing $ before FOR UPDATE MUST be Write", query: "SELECT a$b$c FROM t FOR UPDATE", wantKind: KindWrite, wantHint: HintNone, wantUseMaster: true},
		{name: "identifier ending with $$ before FOR UPDATE MUST be Write", query: "SELECT price$$ FROM t FOR UPDATE", wantKind: KindWrite, wantHint: HintNone, wantUseMaster: true},
		{name: "identifiers containing $ without lock stay Read", query: "SELECT a$b$c, price$$ FROM t WHERE id = $1 + $2", wantKind: KindRead, wantHint: HintNone, wantUseMaster: false},
		{name: "positional params before FOR UPDATE MUST be Write", query: "SELECT $1 + $2 FROM t FOR UPDATE", wantKind: KindWrite, wantHint: HintNone, wantUseMaster: true},
		{name: "MySQL double-quoted backslash smuggling before FOR UPDATE MUST be Write", query: `SELECT "\"", 1 FROM t FOR UPDATE -- "`, wantKind: KindWrite, wantHint: HintNone, wantUseMaster: true},
		{name: "MySQL double-quoted backslash smuggling with DELETE MUST be Write", query: `SELECT "a\"", '; DELETE FROM t'`, wantKind: KindWrite, wantHint: HintNone, wantUseMaster: true},
		{name: "MySQL double-quoted escaped quote with read tail stays Read", query: `SELECT "hello \"world\"" FROM t`, wantKind: KindRead, wantHint: HintNone, wantUseMaster: false},
		{name: "double-quoted identifiers matching keywords stay Read", query: `SELECT "col", "for", "into", "weird""name" FROM "users"`, wantKind: KindRead, wantHint: HintNone, wantUseMaster: false},
		{name: "backtick-quoted identifiers matching keywords stay Read", query: "SELECT `col`, `update`, `a``b` FROM `orders`", wantKind: KindRead, wantHint: HintNone, wantUseMaster: false},
		{name: "unclosed double-quoted identifier defaults to Write", query: `SELECT "unclosed FROM t`, wantKind: KindWrite, wantHint: HintNone, wantUseMaster: true},
		{name: "unclosed backtick-quoted identifier defaults to Write", query: "SELECT `unclosed FROM t", wantKind: KindWrite, wantHint: HintNone, wantUseMaster: true},
		{name: "CTE with double-quoted identifiers stays Read", query: `WITH "cte" AS (SELECT "col" FROM "t") SELECT "col" FROM "cte"`, wantKind: KindRead, wantHint: HintNone, wantUseMaster: false},

		// Side-effecting SQL functions without hint
		{name: "SELECT nextval routes to Master", query: "SELECT nextval('orders_id_seq')", wantKind: KindWrite, wantHint: HintNone, wantUseMaster: true},
		{name: "SELECT quoted nextval routes to Master", query: `SELECT "nextval"('orders_id_seq')`, wantKind: KindWrite, wantHint: HintNone, wantUseMaster: true},
		{name: "CTE with quoted nextval routes to Master", query: `WITH x AS (SELECT "nextval"('orders_id_seq')) SELECT * FROM x`, wantKind: KindWrite, wantHint: HintNone, wantUseMaster: true},
		{name: "SELECT setval routes to Master", query: "SELECT setval('orders_id_seq', 100)", wantKind: KindWrite, wantHint: HintNone, wantUseMaster: true},
		{name: "SELECT currval routes to Master", query: "SELECT currval('orders_id_seq')", wantKind: KindWrite, wantHint: HintNone, wantUseMaster: true},
		{name: "SELECT LAST_INSERT_ID routes to Master", query: "SELECT LAST_INSERT_ID()", wantKind: KindWrite, wantHint: HintNone, wantUseMaster: true},
		{name: "SELECT GET_LOCK routes to Master", query: "SELECT GET_LOCK('k', 10)", wantKind: KindWrite, wantHint: HintNone, wantUseMaster: true},
		{name: "SELECT backtick get_lock routes to Master", query: "SELECT `get_lock`('k', 10)", wantKind: KindWrite, wantHint: HintNone, wantUseMaster: true},
		{name: "SELECT RELEASE_LOCK routes to Master", query: "SELECT RELEASE_LOCK('k')", wantKind: KindWrite, wantHint: HintNone, wantUseMaster: true},
		{name: "SELECT RELEASE_ALL_LOCKS routes to Master", query: "SELECT RELEASE_ALL_LOCKS()", wantKind: KindWrite, wantHint: HintNone, wantUseMaster: true},
		{name: "SELECT txid_current routes to Master", query: "SELECT txid_current()", wantKind: KindWrite, wantHint: HintNone, wantUseMaster: true},
		{name: "SELECT pg_current_xact_id routes to Master", query: "SELECT pg_current_xact_id()", wantKind: KindWrite, wantHint: HintNone, wantUseMaster: true},
		{name: "SELECT pg_notify routes to Master", query: "SELECT pg_notify('ch', 'payload')", wantKind: KindWrite, wantHint: HintNone, wantUseMaster: true},
		{name: "SELECT pg_advisory_lock routes to Master", query: "SELECT pg_advisory_lock(42)", wantKind: KindWrite, wantHint: HintNone, wantUseMaster: true},
		{name: "SELECT set_config routes to Master", query: "SELECT set_config('app.tenant', '1', false)", wantKind: KindWrite, wantHint: HintNone, wantUseMaster: true},

		// CTEs (read-only vs data-modifying CTE bodies)
		{name: "read-only CTE", query: "WITH active AS (SELECT id FROM users WHERE active) SELECT * FROM active", wantKind: KindRead, wantHint: HintNone, wantUseMaster: false},
		{name: "CTE with string function replace(...) stays Read", query: "WITH x AS (SELECT replace(name, 'a', 'b') AS n FROM t) SELECT * FROM x", wantKind: KindRead, wantHint: HintNone, wantUseMaster: false},
		{name: "recursive read-only CTE", query: "WITH RECURSIVE tree AS (SELECT 1 AS n UNION ALL SELECT n+1 FROM tree WHERE n < 5) SELECT * FROM tree", wantKind: KindRead, wantHint: HintNone, wantUseMaster: false},
		{name: "CTE with DELETE body and outer SELECT MUST be Write", query: "WITH deleted AS (DELETE FROM orders WHERE expired RETURNING *) SELECT * FROM deleted", wantKind: KindWrite, wantHint: HintNone, wantUseMaster: true},
		{name: "CTE with INSERT body and outer SELECT MUST be Write", query: "WITH ins AS (INSERT INTO audit VALUES (1) RETURNING id) SELECT id FROM ins", wantKind: KindWrite, wantHint: HintNone, wantUseMaster: true},
		{name: "CTE with UPDATE body and outer SELECT MUST be Write", query: "WITH upd AS (UPDATE items SET count = count - 1 RETURNING *) SELECT * FROM upd", wantKind: KindWrite, wantHint: HintNone, wantUseMaster: true},
		{name: "CTE with outer DELETE", query: "WITH old AS (SELECT id FROM logs) DELETE FROM logs WHERE id IN (SELECT id FROM old)", wantKind: KindWrite, wantHint: HintNone, wantUseMaster: true},
		{name: "CTE with outer FOR UPDATE", query: "WITH active AS (SELECT id FROM users) SELECT * FROM active FOR UPDATE", wantKind: KindWrite, wantHint: HintNone, wantUseMaster: true},
		{name: "CTE with DELETE inside string literal stays Read", query: "WITH notes AS (SELECT 'DELETE FROM t' AS msg) SELECT * FROM notes", wantKind: KindRead, wantHint: HintNone, wantUseMaster: false},

		// EXPLAIN
		{name: "EXPLAIN SELECT is Read", query: "EXPLAIN SELECT * FROM users", wantKind: KindRead, wantHint: HintNone, wantUseMaster: false},
		{name: "EXPLAIN ANALYZE SELECT is Read", query: "EXPLAIN ANALYZE SELECT * FROM users", wantKind: KindRead, wantHint: HintNone, wantUseMaster: false},
		{name: "EXPLAIN (ANALYZE, BUFFERS) SELECT is Read", query: "EXPLAIN (ANALYZE, BUFFERS) SELECT * FROM users", wantKind: KindRead, wantHint: HintNone, wantUseMaster: false},
		{name: "EXPLAIN INSERT without ANALYZE is Read", query: "EXPLAIN INSERT INTO users VALUES (1)", wantKind: KindRead, wantHint: HintNone, wantUseMaster: false},
		{name: "EXPLAIN ANALYZE INSERT MUST be Write", query: "EXPLAIN ANALYZE INSERT INTO users VALUES (1)", wantKind: KindWrite, wantHint: HintNone, wantUseMaster: true},
		{name: "EXPLAIN (ANALYZE, FORMAT JSON) DELETE MUST be Write", query: "EXPLAIN (ANALYZE, FORMAT JSON) DELETE FROM users WHERE id = 1", wantKind: KindWrite, wantHint: HintNone, wantUseMaster: true},
		{name: "EXPLAIN ANALYZE modifying CTE MUST be Write", query: "EXPLAIN ANALYZE WITH d AS (DELETE FROM t RETURNING *) SELECT * FROM d", wantKind: KindWrite, wantHint: HintNone, wantUseMaster: true},
		{name: "EXPLAIN ANALYZE EXECUTE MUST be Write", query: "EXPLAIN ANALYZE EXECUTE ins_stmt(1)", wantKind: KindWrite, wantHint: HintNone, wantUseMaster: true},
		{name: "EXPLAIN (ANALYZE, BUFFERS) CALL MUST be Write", query: "EXPLAIN (ANALYZE, BUFFERS) CALL my_proc()", wantKind: KindWrite, wantHint: HintNone, wantUseMaster: true},
		{name: "EXPLAIN EXECUTE without ANALYZE is Read", query: "EXPLAIN EXECUTE ins_stmt(1)", wantKind: KindRead, wantHint: HintNone, wantUseMaster: false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := Classify(tc.query)
			if got.Kind != tc.wantKind || got.Hint != tc.wantHint || got.ShouldUseMaster() != tc.wantUseMaster {
				t.Fatalf("Classify(%q) = {Kind:%v Hint:%v UseMaster:%v}, want {Kind:%v Hint:%v UseMaster:%v}",
					tc.query, got.Kind, got.Hint, got.ShouldUseMaster(), tc.wantKind, tc.wantHint, tc.wantUseMaster)
			}
		})
	}
}

func BenchmarkClassify(b *testing.B) {
	cols := make([]string, 0, 60)
	for i := range 60 {
		cols = append(cols, "users.column_name_number_"+strings.Repeat("x", i%7))
	}
	longORM := "SELECT " + strings.Join(cols, ", ") + " FROM users LEFT JOIN orders ON orders.user_id = users.id WHERE users.tenant_id = $1 AND users.deleted_at IS NULL ORDER BY users.created_at DESC LIMIT 50"

	queries := []struct {
		name  string
		query string
	}{
		{name: "simple_select", query: "SELECT id, email, created_at FROM users WHERE id = $1"},
		{name: "long_orm_select_2kb", query: longORM},
		{name: "hint_master_select", query: "/* sqlflux:master */ SELECT custom_proc()"},
		{name: "select_for_update", query: "SELECT balance FROM accounts WHERE id = $1 FOR UPDATE"},
		{name: "modifying_cte", query: "WITH deleted AS (DELETE FROM orders WHERE expired RETURNING *) SELECT * FROM deleted"},
		{name: "insert", query: "INSERT INTO orders (id, user_id, total) VALUES ($1, $2, $3)"},
	}

	for _, tc := range queries {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				_ = Classify(tc.query)
			}
		})
	}
}
