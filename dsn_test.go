package sqlflux

import "testing"

func TestRedactDSN(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		in   string
		want string
	}{
		{
			name: "postgres URL with password",
			in:   "postgres://admin:supersecret@pg-1:5432/app?sslmode=require",
			want: "postgres://admin:REDACTED@pg-1:5432/app?sslmode=require",
		},
		{
			name: "postgres URL with password in query",
			in:   "postgres://pg-1:5432/app?user=app&password=topsecret",
			want: "postgres://pg-1:5432/app?user=app&password=REDACTED",
		},
		{
			name: "clickhouse URL with password in query",
			in:   "clickhouse://ch-1:9000/analytics?username=default&password=topsecret",
			want: "clickhouse://ch-1:9000/analytics?username=default&password=REDACTED",
		},
		{
			name: "sqlserver URL with password",
			in:   "sqlserver://sa:topsecret@mssql:1433?database=app",
			want: "sqlserver://sa:REDACTED@mssql:1433?database=app",
		},
		{
			name: "postgres URL without password",
			in:   "postgres://admin@pg-1:5432/app",
			want: "postgres://admin@pg-1:5432/app",
		},
		{
			name: "mysql DSN standard",
			in:   "user:my_pass@tcp(127.0.0.1:3306)/mydb",
			want: "user:REDACTED@tcp(127.0.0.1:3306)/mydb",
		},
		{
			name: "mysql DSN with at-sign in password",
			in:   "user:p@ss@tcp(127.0.0.1:3306)/db",
			want: "user:REDACTED@tcp(127.0.0.1:3306)/db",
		},
		{
			name: "libpq key-value DSN",
			in:   "host=localhost port=5432 user=app password=topsecret dbname=orders",
			want: "host=localhost port=5432 user=app password=REDACTED dbname=orders",
		},
		{
			name: "libpq key-value DSN single pair",
			in:   "password=topsecret",
			want: "password=REDACTED",
		},
		{
			name: "libpq key-value DSN with quoted password containing space",
			in:   "host=pg user=app password='my secret' dbname=app",
			want: "host=pg user=app password=REDACTED dbname=app",
		},
		{
			name: "MSSQL semicolon ADO DSN",
			in:   "Server=mssql;User Id=sa;Password=topsecret;Database=app",
			want: "Server=mssql;User Id=sa;Password=REDACTED;Database=app",
		},
		{
			name: "ODBC semicolon DSN with brace-escaped semicolon in password",
			in:   "UID=sa;PWD={p;ss};Server=mssql",
			want: "UID=sa;PWD=REDACTED;Server=mssql",
		},
		{
			name: "Oracle Easy Connect user/pass@host/service",
			in:   "scott/tiger@localhost:1521/orcl",
			want: "scott/REDACTED@localhost:1521/orcl",
		},
		{
			name: "SQLite file URI with _auth_pass query parameter",
			in:   "file:test.db?_auth&_auth_user=admin&_auth_pass=secret",
			want: "file:test.db?_auth&_auth_user=admin&_auth_pass=REDACTED",
		},
		{
			name: "malformed URL with space in password is still redacted",
			in:   "postgres://admin:my secret@pg-1:5432/app?password=alsosecret",
			want: "postgres://admin:REDACTED@pg-1:5432/app?password=REDACTED",
		},
		{
			name: "malformed URL with raw percent in password preserves scheme",
			in:   "postgres://admin:100%raw@pg-1:5432/app",
			want: "postgres://admin:REDACTED@pg-1:5432/app",
		},
		{
			name: "URL with unescaped question mark in password",
			in:   "postgres://user:pa?ss@db.local:5432/app",
			want: "postgres://user:REDACTED@db.local:5432/app",
		},
		{
			name: "URL with unescaped hash and question mark in password",
			in:   "postgres://user:p#a?ss@db.local/app",
			want: "postgres://user:REDACTED@db.local/app",
		},
		{
			name: "URL with numeric prefix and unescaped question mark in password",
			in:   "postgres://user:1234?pass@db.local:5432/app",
			want: "postgres://user:REDACTED@db.local:5432/app",
		},
		{
			name: "URL with numeric prefix and unescaped hash in password",
			in:   "postgres://user:1234#pass@db.local:5432/app",
			want: "postgres://user:REDACTED@db.local:5432/app",
		},
		{
			name: "URL with unescaped question mark in password and secret query param",
			in:   "postgres://user:pa?ss@db.local:5432/app?password=secret&email=a@b.com",
			want: "postgres://user:REDACTED@db.local:5432/app?password=REDACTED&email=a@b.com",
		},
		{
			name: "URL with at, question mark, and hash in password plus token query",
			in:   "postgres://user:p@ss?w#d@db.local:5432/app?token=secret",
			want: "postgres://user:REDACTED@db.local:5432/app?token=REDACTED",
		},
		{
			name: "valid URL without userinfo and email in query stays intact",
			in:   "postgres://db.local:5432?sslmode=disable&email=a@b.com",
			want: "postgres://db.local:5432?sslmode=disable&email=a@b.com",
		},
		{
			name: "unix socket postgres URL with empty host redacts password",
			in:   "postgres://admin:secret@/mydb?host=/var/run/postgresql",
			want: "postgres://admin:REDACTED@/mydb?host=/var/run/postgresql",
		},
		{
			name: "empty DSN",
			in:   "",
			want: "",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := RedactDSN(tc.in); got != tc.want {
				t.Fatalf("RedactDSN(%q) = %q, want %q", tc.in, got, tc.want)
			}
		})
	}
}

func TestSafeNodeLabel(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		in   string
		want string
	}{
		{
			name: "postgres URL strips userinfo and query",
			in:   "postgres://admin:supersecret@pg-1:5432/app?password=secret",
			want: "postgres://pg-1:5432/app",
		},
		{
			name: "mysql DSN strips userinfo and query",
			in:   "user:p@ss@tcp(127.0.0.1:3306)/mydb?parseTime=true",
			want: "tcp(127.0.0.1:3306)/mydb",
		},
		{
			name: "libpq key-value extracts host port db",
			in:   "host=pg-2 port=5432 user=app password='my secret' dbname=orders",
			want: "pg-2:5432/orders",
		},
		{
			name: "MSSQL ADO extracts server and database",
			in:   "Server=mssql-1;User Id=sa;Password=topsecret;Database=billing",
			want: "mssql-1/billing",
		},
		{
			name: "ODBC with brace-escaped password extracts server",
			in:   "UID=sa;PWD={p;ss};Server=mssql-2",
			want: "mssql-2",
		},
		{
			name: "Oracle Easy Connect strips user/pass",
			in:   "scott/tiger@localhost:1521/orcl",
			want: "localhost:1521/orcl",
		},
		{
			name: "SQLite file URI strips query secrets",
			in:   "file:test.db?_auth&_auth_user=admin&_auth_pass=secret",
			want: "file:test.db",
		},
		{
			name: "Snowflake DSN strips user:pw and query",
			in:   "snowflake_user:pw@acct/db/schema?warehouse=w",
			want: "acct/db/schema",
		},
		{
			name: "malformed URL with space in password strips userinfo and query",
			in:   "postgres://admin:my secret@pg-1:5432/app?sslmode=disable",
			want: "postgres://pg-1:5432/app",
		},
		{
			name: "malformed URL with raw percent in password strips userinfo",
			in:   "postgres://admin:100%raw@pg-1:5432/app",
			want: "postgres://pg-1:5432/app",
		},
		{
			name: "URL with unescaped question mark in password strips userinfo",
			in:   "postgres://user:pa?ss@db.local:5432/app",
			want: "postgres://db.local:5432/app",
		},
		{
			name: "URL with unescaped hash and question mark in password strips userinfo",
			in:   "postgres://user:p#a?ss@db.local/app",
			want: "postgres://db.local/app",
		},
		{
			name: "URL with numeric prefix and unescaped question mark in password strips userinfo",
			in:   "postgres://user:1234?pass@db.local:5432/app?token=secret",
			want: "postgres://db.local:5432/app",
		},
		{
			name: "URL with numeric prefix and unescaped hash in password strips userinfo",
			in:   "postgres://user:1234#pass@db.local:5432/app",
			want: "postgres://db.local:5432/app",
		},
		{
			name: "unix socket postgres URL strips userinfo and query",
			in:   "postgres://admin:secret@/mydb?host=/var/run/postgresql",
			want: "postgres:///mydb",
		},
		{
			name: "empty returns external-db",
			in:   "",
			want: "external-db",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := SafeNodeLabel(tc.in); got != tc.want {
				t.Fatalf("SafeNodeLabel(%q) = %q, want %q", tc.in, got, tc.want)
			}
		})
	}
}
