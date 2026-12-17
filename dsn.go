package sqlflux

import (
	"net/url"
	"strings"
)

// isSecretKey reports whether a DSN parameter key likely holds a credential.
func isSecretKey(key string) bool {
	k := strings.ToLower(strings.TrimSpace(key))
	if k == "" {
		return false
	}
	return k == "auth" ||
		strings.Contains(k, "pass") ||
		strings.Contains(k, "pwd") ||
		strings.Contains(k, "secret") ||
		strings.Contains(k, "token") ||
		strings.Contains(k, "apikey") ||
		strings.Contains(k, "api_key")
}

// SafeNodeLabel extracts a credential-free identifier (such as host:port/db or file path)
// from a DSN for safe use in Hooks, logs, and diagnostics.
func SafeNodeLabel(dsn string) string {
	dsn = strings.TrimSpace(dsn)
	if dsn == "" {
		return "external-db"
	}

	// 1. URL-style DSN: keep only scheme://host/path (strip userinfo and query).
	if schemeEnd := strings.Index(dsn, "://"); schemeEnd >= 0 {
		rest := dsn[schemeEnd+3:]
		if u, err := url.Parse(dsn); err == nil && !isURLMisparse(u, rest) {
			if u.Host != "" {
				if u.Path != "" && u.Path != "/" {
					return u.Scheme + "://" + u.Host + u.Path
				}
				return u.Scheme + "://" + u.Host
			}
			// Unix-socket URL (e.g. postgres://user:pass@/mydb?host=/var/run/postgresql).
			if u.Path != "" {
				return u.Scheme + "://" + u.Path
			}
			return u.Scheme + "://"
		}
		return safeURLFallbackLabel(dsn)
	}

	// 2. SQLite / file URI (file:path/to.db?_auth_pass=...): strip query completely.
	if len(dsn) >= 5 && strings.EqualFold(dsn[:5], "file:") {
		if q := strings.IndexByte(dsn, '?'); q >= 0 {
			return dsn[:q]
		}
		return dsn
	}

	// 3. Userinfo@Addr DSNs (MySQL user:pass@tcp(host)/db, Oracle scott/tiger@host:1521/orcl, Snowflake).
	if atIdx, ok := findUserInfoAt(dsn); ok {
		addrPart := dsn[atIdx+1:]
		if q := strings.IndexByte(addrPart, '?'); q >= 0 {
			addrPart = addrPart[:q]
		}
		if addrPart != "" {
			return addrPart
		}
	}

	// 4. Key-value (semicolon or space-delimited): extract safe host/server + port + db.
	var host, port, db string
	for _, pair := range parseKeyValuePairs(dsn) {
		switch strings.ToLower(pair.key) {
		case "host", "server", "data source":
			host = pair.val
		case "port":
			port = pair.val
		case "dbname", "database", "initial catalog":
			db = pair.val
		}
	}
	if host != "" {
		label := host
		if port != "" {
			label += ":" + port
		}
		if db != "" {
			label += "/" + db
		}
		return label
	}

	// Fallback: strip any query parameters and redact remaining credentials.
	if q := strings.IndexByte(dsn, '?'); q >= 0 {
		dsn = dsn[:q]
	}
	return RedactDSN(dsn)
}

// RedactDSN removes passwords and tokens from URL-style, SQLite file: URI,
// MySQL/Oracle/Snowflake userinfo@addr, ODBC/MSSQL semicolon-separated (including
// brace-escaped {p;ss} values), and libpq key=value DSNs (including quoted values).
func RedactDSN(dsn string) string {
	if dsn == "" {
		return ""
	}

	// 1. URL-style DSNs (postgres://, clickhouse://, sqlserver://, mysql://, etc.).
	if schemeEnd := strings.Index(dsn, "://"); schemeEnd >= 0 {
		rest := dsn[schemeEnd+3:]
		if u, err := url.Parse(dsn); err == nil && !isURLMisparse(u, rest) {
			changed := false
			if u.User != nil {
				if _, hasPass := u.User.Password(); hasPass {
					u.User = url.UserPassword(u.User.Username(), "REDACTED")
					changed = true
				}
			}
			if u.RawQuery != "" {
				if redactedQuery, qChanged := redactQueryString(u.RawQuery); qChanged {
					u.RawQuery = redactedQuery
					changed = true
				}
			}
			if changed {
				return u.String()
			}
			return dsn
		}
		return redactURLFallback(dsn)
	}

	// 2. SQLite / file: URI with query parameters (file:test.db?_auth_pass=secret).
	if len(dsn) >= 5 && strings.EqualFold(dsn[:5], "file:") {
		if qIdx := strings.IndexByte(dsn, '?'); qIdx >= 0 {
			if rq, changed := redactQueryString(dsn[qIdx+1:]); changed {
				return dsn[:qIdx+1] + rq
			}
		}
		return dsn
	}

	// 3. userinfo@addr formats (MySQL user:pass@tcp(...)/db, Oracle scott/tiger@host:1521/orcl).
	if redacted, ok := redactUserInfoDSN(dsn); ok {
		return redacted
	}

	// 4. Semicolon-separated DSN (MSSQL/ADO/ODBC), respecting ODBC {p;ss} brace escaping.
	if strings.Contains(dsn, ";") && strings.Contains(dsn, "=") {
		parts := splitSemicolonRespectingBraces(dsn)
		changed := false
		for i, part := range parts {
			eq := strings.IndexByte(part, '=')
			if eq <= 0 {
				continue
			}
			if isSecretKey(part[:eq]) {
				parts[i] = part[:eq+1] + "REDACTED"
				changed = true
			}
		}
		if changed {
			return strings.Join(parts, ";")
		}
		return dsn
	}

	// 5. Space-separated (or single-pair) libpq key=value DSN, supporting quoted values.
	if strings.Contains(dsn, "=") {
		if redacted, changed := redactKeyValueDSN(dsn); changed {
			return redacted
		}
	}

	return dsn
}

// isURLMisparse detects when url.Parse succeeded only because an unescaped '?' or '#'
// inside a password (e.g. postgres://user:1234?pass@host/db or
// postgres://user:p@ss?w#d@host/db) split userinfo into u.Host and u.RawQuery/u.Fragment.
func isURLMisparse(u *url.URL, rest string) bool {
	if !strings.Contains(rest, "@") {
		return false
	}
	if u.User == nil && !strings.Contains(u.Host, ":") {
		return false
	}
	if strings.Contains(u.Fragment, "@") {
		return true
	}
	if u.Path == "" && strings.Contains(u.RawQuery, "@") {
		at := strings.IndexByte(u.RawQuery, '@')
		eq := strings.IndexByte(u.RawQuery, '=')
		if eq < 0 || at < eq {
			return true
		}
		return strings.ContainsAny(u.RawQuery[at+1:], "/:")
	}
	return false
}

// splitURLFallback separates the authority/path portion from a trailing query string
// without letting an unescaped '?' or '#' inside the password hide the userinfo '@' delimiter.
func splitURLFallback(rest string) (authPath, rawQuery string, hasQuery bool) {
	if !strings.Contains(rest, "@") {
		if q := strings.IndexByte(rest, '?'); q >= 0 {
			return rest[:q], rest[q+1:], true
		}
		return rest, "", false
	}
	for i := 0; i < len(rest); i++ {
		if rest[i] != '?' {
			continue
		}
		if strings.IndexByte(rest[:i], '@') < 0 {
			continue
		}
		after := rest[i+1:]
		nextAt := strings.IndexByte(after, '@')
		if nextAt < 0 {
			return rest[:i], after, true
		}
		nextEq := strings.IndexByte(after, '=')
		if nextEq >= 0 && nextEq < nextAt && !strings.ContainsAny(after[nextAt+1:], "/:") {
			return rest[:i], after, true
		}
	}
	return rest, "", false
}

func safeURLFallbackLabel(dsn string) string {
	schemeEnd := strings.Index(dsn, "://")
	if schemeEnd < 0 {
		return "external-db"
	}
	prefix := dsn[:schemeEnd+3]
	authPath, _, _ := splitURLFallback(dsn[schemeEnd+3:])
	if at := strings.LastIndexByte(authPath, '@'); at >= 0 {
		authPath = authPath[at+1:]
	}
	if hash := strings.IndexByte(authPath, '#'); hash >= 0 {
		authPath = authPath[:hash]
	}
	return prefix + authPath
}

func redactURLFallback(dsn string) string {
	schemeEnd := strings.Index(dsn, "://")
	if schemeEnd < 0 {
		return dsn
	}
	prefix := dsn[:schemeEnd+3]
	authPath, rawQuery, hasQuery := splitURLFallback(dsn[schemeEnd+3:])

	queryPart := ""
	if hasQuery {
		rq, _ := redactQueryString(rawQuery)
		queryPart = "?" + rq
	}

	if at := strings.LastIndexByte(authPath, '@'); at >= 0 {
		userInfo := authPath[:at]
		hostPath := authPath[at:]
		if colon := strings.IndexByte(userInfo, ':'); colon >= 0 {
			userInfo = userInfo[:colon+1] + "REDACTED"
		}
		return prefix + userInfo + hostPath + queryPart
	}

	return prefix + authPath + queryPart
}

func redactQueryString(rawQuery string) (string, bool) {
	parts := strings.Split(rawQuery, "&")
	changed := false
	for i, part := range parts {
		eq := strings.IndexByte(part, '=')
		if eq <= 0 {
			continue
		}
		key, err := url.QueryUnescape(part[:eq])
		if err != nil {
			key = part[:eq]
		}
		if isSecretKey(key) {
			parts[i] = part[:eq+1] + "REDACTED"
			changed = true
		}
	}
	if !changed {
		return rawQuery, false
	}
	return strings.Join(parts, "&"), true
}

// findUserInfoAt locates the '@' separating credentials from host/address in
// MySQL (user:p@ss@tcp(host)/db), Snowflake (user:pw@acct/db/schema), and
// Oracle Easy Connect (scott/tiger@localhost:1521/orcl) DSNs.
func findUserInfoAt(dsn string) (int, bool) {
	limit := len(dsn)
	if q := strings.IndexByte(dsn, '?'); q >= 0 && q < limit {
		limit = q
	}
	noQuery := dsn[:limit]
	atIdx := strings.LastIndexByte(noQuery, '@')
	if atIdx <= 0 || strings.ContainsAny(noQuery[:atIdx], " \t\n\r;") {
		return -1, false
	}
	// Require a non-empty host/address part after '@'.
	if atIdx+1 >= len(noQuery) {
		return -1, false
	}
	return atIdx, true
}

func redactUserInfoDSN(dsn string) (string, bool) {
	atIdx, ok := findUserInfoAt(dsn)
	if !ok {
		return "", false
	}

	userInfo := dsn[:atIdx]
	out := dsn
	if colonIdx := strings.IndexByte(userInfo, ':'); colonIdx >= 0 {
		// MySQL / Snowflake: user:pass@addr
		out = dsn[:colonIdx+1] + "REDACTED" + dsn[atIdx:]
	} else if slashIdx := strings.IndexByte(userInfo, '/'); slashIdx >= 0 {
		// Oracle Easy Connect: user/pass@host:port/service
		out = dsn[:slashIdx+1] + "REDACTED" + dsn[atIdx:]
	}

	if qIdx := strings.IndexByte(out, '?'); qIdx >= 0 {
		if rq, changed := redactQueryString(out[qIdx+1:]); changed {
			out = out[:qIdx+1] + rq
		}
	}
	return out, true
}

// splitSemicolonRespectingBraces splits an ODBC/ADO connection string on ';'
// without splitting inside brace-escaped values such as PWD={p;ss} or PWD={a}}b;c}.
func splitSemicolonRespectingBraces(s string) []string {
	var parts []string
	start := 0
	inBrace := false
	n := len(s)

	for i := 0; i < n; i++ {
		switch s[i] {
		case '{':
			if !inBrace {
				inBrace = true
			}
		case '}':
			if inBrace {
				if i+1 < n && s[i+1] == '}' {
					i++ // escaped '}}' inside ODBC brace value
				} else {
					inBrace = false
				}
			}
		case ';':
			if !inBrace {
				parts = append(parts, s[start:i])
				start = i + 1
			}
		}
	}
	parts = append(parts, s[start:])
	return parts
}

type kvPair struct {
	key string
	val string
}

func parseKeyValuePairs(dsn string) []kvPair {
	var pairs []kvPair
	if strings.Contains(dsn, ";") {
		for _, part := range splitSemicolonRespectingBraces(dsn) {
			eq := strings.IndexByte(part, '=')
			if eq <= 0 {
				continue
			}
			pairs = append(pairs, kvPair{
				key: strings.TrimSpace(part[:eq]),
				val: strings.Trim(strings.TrimSpace(part[eq+1:]), `'"`),
			})
		}
		return pairs
	}

	i := 0
	n := len(dsn)
	for i < n {
		for i < n && (dsn[i] == ' ' || dsn[i] == '\t' || dsn[i] == '\n' || dsn[i] == '\r') {
			i++
		}
		keyStart := i
		for i < n && dsn[i] != '=' && dsn[i] != ' ' && dsn[i] != '\t' {
			i++
		}
		if i >= n || dsn[i] != '=' {
			for i < n && dsn[i] != ' ' && dsn[i] != '\t' {
				i++
			}
			continue
		}
		key := dsn[keyStart:i]
		i++ // skip '='
		val, next := scanKVValue(dsn, i)
		pairs = append(pairs, kvPair{key: key, val: val})
		i = next
	}
	return pairs
}

func redactKeyValueDSN(dsn string) (string, bool) {
	var b strings.Builder
	b.Grow(len(dsn))
	changed := false
	i := 0
	n := len(dsn)

	for i < n {
		wsStart := i
		for i < n && (dsn[i] == ' ' || dsn[i] == '\t' || dsn[i] == '\n' || dsn[i] == '\r') {
			i++
		}
		b.WriteString(dsn[wsStart:i])
		if i >= n {
			break
		}

		keyStart := i
		for i < n && dsn[i] != '=' && dsn[i] != ' ' && dsn[i] != '\t' && dsn[i] != '\n' && dsn[i] != '\r' {
			i++
		}
		if i >= n || dsn[i] != '=' {
			b.WriteString(dsn[keyStart:i])
			continue
		}
		key := dsn[keyStart:i]
		i++ // skip '='
		valStart := i
		_, next := scanKVValue(dsn, i)

		b.WriteString(key)
		b.WriteByte('=')
		if isSecretKey(key) {
			b.WriteString("REDACTED")
			changed = true
		} else {
			b.WriteString(dsn[valStart:next])
		}
		i = next
	}

	if !changed {
		return dsn, false
	}
	return b.String(), true
}

func scanKVValue(s string, i int) (string, int) {
	n := len(s)
	if i >= n {
		return "", n
	}
	if s[i] == '\'' || s[i] == '"' {
		quote := s[i]
		i++
		var val strings.Builder
		for i < n {
			if s[i] == '\\' && i+1 < n {
				val.WriteByte(s[i+1])
				i += 2
				continue
			}
			if s[i] == quote {
				i++
				break
			}
			val.WriteByte(s[i])
			i++
		}
		return val.String(), i
	}
	start := i
	for i < n && s[i] != ' ' && s[i] != '\t' && s[i] != '\n' && s[i] != '\r' {
		i++
	}
	return s[start:i], i
}
