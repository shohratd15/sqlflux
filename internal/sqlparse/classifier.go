package sqlparse

// Kind classifies whether a SQL statement is read-only or requires a writable Master.
type Kind uint8

const (
	// KindWrite indicates a statement that modifies data, mutates session/schema state,
	// acquires row locks, contains multiple statements, or is unrecognized.
	KindWrite Kind = iota

	// KindRead indicates a read-only statement eligible for execution on a Slave replica.
	KindRead
)

// Hint represents an explicit SQL comment routing hint (/* sqlflux:master */ or /* sqlflux:slave */).
type Hint uint8

const (
	// HintNone indicates no explicit sqlflux comment hint was present.
	HintNone Hint = iota

	// HintMaster indicates /* sqlflux:master */ was present in leading comments.
	HintMaster

	// HintSlave indicates /* sqlflux:slave */ was present in leading comments.
	HintSlave
)

// Result holds the classified query kind and any leading routing hint.
type Result struct {
	Kind Kind
	Hint Hint
}

// ShouldUseMaster reports whether the classified query must execute on Master.
// HintSlave never overrides a KindWrite classification.
func (r Result) ShouldUseMaster() bool {
	return r.Kind == KindWrite || r.Hint == HintMaster
}

// ShouldUseMaster is a convenience helper returning Classify(query).ShouldUseMaster().
func ShouldUseMaster(query string) bool {
	return Classify(query).ShouldUseMaster()
}

// Classify analyzes a SQL statement in an allocation-free ASCII pass.
//
// Security & correctness guarantees:
//   - Strips leading ASCII whitespace, -- line comments, and /* ... */ block comments,
//     recognizing /* sqlflux:master */ and /* sqlflux:slave */ hints.
//   - Enters MySQL executable comments (/*! ... */ and /*!50000 ... */) so directives
//     such as /*! FOR UPDATE */ or /*!50000 DELETE ... */ are never bypassed.
//   - Guards against cross-dialect backslash quote smuggling: if a single-quoted string
//     contains \' before closing ', both ANSI/PostgreSQL and MySQL interpretations are
//     checked and the statement is classified as KindRead only if both agree it is read-only.
//   - Detects side-effecting SQL functions (nextval, setval, currval, lastval,
//     last_insert_id, set_config, get_lock, release_lock, release_all_locks,
//     txid_current, pg_current_xact_id, pg_notify, pg_advisory_lock*,
//     pg_try_advisory_lock*, pg_advisory_unlock*) inside SELECT/CTE queries,
//     including schema-qualified and quoted identifiers.
//   - Distinguishes the string function replace(...) inside CTEs from MySQL REPLACE statements.
func Classify(query string) Result {
	res, ambiguous := classifyMode(query, false)
	if res.Kind == KindWrite || !ambiguous {
		return res
	}
	// Cross-dialect safety check: re-scan with MySQL backslash-escape semantics.
	// Only return KindRead if both ANSI/PG and MySQL interpretations are strictly read-only.
	alt, _ := classifyMode(query, true)
	if alt.Kind == KindWrite {
		return Result{Kind: KindWrite, Hint: res.Hint}
	}
	return res
}

func classifyMode(query string, backslashQuotes bool) (Result, bool) {
	s := scanner{src: query, backslashQuotes: backslashQuotes}
	hint, ok := s.skipLeadingSpaceAndComments()
	if !ok {
		return Result{Kind: KindWrite, Hint: hint}, false
	}

	first, ok := s.nextIdent()
	if !ok {
		return Result{Kind: KindWrite, Hint: hint}, false
	}

	var isWrite bool
	switch {
	case equalFoldASCII(first, "SELECT"), equalFoldASCII(first, "VALUES"):
		isWrite = s.scanSelectFast()
	case equalFoldASCII(first, "WITH"):
		isWrite = s.scanCTE()
	case equalFoldASCII(first, "EXPLAIN"):
		isWrite = s.scanExplain()
	case equalFoldASCII(first, "SHOW"), equalFoldASCII(first, "DESCRIBE"), equalFoldASCII(first, "DESC"):
		isWrite = s.hasMultiStatement()
	default:
		isWrite = true
	}

	if isWrite {
		return Result{Kind: KindWrite, Hint: hint}, s.sawAmbiguousBack
	}
	return Result{Kind: KindRead, Hint: hint}, s.sawAmbiguousBack
}

func (s *scanner) hasMultiStatement() bool {
	sawSemi := false
	for {
		tok := s.nextToken()
		switch tok.kind {
		case tokEOF:
			return false
		case tokInvalid:
			return true
		case tokSemicolon:
			sawSemi = true
		default:
			if sawSemi {
				return true
			}
		}
	}
}

// scanSelectFast is an optimized single-pass scanner for SELECT/VALUES statements
// that avoids per-character token structs on punctuation/column lists while checking:
//   - Multi-statement batches (';' followed by another token)
//   - Top-level SELECT ... INTO / INTO OUTFILE / INTO DUMPFILE
//   - Row-locking clauses (FOR UPDATE / FOR NO KEY UPDATE / FOR SHARE / FOR KEY SHARE / LOCK IN SHARE MODE)
//   - Side-effecting functions (nextval(), setval(), currval(), lastval(), last_insert_id(), set_config(), pg_advisory_*())
func (s *scanner) scanSelectFast() bool {
	src := s.src
	n := len(src)
	var locks lockMatcher
	depth := 0
	sawSemi := false
	afterDot := false

	for s.pos < n {
		c := src[s.pos]

		// Fast skip over ASCII whitespace without breaking lock-clause sequences or dot qualification.
		if c == ' ' || c == '\t' || c == '\n' || c == '\r' {
			s.pos++
			continue
		}
		if c == ',' {
			if sawSemi {
				return true
			}
			locks.reset()
			afterDot = false
			s.pos++
			continue
		}
		if c == '.' {
			if sawSemi {
				return true
			}
			locks.reset()
			afterDot = true
			s.pos++
			continue
		}

		if isIdentStart(c) {
			if sawSemi {
				return true
			}
			wasAfterDot := afterDot
			afterDot = false
			// PostgreSQL escape string literal E'...' / e'...'.
			if (c == 'E' || c == 'e') && s.pos+1 < n && src[s.pos+1] == '\'' {
				s.pos++
				if !s.skipSingleQuoted(true) {
					return true
				}
				locks.reset()
				continue
			}

			start := s.pos
			s.pos++
			for s.pos < n && isIdentPart(src[s.pos]) {
				s.pos++
			}
			w := src[start:s.pos]
			wLen := len(w)

			// Fast-path length & first-byte filter avoids equalFoldASCII on 95%+ of column names.
			if locks.state != lockInit {
				if locks.feed(w) {
					return true
				}
				continue
			}

			if !wasAfterDot {
				switch wLen {
				case 3:
					if (c == 'F' || c == 'f') && equalFoldASCII(w, "FOR") {
						locks.state = lockFor
						continue
					}
				case 4:
					if depth == 0 && (c == 'I' || c == 'i') && equalFoldASCII(w, "INTO") {
						return true
					}
					if (c == 'L' || c == 'l') && equalFoldASCII(w, "LOCK") {
						locks.state = lockLock
						continue
					}
				}
			}
			// Always check side-effect functions even when schema-qualified (e.g. pg_catalog.nextval).
			if isSideEffectFuncCandidate(c, wLen) && s.peekNextNonSpaceByte() == '(' && isSideEffectFunc(w) {
				return true
			}
			continue
		}

		afterDot = false
		// Handle structural characters, comments, and literals.
		switch c {
		case '(':
			if sawSemi {
				return true
			}
			depth++
			locks.reset()
			s.pos++
		case ')':
			if sawSemi {
				return true
			}
			if depth > 0 {
				depth--
			}
			locks.reset()
			s.pos++
		case ';':
			sawSemi = true
			locks.reset()
			s.pos++
		case '\'':
			if sawSemi {
				return true
			}
			if !s.skipSingleQuoted(s.backslashQuotes) {
				return true
			}
			locks.reset()
		case '"', '`':
			if sawSemi {
				return true
			}
			qStart := s.pos
			if !s.skipQuotedIdent(c) {
				return true
			}
			inner := src[qStart+1 : s.pos-1]
			if len(inner) > 0 && isSideEffectFuncCandidate(inner[0], len(inner)) && s.peekNextNonSpaceByte() == '(' && isSideEffectFunc(inner) {
				return true
			}
			locks.reset()
		case '$':
			if sawSemi {
				return true
			}
			if !s.trySkipDollarQuote() {
				s.pos++
				for s.pos < n && isIdentPart(src[s.pos]) {
					s.pos++
				}
			}
			locks.reset()
		case '-':
			if s.pos+1 < n && src[s.pos+1] == '-' {
				s.pos += 2
				for s.pos < n && src[s.pos] != '\n' {
					s.pos++
				}
				continue
			}
			if sawSemi {
				return true
			}
			locks.reset()
			s.pos++
		case '/':
			if s.pos+1 < n && src[s.pos+1] == '*' {
				if s.pos+2 < n && src[s.pos+2] == '!' {
					s.enterExecComment()
					continue
				}
				if !s.skipBlockComment() {
					return true
				}
				continue
			}
			if sawSemi {
				return true
			}
			locks.reset()
			s.pos++
		case '*':
			if s.execCommentDepth > 0 && s.pos+1 < n && src[s.pos+1] == '/' {
				s.execCommentDepth--
				s.pos += 2
				continue
			}
			if sawSemi {
				return true
			}
			locks.reset()
			s.pos++
		default:
			if sawSemi {
				return true
			}
			locks.reset()
			s.pos++
		}
	}

	return s.execCommentDepth > 0
}

func (s *scanner) scanCTE() bool {
	var locks lockMatcher
	depth := 0
	sawSemi := false
	sawOuterRead := false
	afterDot := false

	for {
		tok := s.nextToken()
		switch tok.kind {
		case tokEOF:
			return !sawOuterRead
		case tokInvalid:
			return true
		case tokSemicolon:
			sawSemi = true
			afterDot = false
			continue
		case tokDot:
			if sawSemi {
				return true
			}
			locks.reset()
			afterDot = true
			continue
		case tokLParen:
			if sawSemi {
				return true
			}
			depth++
			locks.reset()
			afterDot = false
			continue
		case tokRParen:
			if sawSemi {
				return true
			}
			if depth > 0 {
				depth--
			}
			locks.reset()
			afterDot = false
			continue
		default:
			if sawSemi {
				return true
			}
		}

		if tok.kind == tokQuotedIdent {
			if len(tok.text) > 0 && isSideEffectFuncCandidate(tok.text[0], len(tok.text)) && s.peekNextNonSpaceByte() == '(' && isSideEffectFunc(tok.text) {
				return true
			}
			locks.reset()
			afterDot = false
			continue
		}
		if tok.kind != tokIdent {
			locks.reset()
			afterDot = false
			continue
		}
		wasAfterDot := afterDot
		afterDot = false

		w := tok.text
		if !wasAfterDot && isModifyingVerb(w) {
			// Distinguish MySQL REPLACE statement from SQL string function replace(...).
			if len(w) == 7 && equalFoldASCII(w, "REPLACE") && s.peekNextNonSpaceByte() == '(' {
				locks.reset()
				continue
			}
			return true
		}
		if isSideEffectFuncCandidate(w[0], len(w)) && s.peekNextNonSpaceByte() == '(' && isSideEffectFunc(w) {
			return true
		}
		if !wasAfterDot && depth == 0 && !sawOuterRead && (equalFoldASCII(w, "SELECT") || equalFoldASCII(w, "VALUES")) {
			sawOuterRead = true
		}
		if !wasAfterDot && depth == 0 && sawOuterRead && equalFoldASCII(w, "INTO") {
			return true
		}
		if !wasAfterDot && locks.feed(w) {
			return true
		}
	}
}

func (s *scanner) scanExplain() bool {
	analyze := false
	depth := 0
	sawSemi := false

	for {
		tok := s.nextToken()
		switch tok.kind {
		case tokEOF:
			return false
		case tokInvalid:
			return true
		case tokSemicolon:
			sawSemi = true
			continue
		case tokLParen:
			if sawSemi {
				return true
			}
			depth++
			continue
		case tokRParen:
			if sawSemi {
				return true
			}
			if depth > 0 {
				depth--
			}
			continue
		default:
			if sawSemi {
				return true
			}
		}

		if tok.kind != tokIdent {
			continue
		}
		w := tok.text
		if equalFoldASCII(w, "ANALYZE") || equalFoldASCII(w, "ANALYSE") {
			analyze = true
			continue
		}
		if depth == 0 {
			switch {
			case equalFoldASCII(w, "SELECT"), equalFoldASCII(w, "VALUES"):
				return s.scanSelectFast()
			case equalFoldASCII(w, "WITH"):
				if analyze {
					return s.scanCTE()
				}
				return s.hasMultiStatement()
			case isModifyingVerb(w), equalFoldASCII(w, "EXECUTE"), equalFoldASCII(w, "CALL"):
				if analyze {
					return true
				}
				return s.hasMultiStatement()
			}
		}
	}
}

// lockMatcher is a compact finite state machine detecting SQL row-locking clauses
// (FOR UPDATE, FOR NO KEY UPDATE, FOR SHARE, FOR KEY SHARE, LOCK IN SHARE MODE)
// with zero allocations.
type lockState uint8

const (
	lockInit lockState = iota
	lockFor
	lockForNo
	lockForNoKey
	lockForKey
	lockLock
	lockLockIn
	lockLockInShare
)

type lockMatcher struct {
	state lockState
}

func (m *lockMatcher) reset() { m.state = lockInit }

func (m *lockMatcher) feed(w string) bool {
	switch m.state {
	case lockFor:
		switch {
		case equalFoldASCII(w, "UPDATE"), equalFoldASCII(w, "SHARE"):
			m.state = lockInit
			return true
		case equalFoldASCII(w, "NO"):
			m.state = lockForNo
			return false
		case equalFoldASCII(w, "KEY"):
			m.state = lockForKey
			return false
		}
	case lockForNo:
		if equalFoldASCII(w, "KEY") {
			m.state = lockForNoKey
			return false
		}
	case lockForNoKey:
		if equalFoldASCII(w, "UPDATE") {
			m.state = lockInit
			return true
		}
	case lockForKey:
		if equalFoldASCII(w, "SHARE") {
			m.state = lockInit
			return true
		}
	case lockLock:
		if equalFoldASCII(w, "IN") {
			m.state = lockLockIn
			return false
		}
	case lockLockIn:
		if equalFoldASCII(w, "SHARE") {
			m.state = lockLockInShare
			return false
		}
	case lockLockInShare:
		if equalFoldASCII(w, "MODE") {
			m.state = lockInit
			return true
		}
	}

	switch {
	case equalFoldASCII(w, "FOR"):
		m.state = lockFor
	case equalFoldASCII(w, "LOCK"):
		m.state = lockLock
	default:
		m.state = lockInit
	}
	return false
}

func isModifyingVerb(w string) bool {
	switch len(w) {
	case 4:
		return equalFoldASCII(w, "DROP") || equalFoldASCII(w, "COPY")
	case 5:
		return equalFoldASCII(w, "ALTER") || equalFoldASCII(w, "MERGE")
	case 6:
		return equalFoldASCII(w, "INSERT") || equalFoldASCII(w, "UPDATE") ||
			equalFoldASCII(w, "DELETE") || equalFoldASCII(w, "CREATE")
	case 7:
		return equalFoldASCII(w, "REPLACE")
	case 8:
		return equalFoldASCII(w, "TRUNCATE")
	default:
		return false
	}
}

func isSideEffectFuncCandidate(first byte, length int) bool {
	if length < 6 || length > 28 {
		return false
	}
	switch first {
	case 'n', 'N', 's', 'S', 'c', 'C', 'l', 'L', 'p', 'P', 'g', 'G', 'r', 'R', 't', 'T':
		return true
	default:
		return false
	}
}

func isSideEffectFunc(w string) bool {
	switch len(w) {
	case 6:
		return equalFoldASCII(w, "setval")
	case 7:
		return equalFoldASCII(w, "nextval") || equalFoldASCII(w, "currval") || equalFoldASCII(w, "lastval")
	case 8:
		return equalFoldASCII(w, "get_lock")
	case 9:
		return equalFoldASCII(w, "pg_notify")
	case 10:
		return equalFoldASCII(w, "set_config")
	case 12:
		return equalFoldASCII(w, "txid_current") || equalFoldASCII(w, "release_lock")
	case 14:
		return equalFoldASCII(w, "last_insert_id")
	case 16:
		return equalFoldASCII(w, "pg_advisory_lock")
	case 17:
		return equalFoldASCII(w, "release_all_locks")
	case 18:
		return equalFoldASCII(w, "pg_advisory_unlock") || equalFoldASCII(w, "pg_current_xact_id")
	case 20:
		return equalFoldASCII(w, "pg_try_advisory_lock")
	case 21:
		return equalFoldASCII(w, "pg_advisory_xact_lock")
	case 22:
		return equalFoldASCII(w, "pg_advisory_unlock_all")
	case 23:
		return equalFoldASCII(w, "pg_advisory_lock_shared")
	case 25:
		return equalFoldASCII(w, "pg_advisory_unlock_shared") || equalFoldASCII(w, "pg_try_advisory_xact_lock")
	case 27:
		return equalFoldASCII(w, "pg_try_advisory_lock_shared")
	case 28:
		return equalFoldASCII(w, "pg_advisory_xact_lock_shared")
	default:
		return false
	}
}
