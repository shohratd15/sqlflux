package sqlparse

type tokenKind uint8

const (
	tokEOF tokenKind = iota
	tokIdent
	tokQuotedIdent
	tokLParen
	tokRParen
	tokSemicolon
	tokDot
	tokOther
	tokInvalid
)

type token struct {
	kind tokenKind
	text string
}

type scanner struct {
	src              string
	pos              int
	execCommentDepth int
	backslashQuotes  bool // when true, single-quoted strings interpret \' as escaped quote
	sawAmbiguousBack bool // set when standard-mode '...' encounters \' right before closing '
}

// skipLeadingSpaceAndComments advances past leading whitespace and normal comments,
// extracting the last sqlflux:* hint encountered in leading block comments.
// MySQL executable comments (/*! ... */ and /*!50000 ... */) are entered so their SQL
// tokens are classified rather than skipped.
// Returns ok=false if an unclosed block comment is encountered.
func (s *scanner) skipLeadingSpaceAndComments() (Hint, bool) {
	hint := HintNone
	n := len(s.src)

	for s.pos < n {
		c := s.src[s.pos]
		if isSpace(c) {
			s.pos++
			continue
		}
		if c == '-' && s.pos+1 < n && s.src[s.pos+1] == '-' {
			s.pos += 2
			for s.pos < n && s.src[s.pos] != '\n' {
				s.pos++
			}
			continue
		}
		if c == '/' && s.pos+1 < n && s.src[s.pos+1] == '*' {
			if s.pos+2 < n && s.src[s.pos+2] == '!' {
				s.enterExecComment()
				continue
			}
			bodyStart := s.pos + 2
			if !s.skipBlockComment() {
				return hint, false
			}
			if h := parseHint(s.src[bodyStart : s.pos-2]); h != HintNone {
				hint = h
			}
			continue
		}
		if s.execCommentDepth > 0 && c == '*' && s.pos+1 < n && s.src[s.pos+1] == '/' {
			s.execCommentDepth--
			s.pos += 2
			continue
		}
		break
	}
	return hint, true
}

func (s *scanner) enterExecComment() {
	n := len(s.src)
	s.pos += 3 // skip "/*!"
	// Skip optional MySQL version digits (e.g. /*!50000 ... */).
	for s.pos < n && s.src[s.pos] >= '0' && s.src[s.pos] <= '9' {
		s.pos++
	}
	s.execCommentDepth++
}

func parseHint(body string) Hint {
	start, end := 0, len(body)
	for start < end && isSpace(body[start]) {
		start++
	}
	for end > start && isSpace(body[end-1]) {
		end--
	}
	trimmed := body[start:end]
	if equalFoldASCII(trimmed, "sqlflux:master") {
		return HintMaster
	}
	if equalFoldASCII(trimmed, "sqlflux:slave") {
		return HintSlave
	}
	return HintNone
}

// skipBlockComment assumes s.src[s.pos:s.pos+2] == "/*" and advances past matching "*/".
// Supports nested block comments as allowed by PostgreSQL.
func (s *scanner) skipBlockComment() bool {
	n := len(s.src)
	s.pos += 2
	depth := 1
	for s.pos < n && depth > 0 {
		if s.src[s.pos] == '/' && s.pos+1 < n && s.src[s.pos+1] == '*' {
			depth++
			s.pos += 2
			continue
		}
		if s.src[s.pos] == '*' && s.pos+1 < n && s.src[s.pos+1] == '/' {
			depth--
			s.pos += 2
			continue
		}
		s.pos++
	}
	return depth == 0
}

// skipSpaceAndComments skips whitespace and regular comments anywhere in the query,
// while entering MySQL executable comments /*! ... */ and consuming their closing */.
// Returns false on an unclosed block comment.
func (s *scanner) skipSpaceAndComments() bool {
	n := len(s.src)
	for s.pos < n {
		c := s.src[s.pos]
		if isSpace(c) {
			s.pos++
			continue
		}
		if c == '-' && s.pos+1 < n && s.src[s.pos+1] == '-' {
			s.pos += 2
			for s.pos < n && s.src[s.pos] != '\n' {
				s.pos++
			}
			continue
		}
		if c == '/' && s.pos+1 < n && s.src[s.pos+1] == '*' {
			if s.pos+2 < n && s.src[s.pos+2] == '!' {
				s.enterExecComment()
				continue
			}
			if !s.skipBlockComment() {
				return false
			}
			continue
		}
		if s.execCommentDepth > 0 && c == '*' && s.pos+1 < n && s.src[s.pos+1] == '/' {
			s.execCommentDepth--
			s.pos += 2
			continue
		}
		break
	}
	return true
}

func (s *scanner) nextIdent() (string, bool) {
	if !s.skipSpaceAndComments() {
		return "", false
	}
	n := len(s.src)
	if s.pos >= n || !isIdentStart(s.src[s.pos]) {
		return "", false
	}
	start := s.pos
	s.pos++
	for s.pos < n && isIdentPart(s.src[s.pos]) {
		s.pos++
	}
	return s.src[start:s.pos], true
}

// peekNextNonSpaceByte returns the next non-whitespace byte without advancing s.pos.
// Returns 0 at EOF.
func (s *scanner) peekNextNonSpaceByte() byte {
	n := len(s.src)
	i := s.pos
	for i < n && isSpace(s.src[i]) {
		i++
	}
	if i >= n {
		return 0
	}
	return s.src[i]
}

// nextToken returns the next meaningful SQL token, skipping whitespace, comments,
// quoted string literals ('...', E'...', $$...$$), and quoted identifiers ("...", `...`).
func (s *scanner) nextToken() token {
	n := len(s.src)
	if !s.skipSpaceAndComments() {
		return token{kind: tokInvalid}
	}
	if s.pos >= n {
		if s.execCommentDepth > 0 {
			return token{kind: tokInvalid}
		}
		return token{kind: tokEOF}
	}

	c := s.src[s.pos]
	switch {
	case isIdentStart(c):
		// Handle PostgreSQL escape string literals E'...' / e'...'.
		if (c == 'E' || c == 'e') && s.pos+1 < n && s.src[s.pos+1] == '\'' {
			s.pos++ // skip 'E'/'e'
			if !s.skipSingleQuoted(true) {
				return token{kind: tokInvalid}
			}
			return token{kind: tokOther}
		}
		start := s.pos
		s.pos++
		for s.pos < n && isIdentPart(s.src[s.pos]) {
			s.pos++
		}
		return token{kind: tokIdent, text: s.src[start:s.pos]}

	case c == '\'':
		if !s.skipSingleQuoted(s.backslashQuotes) {
			return token{kind: tokInvalid}
		}
		return token{kind: tokOther}

	case c == '"' || c == '`':
		start := s.pos
		if !s.skipQuotedIdent(c) {
			return token{kind: tokInvalid}
		}
		return token{kind: tokQuotedIdent, text: s.src[start+1 : s.pos-1]}

	case c == '$':
		if s.trySkipDollarQuote() {
			return token{kind: tokOther}
		}
		s.pos++
		for s.pos < n && isIdentPart(s.src[s.pos]) {
			s.pos++
		}
		return token{kind: tokOther}

	case c == '(':
		s.pos++
		return token{kind: tokLParen}

	case c == ')':
		s.pos++
		return token{kind: tokRParen}

	case c == ';':
		s.pos++
		return token{kind: tokSemicolon}

	case c == '.':
		s.pos++
		return token{kind: tokDot}

	default:
		s.pos++
		return token{kind: tokOther}
	}
}

func (s *scanner) skipSingleQuoted(allowBackslash bool) bool {
	n := len(s.src)
	s.pos++ // skip opening '\''
	if allowBackslash {
		for s.pos < n {
			c := s.src[s.pos]
			if c == '\\' && s.pos+1 < n {
				s.pos += 2
				continue
			}
			if c == '\'' {
				s.pos++
				if s.pos < n && s.src[s.pos] == '\'' {
					s.pos++
					continue
				}
				return true
			}
			s.pos++
		}
		return false
	}

	// Standard ANSI SQL / PostgreSQL single-quoted string: only '' escapes '.
	// Track whether an odd run of backslashes immediately precedes the closing ',
	// which MySQL interprets as an escaped quote (flagging cross-dialect ambiguity).
	backslashRun := 0
	for s.pos < n {
		c := s.src[s.pos]
		if c == '\\' {
			backslashRun++
			s.pos++
			continue
		}
		if c == '\'' {
			if backslashRun&1 == 1 {
				s.sawAmbiguousBack = true
			}
			s.pos++
			if s.pos < n && s.src[s.pos] == '\'' {
				backslashRun = 0
				s.pos++
				continue
			}
			return true
		}
		backslashRun = 0
		s.pos++
	}
	return false
}

func (s *scanner) skipQuotedIdent(quote byte) bool {
	n := len(s.src)
	s.pos++
	if quote == '"' && s.backslashQuotes {
		// MySQL (without ANSI_QUOTES) treats "..." as a string literal with \" escapes.
		for s.pos < n {
			c := s.src[s.pos]
			if c == '\\' && s.pos+1 < n {
				s.pos += 2
				continue
			}
			if c == '"' {
				s.pos++
				if s.pos < n && s.src[s.pos] == '"' {
					s.pos++
					continue
				}
				return true
			}
			s.pos++
		}
		return false
	}

	backslashRun := 0
	for s.pos < n {
		c := s.src[s.pos]
		if quote == '"' && c == '\\' {
			backslashRun++
			s.pos++
			continue
		}
		if c == quote {
			if quote == '"' && backslashRun&1 == 1 {
				s.sawAmbiguousBack = true
			}
			s.pos++
			if s.pos < n && s.src[s.pos] == quote {
				backslashRun = 0
				s.pos++
				continue
			}
			return true
		}
		backslashRun = 0
		s.pos++
	}
	return false
}

// trySkipDollarQuote skips PostgreSQL dollar-quoted strings ($$...$$ or $tag$...$tag$).
// Dollar-quote tags cannot start with a digit and cannot contain '$'.
func (s *scanner) trySkipDollarQuote() bool {
	n := len(s.src)
	if s.pos+1 >= n {
		return false
	}
	endTag := s.pos + 1
	if s.src[endTag] != '$' {
		if !isIdentStart(s.src[endTag]) {
			return false
		}
		endTag++
		for endTag < n && isDollarTagPart(s.src[endTag]) {
			endTag++
		}
		if endTag >= n || s.src[endTag] != '$' {
			return false
		}
	}
	tag := s.src[s.pos : endTag+1]
	tagLen := len(tag)
	for i := endTag + 1; i+tagLen <= n; i++ {
		if s.src[i] == '$' && s.src[i:i+tagLen] == tag {
			s.pos = i + tagLen
			return true
		}
	}
	s.pos = n
	return true
}

func equalFoldASCII(a, b string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range len(a) {
		ca, cb := a[i], b[i]
		if ca == cb {
			continue
		}
		if ca >= 'a' && ca <= 'z' {
			ca -= 'a' - 'A'
		}
		if cb >= 'a' && cb <= 'z' {
			cb -= 'a' - 'A'
		}
		if ca != cb {
			return false
		}
	}
	return true
}

func isSpace(c byte) bool {
	return c == ' ' || c == '\t' || c == '\n' || c == '\r'
}

func isIdentStart(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_'
}

func isDollarTagPart(c byte) bool {
	return isIdentStart(c) || (c >= '0' && c <= '9')
}

func isIdentPart(c byte) bool {
	return isIdentStart(c) || (c >= '0' && c <= '9') || c == '$'
}
