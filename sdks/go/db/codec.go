package db

// The JSON of the protocol, byte for byte the Rust SDK's (db.rs). Written and
// read here rather than with encoding/json, which replaces what is not Unicode
// where the protocol refuses it, and brings reflection into every component.

import (
	"encoding/hex"
	"math"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/wasmkeep/wasmkeep/sdks/go/internal/sqlvalue"
	"github.com/wasmkeep/wasmkeep/sdks/go/internal/wire"
)

// appendString is s as JSON.stringify writes it.
func appendString(out []byte, s string) []byte {
	out = append(out, '"')
	for i := 0; i < len(s); i++ {
		switch c := s[i]; {
		case c == '"' || c == '\\':
			out = append(out, '\\', c)
		case c == '\b':
			out = append(out, `\b`...)
		case c == '\f':
			out = append(out, `\f`...)
		case c == '\n':
			out = append(out, `\n`...)
		case c == '\r':
			out = append(out, `\r`...)
		case c == '\t':
			out = append(out, `\t`...)
		case c < 0x20:
			out = append(append(out, `\u00`...), wire.Hex([]byte{c})...)
		default:
			out = append(out, c)
		}
	}
	return append(out, '"')
}

// appendReal is v as JavaScript's String writes it, and -0 as `-0`.
func appendReal(out []byte, v float64) []byte {
	switch {
	case math.IsNaN(v):
		return append(out, "NaN"...)
	case math.IsInf(v, 1):
		return append(out, "Infinity"...)
	case math.IsInf(v, -1):
		return append(out, "-Infinity"...)
	}
	if math.Signbit(v) {
		out = append(out, '-')
		v = -v
	}
	if v == 0 {
		return append(out, '0')
	}
	// The shortest digits that read back, as JavaScript has them; only where
	// it puts the point and the exponent is another.
	mantissa, exponent, _ := strings.Cut(strconv.FormatFloat(v, 'e', -1, 64), "e")
	digits := strings.Replace(mantissa, ".", "", 1)
	e, _ := strconv.Atoi(exponent)
	switch point := e + 1; {
	case len(digits) <= point && point <= 21:
		out = append(append(out, digits...), strings.Repeat("0", point-len(digits))...)
	case 0 < point && point <= 21:
		out = append(append(append(out, digits[:point]...), '.'), digits[point:]...)
	case -6 < point && point <= 0:
		out = append(append(append(out, "0."...), strings.Repeat("0", -point)...), digits...)
	default:
		out = append(append(out, mantissa...), 'e')
		if e > 0 {
			out = append(out, '+')
		}
		out = strconv.AppendInt(out, int64(e), 10)
	}
	return out
}

// appendParam is a parameter as the wire has it; false for a type SQLite
// cannot take.
func appendParam(out []byte, p any) ([]byte, bool) {
	v, ok := sqlvalue.Param(p)
	switch v := v.(type) {
	case int64:
		out = append(strconv.AppendInt(append(out, `{"integer":"`...), v, 10), `"}`...)
	case float64:
		out = append(appendReal(append(out, `{"real":"`...), v), `"}`...)
	case string:
		out = appendString(out, v)
	case []byte:
		out = append(hex.AppendEncode(append(out, `{"blob":"`...), v), `"}`...)
	default:
		out = append(out, "null"...)
	}
	return out, ok
}

func encodeRequest(statements []Statement) ([]byte, error) {
	out := []byte(`{"statements":[`)
	for i, s := range statements {
		if i > 0 {
			out = append(out, ',')
		}
		out = append(appendString(append(out, `{"sql":`...), s.SQL), `,"params":[`...)
		for j, p := range s.Params {
			if j > 0 {
				out = append(out, ',')
			}
			var ok bool
			if out, ok = appendParam(out, p); !ok {
				return nil, badParam(i, j)
			}
		}
		out = strconv.AppendBool(append(out, `],"rows":`...), s.Rows)
		out = append(out, '}')
	}
	return append(out, `]}`...), nil
}

// maxDepth is how deep arrays and objects may nest: the protocol needs four.
const maxDepth = 16

type object map[string]any

// parser reads JSON into nil, bool, float64, string, []any and object (the
// last of a repeated key counts). What is not JSON, or not Unicode, sets bad.
type parser struct {
	s   string
	at  int
	bad bool
}

// parse is the whole of body; false if it is not JSON.
func parse(body []byte) (any, bool) {
	if !utf8.Valid(body) {
		return nil, false
	}
	p := parser{s: string(body)}
	v := p.value(0)
	p.space()
	return v, !p.bad && p.at == len(p.s)
}

func (p *parser) fail() any {
	p.bad = true
	return nil
}

func (p *parser) space() {
	for p.at < len(p.s) && strings.IndexByte(" \t\n\r", p.s[p.at]) >= 0 {
		p.at++
	}
}

func (p *parser) eat(word string) bool {
	if !strings.HasPrefix(p.s[p.at:], word) {
		return false
	}
	p.at += len(word)
	return true
}

func (p *parser) value(depth int) any {
	p.space()
	if p.at == len(p.s) || depth > maxDepth {
		return p.fail()
	}
	switch c := p.s[p.at]; {
	case p.eat("null"):
		return nil
	case p.eat("true"):
		return true
	case p.eat("false"):
		return false
	case c == '"':
		return p.text()
	case c == '-' || '0' <= c && c <= '9':
		return p.number()
	case p.eat("["):
		items := []any{}
		for p.more(']', len(items) == 0) {
			items = append(items, p.value(depth+1))
		}
		return items
	case p.eat("{"):
		members := object{}
		for first := true; p.more('}', first); first = false {
			p.space()
			key := p.text()
			p.space()
			if !p.eat(":") {
				return p.fail()
			}
			members[key] = p.value(depth + 1)
		}
		return members
	}
	return p.fail()
}

// more reports whether another item follows, past the comma before it; the
// closing bracket is read when none does.
func (p *parser) more(end byte, first bool) bool {
	p.space()
	switch {
	case p.bad:
	case p.eat(string(end)):
	case first || p.eat(","):
		return true
	default:
		p.bad = true
	}
	return false
}

func (p *parser) number() any {
	start := p.at
	for p.at < len(p.s) && strings.IndexByte("0123456789+-.eE", p.s[p.at]) >= 0 {
		p.at++
	}
	s := p.s[start:p.at]
	whole := strings.TrimPrefix(s, "-")
	if n := digits(whole); n == 0 || n > 1 && whole[0] == '0' || strings.HasPrefix(whole[n:], ".") && digits(whole[n+1:]) == 0 {
		return p.fail()
	}
	v, ok := parseReal(s)
	if !ok {
		return p.fail()
	}
	return v
}

// digits is how many s starts with.
func digits(s string) int {
	n := 0
	for n < len(s) && '0' <= s[n] && s[n] <= '9' {
		n++
	}
	return n
}

func (p *parser) text() string {
	if !p.eat(`"`) {
		p.bad = true
		return ""
	}
	start := p.at
	var out []byte // set once an escape was read
	for p.at < len(p.s) {
		c := p.s[p.at]
		p.at++
		switch {
		case c == '"':
			if out == nil {
				return p.s[start : p.at-1]
			}
			return string(out)
		case c < 0x20:
			p.bad = true
			return ""
		case c == '\\':
			if out == nil {
				out = append([]byte{}, p.s[start:p.at-1]...)
			}
			r := p.escape()
			if r < 0 {
				p.bad = true
				return ""
			}
			out = utf8.AppendRune(out, r)
		case out != nil:
			out = append(out, c)
		}
	}
	p.bad = true
	return ""
}

// escape is the character of an escape, past its backslash; negative if it is
// not one, or is half of a surrogate pair.
func (p *parser) escape() rune {
	if p.at == len(p.s) {
		return -1
	}
	c := p.s[p.at]
	p.at++
	if i := strings.IndexByte(`"\/bfnrt`, c); i >= 0 {
		return rune("\"\\/\b\f\n\r\t"[i])
	}
	if c != 'u' {
		return -1
	}
	r := p.hex4()
	if 0xd800 <= r && r < 0xdc00 {
		if !p.eat(`\u`) {
			return -1
		}
		low := p.hex4()
		if low < 0xdc00 || low > 0xdfff {
			return -1
		}
		return 0x10000 + (r-0xd800)<<10 + (low - 0xdc00)
	}
	if 0xdc00 <= r && r <= 0xdfff {
		return -1
	}
	return r
}

func (p *parser) hex4() rune {
	b, err := hex.DecodeString(p.s[p.at:min(p.at+4, len(p.s))])
	if err != nil || len(b) != 2 {
		return -1
	}
	p.at += 4
	return rune(b[0])<<8 | rune(b[1])
}

// only is j as an object with no other keys than these.
func only(j any, keys ...string) (object, bool) {
	o, ok := j.(object)
	for k := range o {
		known := false
		for _, name := range keys {
			known = known || k == name
		}
		ok = ok && known
	}
	return o, ok
}

// count is a whole number from 0 to 2^53 - 1.
func count(j any) (uint64, bool) {
	n, ok := j.(float64)
	if !ok || n != math.Trunc(n) || n < 0 || n > 1<<53-1 {
		return 0, false
	}
	return uint64(n), true
}

// parseReal is a decimal number of the wire: digits with a point anywhere,
// and an exponent. ParseFloat alone would take 0x1p-2, 1_0, inf and +1 too.
func parseReal(s string) (float64, bool) {
	rest := strings.TrimPrefix(s, "-")
	whole := digits(rest)
	rest = rest[whole:]
	fraction := 0
	if after, ok := strings.CutPrefix(rest, "."); ok {
		fraction = digits(after)
		rest = after[fraction:]
	}
	if whole+fraction == 0 {
		return 0, false
	}
	if rest != "" {
		if rest[0] != 'e' && rest[0] != 'E' {
			return 0, false
		}
		rest = rest[1:]
		if rest != "" && (rest[0] == '+' || rest[0] == '-') {
			rest = rest[1:]
		}
		if rest == "" || digits(rest) != len(rest) {
			return 0, false
		}
	}
	// Past the range it is an infinity, with an error, as in JavaScript.
	v, _ := strconv.ParseFloat(s, 64)
	return v, true
}

func decodeValue(j any) (any, bool) {
	if j == nil {
		return nil, true
	}
	if s, ok := j.(string); ok {
		return s, true
	}
	o, _ := j.(object)
	if len(o) != 1 {
		return nil, false
	}
	for tag, v := range o {
		s, ok := v.(string)
		if !ok {
			return nil, false
		}
		switch tag {
		case "integer":
			n, err := strconv.ParseInt(s, 10, 64)
			return n, err == nil && strconv.FormatInt(n, 10) == s
		case "real":
			switch s {
			case "NaN":
				return math.NaN(), true
			case "Infinity":
				return math.Inf(1), true
			case "-Infinity":
				return math.Inf(-1), true
			}
			return parseReal(s)
		case "blob":
			b, err := hex.DecodeString(s)
			return b, err == nil
		}
	}
	return nil, false
}

func decodeOutcome(j any, rows bool) (Outcome, bool) {
	if !rows {
		o, ok := only(j, "changes")
		n, whole := count(o["changes"])
		return Outcome{Changed: n}, ok && whole
	}
	o, ok := only(j, "columns", "rows")
	columns, isColumns := o["columns"].([]any)
	list, isRows := o["rows"].([]any)
	if !ok || !isColumns || !isRows {
		return Outcome{}, false
	}
	out := &Rows{Columns: make([]string, len(columns)), Values: make([][]any, len(list))}
	for i, c := range columns {
		if out.Columns[i], ok = c.(string); !ok {
			return Outcome{}, false
		}
	}
	for i, r := range list {
		row, ok := r.([]any)
		if !ok || len(row) != len(columns) {
			return Outcome{}, false
		}
		for k, v := range row {
			if row[k], ok = decodeValue(v); !ok {
				return Outcome{}, false
			}
		}
		out.Values[i] = row
	}
	return Outcome{Rows: out}, true
}

func isSQLKind(s string) bool {
	switch s {
	case "syntax", "constraint", "bind", "multiple-statements", "quota-exceeded", "not-allowed", "internal":
		return true
	}
	return false
}

// decodeError is an error of the protocol; false if the answer is not one.
func decodeError(status uint16, body []byte) (*Error, bool) {
	j, valid := parse(body)
	o, ok := only(j, "error", "kind", "statement", "message")
	code, isCode := o["error"].(string)
	message, isMessage := o["message"].(string)
	if !valid || !ok || !isCode || !isMessage {
		return nil, false
	}
	statement := -1
	if s, has := o["statement"]; has {
		n, whole := count(s)
		if !whole || n > math.MaxInt32 {
			return nil, false
		}
		statement = int(n)
	}
	e := &Error{Detail: message, Statement: -1}
	switch code {
	case "sql":
		kind, _ := o["kind"].(string)
		e.Kind, e.SQLKind, e.Statement = SQL, kind, statement
		return e, isSQLKind(kind)
	case "not-allowed":
		e.Kind, e.Statement = NotAllowed, statement
		return e, statement >= 0
	case "too-large":
		e.Kind = TooLarge
	case "unknown-outcome":
		e.Kind = Call
	default:
		e.Kind, e.Status = Refused, status
	}
	return e, true
}

// decodeReply is what a database's answer to statements says.
func decodeReply(status uint16, body []byte, statements []Statement) ([]Outcome, error) {
	if status != 200 {
		if e, ok := decodeError(status, body); ok {
			return nil, e
		}
		return nil, &Error{Kind: Refused, Detail: wire.Lossy(body), Statement: -1, Status: status}
	}
	j, valid := parse(body)
	o, ok := only(j, "results")
	results, isResults := o["results"].([]any)
	if !valid || !ok || !isResults || len(results) != len(statements) {
		return nil, badReply()
	}
	out := make([]Outcome, len(results))
	for i, r := range results {
		if out[i], ok = decodeOutcome(r, statements[i].Rows); !ok {
			return nil, badReply()
		}
	}
	return out, nil
}
