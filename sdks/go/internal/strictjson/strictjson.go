// Package strictjson reads the texts of a small JSON object that came from a
// stranger, and refuses what two readers could take differently: a key twice, half a
// surrogate pair, bytes that are not UTF-8, nesting past 16 and more than 64 members.
// The rules are those of the Rust SDK's reader (crates/wasmkeep-sdk/src/json.rs).
package strictjson

import (
	"strings"
	"unicode/utf16"
	"unicode/utf8"
)

const (
	maxDepth   = 16
	maxMembers = 64
)

// Texts is the members of the object text whose values are strings; ok is false if text
// is not one JSON object by the rules above.
func Texts(text []byte) (members map[string]string, ok bool) {
	if !utf8.Valid(text) {
		return nil, false
	}
	p := &parser{s: string(text)}
	p.space()
	if p.peek() != '{' {
		return nil, false
	}
	members = map[string]string{}
	p.object(0, members)
	p.space()
	return members, !p.bad && p.at == len(p.s)
}

type parser struct {
	s   string
	at  int
	bad bool
}

// peek is the next byte, or 0 at the end and after a fault.
func (p *parser) peek() byte {
	if p.bad || p.at >= len(p.s) {
		return 0
	}
	return p.s[p.at]
}

func (p *parser) space() {
	for strings.IndexByte(" \t\n\r", p.peek()) >= 0 && p.peek() != 0 {
		p.at++
	}
}

func (p *parser) eat(word string) {
	if p.bad || !strings.HasPrefix(p.s[p.at:], word) {
		p.bad = true
		return
	}
	p.at += len(word)
}

// value reads any value: its text, and whether it is one.
func (p *parser) value(depth int) (string, bool) {
	p.space()
	switch c := p.peek(); {
	case c == '"':
		return p.text(), true
	case c == '{':
		p.object(depth, nil)
	case c == '[':
		p.array(depth)
	case c == 't':
		p.eat("true")
	case c == 'f':
		p.eat("false")
	case c == 'n':
		p.eat("null")
	default:
		p.number()
	}
	return "", false
}

// next is whether there is one more, after an element of what `end` ends.
func (p *parser) next(end byte) bool {
	p.space()
	c := p.peek()
	if c != ',' && c != end {
		p.bad = true
		return false
	}
	p.at++
	return c == ','
}

func (p *parser) open(depth int, end byte) bool {
	if depth >= maxDepth {
		p.bad = true
		return false
	}
	p.at++
	p.space()
	if p.peek() == end {
		p.at++
		return false
	}
	return true
}

func (p *parser) array(depth int) {
	for more := p.open(depth, ']'); more && !p.bad; more = p.next(']') {
		p.value(depth + 1)
	}
}

func (p *parser) object(depth int, texts map[string]string) {
	seen := map[string]bool{}
	for more := p.open(depth, '}'); more && !p.bad; more = p.next('}') {
		p.space()
		key := p.text()
		p.space()
		p.eat(":")
		value, isText := p.value(depth + 1)
		if seen[key] || len(seen) == maxMembers {
			p.bad = true
		}
		seen[key] = true
		if texts != nil && isText {
			texts[key] = value
		}
	}
}

func (p *parser) digits() bool {
	from := p.at
	for c := p.peek(); c >= '0' && c <= '9'; c = p.peek() {
		p.at++
	}
	return p.at > from
}

func (p *parser) number() {
	if p.peek() == '-' {
		p.at++
	}
	if p.peek() == '0' {
		p.at++
	} else if !p.digits() {
		p.bad = true
	}
	if p.peek() == '.' {
		p.at++
		p.bad = !p.digits() || p.bad
	}
	if c := p.peek(); c == 'e' || c == 'E' {
		p.at++
		if c := p.peek(); c == '+' || c == '-' {
			p.at++
		}
		p.bad = !p.digits() || p.bad
	}
}

func (p *parser) hex() rune {
	if p.at+4 > len(p.s) {
		p.bad = true
		return 0
	}
	var v rune
	for _, c := range []byte(p.s[p.at : p.at+4]) {
		switch {
		case c >= '0' && c <= '9':
			v = v<<4 | rune(c-'0')
		case c|0x20 >= 'a' && c|0x20 <= 'f':
			v = v<<4 | rune(c|0x20-'a'+10)
		default:
			p.bad = true
		}
	}
	p.at += 4
	return v
}

func (p *parser) text() string {
	p.eat(`"`)
	var out strings.Builder
	for !p.bad {
		from := p.at
		for p.at < len(p.s) && p.s[p.at] != '"' && p.s[p.at] != '\\' && p.s[p.at] >= 0x20 {
			p.at++
		}
		out.WriteString(p.s[from:p.at])
		if p.peek() == '"' {
			p.at++
			return out.String()
		}
		// The end, a raw control character, or an escape.
		p.eat(`\`)
		c := p.peek()
		p.at++
		if i := strings.IndexByte(`"\/bfnrt`, c); c != 0 && i >= 0 {
			out.WriteByte("\"\\/\b\f\n\r\t"[i])
		} else if c == 'u' {
			r := p.hex()
			if utf16.IsSurrogate(r) {
				p.eat(`\u`)
				if r = utf16.DecodeRune(r, p.hex()); r == utf8.RuneError {
					p.bad = true
				}
			}
			out.WriteRune(r)
		} else {
			p.bad = true
		}
	}
	return ""
}
