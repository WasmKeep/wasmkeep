package shard

import (
	"encoding/hex"
	"errors"
	"reflect"
	"strconv"
	"strings"
	"testing"
)

func bytesOf(t *testing.T, s string) []byte {
	t.Helper()
	if s == "-" {
		return []byte{}
	}
	b, err := hex.DecodeString(s)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func textsOf(s string) []string {
	if s == "-" {
		return nil
	}
	return strings.Split(s, ";")
}

// The calls and the answer, byte for byte (operator-vectors.txt).
func TestOperatorVectors(t *testing.T) {
	seen := 0
	for _, line := range vectors(t, "operator") {
		p := strings.Split(line, "|")
		last := p[len(p)-1]
		seen++
		if p[0] == "answer" {
			want := Answer{Clean: p[1] == "clean", Advice: textsOf(p[3]), Newer: textsOf(p[4]), Accept: bytesOf(t, p[5]), Again: bytesOf(t, p[6]), Waits: strings.Join(textsOf(p[7]), "")}
			for _, l := range textsOf(p[2]) {
				text, blocks := strings.CutPrefix(l, "!")
				want.Lines = append(want.Lines, Finding{Text: text, Blocks: blocks})
			}
			body := bytesOf(t, last)
			got, err := DecodeAnswer(body)
			if err != nil || !reflect.DeepEqual(got, want) {
				t.Errorf("%s: %+v, %v", line, got, err)
			}
			if _, err := DecodeAnswer(body[:len(body)/2]); err == nil {
				t.Errorf("%s: half of it is read", line)
			}
			continue
		}
		f := strings.Split(p[1], ",")
		n := func(i int) uint64 {
			v, err := strconv.ParseUint(f[i], 10, 64)
			if err != nil {
				t.Fatal(err)
			}
			return v
		}
		names := NewNames(f[0], f[1])
		names.DirectoryClass = f[2]
		var got []byte
		switch p[0] {
		case "missing":
			got, last = []byte(noOperator(names)), hex.EncodeToString([]byte(last))
		case "about":
			got = ask(names).Finish()
		case "check":
			if f[3] == "-" {
				got = encodeCheck(names, nil)
			} else {
				h := n(3)
				got = encodeCheck(names, &h)
			}
		case "repair":
			got = encodeRepair(names, n(3), bytesOf(t, f[4]), bytesOf(t, f[5]))
		case "clear-aside":
			how := Clear{}
			if d := strings.Split(f[6], " "); d[0] == "drop" {
				rows, _ := strconv.ParseUint(d[1], 10, 64)
				how = Clear{Drop: true, Rows: rows, Of: d[2]}
			}
			got = encodeClear(names, n(3), n(4), n(5), how)
		default:
			t.Fatalf("%s: not known", line)
		}
		if hex.EncodeToString(got) != last {
			t.Errorf("%s: %x", line, got)
		}
	}
	if seen != 14 {
		t.Errorf("%d lines", seen)
	}
}

// ADR 0058: a keeper that was put back says so, until the operator has repaired its
// map.
func TestAKeeperPutBackSaysSo(t *testing.T) {
	seen := 0
	for _, line := range vectors(t, "wire-019") {
		p := strings.Split(line, "|")
		if p[0] != "keeper-status-0.19" {
			continue
		}
		seen++
		s, err := DecodeKeeperStatus(bytesOf(t, p[1]))
		if err != nil || s.Unconfirmed != strings.HasPrefix(p[2], "unconfirmed=1") {
			t.Errorf("%s: %v, %v", line, s.Unconfirmed, err)
		}
	}
	if seen < 2 {
		t.Errorf("%d lines", seen)
	}
}

// What a failed call to the operator says.
func TestOperatorErrors(t *testing.T) {
	for _, c := range []struct {
		status uint16
		body   string
		err    error
		kind   Kind
		text   string
	}{
		{0, "", errors.New("invalid address operator/users: no class operator"), Refused, "deploy map-operator.wasm"},
		{0, "", errors.New("call to operator/users timed out"), Call, "timed out"},
		{503, "the map moves\n", nil, NotBuilt, "the map moves"},
		{409, "refused: not held\n", nil, Refused, "not held"},
	} {
		o := NewOperator("kv", "users", func(address, method, path string, _ [][2]string, _ []byte) (uint16, []byte, error) {
			if address != "operator/users" || method != "POST" || path != "/wasmkeep-map-operator/v1/repair" {
				t.Errorf("%s %s %s", method, address, path)
			}
			return c.status, []byte(c.body), c.err
		})
		_, err := o.Repair(1, nil, nil)
		var e *Error
		if !errors.As(err, &e) || e.Kind != c.kind || !strings.Contains(err.Error(), c.text) {
			t.Errorf("%+v: %v", c, err)
		}
	}
}
