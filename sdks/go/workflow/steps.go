package workflow

import (
	"bytes"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/wasmkeep/wasmkeep/sdks/go/internal/wire"
	wk "github.com/wasmkeep/wasmkeep/sdks/go/wasmkeep"
)

// Step describes one call. Forward Key to providers on every attempt.
type Step struct {
	Definition string
	Position   uint64
	Name, Key  string
	Input      []byte
	Signal     Signal
	Payload    []byte
}

type Signal uint64

const (
	None Signal = iota
	Event
	Timeout
)

// Target is the next step and its input.
type Target struct {
	Name  string
	Input []byte
}

// Move is a decision. Return nil for an unknown definition or step.
type Move struct {
	tag    string
	result []byte
	target *Target
	event  string
	ms     uint64
	reason string
}

func Next(result []byte, to Target) *Move { return &Move{tag: "next", result: result, target: &to} }
func Sleep(result []byte, to Target, delayMs uint64) *Move {
	return &Move{tag: "sleep", result: result, target: &to, ms: delayMs}
}
func Wait(result []byte, to Target, event string, timeoutMs uint64) *Move {
	return &Move{tag: "wait", result: result, target: &to, event: event, ms: timeoutMs}
}
func Done(output []byte) *Move { return &Move{tag: "done", result: output} }
func Retry(reason string, exhausted *Target) *Move {
	return &Move{tag: "retry", reason: reason, target: exhausted}
}
func Fail(reason string) *Move { return &Move{tag: "fail", reason: reason} }

func runID(id string) bool {
	if len(id) != 32 {
		return false
	}
	for _, c := range id {
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return false
		}
	}
	return true
}

func stepName(s []byte) bool {
	return len(s) > 0 && len(s) <= 128 && utf8.Valid(s) && !bytes.ContainsAny(s, "\n\x00")
}

func decodeStep(body []byte) *Step {
	r := wire.NewReader(body)
	def, _ := r.Bytes()
	pos, ok := r.U64()
	name, _ := r.Bytes()
	key, _ := r.Bytes()
	input, got := r.Bytes()
	signal, end := r.U64()
	if !ok || !got || !end || !stepName(def) || pos >= 1024 || !stepName(name) || len(input) > 65536 || signal > 2 {
		return nil
	}
	id, n, _ := strings.Cut(string(key), "-")
	if !runID(id) || n != strconv.FormatUint(pos, 10) {
		return nil
	}
	var payload []byte
	if signal == 1 {
		payload, ok = r.Bytes()
		if !ok || len(payload) > 4096 {
			return nil
		}
	}
	if !r.IsEmpty() {
		return nil
	}
	return &Step{string(def), pos, string(name), string(key), input, Signal(signal), payload}
}

func (m *Move) encode() []byte {
	w := new(wire.Writer).Bytes([]byte(m.tag))
	switch m.tag {
	case "fail", "retry":
		w.Bytes([]byte(m.reason))
		if m.tag == "retry" {
			if m.target == nil {
				w.U64(0)
			} else {
				w.U64(1)
			}
		}
	default:
		w.Bytes(m.result)
	}
	if m.target != nil {
		w.Bytes([]byte(m.target.Name)).Bytes(m.target.Input)
	}
	if m.tag == "wait" {
		w.Bytes([]byte(m.event))
	}
	if m.tag == "sleep" || m.tag == "wait" {
		w.U64(m.ms)
	}
	return w.Finish()
}

func validMove(body []byte, saved bool) bool {
	r := wire.NewReader(body)
	name := func() bool { b, _ := r.Bytes(); return stepName(b) }
	data := func() bool { b, ok := r.Bytes(); return ok && len(b) <= 65536 }
	tag, _ := r.Bytes()
	switch string(tag) {
	case "retry", "fail":
		b, _ := r.Bytes()
		if len(b) == 0 || len(b) > 1024 || !utf8.Valid(b) {
			return false
		}
		if string(tag) == "retry" {
			flag, ok := r.U64()
			if saved || !ok || flag > 1 || flag == 1 && (!name() || !data()) {
				return false
			}
		}
	case "done", "next", "sleep", "wait":
		if !data() || string(tag) != "done" && (!name() || !data()) {
			return false
		}
		if string(tag) == "wait" && !name() {
			return false
		}
		if string(tag) == "sleep" || string(tag) == "wait" {
			ms, ok := r.U64()
			if !ok || ms > 31536000000 {
				return false
			}
		}
	default:
		return false
	}
	return r.IsEmpty()
}

// InitHandler prepares a dedicated handler actor.
func InitHandler() error {
	rows, err := wk.Query("SELECT name FROM sqlite_master WHERE type='table' AND name IN ('wasmkeep_wf','wasmkeep_steps')")
	if err != nil {
		return err
	}
	if rows.Len() != 0 {
		return errors.New("found a replay workflow or a different workflow role. Use a dedicated class")
	}
	if _, err = wk.Exec("CREATE TABLE IF NOT EXISTS wasmkeep_schema (pattern TEXT PRIMARY KEY, version INTEGER NOT NULL)"); err != nil {
		return err
	}
	if _, err = wk.Exec("INSERT OR IGNORE INTO wasmkeep_schema VALUES ('workflow.handler',1)"); err != nil {
		return err
	}
	rows, err = wk.Query("SELECT version FROM wasmkeep_schema WHERE pattern='workflow.handler' AND version IS NOT 1")
	if err != nil {
		return err
	}
	if rows.Len() != 0 {
		return errors.New("unknown workflow.handler schema")
	}
	if _, err = wk.Exec("CREATE TABLE IF NOT EXISTS wasmkeep_step_reply (key TEXT PRIMARY KEY, form INTEGER NOT NULL, request BLOB NOT NULL, reply BLOB NOT NULL)"); err != nil {
		return err
	}
	n, err := wk.QueryInt("SELECT count(*) FROM pragma_table_info('wasmkeep_step_reply') WHERE (name,upper(type)) IN (('key','TEXT'),('form','INTEGER'),('request','BLOB'),('reply','BLOB'))")
	if err != nil {
		return err
	}
	if n != 4 {
		return errors.New("invalid workflow.handler schema")
	}
	return nil
}

func invoke(work func(Step) *Move, s Step) (m *Move) {
	returned := false
	defer func() {
		if !returned {
			e := recover()
			msg := ""
			if e != nil {
				msg = strings.ToValidUTF8(fmt.Sprint(e), "\uFFFD")
			}
			if len(msg) > 1024 {
				msg = msg[:1024]
				for !utf8.ValidString(msg) {
					msg = msg[:len(msg)-1]
				}
			}
			if msg == "" {
				msg = "handler failed"
			}
			m = Retry(msg, nil)
		}
	}()
	m = work(s)
	returned = true
	return m
}

func failure(err error) wk.Response { return wk.Text(500, err.Error()) }
func success(b []byte) wk.Response  { return wk.Bytes(200, "application/octet-stream", b) }

func forget(body []byte) wk.Response {
	if !runID(string(body)) {
		return wk.Text(400, "invalid run id")
	}
	rows, err := wk.Query("SELECT form FROM wasmkeep_step_reply WHERE form != 1 LIMIT 1")
	if err != nil {
		return failure(err)
	}
	if rows.Len() > 0 {
		return wk.Text(500, "unknown workflow row form")
	}
	rows, err = wk.Query("SELECT 1 FROM wasmkeep_step_reply WHERE substr(key,1,32) != ? LIMIT 1", string(body))
	if err != nil {
		return failure(err)
	}
	if rows.Len() == 0 {
		if err := wk.DeleteSelfDurable(); err != nil {
			return failure(err)
		}
	}
	return success(nil)
}

// Handle commits plain SQL writes with the reply. A retry rolls them back.
func Handle(engine string, req *wk.Request, work func(Step) *Move) (response wk.Response) {
	origin, addr := req.Caller()
	if origin != wk.FromActor || addr.Class != engine || addr.Name != wk.SelfAddress().Name {
		return wk.Text(403, "step caller refused")
	}
	const del = "/wasmkeep-steps/v1/delete"
	if req.Method != "POST" || req.Path != "/wasmkeep-steps/v1/run" && req.Path != del {
		return wk.Text(404, "unknown step route")
	}
	body, err := req.ReadBodyUpTo(133120)
	if err == wk.ErrBodyTooLarge {
		return wk.Text(413, "body exceeds 133120 bytes")
	}
	if err != nil {
		return wk.Text(400, "incomplete body")
	}
	if req.Path == del {
		return forget(body)
	}
	s := decodeStep(body)
	if s == nil {
		return wk.Text(400, "invalid step")
	}
	rows, err := wk.Query("SELECT form, request, reply FROM wasmkeep_step_reply WHERE key=?", s.Key)
	if err != nil {
		return failure(err)
	}
	if rows.Len() != 0 {
		if rows.Get(0, 0) != int64(1) {
			return wk.Text(500, "unknown workflow row form")
		}
		request, _ := rows.Get(0, 1).([]byte)
		if !bytes.Equal(request, body) {
			return wk.Text(409, "same key with different work")
		}
		reply, _ := rows.Get(0, 2).([]byte)
		if !validMove(reply, true) {
			return wk.Text(500, "invalid saved step reply")
		}
		return success(reply)
	}
	if _, err = wk.Exec("BEGIN"); err != nil {
		return failure(err)
	}
	committed := false
	defer func() {
		if !committed {
			if _, err := wk.Exec("ROLLBACK"); err != nil && response.Status != 500 {
				response = failure(err)
			}
		}
	}()
	m := invoke(work, *s)
	if m == nil {
		return wk.Text(404, "no handler for this definition and step")
	}
	reply := m.encode()
	if !validMove(reply, false) {
		return wk.Text(422, "invalid or oversized step reply")
	}
	if m.tag != "retry" {
		if _, err = wk.Exec("INSERT INTO wasmkeep_step_reply (key,form,request,reply) VALUES (?,1,?,?)", s.Key, body, reply); err != nil {
			return failure(err)
		}
		if _, err = wk.ExecDurable("COMMIT"); err != nil {
			return failure(err)
		}
		committed = true
	}
	return success(reply)
}
