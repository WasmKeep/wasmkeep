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

const (
	stepHeader = "x-wasmkeep-steps"
	frameLimit = 133120
	nameLimit  = 128
	keyLimit   = 128
	inputLimit = 65536
	eventLimit = 4096
)

var stepLimits = fmt.Sprintf("1;frame=%d;name=%d;key=%d;input=%d;event=%d", frameLimit, nameLimit, keyLimit, inputLimit, eventLimit)

func stepText(s []byte, limit int) bool {
	return len(s) > 0 && len(s) <= limit && utf8.Valid(s) && !bytes.ContainsAny(s, "\n\x00")
}

func stepName(s []byte) bool { return stepText(s, nameLimit) }

func decodeStep(body []byte) *Step {
	r := wire.NewReader(body)
	def, _ := r.Bytes()
	pos, ok := r.U64()
	name, _ := r.Bytes()
	key, _ := r.Bytes()
	input, got := r.Bytes()
	signal, end := r.U64()
	if !ok || !got || !end || !stepName(def) || !stepName(name) || len(input) > inputLimit || signal > 2 {
		return nil
	}
	dash := bytes.LastIndexByte(key, '-')
	if !stepText(key, keyLimit) || dash <= 0 || string(key[dash+1:]) != strconv.FormatUint(pos, 10) {
		return nil
	}
	var payload []byte
	if signal == 1 {
		payload, ok = r.Bytes()
		if !ok || len(payload) > eventLimit {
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

func checkForms() error {
	rows, err := wk.Query("SELECT 1 FROM wasmkeep_step_reply WHERE form IS NOT 1 LIMIT 1")
	if err != nil {
		return err
	}
	if rows.Len() > 0 {
		return errors.New("unknown workflow row form")
	}
	return nil
}

func forget(body []byte) wk.Response {
	if !stepText(body, keyLimit-2) {
		return wk.Text(400, "invalid run id")
	}
	if err := checkForms(); err != nil {
		return failure(err)
	}
	rows, err := wk.Query("SELECT 1 FROM wasmkeep_step_reply WHERE rtrim(key,'0123456789') IS NOT ? || '-' LIMIT 1", string(body))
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

func refuseStep(status uint16, why string) wk.Response {
	rows, err := wk.Query("SELECT 1 FROM wasmkeep_step_reply LIMIT 1")
	if err == nil && rows.Len() == 0 {
		wk.DeleteSelf()
	}
	return wk.Text(status, why)
}

// Handle commits plain SQL writes with the reply. A retry rolls them back.
func Handle(engine string, req *wk.Request, work func(Step) *Move) (response wk.Response) {
	defer func() { response = response.WithHeader(stepHeader, stepLimits) }()
	origin, addr := req.Caller()
	if origin != wk.FromActor || addr.Class != engine || addr.Name != wk.SelfAddress().Name {
		return refuseStep(403, "step caller refused")
	}
	const del = "/wasmkeep-steps/v1/delete"
	if req.Method != "POST" || req.Path != "/wasmkeep-steps/v1/run" && req.Path != del {
		return refuseStep(404, "unknown step route")
	}
	body, err := req.ReadBodyUpTo(frameLimit)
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
	if err := checkForms(); err != nil {
		return failure(err)
	}
	rows, err := wk.Query("SELECT request, reply FROM wasmkeep_step_reply WHERE key=?", s.Key)
	if err != nil {
		return failure(err)
	}
	if rows.Len() != 0 {
		request, _ := rows.Get(0, 0).([]byte)
		if !bytes.Equal(request, body) {
			return wk.Text(409, "same key with different work")
		}
		reply, _ := rows.Get(0, 1).([]byte)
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
