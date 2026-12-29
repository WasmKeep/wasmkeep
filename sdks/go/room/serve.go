package room

// The front's half of a room in the browser: Serve. What it decides is pure (decide) and
// shared with every SDK (crates/wasmkeep-sdk/src/broadcast/serve-vectors.txt).

import (
	"errors"
	"os"
	"slices"
	"strconv"
	"strings"

	"github.com/wasmkeep/wasmkeep/sdks/go/call"
	"github.com/wasmkeep/wasmkeep/sdks/go/internal/strictjson"
	"github.com/wasmkeep/wasmkeep/sdks/go/wasmkeep"
)

// Access is what the app says of a request to a room: a Status, or the client's Name.
type Access struct {
	// Status is 401 for nobody signed in, 403 for one who is not in this room, as for a
	// room that the app does not have. The page's client then stops. 0: Name may read.
	Status uint16
	// Name is the user's, as [Client.Disconnect] takes it.
	Name string
	// Write is whether it publishes too.
	Write bool
}

// Rooms is how [Serve] serves the app's rooms to its pages.
type Rooms struct {
	// Path is where they are: `/rooms/` for `/rooms/<room>/join`, `history` and `publish`.
	Path string
	// Who says who asks, and what they may do in room. Answer 403 for a room that your
	// app does not have, as a room is made by the first who gets in. Read the session
	// here; the page's cookies come with every one of the three. An Access with neither a
	// name nor one of the two statuses is a fault of the app: it is logged, the page gets
	// 500, and the room is not asked.
	Who func(room string, req *wasmkeep.Request) Access
	// Origins are other sites whose pages may use the rooms (`https://app.example`), with
	// their user's cookies: their browsers are told so (CORS). Such a page then acts as
	// that user in every room that Who allows. Never `null`, which any page can be. The
	// front's own may always; without `Host` from your proxy, name it here.
	Origins []string
	// Message is what is published for a text that the page sent: put the author in here,
	// never trust one that the page writes. false refuses it (422). As it came, if nil.
	Message func(text, name, room string) (string, bool)
}

// Serve answers a page's request to a room: the join, the history and the publish of
// `@wasmkeep/sdk/browser`. The second result is false if the request is not for one: go
// on with yours.
//
//	answer, mine := room.Serve(req, room.Rooms{
//		Path: "/rooms/",
//		Who: func(name string, req *wasmkeep.Request) room.Access {
//			user := session(req) // yours
//			switch {
//			case user == "":
//				return room.Access{Status: 401}
//			case name != "lobby":
//				return room.Access{Status: 403}
//			}
//			return room.Access{Name: user, Write: true}
//		},
//		// The author is who you say, not who the page says.
//		Message: func(text, name, _ string) (string, bool) { return line(name, text), true },
//	})
//	if mine {
//		return answer
//	}
//
// The room `lobby` is `room/lobby`, with its map at `directory/bg:lobby`, as a release's
// `big-room.wasm` has them by default.
func Serve(req *wasmkeep.Request, rooms Rooms) (wasmkeep.Response, bool) {
	return serve(req, rooms, wasmkeep.Caller, wasmkeep.Actors)
}

// Disconnect closes every connection that name has to the room of [Serve]: see
// [Client.Disconnect], and let Who refuse them first.
func Disconnect(room, name string) (Disconnected, error) {
	return New("room/"+room, wasmkeep.Caller).Disconnect(name)
}

func serve(req *wasmkeep.Request, rooms Rooms, caller call.Caller, actors call.Actors) (wasmkeep.Response, bool) {
	header := func(name string) *string {
		if v, ok := req.LookupHeader(name); ok {
			return &v
		}
		return nil
	}
	origin := header("origin")
	d := decide(rooms.Path, rooms.Origins, facts{
		method: req.Method, target: req.Path, upgrade: req.Header("x-wasmkeep-upgrade"), origin: origin,
		host: req.Host(), https: req.Scheme() == "https", content: req.Header("content-type"),
	}, func(room string) Access { return rooms.Who(room, req) })
	var r wasmkeep.Response
	switch d.do {
	case doElse:
		return wasmkeep.Response{}, false
	case doStatus:
		if d.status == 500 {
			path, _, _ := strings.Cut(req.Path, "?")
			log(path + ": Who gave neither 401 or 403, nor a name")
		}
		r = answer(d.status, d.why)
	case doPreflight:
		r = answer(204, "").WithHeader("access-control-allow-methods", d.method).
			WithHeader("access-control-allow-headers", "content-type").WithHeader("access-control-max-age", "600")
	case doAsk:
		var err error
		if r, err = d.ask.run(req, rooms, New("room/"+d.ask.room, caller).WithActors(actors)); err != nil {
			log("room " + d.ask.room + ": " + err.Error())
			// A room that was not reached is asked again; one that refuses says the same
			// each time.
			var refused *Error
			if errors.As(err, &refused) && refused.Status == 400 && refused.Reason == "" {
				r = answer(400, "the room refuses this\n")
			} else {
				r = answer(503, "room unavailable, retry\n")
			}
		}
	}
	if len(rooms.Origins) > 0 {
		r = r.WithHeader("vary", "origin")
	}
	// Never `*`: the request came with the user's cookies.
	if d.shared {
		r = r.WithHeader("access-control-allow-origin", *origin).WithHeader("access-control-allow-credentials", "true").
			WithHeader("access-control-expose-headers", "retry-after")
	}
	return r, true
}

func log(line string) { os.Stderr.WriteString(line + "\n") }

func answer(status uint16, body string) wasmkeep.Response {
	return answerAs(status, "text/plain; charset=utf-8", []byte(body))
}

func answerAs(status uint16, contentType string, body []byte) wasmkeep.Response {
	r := wasmkeep.Bytes(status, contentType, body).WithHeader("cache-control", "no-store").
		WithHeader("x-content-type-options", "nosniff")
	if status == 503 {
		r = r.WithHeader("retry-after", "1")
	}
	return r
}

func (a *ask) run(req *wasmkeep.Request, rooms Rooms, client *Client) (wasmkeep.Response, error) {
	switch a.op {
	case "join":
		edge, err := client.Join("directory/bg:"+a.room, a.name, a.after)
		if err != nil {
			return wasmkeep.Response{}, err
		}
		return wasmkeep.HandOff(edge.Class, edge.Name, edge.Path), nil
	case "history":
		page, err := client.HistoryJSON(a.after, a.limit)
		return answerAs(200, "application/json", page), err
	}
	// Every byte of a text can be six in JSON.
	sent, err := req.ReadBodyUpTo(6*maxText + 1024)
	if errors.Is(err, wasmkeep.ErrBodyTooLarge) {
		return answer(413, ""), nil
	}
	if err != nil {
		return answer(400, "the body broke off\n"), nil
	}
	id, text, ok := message(sent)
	if !ok {
		return answer(400, "an id of 1 to 64 bytes and a body of 1 to 65536\n"), nil
	}
	if rooms.Message != nil {
		if text, ok = rooms.Message(text, a.name, a.room); !ok {
			return answer(422, ""), nil
		}
	}
	if len(text) > maxText {
		return answer(413, ""), nil
	}
	at, err := client.Publish(Publish{Body: text, ID: id})
	if err != nil {
		return wasmkeep.Response{}, err
	}
	if len(at) != 1 {
		return wasmkeep.Response{}, &Error{}
	}
	body := `{"e":` + strconv.FormatUint(at[0].E, 10) + `,"n":` + strconv.FormatUint(at[0].N, 10) + "}"
	return answerAs(200, "application/json", []byte(body)), nil
}

// The rows of a page at most, and the bytes of a text.
const (
	maxPage = 256
	maxText = 65536
)

// message is the id and the text of a publish.
func message(sent []byte) (id, text string, ok bool) {
	m, ok := strictjson.Texts(sent)
	id, text = m["id"], m["body"]
	return id, text, ok && id != "" && len(id) <= 64 && text != "" && len(text) <= maxText
}

// facts is what the handler looks at in a request.
type facts struct {
	method string
	target string // path and query
	// upgrade is what the host says that it opens (`x-wasmkeep-upgrade`).
	upgrade string
	origin  *string
	host    string
	https   bool // the front's own scheme, as the proxy says
	content string
}

type doing uint8

const (
	doElse      doing = iota // not for a room
	doStatus                 // answered with status and why
	doPreflight              // the browser's question before the page's request, of method
	doAsk                    // the room is asked
)

type ask struct {
	room, op, name string
	after          *Position
	limit          int
}

type decision struct {
	do     doing
	status uint16
	why    string
	method string
	ask    ask
	// shared: a page of another, allowed site reads the answer.
	shared bool
}

// decide is all that the handler decides, and in this order: whose request it is, the
// room's name (404), the method (405, or the answer to a preflight), the query (400), the
// page's site (403), who asks (401, 403, or 500 where the app says nothing usable), and
// what they may do (426, 403, 415). who is asked once at most, and never for a page of a
// site that is not allowed.
func decide(at string, allowed []string, f facts, who func(room string) Access) decision {
	path, _, _ := strings.Cut(f.target, "?")
	rest, ours := strings.CutPrefix(path, at)
	name, op, _ := strings.Cut(rest, "/")
	if !ours || op != "join" && op != "history" && op != "publish" {
		return decision{}
	}
	listed := f.origin != nil && slices.Contains(allowed, *f.origin)
	// A WebSocket is not subject to CORS.
	d := decision{do: doStatus, shared: listed && op != "join"}
	status := func(status uint16, why string) decision {
		d.status, d.why = status, why
		return d
	}
	room, ok := decoded(name)
	if !ok || !isRoom(room) {
		return status(404, "")
	}
	method := "GET"
	if op == "publish" {
		method = "POST"
	}
	if f.method != method {
		if f.method == "OPTIONS" && d.shared {
			d.do, d.method = doPreflight, method
			return d
		}
		return status(405, "")
	}
	a := ask{room: room, op: op}
	if !a.page(f.target) {
		return status(400, "")
	}
	if f.origin != nil && !listed && !f.own() {
		return status(403, "another site\n")
	}
	access := who(room)
	switch {
	case access.Status == 401 || access.Status == 403:
		return status(access.Status, "")
	case access.Status != 0 || access.Name == "":
		return status(500, "")
	case op == "join" && f.upgrade != "websocket" && f.upgrade != "channel":
		return status(426, "a WebSocket\n")
	case op == "publish" && !access.Write:
		return status(403, "")
	// A form of another site cannot send this without the browser's question.
	case op == "publish" && !isJSON(f.content):
		return status(415, "content-type: application/json\n")
	}
	a.name = access.Name
	d.do, d.ask = doAsk, a
	return d
}

// page reads the position and the rows that the query asks for.
func (a *ask) page(target string) bool {
	var e, n string
	var hasE, hasN bool
	if a.op == "join" {
		e, hasE = arg(target, "e")
		n, hasN = arg(target, "n")
	} else if after, ok := arg(target, "after"); ok {
		e, n, hasN = strings.Cut(after, ".")
		hasE = true
	}
	a.limit = maxPage
	if limit, ok := arg(target, "limit"); ok {
		rows, ok := whole(limit)
		if !ok {
			return false
		}
		a.limit = int(min(max(rows, 1), maxPage))
	}
	if !hasE && !hasN {
		return true
	}
	epoch, okE := whole(e)
	// A browser client before 0.26 could come to hold `n = -1`, after a reset in a room with
	// no message. It is before every position: the join has none, and the history is asked
	// from 0.0, which the room answers with a reset that puts the page right.
	if n == "-1" && okE {
		if a.op != "join" {
			a.after = &Position{}
		}
		return true
	}
	number, okN := whole(n)
	a.after = &Position{E: epoch, N: number}
	return okE && okN
}

// arg is the first name in the query, as it stands: nothing in it is decoded. Without a
// `=` it is there, and empty.
func arg(target, name string) (string, bool) {
	_, query, _ := strings.Cut(target, "?")
	for _, pair := range strings.Split(query, "&") {
		if key, value, _ := strings.Cut(pair, "="); key == name {
			return value, true
		}
	}
	return "", false
}

func whole(s string) (uint64, bool) {
	if len(s) < 1 || len(s) > 16 || strings.Trim(s, "0123456789") != "" {
		return 0, false
	}
	n, err := strconv.ParseUint(s, 10, 64)
	return n, err == nil && n <= browserMax
}

// decoded is s with its %XX read, once.
func decoded(s string) (string, bool) {
	var out []byte
	for i := 0; i < len(s); i++ {
		if s[i] != '%' {
			out = append(out, s[i])
			continue
		}
		if i+3 > len(s) || strings.Trim(s[i+1:i+3], "0123456789abcdefABCDEF") != "" {
			return "", false
		}
		b, err := strconv.ParseUint(s[i+1:i+3], 16, 8)
		if err != nil {
			return "", false
		}
		out = append(out, byte(b))
		i += 2
	}
	return string(out), true
}

// isRoom: 1 to 64 of these, and none of `.` and `-` first.
func isRoom(s string) bool {
	if len(s) < 1 || len(s) > 64 || s[0] == '.' || s[0] == '-' {
		return false
	}
	for _, c := range []byte(s) {
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_' || c == '.' || c == '-') {
			return false
		}
	}
	return true
}

// lower is ASCII alone: strings.ToLower makes a `k` of the Kelvin sign.
func lower(s string) string {
	b := []byte(s)
	for i, c := range b {
		if c >= 'A' && c <= 'Z' {
			b[i] = c + 'a' - 'A'
		}
	}
	return string(b)
}

// own is whether the request's origin is the front's own site. A page that came over
// http is not, where the front is behind https: anybody on the way can write it.
func (f facts) own() bool {
	origin := lower(*f.origin)
	at, ok := strings.CutPrefix(origin, "https://")
	if !ok && !f.https {
		at, ok = strings.CutPrefix(origin, "http://")
	}
	return ok && at != "" && at == lower(f.host)
}

func isJSON(content string) bool {
	kind, _, _ := strings.Cut(content, ";")
	return lower(strings.Trim(kind, " \t")) == "application/json"
}
