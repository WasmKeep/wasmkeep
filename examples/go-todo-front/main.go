// The todo-front example's front in Go: the JSON API of examples/todo-front/front,
// over the same `todos` actor class (built from examples/todo-front/todos), which it
// reaches as an inside caller.
//
//   - `GET /api`: where the API is, built from Scheme and Host
//   - `GET /api/todos`, `POST /api/todos`, `DELETE /api/todos/<id>`: the signed-in
//     user's list, with `Authorization: Bearer <token>`
//   - `GET /api/team`: for a signed-in user, how many items each user of `TOKENS`
//     has, as JSON `{"alice":2,"bob":0}` (`null` for a list that did not answer),
//     from every user's actor with one CallMany
//   - WebSocket `/api/live`, with the same header: handed to the signed-in user's
//     `todos` actor (ADR 0027), which sends the list's size on every change. A
//     browser cannot set that header on a WebSocket, and would need a short-lived
//     ticket (never the token itself in a URL).
//
// Sign-in is a token per user, from the front's secret `TOKENS`
// (`alice:<token>,bob:<token>`, each token at least 32 characters). With `TOKENS`
// unset, empty or malformed, nobody is signed in. Tokens are compared in constant
// time, and the user name, which becomes the actor's name, is checked before any
// call.
package main

import (
	"crypto/subtle"
	"encoding/json"
	"errors"
	"os"
	"strconv"
	"strings"

	"github.com/wasmkeep/wasmkeep/sdks/go/wasmkeep"
)

const (
	// class is what the front calls; deploy it `--access todos=internal`.
	class    = "todos"
	minToken = 32
	maxBody  = 1000
)

// made is whether s has 1 to most characters, all of them in set. Not a regular
// expression: a front starts anew for each request, and would compile it each time.
func made(s, set string, most int) bool {
	return s != "" && len(s) <= most && strings.Trim(s, set) == ""
}

type login struct{ user, token string }

// logins is who can sign in, and with what, as `TOKENS` says it.
func logins() []login {
	var found []login
	tokens, _ := wasmkeep.Env("TOKENS")
	for _, entry := range strings.FieldsFunc(tokens, func(r rune) bool { return r == ',' || r == '\n' }) {
		user, token, _ := strings.Cut(entry, ":")
		user, token = strings.TrimSpace(user), strings.TrimSpace(token)
		if made(user, "abcdefghijklmnopqrstuvwxyz0123456789-", 32) && len(token) >= minToken {
			found = append(found, login{user, token})
		}
	}
	return found
}

// signedIn is the user whose token the request carries, or "". Every entry is
// compared, whatever matches.
func signedIn(req *wasmkeep.Request) string {
	token, ok := strings.CutPrefix(req.Header("authorization"), "Bearer ")
	if !ok {
		return ""
	}
	token = strings.TrimSpace(token)
	found := ""
	for _, l := range logins() {
		if subtle.ConstantTimeCompare([]byte(l.token), []byte(token)) == 1 {
			found = l.user
		}
	}
	return found
}

// team is how many items each user has: every list at once, one round trip.
func team() wasmkeep.Response {
	var names []string
	var calls []wasmkeep.ActorCall
	seen := map[string]bool{}
	for _, l := range logins() {
		// Each user once, in order, at most the 16 that one CallMany takes.
		if !seen[l.user] && len(names) < 16 {
			seen[l.user] = true
			names = append(names, l.user)
			calls = append(calls, wasmkeep.ActorCall{Address: class + "/" + l.user, CallRequest: wasmkeep.CallRequest{Path: "/count"}})
		}
	}
	var counts []string
	for i, r := range wasmkeep.CallMany(calls) {
		count := "null"
		if r.Err != nil {
			os.Stderr.WriteString("count of " + calls[i].Address + ": " + r.Err.Error() + "\n")
		} else if n, err := strconv.Atoi(strings.TrimSpace(string(r.Response.Body))); err == nil && r.Response.Status == 200 {
			count = strconv.Itoa(n)
		}
		counts = append(counts, `"`+names[i]+`":`+count)
	}
	return wasmkeep.JSON(200, "{"+strings.Join(counts, ",")+"}\n")
}

func todos(req *wasmkeep.Request, user, rest string) wasmkeep.Response {
	ask := wasmkeep.CallRequest{Method: req.Method, Path: "/", Headers: [][2]string{{"content-type", "text/plain; charset=utf-8"}}}
	switch {
	case req.Method == "GET" && rest == "":
	case req.Method == "POST" && rest == "":
		// At most maxBody + 1 bytes are read, declared length or chunked.
		body, err := req.ReadBodyUpTo(maxBody)
		if errors.Is(err, wasmkeep.ErrBodyTooLarge) {
			return wasmkeep.Text(413, "at most 1000 bytes\n")
		} else if err != nil {
			return wasmkeep.Text(400, err.Error()+"\n")
		}
		ask.Body = body
	case req.Method == "DELETE" && made(strings.TrimPrefix(rest, "/"), "0123456789", 19):
		ask.Path = rest
	default:
		return wasmkeep.Text(404, "not found\n")
	}
	r, err := wasmkeep.Call(class+"/"+user, ask)
	if err != nil {
		os.Stderr.WriteString(err.Error() + "\n")
		return wasmkeep.Unavailable(err)
	}
	answer := wasmkeep.Response{Status: r.Status, Body: r.Body}
	for _, h := range r.Headers {
		if h[0] == "content-type" {
			answer = answer.WithHeader(h[0], h[1])
		}
	}
	return answer
}

func fetch(req *wasmkeep.Request) wasmkeep.Response {
	path, _, _ := strings.Cut(req.Path, "?")
	get := req.Method == "GET"
	switch {
	case get && path == "/":
		return wasmkeep.Text(200, "todo-front in Go: the API is at /api\n")
	case get && path == "/api":
		host := req.Host()
		if host == "" {
			host = "localhost"
		}
		// The client chooses Host: JSON escapes it like any input.
		at, _ := json.Marshal(map[string]string{"todos": req.Scheme() + "://" + host + "/api/todos"})
		return wasmkeep.JSON(200, string(at)+"\n")
	}
	live := get && path == "/api/live"
	if live && !req.IsWebSocket() {
		return wasmkeep.Text(426, "websocket upgrade required\n")
	}
	rest, list := strings.CutPrefix(path, "/api/todos")
	if !live && path != "/api/team" && (!list || rest != "" && rest[0] != '/') {
		return wasmkeep.Text(404, "not found\n")
	}
	user := signedIn(req)
	switch {
	case user == "":
		return wasmkeep.Text(401, "sign in with Authorization: Bearer <token>\n").WithHeader("www-authenticate", "Bearer")
	case live:
		// The user's own list; the actor sees only `/live`.
		return wasmkeep.HandOff(class, user, "/live")
	case path == "/api/team" && get:
		return team()
	}
	return todos(req, user, rest)
}

func init() { wasmkeep.ServeFront(wasmkeep.Front{Fetch: fetch}) }

func main() {}
