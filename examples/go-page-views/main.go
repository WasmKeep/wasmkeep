// Page views, in Go: a hit counter over an aggregation tree (ADR 0047)
// through the Go SDK's aggregate client. The tree's node classes (`leaf`,
// `sum`, `directory`) are those of examples/ts-page-views; this app is
// deployed as class `app` and reached at `/actor/app/main`:
//
//   - `POST /hit/<page>`: counts one view of `<page>` (`a-z`, `0-9`, `_`,
//     `-`) in `total` and in `page:<page>`.
//   - `GET /counts`: the root's totals as JSON, a few seconds late.
//   - `POST /setup`: grows the tree to 8 leaves (once, or to grow it).
package main

import (
	"errors"
	"strconv"
	"strings"

	"github.com/wasmkeep/wasmkeep/sdks/go/aggregate"
	"github.com/wasmkeep/wasmkeep/sdks/go/wasmkeep"
)

const leaves = 8

// The route Leaves(8) picks a leaf with no call; an add a leaf never ran
// (its queue full) goes to the next leaf once.
var views = aggregate.New("views", wasmkeep.HeaderCaller).Route(aggregate.Leaves(leaves))

func init() {
	wasmkeep.Serve(wasmkeep.Actor{Fetch: route})
}

func pageOK(p string) bool {
	if p == "" || len(p) > 64 {
		return false
	}
	for i := 0; i < len(p); i++ {
		c := p[i]
		if !(c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '_' || c == '-') {
			return false
		}
	}
	return true
}

// spread is any key that spreads the callers over the leaves: the first
// X-Forwarded-For value when a proxy sets one, else the time. Where a hit
// lands decides only how evenly the leaves are loaded.
func spread(req *wasmkeep.Request) string {
	if f, _, _ := strings.Cut(req.Header("x-forwarded-for"), ","); strings.TrimSpace(f) != "" {
		return strings.TrimSpace(f)
	}
	return strconv.FormatInt(wasmkeep.NowMs(), 10)
}

func refuse(err error) wasmkeep.Response {
	switch {
	case errors.Is(err, aggregate.ErrConflict):
		return wasmkeep.Text(409, "the tree has more leaves than this app\n")
	case errors.Is(err, aggregate.ErrFull), errors.Is(err, aggregate.ErrCall):
		// A full leaf or an unreachable one: try again shortly. The front
		// does not retry: an add of unknown outcome may have counted.
		return wasmkeep.Text(503, "unavailable, retry\n").WithHeader("retry-after", "1")
	}
	return wasmkeep.Text(500, err.Error()+"\n")
}

func route(req *wasmkeep.Request) wasmkeep.Response {
	path, _, _ := strings.Cut(req.Path, "?")
	if page, ok := strings.CutPrefix(path, "/hit/"); ok && pageOK(page) {
		if req.Method != "POST" {
			return wasmkeep.Text(405, "use POST\n")
		}
		if err := views.Add(spread(req), []aggregate.Amount{{Series: "total", Amount: 1}, {Series: "page:" + page, Amount: 1}}); err != nil {
			return refuse(err)
		}
		return wasmkeep.Text(204, "")
	}
	switch path {
	case "/counts":
		totals, err := views.Read([]string{"total"})
		if err != nil {
			return refuse(err)
		}
		pages, err := views.List("page:", "", 100)
		if err != nil {
			return refuse(err)
		}
		total := uint64(0)
		if totals[0] != nil {
			total = totals[0].Count
		}
		var b strings.Builder
		b.WriteString(`{"total":` + strconv.FormatUint(total, 10) + `,"more":` + strconv.FormatBool(pages.More) + `,"pages":[`)
		for i, s := range pages.Series {
			if i > 0 {
				b.WriteString(",")
			}
			// Series are `page:` and a checked name: no JSON escaping needed.
			b.WriteString(`{"page":"` + strings.TrimPrefix(s, "page:") + `","views":` + strconv.FormatUint(pages.Totals[i].Count, 10) + `}`)
		}
		b.WriteString("]}")
		return wasmkeep.JSON(200, b.String()).WithHeader("cache-control", "max-age=1")
	case "/setup":
		if req.Method != "POST" {
			return wasmkeep.Text(405, "use POST\n")
		}
		if err := views.Setup(leaves); err != nil {
			return refuse(err)
		}
		return wasmkeep.Text(204, "")
	}
	return wasmkeep.Text(404, "not found\n")
}

func main() {}
