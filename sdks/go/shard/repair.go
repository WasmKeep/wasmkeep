package shard

import (
	"errors"
	"strings"

	"github.com/wasmkeep/wasmkeep/sdks/go/internal/wire"
)

// StepKind is what a step of a repair does.
type StepKind uint8

const (
	// Raise: the keeper's counters raised past every op a shard has seen
	// (Op) and every shard number the bucket holds (Shard).
	Raise StepKind = iota + 1
	// Abandon: the keeper's grant Op, whose source has no change, ended.
	Abandon
	// EndTarget: shard Shard's open target change Op, which no source
	// names, ended.
	EndTarget
	// Adopt: shard Shard's source change Op (0: one still asking for its
	// grant), which the keeper does not hold, taken over (How) so that it
	// ends under the hold.
	Adopt
	// SetAside: Span set aside on Shard: refused, kept, never deleted (Op:
	// the orphan target change that held it incoming, ended with it; 0:
	// none).
	SetAside
	// Open: Shard's sealed incoming Span, which the map names it for,
	// opened at Version; its orphan change Op ended.
	Open
	// Move: Shard gives Span to the shard the map names, by the protocol.
	Move
)

// Step is one step of a repair, in the order [RepairPlan] gives them.
type Step struct {
	Kind  StepKind
	Shard uint64
	Op    uint64
	Span  Span
	// How a change is taken over (Adopt): "cancel", "commit", "forget" or
	// "forget-aside".
	How     string
	Version uint64
}

// String is the step as repair-vectors.txt writes it.
func (s Step) String() string {
	switch s.Kind {
	case Raise:
		return "raise op=" + u(s.Op) + " shard=" + u(s.Shard)
	case Abandon:
		return "abandon " + u(s.Op)
	case EndTarget:
		return "end-target " + u(s.Shard) + " " + u(s.Op)
	case Adopt:
		if s.How == "commit" {
			return "adopt " + u(s.Shard) + " " + u(s.Op) + " committed " + u(s.Version)
		}
		return "adopt " + u(s.Shard) + " " + u(s.Op) + " " + s.How
	case SetAside:
		if s.Op > 0 {
			return "aside " + u(s.Shard) + " " + s.Span.String() + " end " + u(s.Op)
		}
		return "aside " + u(s.Shard) + " " + s.Span.String()
	case Open:
		return "open " + u(s.Shard) + " " + s.Span.String() + " end " + u(s.Op) + " v" + u(s.Version)
	case Move:
		return "move " + u(s.Shard) + " " + s.Span.String()
	}
	return "?"
}

// meet is the part two spans share, if any.
func meet(a, b Span) (Span, bool) {
	if !overlaps(a, b) {
		return Span{}, false
	}
	m := Span{Lo: max(a.Lo, b.Lo)}
	switch {
	case a.Unbounded && b.Unbounded:
		m.Unbounded = true
	case a.Unbounded:
		m.Hi = b.Hi
	case b.Unbounded:
		m.Hi = a.Hi
	default:
		m.Hi = min(a.Hi, b.Hi)
	}
	return m, true
}

func pushAside(steps []Step, shard uint64, s Span) []Step {
	for _, x := range steps {
		if x.Kind == SetAside && x.Shard == shard && x.Span == s && x.Op == 0 {
			return steps
		}
	}
	return append(steps, Step{Kind: SetAside, Shard: shard, Span: s})
}

func hasLine(lines []Line, kind LineKind, shard, op uint64) bool {
	for _, l := range lines {
		if l.Kind == kind && l.Shard == shard && l.Op == op {
			return true
		}
	}
	return false
}

// RepairPlan is the plan of a repair (ADR 0049, section 9) from a complete
// report of check with every shard held: a pure function, the same in
// every SDK (repair-vectors.txt). [Refused] when the report is incomplete
// or a shard is not held. Without a step the rule can take, it holds only
// the keeper's raise (the report may still be unclean: what is left is the
// operator's).
func RepairPlan(names Names, report Report) ([]Step, error) {
	for _, l := range report.Lines {
		switch l.Kind {
		case NoNumber, NoMap, NoKeeper, Silent, Beyond:
			return nil, errorOf(Refused, "check is not complete ("+l.String()+"): repair needs every shard, the keeper and the map")
		case Unconfirmed:
			return nil, errorOf(Refused, "the keeper or its directory was put back (unconfirmed), and this SDK's repair does not confirm it: run the repair of the Rust or the TypeScript SDK")
		}
	}
	for _, l := range report.Lines {
		if l.Kind == NotHeld {
			return nil, errorOf(Refused, "shard "+u(l.Shard)+" is not held: repair runs only while the hold names the map")
		}
	}
	// A range lost or stale (#786) is the operator's: no rule brings its
	// writes back, and finishing its change would hide it.
	for _, l := range report.Lines {
		if l.Kind == Lost || l.Kind == Stale {
			return nil, errorOf(Refused, l.String()+": the range's writes are on no shard that serves it; restore its shards first (the target to after it opened the range, or the source to before its cleaning), then check again")
		}
	}
	m, keeper := report.Map, report.Keeper
	if report.Highest == nil || m == nil || keeper == nil {
		return nil, errorOf(Refused, "check is not complete")
	}
	var views []*ShardView
	for _, v := range report.Shards {
		if v != nil {
			views = append(views, v)
		}
	}
	if uint64(len(views)) != *report.Highest+1 {
		return nil, errorOf(Refused, "check is not complete")
	}
	view := func(n uint64) *ShardView { return views[n] }
	shardView := func(address string) *ShardView {
		t, ok := names.ShardNumber(address)
		if !ok || t >= uint64(len(views)) {
			return nil
		}
		return views[t]
	}
	var steps []Step
	// The keeper's counters, past what any shard or the keeper knows.
	op := keeper.LastEnded
	for _, g := range keeper.Changes {
		op = max(op, g.Op)
	}
	if keeper.Current != nil {
		op = max(op, keeper.Current.Op)
	}
	for _, v := range views {
		op = max(op, v.Seen, v.Ended)
		if v.Change != nil && v.Change.Op != nil {
			op = max(op, *v.Change.Op)
		}
	}
	steps = append(steps, Step{Kind: Raise, Op: op, Shard: *report.Highest + 1})
	for _, l := range report.Lines {
		if l.Kind == Grant {
			steps = append(steps, Step{Kind: Abandon, Op: l.Op})
		}
	}
	// The target peer of a change of op over s activated: an open change of
	// that op, or a serving range overlapping s.
	activatedAt := func(peer string, op uint64, s Span) bool {
		tv := shardView(peer)
		if tv == nil {
			return false
		}
		if c := tv.Change; c != nil && !c.Source && c.Op != nil && *c.Op == op && c.Step == "open" {
			return true
		}
		for _, r := range tv.Ranges {
			if r.State == "serving" && overlaps(r.Span, s) {
				return true
			}
		}
		return false
	}
	// A change still asking for its grant (no op yet), which the keeper
	// does not hold, or whose grant's target was already activated:
	// forgotten, as a refusal would.
	for i, v := range views {
		n, c := uint64(i), v.Change
		asking := c != nil && c.Source && c.Step == "asked" && c.Op == nil
		var grant *Granted
		if keeper.Current != nil && keeper.Current.Source == names.Shard(n) {
			grant = keeper.Current
		}
		s := Span{Unbounded: true}
		if c != nil {
			s = c.Span
		}
		activated := grant != nil && activatedAt(grant.Target, grant.Op, s)
		// The grant's target holding a copy of the grant's op (#835): the
		// source, put back to before it learnt the op, would find that
		// copy ahead of it once the hold is lifted, and the guard would
		// empty it. The ask is forgotten, then the copy set aside, its
		// change ended.
		copied, aside := false, Step{}
		if grant != nil {
			if t, ok := names.ShardNumber(grant.Target); ok {
				if tv := shardView(grant.Target); tv != nil {
					if tc := tv.Change; tc != nil && !tc.Source && tc.Op != nil && *tc.Op == grant.Op && tc.Step == "incoming" {
						copied = true
						aside = Step{Kind: SetAside, Shard: t, Span: tc.Span, Op: grant.Op}
					}
				}
			}
		}
		if asking && (grant == nil || activated || copied) {
			steps = append(steps, Step{Kind: Adopt, Shard: n, How: "forget", Version: m.Version})
			if copied {
				steps = append(steps, aside)
			}
		}
	}
	// A shard whose change holds part of s: nothing is set aside there
	// until that change has ended.
	moving := func(n uint64, s Span) bool {
		c := view(n).Change
		return c != nil && overlaps(c.Span, s)
	}
	// Every entry of the map over s names shard.
	allNamed := func(s Span, shard string) bool {
		for _, e := range m.Entries {
			if overlaps(entrySpan(e), s) && e.Target != shard {
				return false
			}
		}
		return true
	}
	for _, l := range report.Lines {
		if l.Kind == Orphan {
			if c := view(l.Shard).Change; c != nil && !c.Source && c.Step == "open" {
				steps = append(steps, Step{Kind: EndTarget, Shard: l.Shard, Op: l.Op})
			}
		}
	}
	// Every source's change with an op: the keeper may not hold it, it may
	// be behind its target, its target may be activated.
	for i, v := range views {
		n, c := uint64(i), v.Change
		if c == nil || !c.Source || c.Op == nil {
			continue
		}
		op, s := *c.Op, c.Span
		ungranted := hasLine(report.Lines, Ungranted, n, op)
		behind := hasLine(report.Lines, Behind, n, op)
		// What the target holds of it: a change of this op (knows), one it
		// opened or ended (opened), the range served (serves) or any row
		// over it (holds, which refuses a copy).
		tv := shardView(c.Peer)
		var tc *ChangeView
		ended, serves, holds := false, false, false
		if tv != nil {
			if tv.Change != nil && !tv.Change.Source && tv.Change.Op != nil && *tv.Change.Op == op {
				tc = tv.Change
			}
			ended = tv.Ended >= op
			for _, r := range tv.Ranges {
				if overlaps(r.Span, s) {
					holds = true
					serves = serves || r.State == "serving"
				}
			}
		}
		knows := tc != nil
		// Ended there is a watermark (a drop sets it too): it shows the
		// target opened this op only while it serves the range.
		opened := (tc != nil && tc.Step == "open") || (ended && serves)
		named := allNamed(s, c.Peer)
		// Set aside only when the map names this shard for none of the
		// range (#686); a range it names in part serves again.
		forget := "forget-aside"
		for _, e := range m.Entries {
			if overlaps(entrySpan(e), s) && e.Target == names.Shard(n) {
				forget = "forget"
			}
		}
		// The target holds a copy of this op it has not opened (#835).
		copied := tc != nil && tc.Step == "incoming"
		how := ""
		switch c.Step {
		// Past its commit, but the keeper or the map put back: it ends under
		// the hold, its target holding the range.
		case "committed", "cleaning", "finishing":
			if ungranted || !named {
				how = "commit"
			}
		case "cancelling":
			if ungranted {
				how = "cancel"
			}
		// Fenced, its target activated or named by the map: on from its
		// commit; only onto a target that opened this op, or one the map
		// names that knows it or holds nothing of the range.
		case "closed", "sealed":
			switch {
			// Its target's copy of a later round (#835): the source was put
			// back past a reopening, and the copy holds rows of the round it
			// lost. Taken on from its commit, the target would refuse its
			// open as not sealed and the guard would empty the copy:
			// cancelled instead, the copy set aside first.
			case copied && tc.Round > c.Round:
				how = "cancel"
			case opened || (named && !ended && (knows || !holds)):
				how = "commit"
			case serves:
				how = forget
			case ungranted || behind:
				how = "cancel"
			// Its target has ended the change and keeps rows aside: a repair
			// was cut off between the two. Left so, a shard before 0.19 would
			// commit once the hold is lifted, take "ended" for opened, and
			// delete the only rows that anybody serves.
			case ended && !knows && forget == "forget":
				how = "cancel"
			case ended && !knows:
				how = "forget-aside"
			}
		case "copying":
			switch {
			case opened || serves:
				how = forget
			// Ungranted, or its target holding a copy (#835): a source put
			// back inside its copy, the keeper still granting, would find
			// that copy ahead of it once the hold is lifted, and the guard
			// would empty it. Cancelled under the hold, the copy set aside
			// first. One whose target holds nothing is left alone. One
			// whose target has ended the change copies to nobody: a repair
			// was cut off between the two.
			case ungranted || copied || (ended && !knows):
				how = "cancel"
			}
		}
		// The source first, with `forget`: it asks the target nothing, so the copy
		// stays, which may hold rows newer than what the source serves (#830; no
		// line of `check` tells a source put back from a keeper put back). A cancel
		// would drop it. Then the copy goes aside, its change ended with it: kept,
		// reported, the operator's. The next round ends the grant that nobody is in.
		// The target first, and a repair cut off between the two, a source of an SDK
		// before 0.19 took "ended" for opened, and deleted its rows. One cancelling
		// already sent its target nothing past what it holds.
		parted := how == "cancel" && copied && c.Step != "cancelling"
		// A range that serves again after a reopening is held until the bucket has
		// it. A shard before 0.18.6 that forgets its change there never releases it,
		// if its store is the app's own. So that one is cancelled, after its target's
		// copy is aside: it still copies, so nothing is committed if a repair stops
		// between the two.
		held := false
		for _, g := range v.Ranges {
			held = held || (parted && forget == "forget" && g.Held && overlaps(g.Span, c.Span))
		}
		if parted && !held {
			how = forget
		}
		own := Step{Kind: Adopt, Shard: n, Op: op, How: how, Version: m.Version}
		if how != "" && !held {
			steps = append(steps, own)
		}
		if t, ok := names.ShardNumber(c.Peer); ok && parted {
			steps = append(steps, Step{Kind: SetAside, Shard: t, Span: tc.Span, Op: op})
		}
		if held {
			steps = append(steps, own)
		}
	}
	// Incoming ranges no change brings: opened when sealed and the map names
	// their shard for all of them (any other shard serving some of them is
	// set aside first); otherwise kept aside.
	type piece struct {
		shard uint64
		span  Span
	}
	for _, l := range report.Lines {
		if l.Kind != Incoming {
			continue
		}
		s, me := l.Span, names.Shard(l.Shard)
		op := uint64(0)
		if c := view(l.Shard).Change; c != nil && !c.Source && c.Span == l.Span && c.Op != nil {
			op = *c.Op
		}
		var others []piece
		busy := false
		for i, v := range views {
			if uint64(i) == l.Shard {
				continue
			}
			if moving(uint64(i), s) {
				busy = true
			}
			for _, r := range v.Ranges {
				if r.State == "serving" {
					if x, ok := meet(r.Span, s); ok {
						others = append(others, piece{uint64(i), x})
						if moving(uint64(i), x) {
							busy = true
						}
					}
				}
			}
		}
		// Nothing opens while another shard holds part of the range in a
		// change: it may reopen or serve it.
		if busy {
			continue
		}
		if l.Sealed > 0 && op > 0 && allNamed(s, me) {
			for _, o := range others {
				steps = pushAside(steps, o.shard, o.span)
			}
			steps = append(steps, Step{Kind: Open, Shard: l.Shard, Span: l.Span, Op: op, Version: m.Version})
		} else {
			steps = append(steps, Step{Kind: SetAside, Shard: l.Shard, Span: l.Span, Op: op})
		}
	}
	// Served by two: every shard the map does not name is set aside.
	for _, l := range report.Lines {
		if l.Kind != Two {
			continue
		}
		for _, n := range l.Shards {
			for _, e := range m.Entries {
				if e.Target == names.Shard(n) {
					continue
				}
				if x, ok := meet(entrySpan(e), l.Span); ok && !moving(n, x) {
					steps = pushAside(steps, n, x)
				}
			}
		}
	}
	// Served by one shard the map does not name: moved to the shard it
	// names when that shard holds nothing of the range; set aside when it
	// holds some; left for later while that shard is in a change.
	for i, v := range views {
		n := uint64(i)
		for _, r := range v.Ranges {
			if r.State != "serving" {
				continue
			}
			for _, e := range m.Entries {
				if e.Target == names.Shard(n) {
					continue
				}
				x, ok := meet(entrySpan(e), r.Span)
				if !ok {
					continue
				}
				skip := moving(n, x)
				for _, st := range steps {
					if st.Kind == SetAside && st.Shard == n && overlaps(st.Span, x) {
						skip = true
					}
				}
				// A range two shards serve is the rule above's.
				for _, l := range report.Lines {
					if l.Kind == Two && overlaps(l.Span, x) {
						skip = true
					}
				}
				tv := shardView(e.Target)
				if skip || tv == nil {
					continue
				}
				holds := false
				for _, y := range tv.Ranges {
					if overlaps(y.Span, x) {
						holds = true
					}
				}
				if holds {
					steps = pushAside(steps, n, x)
				} else if tv.Change == nil && v.Change == nil {
					steps = append(steps, Step{Kind: Move, Shard: n, Span: x})
				}
			}
		}
	}
	return steps, nil
}

// EncodeStep is the body of a shard's repair call for s; false for a step
// that is the keeper's (Raise, Abandon).
func EncodeStep(s Step) ([]byte, bool) {
	w := new(wire.Writer)
	switch s.Kind {
	case SetAside:
		putHi(w.U64(0).U64(s.Span.Lo), s.Span.Hi, s.Span.Unbounded).U64(s.Op)
	case Open:
		putHi(w.U64(1).U64(s.Span.Lo), s.Span.Hi, s.Span.Unbounded).U64(s.Op).U64(s.Version)
	case EndTarget:
		w.U64(2).U64(s.Op)
	case Move:
		putHi(w.U64(3).U64(s.Span.Lo), s.Span.Hi, s.Span.Unbounded)
	case Adopt:
		how, ok := map[string]uint64{"cancel": 0, "commit": 1, "forget": 2, "forget-aside": 3}[s.How]
		if !ok {
			return nil, false
		}
		w.U64(4).U64(s.Op).U64(how).U64(s.Version)
	default:
		return nil, false
	}
	return w.Finish(), true
}

// repairing reports whether a change the repair started or took over is
// still running: a source's change of the kind move.
func repairing(r Report) bool {
	for _, v := range r.Shards {
		if v != nil && v.Change != nil && v.Change.Source && v.Change.Kind == "move" {
			return true
		}
	}
	return false
}

// Repair runs after a restore, with the map held, once check has read
// every shard up to highest: it applies the record's one rule until the
// report is clean, with no change left to end (#835), or nothing more can
// be done by it. The directory decides who serves, rows travel only by the protocol (a move, the one change a
// held shard steps), and nothing is deleted outside it: of two copies it
// sets aside the one the directory does not name, and keeps an incoming
// range it cannot open. Returns the last report: what is left in it is the
// operator's. [Refused] without a complete report or with a shard not
// held; [NotBuilt] when a move outlasts this call's time (run it again).
func (a *Admin) Repair(highest uint64) (Report, error) {
	if err := a.names.Validate(); err != nil {
		return Report{}, err
	}
	deadline := a.io.NowMs() + setupForMs
	return repairRun(a.names, repairIo{
		report: func() (Report, error) { return a.Check(&highest) },
		apply:  a.applyStep,
		wait: func() bool {
			if a.io.NowMs() >= deadline {
				return false
			}
			a.io.SleepMs(50)
			return true
		},
	})
}

// repairIo is what a repair's loop reaches: check, a step's call, a wait
// (false once the repair's time is out), and the plan (RepairPlan when
// nil; a test sets it).
type repairIo struct {
	report func() (Report, error)
	apply  func(Step) error
	wait   func() bool
	plan   func(Names, Report) ([]Step, error)
}

// leftBehind finds the first of them. Rows of a shard in a range that the map gives another can be newer than what is
// served. The Rust and the TypeScript SDK compare them, and stop with a list. This
// one cannot, and would leave them aside without a word: it refuses instead
// (repair-behind-vectors.txt).
func leftBehind(names Names, report Report, steps []Step) (shard uint64, span Span, named uint64, found bool) {
	view := func(n uint64) *ShardView {
		if n < uint64(len(report.Shards)) {
			return report.Shards[n]
		}
		return nil
	}
	if report.Map == nil {
		return 0, Span{}, 0, false
	}
	for _, e := range report.Map.Entries {
		to, ok := names.ShardNumber(e.Target)
		if !ok || view(to) == nil {
			continue
		}
		sender := view(to).Change
		for i, v := range report.Shards {
			n := uint64(i)
			if v == nil || n == to {
				continue
			}
			c := v.Change
			stops, kept := false, false
			for _, s := range steps {
				if s.Shard != n || (s.Kind != SetAside && s.Kind != Adopt) {
					continue
				}
				stops = stops || s.Kind == SetAside || s.How != "commit"
				kept = kept || s.Kind == SetAside
			}
			// The map's shard sends them this very copy, and goes on with it.
			if c != nil && !c.Source && c.Step == "incoming" && c.Op != nil && sender != nil && sender.Source &&
				sender.Op != nil && *sender.Op == *c.Op && sender.Peer == names.Shard(n) && !kept {
				continue
			}
			// On their way there, unless the plan stops them.
			brings := c != nil && c.Source && c.Peer == e.Target && !stops &&
				(c.Step == "closed" || c.Step == "sealed" || c.Step == "committed" || c.Step == "cleaning" ||
					(c.Kind == "move" && c.Step == "copying"))
			for _, r := range v.Ranges {
				part, some := meet(r.Span, entrySpan(e))
				if !some || (r.Rows != nil && *r.Rows == 0) || (brings && overlaps(c.Span, part)) {
					continue
				}
				moved := false
				for _, s := range steps {
					moved = moved || (s.Kind == Move && s.Shard == n && overlaps(s.Span, part))
				}
				if !moved {
					return n, part, to, true
				}
			}
		}
	}
	return 0, Span{}, 0, false
}

// repairRun is the repair's loop (ADR 0049, section 9): check, the plan,
// its steps (one move at a time, waited for), then check again, until the
// report is clean with nothing to end (#835) or a plan repeats.
func repairRun(names Names, io repairIo) (Report, error) {
	plan := io.plan
	if plan == nil {
		plan = RepairPlan
	}
	last := ""
	for {
		report, err := io.report()
		if err != nil {
			return Report{}, err
		}
		if repairing(report) {
			if !io.wait() {
				return Report{}, errorOf(NotBuilt, "repair is moving a range: keep the map held, and run repair again")
			}
			continue
		}
		// A clean report may still hold a change the hold must end (#835:
		// a source put back inside its copy, the keeper still granting,
		// its target holding a copy the guard would empty once the hold is
		// lifted). Its plan runs when it has a step past the counters. A
		// refused plan (a shard not held) leaves it as it is; any other
		// error is raised (#850).
		steps, err := plan(names, report)
		if err == nil {
			if n, s, to, found := leftBehind(names, report, steps); found {
				return Report{}, errorOf(Refused, "shard "+u(n)+" has rows in "+s.String()+", which the map gives to shard "+u(to)+", and this SDK's repair does not compare them: run the repair of the Rust or the TypeScript SDK")
			}
		}
		if report.Clean() {
			if errors.Is(err, ErrRefused) {
				return report, nil
			}
			acts := false
			for _, s := range steps {
				acts = acts || s.Kind != Raise
			}
			if err == nil && !acts {
				// Nothing else to do, but for the keeper's counters: one of an SDK before
				// 0.19, or in TypeScript, does not notice that it was put back, and would give
				// a number a second time. The counters alone, which change nothing if they
				// are high enough.
				// Then the report is read again: a part can be put back
				// meanwhile, and the answer is from after the last step.
				if last != "" {
					return report, nil
				}
				for _, s := range steps {
					if err := io.apply(s); err != nil {
						return Report{}, err
					}
				}
				last = "raised"
				continue
			}
		}
		if err != nil {
			return Report{}, err
		}
		keys := make([]string, len(steps))
		abandons := false
		for i, s := range steps {
			keys[i] = s.String()
			abandons = abandons || s.Kind == Abandon
		}
		key := strings.Join(keys, ";")
		if key == last {
			return report, nil
		}
		busy := report.Keeper != nil && report.Keeper.Current != nil && !abandons
		for _, s := range steps {
			if s.Kind == Move && busy {
				continue
			}
			if err := io.apply(s); err != nil {
				return Report{}, err
			}
			if s.Kind == Move {
				break
			}
		}
		last = key
	}
}

func (a *Admin) applyStep(s Step) error {
	var err error
	switch s.Kind {
	case Raise:
		_, err = a.do(a.names.Keeper(), "raise", new(wire.Writer).U64(s.Op).U64(s.Shard).Finish())
	case Abandon:
		_, err = a.do(a.names.Keeper(), "abandon", new(wire.Writer).U64(s.Op).Finish())
	default:
		body, ok := EncodeStep(s)
		if !ok {
			return invalid()
		}
		_, err = a.do(a.names.Shard(s.Shard), "repair", body)
	}
	return err
}
