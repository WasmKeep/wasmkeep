//go:build ignore

// liftfree rewrites the lifting code `wit-bindgen go` generates, so that
// what the host writes into the guest does not stay allocated for the
// life of the instance (see ../internal/wit/README.md).
//
// For the TinyGo bindings (internal/gen), whose cabi_realloc keeps each
// allocation until it is freed (../internal/wit/runtime/lift.go):
//
//   - unsafe.String(p, n) becomes witRuntime.LiftString(p, n), and
//     unsafe.Slice(p, n) witRuntime.LiftSlice(p, n): copy, then free p;
//   - a loop lifting a list's elements (`for index := 0; index < int(n);
//     index++ { base := unsafe.Add(unsafe.Pointer(p), ...); ... }`) is
//     followed by witRuntime.FreeList(unsafe.Pointer(p), n), once every
//     element (and whatever it points to) has been read.
//
// It fails on a counted loop it does not recognise, so a generator change
// cannot leave an allocation unfreed unnoticed (generate.sh checks that no
// unsafe.String or unsafe.Slice is left).
//
// With -std, for the standard-Go bindings (internal/stdgen), whose
// lifting stays as generated: see pinScopes.
//
//	liftfree [-std] FILE...
package main

import (
	"fmt"
	"go/ast"
	"go/format"
	"go/parser"
	"go/token"
	"os"
	"sort"
	"strings"
)

const (
	runtimeImport = `"github.com/wasmkeep/wasmkeep/sdks/go/internal/wit/runtime"`
	pinImport     = `"github.com/wasmkeep/wasmkeep/sdks/go/internal/stdpin"`
)

func main() {
	args := os.Args[1:]
	std := len(args) > 0 && args[0] == "-std"
	if std {
		args = args[1:]
	}
	for _, path := range args {
		if err := rewrite(path, std); err != nil {
			fmt.Fprintf(os.Stderr, "liftfree: %s: %v\n", path, err)
			os.Exit(1)
		}
	}
}

// edit replaces src[from:to] with text.
type edit struct {
	from, to int
	text     string
}

type rewriter struct {
	fset  *token.FileSet
	src   []byte
	edits []edit
	err   error
}

func rewrite(path string, std bool) error {
	src, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, path, src, parser.ParseComments)
	if err != nil {
		return err
	}
	r := &rewriter{fset: fset, src: src}
	if std {
		r.pinScopes(file)
	} else {
		ast.Inspect(file, r.visit)
	}
	if r.err != nil {
		return r.err
	}
	if len(r.edits) == 0 {
		return nil
	}
	if std {
		r.addImport(file, pinImport, "witPin")
		if r.err != nil {
			return r.err
		}
	} else if !imports(file, runtimeImport, "witRuntime") {
		return fmt.Errorf("lifts values but does not import %s as witRuntime", runtimeImport)
	}
	// Apply from the end, so that earlier offsets stay valid; edits never
	// overlap (renames touch only a callee, insertions fall between
	// statements).
	sort.SliceStable(r.edits, func(i, j int) bool { return r.edits[i].from > r.edits[j].from })
	out := src
	for _, e := range r.edits {
		out = append(out[:e.from:e.from], append([]byte(e.text), out[e.to:]...)...)
	}
	formatted, err := format.Source(out)
	if err != nil {
		return err
	}
	return os.WriteFile(path, formatted, 0o644)
}

func (r *rewriter) offset(p token.Pos) int { return r.fset.Position(p).Offset }

func (r *rewriter) text(n ast.Node) string {
	return string(r.src[r.offset(n.Pos()):r.offset(n.End())])
}

func (r *rewriter) replace(n ast.Node, text string) {
	r.edits = append(r.edits, edit{r.offset(n.Pos()), r.offset(n.End()), text})
}

func (r *rewriter) insert(p token.Pos, text string) {
	o := r.offset(p)
	r.edits = append(r.edits, edit{o, o, text})
}

func (r *rewriter) fail(node ast.Node, format string, args ...any) {
	if r.err == nil {
		r.err = fmt.Errorf("%s: %s", r.fset.Position(node.Pos()), fmt.Sprintf(format, args...))
	}
}

func (r *rewriter) visit(node ast.Node) bool {
	if r.err != nil {
		return false
	}
	switch n := node.(type) {
	case *ast.CallExpr:
		if isSelector(n.Fun, "unsafe", "String") {
			r.replace(n.Fun, "witRuntime.LiftString")
		} else if isSelector(n.Fun, "unsafe", "Slice") {
			r.replace(n.Fun, "witRuntime.LiftSlice")
		}
	case *ast.ForStmt:
		if !isIndexLoop(n) {
			return true
		}
		pointer, length, ok := liftLoop(n)
		if !ok {
			r.fail(n, "a counted loop that does not lift a list as expected")
			return false
		}
		if mentions(pointer, "index") || mentions(length, "index") {
			r.fail(n, "the list's pointer or length depends on the loop index")
			return false
		}
		// After the loop: its scope is closed, so `base` in pointer and
		// length names the enclosing loop's element again, as it did in
		// the loop's header.
		r.insert(n.End(), fmt.Sprintf("\nwitRuntime.FreeList(unsafe.Pointer(%s), %s)",
			r.text(pointer), r.text(length)))
	}
	return true
}

// isIndexLoop: a counted loop (`for v := ...; ...`), the shape of every
// lifting loop; lowering ranges over the Go slice instead. Whatever its
// variable's name, liftLoop must then recognise it, or the rewrite fails.
func isIndexLoop(loop *ast.ForStmt) bool {
	init, ok := loop.Init.(*ast.AssignStmt)
	return ok && init.Tok == token.DEFINE && len(init.Lhs) == 1
}

// liftLoop returns the list's pointer and length from
//
//	for index := 0; index < int(LENGTH); index++ {
//		base := unsafe.Add(unsafe.Pointer(POINTER), index*(SIZE))
func liftLoop(loop *ast.ForStmt) (pointer, length ast.Expr, ok bool) {
	init := loop.Init.(*ast.AssignStmt)
	if !isIdent(init.Lhs[0], "index") || len(init.Rhs) != 1 {
		return nil, nil, false
	}
	if zero, ok := init.Rhs[0].(*ast.BasicLit); !ok || zero.Kind != token.INT || zero.Value != "0" {
		return nil, nil, false
	}
	if post, ok := loop.Post.(*ast.IncDecStmt); !ok || post.Tok != token.INC || !isIdent(post.X, "index") {
		return nil, nil, false
	}
	cond, ok := loop.Cond.(*ast.BinaryExpr)
	if !ok || cond.Op != token.LSS || !isIdent(cond.X, "index") {
		return nil, nil, false
	}
	conv, ok := cond.Y.(*ast.CallExpr)
	if !ok || !isIdent(conv.Fun, "int") || len(conv.Args) != 1 {
		return nil, nil, false
	}
	if loop.Body == nil || len(loop.Body.List) == 0 {
		return nil, nil, false
	}
	first, ok := loop.Body.List[0].(*ast.AssignStmt)
	if !ok || first.Tok != token.DEFINE || len(first.Lhs) != 1 || len(first.Rhs) != 1 || !isIdent(first.Lhs[0], "base") {
		return nil, nil, false
	}
	add, ok := first.Rhs[0].(*ast.CallExpr)
	if !ok || !isSelector(add.Fun, "unsafe", "Add") || len(add.Args) != 2 {
		return nil, nil, false
	}
	ptr, ok := add.Args[0].(*ast.CallExpr)
	if !ok || !isSelector(ptr.Fun, "unsafe", "Pointer") || len(ptr.Args) != 1 {
		return nil, nil, false
	}
	return ptr.Args[0], conv.Args[0], true
}

// pinScopes, for the standard-Go bindings (internal/stdgen): upstream's
// cabi_realloc pins every allocation in one pinner, which only the
// exports with lifted parameters unpin, so the results of imports made
// from any other export stayed pinned for good. Each import whose results
// come back through memory, and each export that lifts parameters, runs
// between witPin.Enter and witPin.Leave instead, which unpins once nothing
// is left to lift (see ../internal/stdpin).
func (r *rewriter) pinScopes(file *ast.File) {
	for _, decl := range file.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if !ok || fn.Body == nil {
			continue
		}
		var unpins []*ast.CallExpr
		ast.Inspect(fn.Body, func(n ast.Node) bool {
			if call, ok := n.(*ast.CallExpr); ok && isSelector(call.Fun, "witRuntime", "Unpin") {
				unpins = append(unpins, call)
			}
			return true
		})
		switch {
		case len(unpins) > 1:
			r.fail(fn, "unpins more than once")
			return
		case len(unpins) == 1:
			// An export: its parameters are lifted before the Unpin.
			r.insert(fn.Body.Lbrace+1, "\nwitPin.Enter()")
			r.replace(unpins[0], "witPin.Leave()")
		case callsImport(fn.Body) && mentions(fn.Body, "returnArea"):
			// An import whose results the host writes through the
			// return area; the deferred Leave runs once they are lifted.
			r.insert(fn.Body.Lbrace+1, "\nwitPin.Enter()\ndefer witPin.Leave()")
		case lifts(fn.Body):
			r.fail(fn, "lifts host memory outside an import with a return area or an export that unpins")
			return
		}
	}
}

// lifts: reads a string, a list or a counted loop of elements out of
// memory.
func lifts(body ast.Node) bool {
	found := false
	ast.Inspect(body, func(n ast.Node) bool {
		switch n := n.(type) {
		case *ast.CallExpr:
			found = found || isSelector(n.Fun, "unsafe", "String") || isSelector(n.Fun, "unsafe", "Slice")
		case *ast.ForStmt:
			found = found || isIndexLoop(n)
		}
		return !found
	})
	return found
}

func callsImport(body ast.Node) bool {
	found := false
	ast.Inspect(body, func(n ast.Node) bool {
		if call, ok := n.(*ast.CallExpr); ok {
			if id, ok := call.Fun.(*ast.Ident); ok && strings.HasPrefix(id.Name, "wasm_import_") {
				found = true
			}
		}
		return !found
	})
	return found
}

func (r *rewriter) addImport(file *ast.File, path, name string) {
	if imports(file, path, name) {
		return
	}
	for _, decl := range file.Decls {
		if gen, ok := decl.(*ast.GenDecl); ok && gen.Tok == token.IMPORT && gen.Lparen.IsValid() {
			r.insert(gen.Lparen+1, fmt.Sprintf("\n%s %s", name, path))
			return
		}
	}
	r.fail(file, "no parenthesized import declaration")
}

func imports(file *ast.File, path, name string) bool {
	for _, spec := range file.Imports {
		if spec.Path.Value == path && spec.Name != nil && spec.Name.Name == name {
			return true
		}
	}
	return false
}

func mentions(n ast.Node, name string) bool {
	found := false
	ast.Inspect(n, func(n ast.Node) bool {
		if isIdent(n, name) {
			found = true
		}
		return !found
	})
	return found
}

func isIdent(n ast.Node, name string) bool {
	id, ok := n.(*ast.Ident)
	return ok && id.Name == name
}

func isSelector(e ast.Expr, pkg, name string) bool {
	sel, ok := e.(*ast.SelectorExpr)
	return ok && isIdent(sel.X, pkg) && sel.Sel.Name == name
}
