package main

import (
	"go/ast"
	"go/parser"
	"go/token"
	"html"
	"os"
	"strings"
	"testing"
)

// TestReference checks declaration syntax only. Runtime behavior is tested in each module.
func TestReference(t *testing.T) {
	if err := build(); err != nil {
		t.Fatal(err)
	}
	page, err := os.ReadFile("dist/index.html")
	if err != nil {
		t.Fatal(err)
	}
	// Werks releases differ in which characters text nodes escape, so compare
	// the declarations against the unescaped page text.
	text := html.UnescapeString(string(page))
	raw, err := os.ReadFile("../docs/api.md")
	if err != nil {
		t.Fatal(err)
	}
	source := strings.ReplaceAll(string(raw), "\r\n", "\n")
	for i, part := range strings.Split(source, "```") {
		if i%2 == 0 {
			continue
		}
		decls := strings.TrimPrefix(part, "go\n")
		file, err := parser.ParseFile(token.NewFileSet(), "api.md", "package draft\n"+decls, parser.AllErrors)
		if err != nil {
			t.Errorf("block %d: %v", i/2+1, err)
			continue
		}
		checkNames(t, file)
		if !strings.Contains(text, strings.TrimSpace(decls)) {
			t.Errorf("missing declaration block %d", i/2+1)
		}
	}
	for _, line := range strings.Split(source, "\n") {
		title, ok := strings.CutPrefix(line, "## ")
		if !ok {
			continue
		}
		id := strings.ReplaceAll(strings.ToLower(title), " ", "-")
		if !strings.Contains(string(page), `href="#`+id+`"`) || strings.Count(string(page), `id="`+id+`"`) != 1 {
			t.Errorf("section %q needs a link and exactly one target", title)
		}
	}
}

// checkNames applies the Werks getter, context and option rules to declarations
// and interface methods without needing a server implementation.
func checkNames(t *testing.T, file *ast.File) {
	t.Helper()
	ast.Inspect(file, func(n ast.Node) bool {
		switch node := n.(type) {
		case *ast.Ident:
			if node.IsExported() && strings.HasPrefix(node.Name, "Get") && node.Name != "Get" {
				t.Errorf("unexpected Get prefix in %s", node.Name)
			}
		case *ast.FuncType:
			for i, p := range node.Params.List {
				if typ, ok := p.Type.(*ast.SelectorExpr); ok && typ.Sel.Name == "Context" && i != 0 {
					t.Errorf("context parameter at position %d, want 1", i+1)
				}
				if ellipsis, ok := p.Type.(*ast.Ellipsis); ok {
					if typ, ok := ellipsis.Elt.(*ast.Ident); ok && typ.Name == "Option" &&
						(len(p.Names) != 1 || p.Names[0].Name != "opts") {
						t.Error("variadic options should be named opts")
					}
				}
			}
		}
		return true
	})
}
