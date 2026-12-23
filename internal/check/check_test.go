package check

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func FuzzParseModuleDirectives(f *testing.F) {
	for _, seed := range []string{"module example.test/m\ngo 1.28\n", "require x/y v1.0.0", "replace x => ../x", "require (\nx v1.0.0\n)"} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, input string) {
		if len(input) > 1<<20 {
			t.Skip()
		}
		_, _, _ = parseModuleDirectives(input)
	})
}

func TestDiscoverModulesFindsNestedModules(t *testing.T) {
	root := t.TempDir()
	write(t, filepath.Join(root, "go.mod"), "module github.com/monstercameron/GoWebFrameWire\n\ngo 1.28rc1\n")
	write(t, filepath.Join(root, "site", "go.mod"), "module example.com/site\n\ngo 1.25\n")
	write(t, filepath.Join(root, "interop", "contracts", "go.mod"), "module example.com/contracts\n\ngo 1.28\n")
	modules, err := DiscoverModules(root)
	if err != nil {
		t.Fatal(err)
	}
	if len(modules) != 3 || modules[0].Dir != "." || modules[1].Dir != "interop/contracts" || modules[2].Dir != "site" {
		t.Fatalf("got modules %#v, want root, contracts and site in path order", modules)
	}
}

func TestCheckWireTupleRejectsDivergentSnapshots(t *testing.T) {
	root := t.TempDir()
	write(t, filepath.Join(root, "mcp", "go.mod"), "module github.com/monstercameron/GoWebFrameWire/mcp\n\ngo 1.28rc1\n\nrequire github.com/monstercameron/GoWebFrameWire v0.1.0-draft.3.0.20261220232547-a56fe9de098c\n")
	write(t, filepath.Join(root, "providers", "sql", "go.mod"), "module github.com/monstercameron/GoWebFrameWire/providers/sql\n\ngo 1.28rc1\n\nrequire github.com/monstercameron/GoWebFrameWire v0.1.0-draft.3.0.20261220192544-f058f8c33d8f\n")
	modules, err := DiscoverModules(root)
	if err != nil {
		t.Fatal(err)
	}
	if err := checkWireTuple(root, modules); err == nil || !strings.Contains(err.Error(), "differs from tuple") {
		t.Fatalf("got error %v, want divergent Wire tuple", err)
	}
}

func TestCheckRepositoryRejectsBadFixtures(t *testing.T) {
	tests := []struct {
		name string
		file string
		body string
		want string
	}{
		{name: "nested lookalike", file: "go.mod", body: "module github.com/monstercameron/GoWebFrameWire\n\ngo 1.28rc1\n\nrequire (\n github.com/monstercameron/GoWebFrameWerks v1.13.1\n github.com/monstercameron/GoWebFrameWerks/extra v1.2.3\n)\n", want: "forbidden root dependency"},
		{name: "broken link", file: "README.md", body: "[missing](missing.md)\n", want: "broken local link"},
		{name: "bad anchor", file: "README.md", body: "[section](target.md#absent)\n", want: "missing anchor"},
		{name: "replace directive", file: "go.mod", body: "module github.com/monstercameron/GoWebFrameWire\n\ngo 1.28rc1\n\nreplace example.com/x => ../x\n", want: "replace directives"},
		{name: "unformatted Go", file: "bad.go", body: "package bad\nfunc f( ){ }\n", want: "not gofmt-formatted"},
		{name: "portable banned import", file: "interop/contracts/bad.go", body: "package contracts\n\nimport \"database/sql\"\n", want: "forbidden dependency"},
		{name: "artifact", file: "dist/output.wasm", body: "fixture", want: "generated artifact"},
		{name: "bad version", file: "VERSION", body: "draft\n", want: "not a valid SemVer"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			root := fixtureRoot(t)
			if test.name == "bad anchor" {
				write(t, filepath.Join(root, "target.md"), "# Present\n")
			}
			if test.name == "portable banned import" {
				write(t, filepath.Join(root, "interop", "contracts", "go.mod"), "module example.com/contracts\n\ngo 1.28\n")
			}
			write(t, filepath.Join(root, filepath.FromSlash(test.file)), test.body)
			modules, err := DiscoverModules(root)
			if err != nil {
				t.Fatal(err)
			}
			err = CheckRepository(root, modules)
			if err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("got error %v, want text %q", err, test.want)
			}
		})
	}
}

func TestCheckRepositoryAcceptsFixture(t *testing.T) {
	root := fixtureRoot(t)
	write(t, filepath.Join(root, "README.md"), "[target](target.md#ready)\n")
	write(t, filepath.Join(root, "target.md"), "# Ready\n")
	write(t, filepath.Join(root, "docs", "support-matrix.md"), "")
	write(t, filepath.Join(root, "docs", "contracts.md"), "")
	modules, err := DiscoverModules(root)
	if err != nil {
		t.Fatal(err)
	}
	if err := CheckRepository(root, modules); err != nil {
		t.Fatal(err)
	}
}

func TestCheckRepositoryIgnoresMarkdownCodeSamples(t *testing.T) {
	root := fixtureRoot(t)
	write(t, filepath.Join(root, "README.md"), "```go\n[context](ctx)\n```\n")
	write(t, filepath.Join(root, "docs", "support-matrix.md"), "")
	write(t, filepath.Join(root, "docs", "contracts.md"), "")
	modules, err := DiscoverModules(root)
	if err != nil {
		t.Fatal(err)
	}
	if err := CheckRepository(root, modules); err != nil {
		t.Fatal(err)
	}
}

func TestCheckEvidenceLinksRequiresDeclaredTest(t *testing.T) {
	root := t.TempDir()
	write(t, filepath.Join(root, "docs", "support-matrix.md"), "[TestWorks](../wire/evidence_test.go#TestWorks)\n")
	write(t, filepath.Join(root, "docs", "contracts.md"), "No evidence yet.\n")
	write(t, filepath.Join(root, "wire", "evidence_test.go"), "package wire\nfunc TestWorks(t *testing.T) {}\n")
	if err := checkEvidenceLinks(root); err != nil {
		t.Fatalf("valid evidence link: %v", err)
	}
	write(t, filepath.Join(root, "docs", "contracts.md"), "[TestMissing](../wire/evidence_test.go#TestMissing)\n")
	if err := checkEvidenceLinks(root); err == nil || !strings.Contains(err.Error(), "TestMissing") {
		t.Fatalf("got %v, want missing test name error", err)
	}
}

func fixtureRoot(t *testing.T) string {
	t.Helper()
	root := t.TempDir()
	write(t, filepath.Join(root, "go.mod"), "module github.com/monstercameron/GoWebFrameWire\n\ngo 1.28rc1\n")
	write(t, filepath.Join(root, "VERSION"), "0.1.0-draft.3\n")
	write(t, filepath.Join(root, "good.go"), "package fixture\n")
	return root
}

func write(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestCheckCompatibilityFloorsFollowsGoMod(t *testing.T) {
	root := t.TempDir()
	if err := os.Mkdir(filepath.Join(root, "docs"), 0o755); err != nil {
		t.Fatal(err)
	}
	write := func(name, text string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(root, name), []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write("docs/compatibility.md", "Maintainer: `monstercameron`\nMinimum Werks floor: `v1.18.0`\n| [#106] | [#107] | [#108] | [#109] | [#110] | [#111] | [#112]\n")
	for _, tc := range []struct {
		required string
		ok       bool
	}{{"v1.18.0", true}, {"v1.19.0", false}} {
		write("go.mod", "module example.com/wire\n\nrequire github.com/monstercameron/GoWebFrameWerks "+tc.required+"\n")
		if err := checkCompatibilityFloors(root); (err == nil) != tc.ok {
			t.Errorf("checkCompatibilityFloors with go.mod at %s = %v, want ok %t", tc.required, err, tc.ok)
		}
	}
}
