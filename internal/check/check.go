// Package check validates repository-wide module and documentation invariants.
package check

import (
	"bufio"
	"errors"
	"fmt"
	"go/format"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
)

const rootModule = "github.com/monstercameron/GoWebFrameWire"

var versionPattern = regexp.MustCompile(`^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(-[0-9A-Za-z.-]+)?(\+[0-9A-Za-z.-]+)?$`)
var markdownLink = regexp.MustCompile(`\[[^\]]*\]\(([^)]+)\)`)
var markdownHeading = regexp.MustCompile(`(?m)^#{1,6}\s+(.+?)\s*#*\s*$`)

// Module describes a Go module discovered below the repository root.
type Module struct {
	Dir  string
	Path string
	Go   string
}

// DiscoverModules finds every go.mod below root, including nested modules.
func DiscoverModules(root string) ([]Module, error) {
	var modules []Module
	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			if path != root && (entry.Name() == ".git" || entry.Name() == "vendor" || entry.Name() == "node_modules") {
				return filepath.SkipDir
			}
			return nil
		}
		if entry.Name() != "go.mod" {
			return nil
		}
		module, err := readModule(path)
		if err != nil {
			return err
		}
		module.Dir, err = filepath.Rel(root, filepath.Dir(path))
		if err != nil {
			return err
		}
		module.Dir = filepath.ToSlash(module.Dir)
		modules = append(modules, module)
		return nil
	})
	if err != nil {
		return nil, err
	}
	sort.Slice(modules, func(i, j int) bool { return modules[i].Dir < modules[j].Dir })
	return modules, nil
}

func readModule(path string) (Module, error) {
	file, err := os.Open(path)
	if err != nil {
		return Module{}, err
	}
	defer file.Close()
	var module Module
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		if len(fields) >= 2 && fields[0] == "module" {
			module.Path = strings.Trim(fields[1], `"`)
		}
		if len(fields) >= 2 && fields[0] == "go" {
			module.Go = fields[1]
		}
	}
	if err := scanner.Err(); err != nil {
		return Module{}, err
	}
	if module.Path == "" || module.Go == "" {
		return Module{}, fmt.Errorf("%s: missing module or go directive", path)
	}
	return module, nil
}

// CheckRepository validates module declarations, documentation links, formatting,
// forbidden portable imports and generated or accidental repository artifacts.
func CheckRepository(root string, modules []Module) error {
	var problems []string
	if len(modules) == 0 || modules[0].Dir != "." || modules[0].Path != rootModule {
		problems = append(problems, "root module is missing or has an unexpected module path")
	}
	seen := make(map[string]string, len(modules))
	for _, module := range modules {
		if prior, ok := seen[module.Path]; ok {
			problems = append(problems, fmt.Sprintf("duplicate module path %s in %s and %s", module.Path, prior, module.Dir))
		}
		seen[module.Path] = module.Dir
		if err := checkGoMod(filepath.Join(root, module.Dir, "go.mod"), module); err != nil {
			problems = append(problems, err.Error())
		}
		if err := checkFormatting(filepath.Join(root, module.Dir)); err != nil {
			problems = append(problems, err.Error())
		}
	}
	if err := checkModuleCycles(root, modules); err != nil {
		problems = append(problems, err.Error())
	}
	if err := checkWireTuple(root, modules); err != nil {
		problems = append(problems, err.Error())
	}
	if err := checkCompatibilityFloors(root); err != nil {
		problems = append(problems, err.Error())
	}
	if err := checkVersion(root); err != nil {
		problems = append(problems, err.Error())
	}
	if err := checkLinks(root); err != nil {
		problems = append(problems, err.Error())
	}
	if err := checkEvidenceLinks(root); err != nil {
		problems = append(problems, err.Error())
	}
	if err := checkPortableImports(root, modules); err != nil {
		problems = append(problems, err.Error())
	}
	if err := checkArtifacts(root); err != nil {
		problems = append(problems, err.Error())
	}
	if len(problems) != 0 {
		return errors.New(strings.Join(problems, "\n"))
	}
	return nil
}

// checkEvidenceLinks requires linked tests in the support matrix and contracts
// to name a real Go test or example declaration in the linked source file.
func checkEvidenceLinks(root string) error {
	for _, name := range []string{"support-matrix.md", "contracts.md"} {
		path := filepath.Join(root, "docs", name)
		content, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		for _, match := range markdownLink.FindAllStringSubmatch(string(content), -1) {
			target := strings.SplitN(match[1], " ", 2)[0]
			parts := strings.SplitN(target, "#", 2)
			if len(parts) != 2 || !strings.HasSuffix(parts[0], ".go") || (!strings.HasPrefix(parts[1], "Test") && !strings.HasPrefix(parts[1], "Example")) {
				continue
			}
			source := filepath.Clean(filepath.Join(filepath.Dir(path), filepath.FromSlash(parts[0])))
			data, err := os.ReadFile(source)
			if err != nil {
				return fmt.Errorf("docs/%s: evidence source %q: %w", name, parts[0], err)
			}
			declaration := regexp.MustCompile(`(?m)^func ` + regexp.QuoteMeta(parts[1]) + `\(`)
			if !declaration.Match(data) {
				return fmt.Errorf("docs/%s: evidence %q is not a test or example declaration in %s", name, parts[1], parts[0])
			}
		}
	}
	return nil
}

// checkWireTuple ensures every nested module that consumes Wire uses one immutable snapshot.
func checkWireTuple(root string, modules []Module) error {
	const wirePath = "github.com/monstercameron/GoWebFrameWire"
	var selected string
	for _, module := range modules {
		if module.Path == wirePath {
			continue
		}
		if module.Path != wirePath+"/mcp" && module.Path != wirePath+"/providers/sql" && module.Path != wirePath+"/providers/sql/mcpfeed" {
			continue
		}
		data, err := os.ReadFile(filepath.Join(root, module.Dir, "go.mod"))
		if err != nil {
			return err
		}
		requirements, _, err := parseModuleDirectives(string(data))
		if err != nil {
			return err
		}
		for _, required := range requirements {
			if required != wirePath && required != wirePath+"/mcp" && required != wirePath+"/providers/sql" {
				continue
			}
			version := requiredVersion(string(data), required)
			if len(version) < 12 || !strings.HasPrefix(version, "v") || !versionPattern.MatchString(strings.TrimPrefix(version, "v")) {
				return fmt.Errorf("%s: Wire dependency must be an immutable version", module.Dir)
			}
			commit := version[len(version)-12:]
			if selected == "" {
				selected = commit
			} else if commit != selected {
				return fmt.Errorf("%s: Wire dependency %s differs from tuple commit %s", module.Dir, version, selected)
			}
		}
	}
	return nil
}

func requiredVersion(data, modulePath string) string {
	scanner := bufio.NewScanner(strings.NewReader(data))
	for scanner.Scan() {
		fields := strings.Fields(strings.SplitN(scanner.Text(), "//", 2)[0])
		if len(fields) >= 2 && fields[0] == modulePath {
			return fields[1]
		}
		if len(fields) >= 3 && fields[0] == "require" && fields[1] == modulePath {
			return fields[2]
		}
	}
	return ""
}

func checkCompatibilityFloors(root string) error {
	content, err := os.ReadFile(filepath.Join(root, "docs", "compatibility.md"))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	goMod, err := os.ReadFile(filepath.Join(root, "go.mod"))
	if err != nil {
		return err
	}
	floor := requiredVersion(string(goMod), "github.com/monstercameron/GoWebFrameWerks")
	text := string(content)
	for _, required := range []string{"Maintainer: `monstercameron`", "Minimum Werks floor: `" + floor + "`", "| [#106]", "| [#107]", "| [#108]", "| [#109]", "| [#110]", "| [#111]", "| [#112]"} {
		if !strings.Contains(text, required) {
			return fmt.Errorf("docs/compatibility.md: missing checked compatibility record %q", required)
		}
	}
	return nil
}

func checkGoMod(path string, module Module) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	text := string(data)
	requirements, replace, err := parseModuleDirectives(text)
	if err != nil {
		return fmt.Errorf("%s: %w", path, err)
	}
	if replace {
		return fmt.Errorf("%s: replace directives are forbidden", path)
	}
	for _, pathName := range requirements {
		if module.Dir == "." && pathName != "github.com/monstercameron/GoWebFrameWerks" {
			return fmt.Errorf("%s: forbidden root dependency %s", path, pathName)
		}
	}
	return nil
}

func parseModuleDirectives(text string) (requirements []string, hasReplace bool, err error) {
	requireBlock := false
	scanner := bufio.NewScanner(strings.NewReader(text))
	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		if len(fields) == 0 || strings.HasPrefix(fields[0], "//") {
			continue
		}
		if fields[0] == "replace" {
			hasReplace = true
			continue
		}
		if fields[0] == "require" && len(fields) == 2 && fields[1] == "(" {
			requireBlock = true
			continue
		}
		if requireBlock && fields[0] == ")" {
			requireBlock = false
			continue
		}
		if fields[0] == "require" && len(fields) >= 2 {
			requirements = append(requirements, fields[1])
			continue
		}
		if requireBlock && len(fields) >= 2 {
			requirements = append(requirements, fields[0])
		}
	}
	return requirements, hasReplace, scanner.Err()
}

func checkModuleCycles(root string, modules []Module) error {
	paths := make(map[string]Module, len(modules))
	for _, module := range modules {
		paths[module.Path] = module
	}
	graph := make(map[string][]string, len(modules))
	for _, module := range modules {
		data, err := os.ReadFile(filepath.Join(root, module.Dir, "go.mod"))
		if err != nil {
			return err
		}
		requirements, _, err := parseModuleDirectives(string(data))
		if err != nil {
			return err
		}
		for _, required := range requirements {
			if _, ok := paths[required]; ok {
				graph[module.Path] = append(graph[module.Path], required)
			}
		}
	}
	visiting, visited := make(map[string]bool), make(map[string]bool)
	var visit func(string) bool
	visit = func(path string) bool {
		if visiting[path] {
			return true
		}
		if visited[path] {
			return false
		}
		visiting[path] = true
		for _, next := range graph[path] {
			if visit(next) {
				return true
			}
		}
		delete(visiting, path)
		visited[path] = true
		return false
	}
	for _, module := range modules {
		if visit(module.Path) {
			return fmt.Errorf("module dependency cycle includes %s", module.Path)
		}
	}
	return nil
}

func checkFormatting(dir string) error {
	return filepath.WalkDir(dir, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			if path != dir && (entry.Name() == ".git" || entry.Name() == "vendor") {
				return filepath.SkipDir
			}
			return nil
		}
		if filepath.Ext(path) != ".go" {
			return nil
		}
		_, err = parser.ParseFile(token.NewFileSet(), path, nil, parser.ParseComments)
		if err != nil {
			return fmt.Errorf("%s: invalid Go source: %w", path, err)
		}
		formatted, err := formatSource(path)
		if err != nil {
			return err
		}
		original, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if string(original) != formatted {
			return fmt.Errorf("%s: Go file is not gofmt-formatted", path)
		}
		return nil
	})
}

func checkVersion(root string) error {
	data, err := os.ReadFile(filepath.Join(root, "VERSION"))
	if err != nil {
		return err
	}
	version := strings.TrimSpace(string(data))
	if !versionPattern.MatchString(version) {
		return fmt.Errorf("VERSION: %q is not a valid SemVer version", version)
	}
	return nil
}

func checkLinks(root string) error {
	return walkMarkdown(root, func(path, content string) error {
		return checkMarkdownLinks(root, path, content)
	})
}

func checkPortableImports(root string, modules []Module) error {
	for _, module := range modules {
		if filepath.ToSlash(module.Dir) != "interop/contracts" {
			continue
		}
		err := filepath.WalkDir(filepath.Join(root, module.Dir), func(path string, entry fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if entry.IsDir() {
				if path != filepath.Join(root, module.Dir) && (entry.Name() == "vendor" || entry.Name() == ".git") {
					return filepath.SkipDir
				}
				return nil
			}
			if filepath.Ext(path) != ".go" {
				return nil
			}
			if strings.HasSuffix(path, "_test.go") {
				return nil
			}
			file, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.ImportsOnly)
			if err != nil {
				return fmt.Errorf("%s: %w", path, err)
			}
			for _, spec := range file.Imports {
				importPath := strings.Trim(spec.Path.Value, `"`)
				first := strings.SplitN(importPath, "/", 2)[0]
				if strings.Contains(first, ".") || importPath == "database/sql" || importPath == "net/http" {
					return fmt.Errorf("%s: portable module imports forbidden dependency %q", path, importPath)
				}
			}
			return nil
		})
		if err != nil {
			return err
		}
	}
	return nil
}

func checkArtifacts(root string) error {
	return filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			if path != root && (entry.Name() == ".git" || entry.Name() == "node_modules") {
				return filepath.SkipDir
			}
			return nil
		}
		switch strings.ToLower(filepath.Ext(path)) {
		case ".exe", ".test", ".wasm", ".prof", ".out", ".tmp", ".bak":
			return fmt.Errorf("unexpected generated artifact: %s", path)
		}
		return nil
	})
}

func formatSource(path string) (string, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	formatted, err := format.Source(data)
	if err != nil {
		return "", fmt.Errorf("%s: %w", path, err)
	}
	return string(formatted), nil
}

func walkMarkdown(root string, visit func(path, content string) error) error {
	return filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			if path != root && (entry.Name() == ".git" || entry.Name() == "node_modules" || entry.Name() == "dist") {
				return filepath.SkipDir
			}
			return nil
		}
		if filepath.Ext(path) != ".md" {
			return nil
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		return visit(path, string(data))
	})
}

func checkMarkdownLinks(root, source, content string) error {
	content = stripFencedCode(content)
	for _, match := range markdownLink.FindAllStringSubmatch(content, -1) {
		target := strings.TrimSpace(match[1])
		if strings.HasPrefix(target, "<") && strings.HasSuffix(target, ">") {
			target = strings.TrimSuffix(strings.TrimPrefix(target, "<"), ">")
		}
		if strings.Contains(target, " ") {
			target = strings.SplitN(target, " ", 2)[0]
		}
		if strings.Contains(target, "://") || strings.HasPrefix(target, "mailto:") || strings.HasPrefix(target, "//") {
			continue
		}
		parts := strings.SplitN(target, "#", 2)
		local := filepath.Clean(filepath.Join(filepath.Dir(source), filepath.FromSlash(parts[0])))
		if parts[0] == "" {
			local = source
		}
		if !withinRoot(root, local) {
			return fmt.Errorf("%s: local link escapes repository: %q", source, target)
		}
		if _, err := os.Stat(local); err != nil {
			return fmt.Errorf("%s: broken local link %q", source, target)
		}
		if len(parts) == 2 && parts[1] != "" && strings.EqualFold(filepath.Ext(local), ".md") {
			data, err := os.ReadFile(local)
			if err != nil {
				return err
			}
			if !hasAnchor(string(data), parts[1]) {
				return fmt.Errorf("%s: missing anchor %q in %s", source, parts[1], local)
			}
		}
	}
	return nil
}

func stripFencedCode(content string) string {
	var out strings.Builder
	scanner := bufio.NewScanner(strings.NewReader(content))
	inside := false
	for scanner.Scan() {
		line := scanner.Text()
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "```") || strings.HasPrefix(trimmed, "~~~") {
			inside = !inside
			continue
		}
		if !inside {
			out.WriteString(line)
			out.WriteByte('\n')
		}
	}
	return out.String()
}

func hasAnchor(content, anchor string) bool {
	for _, heading := range markdownHeading.FindAllStringSubmatch(content, -1) {
		slug := strings.ToLower(strings.TrimSpace(heading[1]))
		slug = strings.ReplaceAll(slug, "`", "")
		slug = regexp.MustCompile(`[^a-z0-9_ -]`).ReplaceAllString(slug, "")
		slug = strings.ReplaceAll(strings.TrimSpace(slug), " ", "-")
		if slug == anchor {
			return true
		}
	}
	return false
}

func withinRoot(root, path string) bool {
	rel, err := filepath.Rel(root, path)
	return err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))
}
