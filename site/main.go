// Command site renders the API proposal as a static GitHub Pages reference.
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"strings"

	"github.com/monstercameron/GoWebFrameWerks/app"
	"github.com/monstercameron/GoWebFrameWerks/css"
	"github.com/monstercameron/GoWebFrameWerks/h"
	"github.com/monstercameron/GoWebFrameWerks/head"
	"github.com/monstercameron/GoWebFrameWerks/rx"

	"github.com/monstercameron/GoWebFrameWidgets/ds"
	"github.com/monstercameron/GoWebFrameWidgets/kit"
	"github.com/monstercameron/GoWebFrameWidgets/widgets"
)

const repo = "https://github.com/monstercameron/GoWebFrameWire"

func main() {
	if err := build(); err != nil {
		log.Fatal(err)
	}
}

func build() error {
	source, err := os.ReadFile("../docs/api.md")
	if err != nil {
		return err
	}
	version, err := os.ReadFile("../VERSION")
	if err != nil {
		return err
	}
	ctx, owner := rx.NewRootContext(context.Background())
	defer owner.Dispose()
	page, err := reference(ctx, strings.ReplaceAll(string(source), "\r\n", "\n"), strings.TrimSpace(string(version)))
	if err != nil {
		return err
	}
	sink := css.NewSink(ds.Config{}.Globals()...)
	body := app.RenderNodeSSR(ctx, page, sink, head.NewCollector(), nil)
	if err := os.MkdirAll("dist/fonts", 0755); err != nil {
		return err
	}
	for _, path := range []string{
		"screen.css", "mark.svg", "tunnel.svg", "fonts/OFL-Barlow.txt",
		"fonts/barlow-latin-400-normal.woff2", "fonts/barlow-latin-600-normal.woff2",
		"fonts/barlow-condensed-latin-600-normal.woff2",
	} {
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if err := os.WriteFile("dist/"+path, data, 0644); err != nil {
			return err
		}
	}
	if err := os.WriteFile("dist/widgets.css", []byte(sink.Render()), 0644); err != nil {
		return err
	}
	return os.WriteFile("dist/index.html", []byte(document+body+"</body></html>"), 0644)
}

const document = `<!doctype html>
<html lang="en"><head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<meta http-equiv="Content-Security-Policy" content="default-src 'self'; script-src 'none'; object-src 'none'; base-uri 'none'">
<title>GoWebFrameWire · Proposed Go API</title>
<meta name="description" content="Review the GoWebFrameWire API design for Werks middleware, gRPC tunnels, authentication, storage and health checks.">
<link rel="icon" href="mark.svg">
<link rel="stylesheet" href="widgets.css">
<link rel="stylesheet" href="screen.css">
</head><body>`

func link(url, label string) h.Node {
	return h.A(h.Href(url), h.T(label))
}

// reference accepts the headings, paragraphs and Go fences used by docs/api.md.
// All proposal text goes through Werks' escaping, including code examples.
func reference(ctx context.Context, source, version string) (h.Node, error) {
	var nav, sections []h.Item
	seen := make(map[string]bool)
	_, raw, ok := strings.Cut(source, "\n## ")
	if !ok {
		return nil, fmt.Errorf("missing API sections")
	}
	for _, section := range strings.Split(raw, "\n## ") {
		title, text, _ := strings.Cut(section, "\n")
		id := strings.ReplaceAll(strings.ToLower(title), " ", "-")
		if id == "" || seen[id] {
			return nil, fmt.Errorf("invalid section %q", title)
		}
		seen[id] = true
		nav = append(nav, link("#"+id, title))
		items := []h.Item{h.ID(id), h.H2(link("#"+id, title))}
		// Split on fences first so blank lines inside declarations stay intact.
		parts := strings.Split(text, "```")
		if len(parts) < 3 || len(parts)%2 == 0 {
			return nil, fmt.Errorf("invalid fence in %q", title)
		}
		for n, part := range parts {
			if n%2 == 0 {
				for _, p := range strings.Split(strings.TrimSpace(part), "\n\n") {
					if p != "" {
						items = append(items, h.P(h.T(p)))
					}
				}
				continue
			}
			code, ok := strings.CutPrefix(part, "go\n")
			if !ok {
				return nil, fmt.Errorf("expected Go declarations in %q", title)
			}
			items = append(items, widgets.CodeBlock(ctx, widgets.CodeBlockOpts{
				Label: kit.Lit(title + " declarations"), Code: strings.TrimSpace(code), NoCopy: true, Wrap: true,
			}))
		}
		sections = append(sections, h.Section(items...))
	}
	return h.Div(h.ID("top"),
		h.A(h.Href("#reference"), h.Attr("class", "skip"), h.T("Skip to signatures")),
		h.Header(
			h.A(h.Href("#top"), h.Img(h.Src("mark.svg"), h.Alt("")), h.T("GoWebFrameWire")),
			h.Nav(h.Aria("label", "Project"), link(repo+"/blob/main/PROTOCOLS.md", "Protocols"), link(repo+"/issues", "Feedback"), link(repo, "GitHub ↗"))),
		h.Main(
			h.Div(h.ID("intro"),
				h.Div(
					widgets.Badge(ctx, widgets.BadgeOpts{Label: kit.Lit("v" + version), Dot: true}),
					h.H1(h.T("Go API proposal")),
					h.P(h.T("One Go contract connects browser and native clients to the same service. Review the proposed server API for GoWebFrameWerks.")),
					h.Strong(h.T("Install the middleware with go get github.com/monstercameron/GoWebFrameWire. Use @main for the development server. The full v1 API remains a proposal."))),
				h.Img(h.Src("tunnel.svg"), h.Alt("Two calls on one browser WebSocket become independent HTTP/2 streams through Wire."))),
			h.Div(h.ID("reference"), h.TabIndex(-1),
				h.Aside(h.Strong(h.T("On this page")), h.Nav(nav...), link("#top", "Back to top ↑")),
				h.Article(sections...))),
		h.Footer(h.Span(h.T("Built with "), link("https://github.com/monstercameron/GoWebFrameWerks", "Werks"), h.T(" and "), link("https://github.com/monstercameron/GoWebFrameWidgets", "Widgets")),
			link(repo+"/blob/main/docs/api.md", "View source ↗"))), nil
}
