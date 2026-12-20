package console

import (
	"context"
	"strconv"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/h"
	"github.com/monstercameron/GoWebFrameWerks/rx"
	"github.com/monstercameron/GoWebFrameWidgets/kit"
	"github.com/monstercameron/GoWebFrameWidgets/widgets"
	"github.com/monstercameron/GoWebFrameWire/operator"
)

// Dashboard renders a live, access-scoped operator snapshot. A nil snapshot
// displays an unavailable state and removes the previously rendered data.
// The caller must provide only snapshots authorized for the current operator.
func Dashboard(ctx context.Context, snapshot rx.Getter[*operator.Snapshot]) h.Node {
	if snapshot == nil {
		return unavailableDashboard()
	}

	return h.IfElse(func(t *rx.Track) bool { return snapshot(t) != nil },
		func(ctx context.Context) h.Node { return dashboardContent(ctx, snapshot) },
		func(context.Context) h.Node { return unavailableDashboard() },
	)
}

func unavailableDashboard() h.Node {
	return h.Section(
		h.Aria("label", "Operator dashboard"),
		h.H1(h.T("Operator dashboard")),
		h.P(h.Aria("live", "polite"), h.T("Status is currently unavailable.")),
	)
}

func dashboardContent(ctx context.Context, snapshot rx.Getter[*operator.Snapshot]) h.Node {
	status := field(snapshot, func(s *operator.Snapshot) string {
		switch {
		case s.Draining:
			return "Draining"
		case !s.Ready:
			return "Not ready"
		case s.Degraded:
			return "Degraded"
		default:
			return "Ready"
		}
	})

	statusPanel := panel(ctx, "Service status", rows(
		row("Application", field(snapshot, func(s *operator.Snapshot) string { return s.ApplicationID })),
		row("Status", status),
		row("Dependency checks", field(snapshot, func(s *operator.Snapshot) string { return strconv.Itoa(s.Checks) })),
		row("Unhealthy checks", field(snapshot, func(s *operator.Snapshot) string { return strconv.Itoa(s.UnhealthyChecks) })),
		row("Draining", field(snapshot, func(s *operator.Snapshot) string { return yesNo(s.Draining) })),
		row("Observed", field(snapshot, func(s *operator.Snapshot) string {
			if s.ObservedAt.IsZero() {
				return "Not reported"
			}
			return s.ObservedAt.UTC().Format(time.RFC3339)
		})),
	))
	httpPanel := panel(ctx, "HTTP and operator activity", rows(
		row("Active HTTP requests", field(snapshot, func(s *operator.Snapshot) string { return strconv.Itoa(s.ActiveHTTPRequests) })),
		row("Active application SSE handlers", field(snapshot, func(s *operator.Snapshot) string { return strconv.FormatInt(s.ActiveSSE, 10) })),
		row("Operator subscribers", field(snapshot, func(s *operator.Snapshot) string { return strconv.FormatInt(s.Subscribers, 10) })),
		row("Dropped logs", field(snapshot, func(s *operator.Snapshot) string { return strconv.FormatUint(s.DroppedLogs, 10) })),
	))

	return h.Section(
		h.Aria("label", "Operator dashboard"),
		h.H1(h.T("Operator dashboard")),
		widgets.Stack(ctx, widgets.StackOpts{
			Grid:    true,
			Columns: 2,
			Items: []func(context.Context) h.Node{
				func(context.Context) h.Node { return statusPanel },
				func(context.Context) h.Node { return httpPanel },
				func(ctx context.Context) h.Node { return rpcPanel(ctx, snapshot) },
				func(ctx context.Context) h.Node { return renderPanel(ctx, snapshot) },
			},
		}),
		activityPanel(ctx, snapshot),
	)
}

type dashboardRow struct {
	label string
	value rx.Getter[string]
}

func row(label string, value rx.Getter[string]) dashboardRow {
	return dashboardRow{label: label, value: value}
}

func rows(items ...dashboardRow) []dashboardRow { return items }

func panel(ctx context.Context, title string, items []dashboardRow) h.Node {
	return widgets.Panel(ctx, widgets.PanelOpts{
		Title: kit.Lit(title),
		Body: func(context.Context) h.Node {
			children := make([]h.Item, 0, len(items)*2)
			for _, item := range items {
				children = append(children,
					h.Dt(h.T(item.label)),
					h.Dd(h.Text(item.value)),
				)
			}
			return h.Dl(children...)
		},
	})
}

func rpcPanel(ctx context.Context, snapshot rx.Getter[*operator.Snapshot]) h.Node {
	return h.IfElse(func(t *rx.Track) bool {
		s := snapshot(t)
		return s != nil && s.RPC != nil
	}, func(ctx context.Context) h.Node {
		return panel(ctx, "RPC activity", rows(
			row("Requests", field(snapshot, func(s *operator.Snapshot) string { return strconv.FormatInt(s.RPC.Requests, 10) })),
			row("Errors", field(snapshot, func(s *operator.Snapshot) string { return strconv.FormatInt(s.RPC.Errors, 10) })),
			row("In flight", field(snapshot, func(s *operator.Snapshot) string { return strconv.FormatInt(s.RPC.InFlight, 10) })),
		))
	}, func(context.Context) h.Node { return h.Fragment() })
}

func renderPanel(ctx context.Context, snapshot rx.Getter[*operator.Snapshot]) h.Node {
	return h.IfElse(func(t *rx.Track) bool {
		s := snapshot(t)
		return s != nil && s.Render != nil
	}, func(ctx context.Context) h.Node {
		return panel(ctx, "Render pressure", rows(
			row("Active", field(snapshot, func(s *operator.Snapshot) string { return strconv.Itoa(s.Render.Active) })),
			row("Waiting", field(snapshot, func(s *operator.Snapshot) string { return strconv.Itoa(s.Render.Waiting) })),
			row("Admitted", field(snapshot, func(s *operator.Snapshot) string { return strconv.FormatUint(s.Render.Admitted, 10) })),
			row("Rejected", field(snapshot, func(s *operator.Snapshot) string { return strconv.FormatUint(s.Render.Rejected, 10) })),
			row("Overload shell fallbacks", field(snapshot, func(s *operator.Snapshot) string { return strconv.FormatUint(s.Render.Fallbacks, 10) })),
			row("Total admission wait", field(snapshot, func(s *operator.Snapshot) string { return s.Render.TotalWait.String() })),
			row("First-byte samples", field(snapshot, func(s *operator.Snapshot) string { return strconv.FormatUint(s.Render.FirstByteSamples, 10) })),
			row("Total time to first byte", field(snapshot, func(s *operator.Snapshot) string { return s.Render.TotalFirstByte.String() })),
		))
	}, func(context.Context) h.Node { return h.Fragment() })
}

func activityPanel(ctx context.Context, snapshot rx.Getter[*operator.Snapshot]) h.Node {
	activity := func(t *rx.Track) []operator.ActivityEntry {
		s := snapshot(t)
		if s == nil {
			return nil
		}
		return s.Activity
	}
	return widgets.Panel(ctx, widgets.PanelOpts{
		Title: kit.Lit("Recent activity"),
		Body: func(context.Context) h.Node {
			return h.Table(
				h.Aria("label", "Recent delegated calls"),
				h.Thead(h.Tr(
					h.Th(h.Attr("scope", "col"), h.T("Client")),
					h.Th(h.Attr("scope", "col"), h.T("Subject")),
					h.Th(h.Attr("scope", "col"), h.T("Operation")),
					h.Th(h.Attr("scope", "col"), h.T("Outcome")),
					h.Th(h.Attr("scope", "col"), h.T("Correlation ID")),
					h.Th(h.Attr("scope", "col"), h.T("Timestamp")),
				)),
				h.Tbody(h.IfElse(func(t *rx.Track) bool { return len(activity(t)) == 0 },
					func(context.Context) h.Node {
						return h.Tr(h.Td(h.Attr("colspan", "6"), h.T("No recent activity.")))
					},
					func(context.Context) h.Node {
						return h.ForValues(activity, func(_ context.Context, entry operator.ActivityEntry) h.Node {
							return h.Tr(
								h.Td(h.T(entry.ClientID)),
								h.Td(h.T(entry.Subject)),
								h.Td(h.T(entry.Operation)),
								h.Td(h.T(string(entry.Outcome))),
								h.Td(h.T(entry.RequestID)),
								h.Td(h.Time(
									h.Attr("datetime", entry.RecordedAt.UTC().Format(time.RFC3339Nano)),
									h.T(entry.RecordedAt.UTC().Format(time.RFC3339)),
								)),
							)
						})
					},
				)),
			)
		},
	})
}

func field(snapshot rx.Getter[*operator.Snapshot], read func(*operator.Snapshot) string) rx.Getter[string] {
	return func(t *rx.Track) string {
		s := snapshot(t)
		if s == nil {
			return ""
		}
		return read(s)
	}
}

func yesNo(value bool) string {
	if value {
		return "Yes"
	}
	return "No"
}
