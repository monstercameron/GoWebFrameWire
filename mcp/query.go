package mcp

import (
	"context"
	"encoding/json"
	"errors"
	"strings"

	"github.com/monstercameron/GoWebFrameWerks/rpc"
	"github.com/monstercameron/GoWebFrameWire/identity"
	wire "github.com/monstercameron/GoWebFrameWire/wire"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

const maxToolResultBytes = 1 << 20

// WithQueryTool opts a typed RPC query into MCP under a model-facing name and
// delegated scope. Args and Result define the projected MCP input and output;
// the callbacks translate them to and from the query's application types.
func WithQueryTool[Args, In, Out, Result any](
	proc *rpc.QueryDef[In, Out],
	name, scope string,
	input func(context.Context, Args) (In, error),
	output func(context.Context, Out) (Result, error),
) Option {
	return func(c *config) error {
		if c == nil || c.wire == nil || !c.wire.Binding().Active() {
			return errors.New("mcp: query tool requires an active Wire binding")
		}
		if proc == nil || *proc == (rpc.QueryDef[In, Out]{}) || input == nil || output == nil {
			return errors.New("mcp: missing query tool binding or projection")
		}
		admit, err := wire.BindAdmission(c.wire, proc)
		if err != nil {
			return err
		}
		binding := c.wire.Binding()
		install := func(server *sdk.Server) error {
			sdk.AddTool(server, &sdk.Tool{Name: name, Description: "Calls the " + name + " read query."}, func(ctx context.Context, _ *sdk.CallToolRequest, args Args) (*sdk.CallToolResult, Result, error) {
				var zero Result
				if err := ctx.Err(); err != nil {
					return nil, zero, err
				}
				principal, ok := identity.From(ctx)
				if !ok || !principal.Delegated || !hasScope(principal, scope) {
					return nil, zero, errors.New("access denied")
				}
				var projected Result
				err := admit(ctx, func(ctx context.Context) error {
					in, err := input(ctx, args)
					if err != nil {
						return err
					}
					out, err := rpc.Invoke[In, Out](ctx, binding, proc, in)
					if err != nil {
						return err
					}
					projected, err = output(ctx, out)
					if err != nil {
						return err
					}
					return checkResult(ctx, projected)
				})
				if err != nil {
					return nil, zero, safeToolError(ctx, err)
				}
				return nil, projected, nil
			})
			return nil
		}
		return c.registerTool(name, scope, install)
	}
}

func (c *config) registerTool(name, scope string, install func(*sdk.Server) error) error {
	if name == "" || strings.TrimSpace(name) != name || strings.HasPrefix(strings.ToLower(name), "fw_") || scope == "" || strings.TrimSpace(scope) != scope {
		return errors.New("mcp: invalid tool name or scope")
	}
	if c.tools == nil {
		c.tools = make(map[string]tool)
	}
	if _, exists := c.tools[name]; exists {
		return errors.New("mcp: duplicate tool name")
	}
	c.tools[name] = tool{scope: scope, install: install}
	return nil
}

func hasScope(p identity.Principal, scope string) bool {
	for _, candidate := range p.Scopes {
		if candidate == scope {
			return true
		}
	}
	return false
}

func checkResult[T any](ctx context.Context, value T) error {
	encoded, err := json.Marshal(value)
	if err != nil || len(encoded) > maxToolResultBytes {
		return errors.New("tool result unavailable")
	}
	return ctx.Err()
}

func safeToolError(ctx context.Context, cause error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if errors.Is(cause, context.Canceled) {
		return context.Canceled
	}
	if errors.Is(cause, context.DeadlineExceeded) {
		return context.DeadlineExceeded
	}
	return errors.New("tool failed")
}
