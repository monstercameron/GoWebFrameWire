package mcp

import (
	"context"
	"encoding/base64"
	"errors"
	"net/url"
	"path"

	"github.com/monstercameron/GoWebFrameWerks/rpc"
	"github.com/monstercameron/GoWebFrameWire/identity"
	wire "github.com/monstercameron/GoWebFrameWire/wire"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

const approvalInputKey = "approval"

type approvalReferenceKey struct{}

// ActionBinding keeps approval persistence and current resource authorization
// in the application, which owns the exact typed input and transaction.
// Prepare must check access, persist the exact input and return a fresh random
// 32-byte reference encoded with unpadded base64url. Resume must recheck access
// and verify that input exactly matches a trusted persisted request scoped to
// the principal, tenant, client, grant, action, revision and expiry. Treat the
// reference as untrusted lookup data. Resume does not consume approval; the
// action handler must atomically consume it with the business write and replay
// record, and reject mismatches, expiry, revocation and reuse.
type ActionBinding[In any] struct {
	Prepare func(context.Context, In) (string, error)
	Resume  func(context.Context, In, string) error
}

// ApprovalReference returns the opaque MCP approval reference on a resumed
// action call. The action handler must consume it atomically with its business
// write and reject expired, mismatched, revoked, or previously consumed records.
func ApprovalReference(ctx context.Context) (string, bool) {
	if ctx == nil {
		return "", false
	}
	reference, ok := ctx.Value(approvalReferenceKey{}).(string)
	return reference, ok && reference != ""
}

// WithActionTool opts a typed Werks action into MCP with URL elicitation.
// approvalPageBase is an explicit canonical HTTPS app URL; the server appends
// the opaque reference as one path segment. Client replies never establish
// approval: Resume must verify the persisted request before rpc.Invoke runs.
// Args and Result define the public tool schemas. Project fields explicitly.
func WithActionTool[Args, In, Out, Result any](
	proc *rpc.ActionDef[In, Out],
	name, scope, approvalPageBase string,
	binding ActionBinding[In],
	input func(context.Context, Args) (In, error),
	output func(context.Context, Out) (Result, error),
) Option {
	return func(c *config) error {
		if c == nil || c.wire == nil || !c.wire.Binding().Active() {
			return errors.New("mcp: action tool requires an active Wire binding")
		}
		if proc == nil || *proc == (rpc.ActionDef[In, Out]{}) || binding.Prepare == nil || binding.Resume == nil || input == nil || output == nil {
			return errors.New("mcp: missing action tool binding")
		}
		admit, err := wire.BindAdmission(c.wire, proc)
		if err != nil {
			return err
		}
		page, err := parseApprovalPageBase(approvalPageBase)
		if err != nil {
			return err
		}
		reg := c.wire.Binding()
		install := func(server *sdk.Server) error {
			sdk.AddTool(server, &sdk.Tool{Name: name, Description: "Requests approval to call the " + name + " action."}, func(ctx context.Context, req *sdk.CallToolRequest, args Args) (*sdk.CallToolResult, Result, error) {
				var zero Result
				if err := ctx.Err(); err != nil {
					return nil, zero, err
				}
				principal, ok := identity.From(ctx)
				if !ok || !principal.Delegated || !hasScope(principal, scope) {
					return nil, zero, errors.New("access denied")
				}
				if !supportsURLInput(req) {
					return nil, zero, errors.New("client does not support URL elicitation")
				}
				ref := req.Params.RequestState
				initial := ref == "" && len(req.Params.InputResponses) == 0
				if !initial {
					reply, ok := req.Params.InputResponses[approvalInputKey].(*sdk.ElicitResult)
					if !validApprovalReference(ref) || len(req.Params.InputResponses) != 1 || !ok || reply == nil || reply.Action != "accept" {
						return nil, zero, errors.New("invalid action approval continuation")
					}
				}
				var projected Result
				err := admit(ctx, func(ctx context.Context) error {
					in, err := input(ctx, args)
					if err != nil {
						return err
					}
					if initial {
						ref, err = binding.Prepare(ctx, in)
						if err != nil {
							return err
						}
						if !validApprovalReference(ref) {
							return errors.New("invalid approval reference")
						}
						return ctx.Err()
					}
					if err := binding.Resume(ctx, in, ref); err != nil {
						return err
					}
					callCtx := context.WithValue(ctx, approvalReferenceKey{}, ref)
					out, err := rpc.Invoke[In, Out](callCtx, reg, proc, in)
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
				if initial {
					return &sdk.CallToolResult{
						InputRequests: sdk.InputRequestMap{approvalInputKey: &sdk.ElicitParams{
							Mode: "url", Message: "Review and confirm this action.",
							URL: approvalPageURL(page, ref), ElicitationID: ref,
						}},
						RequestState: ref,
					}, zero, nil
				}
				return nil, projected, nil
			})
			return nil
		}
		return c.registerTool(name, scope, install)
	}
}

func parseApprovalPageBase(raw string) (*url.URL, error) {
	u, err := url.Parse(raw)
	if err != nil || !canonicalEndpoint(u) || u.String() != raw {
		return nil, errors.New("mcp: approval page base must be a canonical HTTPS URL with a clean path")
	}
	return u, nil
}

func approvalPageURL(base *url.URL, reference string) string {
	u := *base
	u.Path = path.Join(base.Path, reference)
	return u.String()
}

func validApprovalReference(reference string) bool {
	if len(reference) != base64.RawURLEncoding.EncodedLen(32) {
		return false
	}
	decoded, err := base64.RawURLEncoding.DecodeString(reference)
	return err == nil && len(decoded) == 32 && base64.RawURLEncoding.EncodeToString(decoded) == reference
}

func supportsURLInput(req *sdk.CallToolRequest) bool {
	if req == nil || req.Params == nil || req.Params.Meta == nil {
		return false
	}
	capabilities, ok := req.Params.Meta[sdk.MetaKeyClientCapabilities].(map[string]any)
	if !ok {
		return false
	}
	elicitation, ok := capabilities["elicitation"].(map[string]any)
	if !ok {
		return false
	}
	_, ok = elicitation["url"].(map[string]any)
	return ok
}
