// Command fw-wire is the installed machine adapter for Wire operations invoked by fw.
package main

import (
	"context"
	jsonv1 "encoding/json"
	jsonv2 "encoding/json/v2"
	"errors"
	"io"
	"os"
	"strings"
	"time"

	"github.com/monstercameron/GoWebFrameWire/config"
	"github.com/monstercameron/GoWebFrameWire/internal/fwbridge"
	"github.com/monstercameron/GoWebFrameWire/providers/sql/internal/fwmigrate"
)

const maxDocumentBytes = 1 << 20

type envelope struct {
	Version int    `json:"version"`
	OK      bool   `json:"ok"`
	Data    any    `json:"data,omitempty"`
	Error   string `json:"error,omitempty"`
}

type statusRequest struct {
	URL           string `json:"url"`
	ApplicationID string `json:"applicationID"`
}

type appliedResult struct {
	Applied bool `json:"applied"`
}

func main() {
	if len(os.Args) == 1 {
		os.Exit(runGatewayProcess(os.Stdin, os.Stderr))
	}
	os.Exit(run(os.Args[1:], os.Stdin, os.Stdout, os.LookupEnv))
}

func run(args []string, stdin io.Reader, stdout io.Writer, lookupEnv func(string) (string, bool)) int {
	if len(args) != 2 || args[0] != "v1" || !supportedCommand(args[1]) {
		return writeResponse(stdout, envelope{Version: 1, Error: "invalid_request"}, 2)
	}

	data, err := readDocument(stdin)
	if err != nil {
		return writeResponse(stdout, envelope{Version: 1, Error: "invalid_request"}, 2)
	}

	switch args[1] {
	case "check":
		inspected, err := inspectFWDocument(data)
		if err != nil {
			return writeResponse(stdout, envelope{Version: 1, Error: "invalid_request"}, 2)
		}
		return writeResponse(stdout, envelope{Version: 1, OK: true, Data: struct {
			config.Report
			Gateway *gatewaySummary `json:"gateway,omitempty"`
		}{Report: inspected.report, Gateway: gatewaySummaryFor(inspected.gateway)}}, 0)
	case "status":
		var request statusRequest
		if err := jsonv2.Unmarshal(data, &request, jsonv2.RejectUnknownMembers(true)); err != nil {
			return writeResponse(stdout, envelope{Version: 1, Error: "invalid_request"}, 2)
		}
		token, _ := lookupEnv("WIRE_STATUS_TOKEN")
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		snapshot, err := fwbridge.Status(ctx, fwbridge.StatusConfig{
			URL: request.URL, BearerToken: token, ApplicationID: request.ApplicationID, Timeout: 10 * time.Second,
		})
		if err != nil {
			code := 1
			message := "unavailable"
			if errors.Is(err, fwbridge.ErrStatusConfig) {
				code = 2
				message = "invalid_request"
			}
			return writeResponse(stdout, envelope{Version: 1, Error: message}, code)
		}
		return writeResponse(stdout, envelope{Version: 1, OK: true, Data: snapshot}, 0)
	case "migrate-plan":
		items, err := fwmigrate.Plan(data)
		if err != nil {
			return writeResponse(stdout, envelope{Version: 1, Error: "invalid_request"}, 2)
		}
		return writeResponse(stdout, envelope{Version: 1, OK: true, Data: items}, 0)
	case "migrate-apply":
		if _, err := fwmigrate.Plan(data); err != nil {
			return writeResponse(stdout, envelope{Version: 1, Error: "invalid_request"}, 2)
		}
		dsn, ok := lookupEnv("WIRE_MIGRATION_DSN")
		if !ok || strings.TrimSpace(dsn) == "" {
			return writeResponse(stdout, envelope{Version: 1, Error: "invalid_request"}, 2)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		if err := fwmigrate.Apply(ctx, data, dsn); err != nil {
			return writeResponse(stdout, envelope{Version: 1, Error: "unavailable"}, 1)
		}
		return writeResponse(stdout, envelope{Version: 1, OK: true, Data: appliedResult{Applied: true}}, 0)
	default:
		return writeResponse(stdout, envelope{Version: 1, Error: "invalid_request"}, 2)
	}
}

func supportedCommand(command string) bool {
	switch command {
	case "check", "status", "migrate-plan", "migrate-apply":
		return true
	default:
		return false
	}
}

func readDocument(reader io.Reader) ([]byte, error) {
	if reader == nil {
		return nil, errors.New("input unavailable")
	}
	data, err := io.ReadAll(io.LimitReader(reader, maxDocumentBytes+1))
	if err != nil || len(data) == 0 || len(data) > maxDocumentBytes {
		return nil, errors.New("invalid input")
	}
	return data, nil
}

func writeResponse(writer io.Writer, response envelope, exitCode int) int {
	data, err := jsonv1.Marshal(response)
	if err != nil {
		return 1
	}
	data = append(data, '\n')
	n, err := writer.Write(data)
	if err != nil || n != len(data) {
		return 1
	}
	return exitCode
}
