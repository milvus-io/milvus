// Command running_requests_management runs a single native Go management RPC for L3 tests.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/milvus-io/milvus/client/v3/milvusclient"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run() error {
	var input struct {
		URI, Token, Action, Collection, User, Reason, DB string
		IDs                                              []string
	}
	if err := json.NewDecoder(os.Stdin).Decode(&input); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	app, err := milvusclient.New(ctx, &milvusclient.ClientConfig{Address: input.URI, APIKey: input.Token})
	if err != nil {
		return err
	}
	defer app.Close(ctx)
	var result any
	switch input.Action {
	case "list":
		result, err = app.ListRunningRequests(ctx, milvusclient.NewListRunningRequestsOption().
			WithCollectionName(input.Collection).WithUser(input.User).WithDBName(input.DB))
	case "cancel":
		result, err = app.CancelRequests(ctx, milvusclient.NewCancelRequestsOption(input.IDs...).
			WithReason(input.Reason).WithUser(input.User))
	default:
		return fmt.Errorf("unsupported action %q", input.Action)
	}
	output := json.NewEncoder(os.Stdout)
	if err != nil {
		var coded interface{ Code() int32 }
		if errors.As(err, &coded) {
			return output.Encode(map[string]any{"code": coded.Code(), "message": err.Error()})
		}
		return err
	}
	return output.Encode(struct {
		Code   int
		Result any
	}{0, result})
}
