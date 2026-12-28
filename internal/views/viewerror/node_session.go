package viewerror

import "context"

// LocalClientError identifies failures before dispatch or during local shutdown.
// Unwrap keeps the existing error visible to callers outside the query router.
type LocalClientError struct{ Cause error }

func (e *LocalClientError) Error() string { return e.Cause.Error() }
func (e *LocalClientError) Unwrap() error { return e.Cause }

// NodeSessionUnavailable is client-local metadata, never a wire error. Changed
// belongs to the QN picker revision captured before dispatch, so a picker update
// racing with an RPC failure cannot be missed. Unwrap preserves the RPC cause.
type NodeSessionUnavailable struct {
	NodeID  int64
	Cause   error
	Changed <-chan struct{}
	// Gone requires observing this exact session disappear from discovery.
	// A missing picker entry alone is not sufficient evidence.
	Gone bool
	// Removal is canceled if discovery sees this NodeID again. Its identity
	// distinguishes consecutive removals even when a late RPC races an update.
	Removal context.Context
}

func (e *NodeSessionUnavailable) Error() string { return e.Cause.Error() }
func (e *NodeSessionUnavailable) Unwrap() error { return e.Cause }
