package status

import "github.com/cockroachdb/errors"

// appendOutcomeUnknown is a client-side outcome, not a server rejection or a
// wire code. Its cause is retained for diagnostics; callers must project the
// outcome before considering the cause's retryability.
type appendOutcomeUnknown struct {
	cause error
}

func (e *appendOutcomeUnknown) Error() string {
	return "WAL append outcome is unknown: " + e.cause.Error()
}

func (e *appendOutcomeUnknown) Unwrap() error { return e.cause }

// MarkAppendOutcomeUnknown prevents an ambiguous autocommit CAS append from
// being resent and mistaken for a definite rejection of the original write.
func MarkAppendOutcomeUnknown(err error) error {
	if err == nil {
		return nil
	}
	return &appendOutcomeUnknown{cause: err}
}

// IsAppendOutcomeUnknown reports whether an append may have succeeded.
func IsAppendOutcomeUnknown(err error) bool {
	var outcome *appendOutcomeUnknown
	return errors.As(err, &outcome)
}

// appendNotSubmitted marks a failure that proves the message was never
// persisted: the client failed before handing it off for transmission, or the
// WAL rejected it before starting to write it. A StreamingNode carries the WAL
// mark to remote producers in StreamingError.append_not_submitted.
type appendNotSubmitted struct {
	cause error
}

func (e *appendNotSubmitted) Error() string { return e.cause.Error() }

func (e *appendNotSubmitted) Unwrap() error { return e.cause }

// MarkAppendNotSubmitted tags an error returned before request submission.
func MarkAppendNotSubmitted(err error) error {
	if err == nil {
		return nil
	}
	return &appendNotSubmitted{cause: err}
}

// IsAppendNotSubmitted reports whether an append failed before submission.
func IsAppendNotSubmitted(err error) bool {
	var outcome *appendNotSubmitted
	return errors.As(err, &outcome)
}
