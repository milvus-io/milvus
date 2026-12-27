package utility

import "github.com/cockroachdb/errors"

type prePersistenceError struct {
	cause error
}

func (e *prePersistenceError) Error() string {
	return e.cause.Error()
}

func (e *prePersistenceError) Unwrap() error {
	return e.cause
}

// MarkPrePersistenceError tags an error that occurred strictly before any
// physical WAL write was attempted, so upstream interceptors can safely roll
// back pre-allocated in-memory accounting.
func MarkPrePersistenceError(err error) error {
	if err == nil {
		return nil
	}
	return &prePersistenceError{cause: err}
}

// IsPrePersistenceError reports whether err was tagged as failing before any
// physical WAL persistence attempt.
func IsPrePersistenceError(err error) bool {
	var target *prePersistenceError
	return errors.As(err, &target)
}
