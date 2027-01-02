package utils

// Holds a value with explicit presence; the zero value is absent.
// Referenced data is shared rather than copied.
type Optional[T any] struct {
	// Stored value, including a possible zero value.
	value T
	// Whether a value was supplied.
	present bool
}

// Creates a present value, including zero or nil values.
func Some[T any](value T) Optional[T] {
	return Optional[T]{value: value, present: true}
}

// Returns the stored value and whether it is present.
func (o Optional[T]) Get() (T, bool) { return o.value, o.present }
