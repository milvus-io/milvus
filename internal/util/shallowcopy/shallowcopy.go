package shallowcopy

import (
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// Message copies a generated protobuf into a new message of the same type.
// A typed nil source has no populated fields.
// Bytes, repeated fields, submessages and unknown fields remain read-only and
// shared. Callers can replace top-level fields without modifying the source.
func Message[T proto.Message](src T) T {
	from := src.ProtoReflect()
	to := from.New()
	from.Range(func(field protoreflect.FieldDescriptor, value protoreflect.Value) bool {
		to.Set(field, value)
		return true
	})
	to.SetUnknown(from.GetUnknown())
	return to.Interface().(T)
}
