package native

import (
	"os"
	"testing"
)

// Native storage singletons retain their first root for the process lifetime.
var nativeStorageRoot string

func TestMain(m *testing.M) {
	var err error
	nativeStorageRoot, err = os.MkdirTemp("", "predicate-native-")
	if err != nil {
		panic(err)
	}
	code := m.Run()
	if err := os.RemoveAll(nativeStorageRoot); err != nil {
		panic(err)
	}
	os.Exit(code)
}
