package walimpls

import (
	"context"
	"io"
	"os"
	"os/exec"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type frameworkTestWAL struct{ WALImpls }

func (*frameworkTestWAL) Append(context.Context, message.MutableMessage) (message.MessageID, error) {
	panic("patch with mockey")
}

func (*frameworkTestWAL) Read(context.Context, ReadOption) (ScannerImpls, error) {
	panic("patch with mockey")
}

type frameworkTestScanner struct{ ScannerImpls }

func (*frameworkTestScanner) Chan() <-chan message.ImmutableMessage { panic("patch with mockey") }
func (*frameworkTestScanner) Name() string                          { return "test" }
func (*frameworkTestScanner) Close() error                          { return nil }

type frameworkTestBuilder struct {
	opener OpenerImpls
	err    error
}

func (frameworkTestBuilder) Name() message.WALName         { return message.WALNameTest }
func (b frameworkTestBuilder) Build() (OpenerImpls, error) { return b.opener, b.err }

type frameworkTestOpener struct{ err error }

func (o frameworkTestOpener) Open(context.Context, *OpenOption) (WALImpls, error) { return nil, o.err }
func (frameworkTestOpener) Close()                                                {}

func TestFrameworkStopsOnSetupFailure(t *testing.T) {
	builders := map[string]frameworkTestBuilder{
		"build": {err: context.DeadlineExceeded},
		"open":  {opener: frameworkTestOpener{err: context.DeadlineExceeded}},
	}
	if name := os.Getenv("MILVUS_TEST_WALIMPLS_SETUP_FAILURE"); name != "" {
		NewWALImplsTestFramework(t, 10, builders[name]).Run()
		return
	}
	for name := range builders {
		t.Run(name, func(t *testing.T) {
			cmd := exec.Command(os.Args[0], "-test.run=^TestFrameworkStopsOnSetupFailure$", "-test.count=1") // #nosec G204 G702 -- Re-exec this test binary with a fixed filter.
			cmd.Env = append(os.Environ(), "MILVUS_TEST_WALIMPLS_SETUP_FAILURE="+name)
			output, err := cmd.CombinedOutput()
			var exitErr *exec.ExitError
			require.ErrorAs(t, err, &exitErr, "%s", output)
			require.Contains(t, string(output), context.DeadlineExceeded.Error())
			require.NotContains(t, string(output), "panic:")
		})
	}
}

func TestFrameworkAppendReturnsWriterError(t *testing.T) {
	failure := merr.WrapErrServiceUnavailable("test writer rejected append")
	patch := mockey.Mock((*frameworkTestWAL).Append).Return(nil, failure).Build()
	t.Cleanup(func() { patch.UnPatch() })
	f := &testOneWALImplsFramework{t: t, messageCount: 10}
	messages, err := f.testAppend(t.Context(), &frameworkTestWAL{})
	require.ErrorIs(t, err, failure)
	require.Nil(t, messages)
}

func TestFrameworkReadStopsWithoutExpectedMessages(t *testing.T) {
	for _, closed := range []bool{false, true} {
		name := "canceled"
		if closed {
			name = "closed"
		}
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			entries := make(chan message.ImmutableMessage)
			if closed {
				close(entries)
			}
			read := mockey.Mock((*frameworkTestWAL).Read).To(func(context.Context, ReadOption) (ScannerImpls, error) {
				if !closed {
					cancel()
				}
				return &frameworkTestScanner{}, nil
			}).Build()
			t.Cleanup(func() { read.UnPatch() })
			ch := mockey.Mock((*frameworkTestScanner).Chan).Return((<-chan message.ImmutableMessage)(entries)).Build()
			t.Cleanup(func() { ch.UnPatch() })
			f := &testOneWALImplsFramework{t: t, messageCount: 10}
			_, err := f.testRead(ctx, &frameworkTestWAL{}, "test")
			if closed {
				require.ErrorIs(t, err, io.ErrUnexpectedEOF)
			} else {
				require.ErrorIs(t, err, context.Canceled)
			}
		})
	}
}
