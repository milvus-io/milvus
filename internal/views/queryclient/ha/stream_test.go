package ha

import (
	"io"
	"testing"

	"github.com/stretchr/testify/require"
)

type childStream struct{ closed bool }

func (*childStream) Recv() (*int, error)      { return nil, io.EOF }
func (*childStream) Interrupt() (*int, error) { return nil, io.ErrUnexpectedEOF }
func (s *childStream) Close() error           { s.closed = true; return io.ErrUnexpectedEOF }

func TestPrimedStreamOwnership(t *testing.T) {
	for _, consume := range []bool{false, true} {
		child := &childStream{}
		first := new(int)
		closed := 0
		s := NewPrimedReduceStream(child, first, nil, func() { closed++ })
		if consume {
			got, err := s.Recv()
			require.NoError(t, err)
			require.Same(t, first, got)
			_, err = s.Recv()
			require.ErrorIs(t, err, io.EOF)
		}
		for range 2 {
			require.ErrorIs(t, s.Close(), io.ErrUnexpectedEOF)
		}
		require.True(t, child.closed)
		require.Equal(t, 1, closed)
		require.Nil(t, s.first)
		require.False(t, s.hasFirst)
		_, err := s.Recv()
		require.ErrorIs(t, err, io.ErrClosedPipe)
	}
}
