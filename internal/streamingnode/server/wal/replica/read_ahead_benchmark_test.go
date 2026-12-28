package replica

import (
	"crypto/rand"
	"strconv"
	"testing"

	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
)

func blockMessage(tick uint64, vc string, payload []byte) message.ImmutableMessage {
	return message.NewMutableMessageBeforeAppend(payload, map[string]string{"_vc": vc}).
		WithTimeTick(tick).WithLastConfirmedUseMessageID().
		IntoImmutableMessage(walimplstest.NewTestMessageID(int64(tick)))
}

func BenchmarkReplicaL2Read(b *testing.B) {
	for _, tc := range []struct {
		name      string
		size      int
		filter    string
		clustered bool
	}{
		{"Promote1MB", 1 << 20, "", false},
		{"Promote1KB", 1 << 10, "", false},
		{"OneOfTenMixed1KB", 1 << 10, "vc0", false},
		{"OneOfTenClustered1KB", 1 << 10, "vc0", true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			buf := NewBuffer(0, WithL1MaxBytes(0), WithL2Config(b.TempDir(), 64<<20, 128<<20))
			defer buf.Close()
			// Ten batches of 3 MiB each, one block per batch. No RangeReader:
			// a skipped spill or an incomplete read must fail the benchmark.
			payload := make([]byte, tc.size)
			rand.Read(payload)
			var tick uint64
			for group := range 10 {
				batch := make([]message.ImmutableMessage, (3<<20)/tc.size)
				for i := range batch {
					vc := int(tick % 10)
					if tc.clustered {
						vc = group
					}
					tick++
					batch[i] = blockMessage(tick, "vc"+strconv.Itoa(vc), payload)
				}
				buf.Observe(batch, tick)
				buf.disk.pending.Wait()
			}
			if len(buf.disk.segments) != 1 || len(buf.disk.segments[0].blocks) != 10 {
				b.Fatal("incomplete spill")
			}
			expected := int(tick)
			if tc.filter != "" {
				expected /= 10
			}
			b.ReportAllocs()
			b.SetBytes(int64(tick) * int64(tc.size))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				c, _, err := buf.Pin(tc.filter == "")
				if err != nil {
					b.Fatal(err)
				}
				var got []message.ImmutableMessage
				if tc.filter == "" {
					got, err = c.TakeAvailable(b.Context())
				} else {
					got, err = c.Window(b.Context(), tick, tc.filter)
				}
				c.Close()
				if err != nil || len(got) != expected {
					b.Fatalf("got %d messages, want %d, err %v", len(got), expected, err)
				}
			}
			b.StopTimer()
			b.ReportMetric(float64(expected*tc.size*b.N)/b.Elapsed().Seconds()/1e6, "returned-MB/s")
		})
	}
}

func BenchmarkReplicaL2Flush(b *testing.B) {
	buf := NewBuffer(0, WithL1MaxBytes(0), WithL2Config(b.TempDir(), 64<<20, 128<<20))
	defer buf.Close()
	payload := make([]byte, 1<<20)
	rand.Read(payload)
	batch := make([]message.ImmutableMessage, 6)
	var tick uint64
	b.SetBytes(int64(len(batch) * len(payload)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		for j := range batch {
			tick++
			batch[j] = blockMessage(tick, "vc", payload)
		}
		b.StartTimer()
		buf.Observe(batch, tick)
		buf.disk.pending.Wait()
		b.StopTimer()
		if len(buf.disk.segments) == 0 || buf.disk.segments[len(buf.disk.segments)-1].through != tick {
			b.Fatal("lost spill batch")
		}
	}
}
