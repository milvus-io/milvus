package metricsutil

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestSegmentGather(t *testing.T) {
	l := SegmentLabel{
		DatabaseName:  "db1",
		ResourceGroup: "rg1",
	}
	g := newSegmentObserver("1", l)

	r1 := NewCacheLoadRecord(l)
	g.Observe(r1)

	r2 := NewCacheEvictRecord(l)
	g.Observe(r2)

	r3 := NewQuerySegmentAccessRecord(l, "query")
	g.Observe(r3)

	r4 := NewSearchSegmentAccessRecord(l)
	g.Observe(r4)

	// test observe panic.
	assert.Panics(t, func() {
		g.Observe(&QuerySegmentAccessRecord{})
	})

	assert.False(t, g.IsExpired(time.Now().Add(-30*time.Second)))
	assert.True(t, g.IsExpired(time.Now()))

	// Clear should be ok.
	g.Clear()
}

func TestSegmentsGather(t *testing.T) {
	g := newSegmentsObserver()
	r1 := NewQuerySegmentAccessRecord(SegmentLabel{
		ResourceGroup: "rg1",
		DatabaseName:  "db1",
	}, "query")
	r1.Finish(nil)
	g.Observe(r1)
	assert.Equal(t, 1, g.segments.Len())

	r2 := NewSearchSegmentAccessRecord(SegmentLabel{
		ResourceGroup: "rg2",
		DatabaseName:  "db1",
	})
	r2.Finish(nil)
	g.Observe(r2)
	assert.Equal(t, 2, g.segments.Len())

	g.Expire(time.Now().Add(-time.Minute))
	assert.Equal(t, 2, g.segments.Len())

	g.Expire(time.Now())
	assert.Zero(t, g.segments.Len())
}

// A backward clock step makes the recorded spans negative. Counter.Add panics
// on a negative value, so the observer must never be handed one.
func TestSegmentGatherNegativeSpan(t *testing.T) {
	l := SegmentLabel{
		DatabaseName:  "db_negative_span",
		ResourceGroup: "rg_negative_span",
	}
	g := newSegmentObserver("1", l)
	defer g.Clear()

	t.Run("cache_load", func(t *testing.T) {
		r := NewCacheLoadRecord(l).WithBytes(1)
		rewindClock(&r.baseRecord)
		r.finish(nil)
		assert.NotPanics(t, func() { g.Observe(r) })
	})

	t.Run("cache_evict", func(t *testing.T) {
		r := NewCacheEvictRecord(l).WithBytes(1)
		rewindClock(&r.baseRecord)
		r.finish(nil)
		assert.NotPanics(t, func() { g.Observe(r) })
	})

	t.Run("query_access", func(t *testing.T) {
		r := NewQuerySegmentAccessRecord(l, "query")
		rewindClock(&r.baseRecord)
		r.CacheMissing()
		r.finish(nil)
		assert.NotPanics(t, func() { g.Observe(r) })
	})

	t.Run("search_access", func(t *testing.T) {
		r := NewSearchSegmentAccessRecord(l)
		rewindClock(&r.baseRecord)
		r.CacheMissing()
		r.finish(nil)
		assert.NotPanics(t, func() { g.Observe(r) })
	})

	// The whole path of a real access, through the global observer.
	t.Run("finish", func(t *testing.T) {
		r := NewSearchSegmentAccessRecord(l)
		rewindClock(&r.baseRecord)
		r.CacheMissing()
		assert.NotPanics(t, func() { r.Finish(nil) })
	})
}
