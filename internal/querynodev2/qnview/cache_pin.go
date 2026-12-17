package qnview

import (
	"context"
	"sync"

	"github.com/milvus-io/milvus/internal/querynodev2/segments"
)

// A cache pin is revoked independently of the lifetime of a serving view.
// A successor can share a read of the same load version, so normal view
// retirement must only drop its reference, never revoke protection.
type viewCachePin struct {
	ctx      context.Context
	cancel   context.CancelFunc
	mu       sync.Mutex
	releases []func()
}

func newViewCachePin() *viewCachePin {
	ctx, cancel := context.WithCancel(context.Background())
	return &viewCachePin{ctx: ctx, cancel: cancel}
}

func (p *viewCachePin) revoked() bool { return p != nil && p.ctx.Err() != nil }

// Do not launch one goroutine per segment on large collections. The release
// function is shared with the read state and may also run on retirement.
func (p *viewCachePin) revoke() {
	p.cancel()
	p.mu.Lock()
	releases := p.releases
	p.releases = nil
	p.mu.Unlock()
	if len(releases) > 0 {
		go func() {
			for _, release := range releases {
				release()
			}
		}()
	}
}

func (p *viewCachePin) track(read segments.ReadState) {
	if p == nil {
		return
	}
	if owner, ok := read.(interface{ CachePinRelease() func() }); ok {
		if release := owner.CachePinRelease(); release != nil {
			p.mu.Lock()
			if p.revoked() {
				go release()
			} else {
				p.releases = append(p.releases, release)
			}
			p.mu.Unlock()
		}
	}
}
