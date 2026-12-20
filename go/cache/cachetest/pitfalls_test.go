package cachetest

import (
	"context"
	"sync"
	"testing"

	"github.com/codefly-dev/interface-cache/go/cache"
)

// Without a shared lease the stack primes the shared generation with Set.
// Memory then notifies other subscribers synchronously, including any reader
// already listening when the scenario sets up the old generation.
type notifyingMemory struct{ *cache.Memory }

func (m notifyingMemory) Capabilities() cache.Capabilities {
	caps := m.Memory.Capabilities()
	caps.Leases = false
	return caps
}

func TestStaleRefillReaderDoesNotHearSetup(t *testing.T) {
	stores := map[string]*cache.Memory{}
	h := Harness{New: func(t *testing.T, ns string) cache.Layer {
		if stores[ns] == nil {
			stores[ns] = cache.NewMemory()
		}
		layer, rec := record(notifyingMemory{stores[ns].Share()})
		client := newFaulty(layer)
		var first sync.Once
		client.afterGet = func(_ context.Context, key string) {
			if key == cache.GenerationKey("k") {
				first.Do(func() {
					if rec.heardAll([]string{key}) {
						t.Error("setup already satisfied the invalidation wait before the first generation read")
					}
				})
			}
		}
		return client
	}}
	runStaleRefill(t, h, notifyingMemory{cache.NewMemory()}.Capabilities())
}
