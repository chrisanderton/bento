package manager

import (
	"context"
	"errors"
	"testing"

	"github.com/warpstreamlabs/bento/internal/component/cache"
)

type closeErrorCache struct {
	cache.V1
	err error
}

func (c *closeErrorCache) Close(context.Context) error { return c.err }

func TestWaitForClosePreservesResourceError(t *testing.T) {
	for _, cause := range []error{context.DeadlineExceeded, errors.New("flush failed")} {
		t.Run(cause.Error(), func(t *testing.T) {
			m, err := New(NewResourceConfig())
			if err != nil {
				t.Fatal(err)
			}
			c := &closeErrorCache{err: cause}
			var resource cache.V1 = c
			m.caches.Add("probe", &resource)
			err = m.WaitForClose(t.Context())
			if !errors.Is(err, cause) {
				t.Errorf("errors.Is(err, %v) = false, want true", cause)
			}
			if want := "resource 'probe' failed to cleanly shutdown: " + cause.Error(); err == nil || err.Error() != want {
				t.Errorf("got %v, want %q", err, want)
			}
			c.err = nil
			if err := m.WaitForClose(t.Context()); err != nil {
				t.Fatal(err)
			}
		})
	}
}
