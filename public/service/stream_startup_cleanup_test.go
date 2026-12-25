package service_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/warpstreamlabs/bento/public/service"
)

func TestStreamFailedStartupClosesResources(t *testing.T) {
	startupErr := errors.New("input constructor failed")
	stream, resource, attempts := newStartupCleanupStream(t, startupErr)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	if err := stream.Run(ctx); !errors.Is(err, startupErr) {
		t.Errorf("Run(failed input constructor) = %v, want original constructor error", err)
	} else if _, joined := err.(interface{ Unwrap() []error }); joined {
		t.Errorf("Run(failed input constructor, successful cleanup) error type = %T, want the unjoined constructor error", err)
	}
	if !resource.closed.Load() {
		t.Error("Run(failed input constructor) returned without closing its built cache resource")
	}
	if err := stream.Stop(ctx); err != nil {
		t.Errorf("Stop(after failed Run) = %v, want joined cleanup", err)
	}
	if err := stream.Run(ctx); err == nil {
		t.Error("Run(after failed startup cleanup) = nil, want rejection of closed stream reuse")
	}
	if got := attempts.Load(); got != 1 {
		t.Errorf("Run(repeated after failed construction) constructor attempts = %d, want 1", got)
	}
}

func newStartupCleanupStream(t *testing.T, startupErr error) (*service.Stream, *startupCleanupCache, *atomic.Int32) {
	t.Helper()
	environment := service.NewEnvironment()
	resource := &startupCleanupCache{}
	attempts := &atomic.Int32{}
	var constructed bool
	if err := environment.RegisterCache("startup_cleanup_probe", service.NewConfigSpec(), func(*service.ParsedConfig, *service.Resources) (service.Cache, error) {
		constructed = true
		return resource, nil
	}); err != nil {
		t.Fatal(err)
	}
	input := "generate: {count: 1, interval: '', mapping: 'root = {}'}"
	if startupErr != nil {
		if err := environment.RegisterInput("startup_failure_probe", service.NewConfigSpec(), func(*service.ParsedConfig, *service.Resources) (service.Input, error) {
			attempts.Add(1)
			return nil, startupErr
		}); err != nil {
			t.Fatal(err)
		}
		input = "startup_failure_probe: {}"
	}
	builder := environment.NewStreamBuilder()
	builder.SetLogger(slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err := builder.SetYAML("http: {enabled: false}\ncache_resources: [{label: probe, startup_cleanup_probe: {}}]\ninput: {" + input + "}\noutput: {drop: {}}\n"); err != nil {
		t.Fatal(err)
	}
	stream, err := builder.Build()
	if err != nil {
		t.Fatal(err)
	}
	if !constructed {
		t.Fatal("Build did not construct cache; cleanup probe is invalid")
	}
	return stream, resource, attempts
}

// This marker owns no real resources, even when testing the broken lifecycle.
type startupCleanupCache struct {
	closed      atomic.Bool
	beforeClose func(context.Context) error
}

func (c *startupCleanupCache) Get(context.Context, string) ([]byte, error) {
	return nil, service.ErrKeyNotFound
}
func (c *startupCleanupCache) Set(context.Context, string, []byte, *time.Duration) error {
	return nil
}
func (c *startupCleanupCache) Add(context.Context, string, []byte, *time.Duration) error {
	return nil
}
func (c *startupCleanupCache) Delete(context.Context, string) error { return nil }
func (c *startupCleanupCache) Close(ctx context.Context) error {
	if c.beforeClose != nil {
		if err := c.beforeClose(ctx); err != nil {
			return err
		}
	}
	c.closed.Store(true)
	return nil
}
