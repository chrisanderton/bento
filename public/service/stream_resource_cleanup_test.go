package service_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/warpstreamlabs/bento/public/service"
)

func TestStreamResourceStopDeadlineRecognition(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		resource := &startupCleanupCache{}
		release := make(chan struct{})
		releaseOnce := sync.OnceFunc(func() { close(release) })
		var closeCause error
		resource.beforeClose = func(ctx context.Context) error {
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				closeCause = ctx.Err()
				return closeCause
			}
		}
		env := service.NewEnvironment()
		if err := env.RegisterCache("deadline_probe", service.NewConfigSpec(), func(*service.ParsedConfig, *service.Resources) (service.Cache, error) {
			return resource, nil
		}); err != nil {
			t.Fatal(err)
		}
		builder := env.NewStreamBuilder()
		// A new service builder already disables HTTP. SetYAML with only
		// that field would also introduce default stdin/stdout components.
		if _, err := builder.AddProducerFunc(); err != nil {
			t.Fatal(err)
		}
		if err := builder.AddCacheYAML("label: held\ndeadline_probe: {}"); err != nil {
			t.Fatal(err)
		}
		if err := builder.AddOutputYAML("drop: {}"); err != nil {
			t.Fatal(err)
		}
		stream, err := builder.Build()
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			releaseOnce()
			if err := stream.Stop(context.Background()); err != nil {
				t.Errorf("Stop(probe cleanup) = %v, want nil", err)
			}
		})
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- stream.Run(ctx) }()
		<-stream.Initialized()
		cancel() // Join Run before supplying Stop its own deadline, as managed Run does.
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Errorf("Run(idle producer, cancelled) = %v, want context.Canceled", err)
		}
		stopCtx, cancelStop := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancelStop()
		started := time.Now()
		err = stream.Stop(stopCtx)
		if elapsed := time.Since(started); elapsed != 5*time.Second || !errors.Is(closeCause, context.DeadlineExceeded) || resource.closed.Load() {
			t.Errorf("Stop(held cache) elapsed=%s, resource cause=%v, closed=%t; want 5s, DeadlineExceeded, false", elapsed, closeCause, resource.closed.Load())
		}
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("Stop(held cache, expired 5s budget) = %v; errors.Is(DeadlineExceeded)=false, want recognizable deadline for caller completion join", err)
		}
		joined := make(chan error, 1)
		go func() { joined <- stream.Stop(context.Background()) }()
		synctest.Wait()
		select {
		case err := <-joined:
			t.Errorf("Stop(held resource, fresh join) = %v, want pending", err)
		default:
		}
		releaseOnce()
		if err := <-joined; err != nil || !resource.closed.Load() {
			t.Errorf("Stop(released resource) = %v, closed=%t; want nil and true", err, resource.closed.Load())
		}
		t.Logf("resource deadline observed=%t; returned error preserves deadline=%t; explicit later join completed=%t", errors.Is(closeCause, context.DeadlineExceeded), errors.Is(err, context.DeadlineExceeded), resource.closed.Load())
	})
}

func TestStreamResourceCleanupPreservesFailure(t *testing.T) {
	stream, resource, _ := newStartupCleanupStream(t, nil)
	failure := errors.New("cache cleanup failed")
	resource.beforeClose = func(context.Context) error { return failure }
	t.Cleanup(func() {
		resource.beforeClose = nil
		if err := stream.Stop(context.Background()); err != nil {
			t.Errorf("Stop(after resource becomes closable) = %v, want nil", err)
		}
	})
	err := stream.Run(t.Context())
	if !errors.Is(err, failure) {
		t.Fatalf("Run(resource failure) = %v, want original cause", err)
	}
	if got, want := err.Error(), "resource 'probe' failed to cleanly shutdown: cache cleanup failed"; got != want {
		t.Errorf("Run(resource failure) text = %q, want unchanged %q", got, want)
	}
	if resource.closed.Load() {
		t.Error("failed resource cleanup reported completion")
	}
}
