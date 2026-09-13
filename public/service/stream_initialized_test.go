package service_test

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/warpstreamlabs/bento/public/service"
)

func TestStreamInitializedAfterWiring(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		constructed := make(chan struct{})
		releaseConstructor := make(chan struct{})
		mux := &initializationMux{wired: make(chan struct{}), release: make(chan struct{})}
		env := service.NewEnvironment()
		if err := env.RegisterOutput("initialization_output", service.NewConfigSpec(), func(*service.ParsedConfig, *service.Resources) (service.Output, int, error) {
			close(constructed)
			<-releaseConstructor
			return &initializationOutput{}, 1, nil
		}); err != nil {
			t.Fatal(err)
		}
		builder := env.NewStreamBuilder()
		if _, err := builder.AddProducerFunc(); err != nil {
			t.Fatal(err)
		}
		if err := builder.AddOutputYAML("initialization_output: {}"); err != nil {
			t.Fatal(err)
		}
		builder.SetHTTPMux(mux)
		stream, err := builder.Build()
		if err != nil {
			t.Fatal(err)
		}
		signal := stream.Initialized()
		if signal == nil {
			t.Fatal("Initialized(before Run) = nil, want allocated channel")
		}
		assertNotInitialized(t, stream)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- stream.Run(ctx) }()
		<-constructed
		assertNotInitialized(t, stream)
		close(releaseConstructor)
		<-mux.wired // /ready registration occurs after output.Consume returns.
		assertNotInitialized(t, stream)
		close(mux.release)
		<-signal
		if stream.Initialized() != signal {
			t.Error("Initialized(after success) changed channel identity")
		}
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Errorf("Run(cancelled) = %v, want context.Canceled", err)
		}
		if err := stream.Stop(context.Background()); err != nil {
			t.Errorf("Stop(initialized) = %v, want nil", err)
		}
		select {
		case <-stream.Initialized():
		default:
			t.Error("Initialized(after Stop) reopened, want historical success")
		}
	})
}

func TestStreamInitializedConstructionFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		want := errors.New("construction failed")
		env := service.NewEnvironment()
		if err := env.RegisterOutput("initialization_failure", service.NewConfigSpec(), func(*service.ParsedConfig, *service.Resources) (service.Output, int, error) {
			return nil, 1, want
		}); err != nil {
			t.Fatal(err)
		}
		builder := env.NewStreamBuilder()
		if _, err := builder.AddProducerFunc(); err != nil {
			t.Fatal(err)
		}
		if err := builder.AddOutputYAML("initialization_failure: {}"); err != nil {
			t.Fatal(err)
		}
		stream, err := builder.Build()
		if err != nil {
			t.Fatal(err)
		}
		if err := stream.Run(t.Context()); !errors.Is(err, want) {
			t.Errorf("Run(failed construction) = %v, want %v", err, want)
		}
		assertNotInitialized(t, stream)
		if err := stream.Stop(t.Context()); err != nil {
			t.Errorf("Stop(failed construction) = %v, want nil", err)
		}
		assertNotInitialized(t, stream)
	})
}

func TestStreamInitializedPreservesAsynchronousConsumer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		entered := make(chan struct{})
		release := make(chan struct{})
		builder := service.NewStreamBuilder()
		push, err := builder.AddProducerFunc()
		if err != nil {
			t.Fatal(err)
		}
		if err := builder.AddConsumerFunc(func(context.Context, *service.Message) error {
			close(entered)
			<-release
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		stream, err := builder.Build()
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done, pushed := make(chan error, 1), make(chan error, 1)
		go func() { done <- stream.Run(ctx) }()
		<-stream.Initialized()
		go func() { pushed <- push(context.Background(), service.NewMessage([]byte("one"))) }()
		<-entered
		cancel()
		// Run must still observe cancellation while the function consumer is
		// blocked. Moving onStart into the Run goroutine would deadlock here.
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Errorf("Run(held consumer, cancelled) = %v, want context.Canceled", err)
		}
		close(release)
		if err := <-pushed; err != nil {
			t.Errorf("push(released consumer) = %v, want successful delivery", err)
		}
		if err := stream.Stop(context.Background()); err != nil {
			t.Errorf("Stop(released consumer) = %v, want nil", err)
		}
	})
}

func TestStreamInitializedPreservesNaturalCompletionCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		stream, resource, _ := newStartupCleanupStream(t, nil)
		closing, release := make(chan struct{}), make(chan struct{})
		var once sync.Once
		resource.beforeClose = func(ctx context.Context) error {
			once.Do(func() { close(closing) })
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- stream.Run(ctx) }()
		<-closing // A finite pipeline reached native self-stop before cancellation.
		select {
		case <-stream.Initialized():
		default:
			t.Error("Initialized(natural completion) is open, want successful wiring")
		}
		cancel()
		// Resource cleanup errors are opaque in the existing native API. This
		// preservation test checks interrupted cleanup, not a new error chain.
		if err := <-done; err == nil || resource.closed.Load() {
			t.Errorf("Run(cancellation during self-stop) = %v, closed=%t; want cleanup error and false", err, resource.closed.Load())
		}
		joined := make(chan error, 1)
		go func() { joined <- stream.Stop(context.Background()) }()
		synctest.Wait()
		select {
		case err := <-joined:
			t.Errorf("Stop(held self-stop cleanup) returned %v, want pending", err)
		default:
		}
		close(release)
		if err := <-joined; err != nil || !resource.closed.Load() {
			t.Errorf("Stop(released self-stop cleanup) = %v, closed=%t; want nil and true", err, resource.closed.Load())
		}
	})
}

func assertNotInitialized(t *testing.T, stream *service.Stream) {
	t.Helper()
	select {
	case <-stream.Initialized():
		t.Error("Initialized(before successful construction) closed, want open")
	default:
	}
}

type initializationMux struct {
	wired   chan struct{}
	release chan struct{}
}

func (m *initializationMux) HandleFunc(path string, _ func(http.ResponseWriter, *http.Request)) {
	if path == "/ready" {
		close(m.wired)
		<-m.release
	}
}

type initializationOutput struct{}

func (*initializationOutput) Connect(context.Context) error                 { return nil }
func (*initializationOutput) Write(context.Context, *service.Message) error { return nil }
func (*initializationOutput) Close(context.Context) error                   { return nil }
