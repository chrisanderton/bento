package service_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/warpstreamlabs/bento/public/service"
)

// An output can start its connection attempt after Consume has started the
// output loop. Keep that attempt open until the test checks connectivity.
type offlineOutput struct {
	connecting chan struct{}
	release    chan struct{}
	once       sync.Once
}

func (o *offlineOutput) Connect(ctx context.Context) error {
	o.once.Do(func() { close(o.connecting) })
	select {
	case <-o.release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
func (*offlineOutput) Write(context.Context, *service.Message) error { return nil }
func (*offlineOutput) Close(context.Context) error                   { return nil }

func TestReadinessWhileConnecting(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		output := &offlineOutput{connecting: make(chan struct{}), release: make(chan struct{})}
		env := service.NewEnvironment()
		if err := env.RegisterOutput("offline", service.NewConfigSpec(), func(*service.ParsedConfig, *service.Resources) (service.Output, int, error) { return output, 1, nil }); err != nil {
			t.Fatal(err)
		}
		b := env.NewStreamBuilder()
		if _, err := b.AddProducerFunc(); err != nil {
			t.Fatal(err)
		}
		if err := b.AddOutputYAML("offline: {}"); err != nil {
			t.Fatal(err)
		}
		stream, err := b.Build()
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("Before Run, IsReady = %t", stream.IsReady())
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- stream.Run(ctx) }()
		<-output.connecting
		synctest.Wait()
		t.Logf("While the output connects, IsReady = %t", stream.IsReady())
		close(output.release)
		synctest.Wait()
		t.Logf("After the output connects, IsReady = %t", stream.IsReady())
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		if err := stream.Stop(t.Context()); err != nil {
			t.Fatal(err)
		}
	})
}
