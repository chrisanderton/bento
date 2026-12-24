package aws

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/cloudwatch"
)

func TestCloudWatchConcurrentCloseJoinsFinalFlush(t *testing.T) {
	client := &cleanupCloudWatchClient{entered: make(chan struct{}), release: make(chan struct{})}
	cw := cwmMock(client)
	cw.ctx, cw.cancel = context.WithCancel(t.Context())
	t.Cleanup(cw.cancel)
	var release sync.Once
	unblock := func() { release.Do(func() { close(client.release) }) }
	t.Cleanup(unblock)
	cw.NewCounterCtor("probe")().Incr(1)
	// Cancel the upload at release. A caller that skips the active flush
	// will return nil instead of the upload error.
	want := errors.New("final upload failed")
	client.err = want
	client.cancel = cw.cancel
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	results := make(chan error, 2)
	go func() { results <- cw.Close(ctx) }()
	select {
	case <-client.entered:
	case <-ctx.Done():
		t.Fatal("final upload did not start")
	}
	started := make(chan struct{})
	go func() {
		close(started)
		results <- cw.Close(ctx)
	}()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("second caller did not start")
	}
	unblock()
	for range 2 {
		select {
		case err := <-results:
			if !errors.Is(err, want) {
				t.Errorf("concurrent Close = %v, want %v", err, want)
			}
		case <-ctx.Done():
			t.Fatal("Close did not finish after upload release")
		}
	}
	if err := cw.Close(ctx); !errors.Is(err, want) {
		t.Errorf("repeated Close = %v, want %v", err, want)
	}
	if got := client.calls.Load(); got != 1 {
		t.Errorf("Final uploads = %d, want exactly one", got)
	}
}

func TestCloudWatchCloseRetainsFinalFlushError(t *testing.T) {
	want := context.Canceled
	client := &cleanupCloudWatchClient{entered: make(chan struct{}), release: make(chan struct{}), err: want}
	close(client.release)
	cw := cwmMock(client)
	cw.ctx, cw.cancel = context.WithCancel(t.Context())
	t.Cleanup(cw.cancel)
	cw.NewCounterCtor("probe")().Incr(1)
	// CloudWatch logs ordinary upload errors but returns cancellation errors.
	// Preserve that existing distinction rather than changing exporter policy.
	cw.cancel()
	for range 2 {
		if err := cw.Close(t.Context()); !errors.Is(err, want) {
			t.Errorf("Close(failed final upload) = %v, want retained upload error", err)
		}
	}
}

type cleanupCloudWatchClient struct {
	entered chan struct{}
	release chan struct{}
	calls   atomic.Int32
	cancel  context.CancelFunc
	err     error
}

func (c *cleanupCloudWatchClient) PutMetricData(ctx context.Context, _ *cloudwatch.PutMetricDataInput, _ ...func(*cloudwatch.Options)) (*cloudwatch.PutMetricDataOutput, error) {
	if c.calls.Add(1) == 1 {
		close(c.entered)
	}
	select {
	case <-c.release:
		if c.cancel != nil {
			c.cancel()
		}
		return nil, c.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}
