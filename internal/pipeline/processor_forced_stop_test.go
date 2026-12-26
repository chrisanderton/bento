package pipeline

import (
	"context"
	"testing"
	"testing/synctest"

	"github.com/warpstreamlabs/bento/internal/message"
)

func TestForcedStopAllowsProcessorCleanup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		probe := &closeContextProbe{release: make(chan struct{})}
		p := NewProcessor(probe)
		if err := p.Consume(make(chan message.Transaction)); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		p.TriggerCloseNow()
		// Let the hard-stop cancellation reach all listeners while Close waits.
		synctest.Wait()
		close(probe.release)
		if err := p.WaitForClose(t.Context()); err != nil {
			t.Fatal(err)
		}
		if !probe.closed || probe.err != nil {
			t.Errorf("Close called=%t, context error=%v, want true and nil", probe.closed, probe.err)
		}
	})
}

type closeContextProbe struct {
	release chan struct{}
	closed  bool
	err     error
}

func (*closeContextProbe) ProcessBatch(context.Context, message.Batch) ([]message.Batch, error) {
	return nil, nil
}

func (p *closeContextProbe) Close(ctx context.Context) error {
	<-p.release
	p.closed, p.err = true, ctx.Err()
	return p.err
}
