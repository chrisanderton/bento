package stream_test

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"

	"github.com/warpstreamlabs/bento/internal/message"
	"github.com/warpstreamlabs/bento/internal/pipeline"
)

func TestStartedProcessorClosesRemainingChildrenAfterError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		closeErr := errors.New("first processor cleanup failed")
		first := &chainCloseProbe{closeErr: closeErr}
		second := &chainCloseProbe{}
		layer := pipeline.NewProcessor(first, second)
		messages := make(chan message.Transaction)
		if err := layer.Consume(messages); err != nil {
			t.Fatal(err)
		}
		close(messages)
		synctest.Wait()
		err := layer.WaitForClose(context.Background())
		if got := second.closes; got != 1 {
			t.Errorf("second processor Close calls = %d after first cleanup error, want 1", got)
		}
		if !errors.Is(err, closeErr) {
			t.Errorf("WaitForClose(after processor cleanup error) = %v, want original cleanup error", err)
		}
	})
}

type chainCloseProbe struct {
	closes   int
	closeErr error
}

func (*chainCloseProbe) ProcessBatch(context.Context, message.Batch) ([]message.Batch, error) {
	return nil, errors.New("unexpected message")
}

func (p *chainCloseProbe) Close(context.Context) error {
	p.closes++
	return p.closeErr
}
