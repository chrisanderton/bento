package stream_test

import (
	"context"
	"sync/atomic"

	"github.com/warpstreamlabs/bento/internal/component"
	"github.com/warpstreamlabs/bento/internal/component/buffer"
	"github.com/warpstreamlabs/bento/internal/message"
)

type lifecycleResource struct {
	activity, closes atomic.Int64
	finished         atomic.Bool
	closeErr         error
	release          <-chan struct{}
	entered          chan struct{}
}

func (r *lifecycleResource) Close(context.Context) error {
	r.closes.Add(1)
	if r.entered != nil {
		close(r.entered)
	}
	if r.release != nil {
		<-r.release
	}
	r.finished.Store(true)
	return r.closeErr
}
func (r *lifecycleResource) Connect(context.Context) error {
	r.activity.Add(1)
	return component.ErrTypeClosed
}
func (r *lifecycleResource) Read(context.Context) (message.Batch, buffer.AckFunc, error) {
	r.activity.Add(1)
	return nil, nil, component.ErrTypeClosed
}
func (r *lifecycleResource) Write(context.Context, message.Batch, buffer.AckFunc) error {
	r.activity.Add(1)
	return nil
}
func (r *lifecycleResource) EndOfInput() {}
func (r *lifecycleResource) WriteBatch(context.Context, message.Batch) error {
	r.activity.Add(1)
	return nil
}
func (r *lifecycleResource) ProcessBatch(context.Context, message.Batch) ([]message.Batch, error) {
	r.activity.Add(1)
	return nil, nil
}
