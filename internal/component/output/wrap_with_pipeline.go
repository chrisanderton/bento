package output

import (
	"context"
	"errors"
	"slices"

	"github.com/warpstreamlabs/bento/internal/component"
	iprocessor "github.com/warpstreamlabs/bento/internal/component/processor"
	"github.com/warpstreamlabs/bento/internal/message"
)

// WithPipeline is a type that wraps both an output type and a pipeline type
// by routing the pipeline through the output, and implements the output.Type
// interface in order to act like an ordinary output.
type WithPipeline struct {
	out  Streamed
	pipe iprocessor.Pipeline
}

// WrapWithPipeline routes a processing pipeline directly into an output and
// returns a type that manages both and acts like an ordinary output.
func WrapWithPipeline(out Streamed, pipeConstructor iprocessor.PipelineConstructorFunc) (*WithPipeline, error) {
	pipe, err := pipeConstructor()
	if err != nil {
		out.TriggerCloseNow()
		return nil, errors.Join(err, out.WaitForClose(context.Background()))
	}

	return attachPipeline(out, pipe)
}

func attachPipeline(out Streamed, pipe iprocessor.Pipeline) (*WithPipeline, error) {
	if err := out.Consume(pipe.TransactionChan()); err != nil {
		out.TriggerCloseNow()
		pipe.TriggerCloseNow()
		return nil, errors.Join(err, out.WaitForClose(context.Background()), pipe.WaitForClose(context.Background()))
	}
	return &WithPipeline{
		out:  out,
		pipe: pipe,
	}, nil
}

// NewWithPipelines builds processors before opening the output. Some outputs
// only signal completion from a loop started by Consume, so a failed processor
// constructor cannot safely wait for an unstarted output.
func NewWithPipelines(newOutput func() (Streamed, error), constructors ...iprocessor.PipelineConstructorFunc) (Streamed, error) {
	if len(constructors) == 0 {
		return newOutput()
	}

	pending := make([]iprocessor.Pipeline, 0, len(constructors))
	rollback := func(err error) error {
		for _, pipe := range pending {
			pipe.TriggerCloseNow()
		}
		for _, pipe := range pending {
			err = errors.Join(err, pipe.WaitForClose(context.Background()))
		}
		return err
	}

	for _, construct := range slices.Backward(constructors) {
		pipe, err := construct()
		if err != nil {
			return nil, rollback(err)
		}
		pending = append(pending, pipe)
	}
	out, err := newOutput()
	if err != nil {
		return nil, rollback(err)
	}
	for len(pending) > 0 {
		// attachPipeline takes ownership of both arguments, even on failure.
		pipe := pending[0]
		pending = pending[1:]
		if out, err = attachPipeline(out, pipe); err != nil {
			return nil, rollback(err)
		}
	}
	return out, nil
}

//------------------------------------------------------------------------------

// Consume starts the type listening to a message channel from a
// producer.
func (i *WithPipeline) Consume(tsChan <-chan message.Transaction) error {
	return i.pipe.Consume(tsChan)
}

// ConnectionStatus returns the current status of the given component
// connection. The result is a slice in order to accommodate higher order
// components that wrap several others.
func (i *WithPipeline) ConnectionStatus() component.ConnectionStatuses {
	return i.out.ConnectionStatus()
}

//------------------------------------------------------------------------------

// TriggerCloseNow triggers a closure of this object but does not block.
func (i *WithPipeline) TriggerCloseNow() {
	i.pipe.TriggerCloseNow()
	go func() {
		_ = i.pipe.WaitForClose(context.Background())
		i.out.TriggerCloseNow()
	}()
}

// WaitForClose is a blocking call to wait until the object has finished closing
// down and cleaning up resources.
func (i *WithPipeline) WaitForClose(ctx context.Context) error {
	return i.out.WaitForClose(ctx)
}
