package service_test

import (
	"context"
	"sync/atomic"

	"github.com/warpstreamlabs/bento/public/service"
)

type probeInput struct {
	release    chan struct{}
	closed     chan struct{}
	closeCalls atomic.Int64
}

func (p *probeInput) Connect(context.Context) error { return nil }
func (p *probeInput) Read(ctx context.Context) (*service.Message, service.AckFunc, error) {
	select {
	case <-ctx.Done():
		return nil, nil, ctx.Err()
	case <-p.release:
		return nil, nil, service.ErrEndOfInput
	}
}
func (p *probeInput) Close(context.Context) error {
	if p.closeCalls.Add(1) == 1 {
		close(p.closed)
	}
	return nil
}

type probeOutput struct{}

func (p *probeOutput) Connect(context.Context) error                 { return nil }
func (p *probeOutput) Write(context.Context, *service.Message) error { return nil }
func (p *probeOutput) Close(context.Context) error                   { return nil }
