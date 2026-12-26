package service_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/warpstreamlabs/bento/public/service"
)

type failingCloseProcessor struct {
	noopProc
	closes   atomic.Int64
	closeErr error
}

func (p *failingCloseProcessor) Close(context.Context) error {
	p.closes.Add(1)
	return p.closeErr
}

type processorCleanupCache struct {
	LossyCache
	closed atomic.Bool
}

func (c *processorCleanupCache) Close(context.Context) error {
	c.closed.Store(true)
	return nil
}

func TestStreamProcessorCloseErrorStillClosesCache(t *testing.T) {
	env := service.NewEnvironment()
	resource := &processorCleanupCache{}
	if err := env.RegisterCache("cache_probe", service.NewConfigSpec(), func(*service.ParsedConfig, *service.Resources) (service.Cache, error) { return resource, nil }); err != nil {
		t.Fatal(err)
	}
	want := errors.New("processor cleanup failed")
	proc := &failingCloseProcessor{closeErr: want}
	if err := env.RegisterProcessor("err_probe", service.NewConfigSpec(), func(*service.ParsedConfig, *service.Resources) (service.Processor, error) { return proc, nil }); err != nil {
		t.Fatal(err)
	}
	b := env.NewStreamBuilder()
	if err := b.SetYAML(`
http: {enabled: false}
cache_resources: [{label: probe, cache_probe: {}}]
input: {generate: {count: 1, interval: '', mapping: 'root = {}'}}
pipeline: {threads: 1, processors: [{err_probe: {}}]}
output: {drop: {}}
`); err != nil {
		t.Fatal(err)
	}
	s, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	if err := s.Run(ctx); !errors.Is(err, want) {
		t.Errorf("Run returned %v, want %v", err, want)
	}
	if !resource.closed.Load() {
		t.Error("Run returned before the cache closed")
	}
	if err := s.Stop(ctx); !errors.Is(err, want) {
		t.Errorf("Stop returned %v, want %v", err, want)
	}
	if got := proc.closes.Load(); got != 1 {
		t.Errorf("processor closed %d times, want 1", got)
	}
}
