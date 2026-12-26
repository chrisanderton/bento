package service_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/warpstreamlabs/bento/public/service"
)

// A later constructor failure must release processors already constructed.
func TestProcessorConstructionFailureRetainsEarlierResources(t *testing.T) {
	testProcessorConstructionCleanup(t, nil)
}

func TestProcessorConstructionFailureRetainsCleanupError(t *testing.T) {
	testProcessorConstructionCleanup(t, errors.New("earlier processor cleanup failed"))
}

func testProcessorConstructionCleanup(t *testing.T, closeErr error) {
	t.Helper()
	constructionErr := errors.New("second processor construction failed")
	for _, tc := range []struct{ name, yaml string }{
		{"pipeline", "input: {probe_input: {}}\npipeline: {processors: [{counted_cleanup: {}}, {failed_cleanup: {}}]}\noutput: {probe_output: {}}\n"},
		{"input", "input: {probe_input: {}, processors: [{counted_cleanup: {}}, {failed_cleanup: {}}]}\noutput: {probe_output: {}}\n"},
		{"output", "input: {probe_input: {}}\noutput: {probe_output: {}, processors: [{counted_cleanup: {}}, {failed_cleanup: {}}]}\n"},
		{"inproc", "input: {probe_input: {}}\noutput: {inproc: sink, processors: [{counted_cleanup: {}}, {failed_cleanup: {}}]}\n"},
		{"output constructor", "input: {probe_input: {}}\noutput: {failed_output: {}, processors: [{counted_cleanup: {}}]}\n"},
		{"retry", "input: {probe_input: {}}\noutput: {retry: {output: {probe_output: {}}}, processors: [{counted_cleanup: {}}, {failed_cleanup: {}}]}\n"},
		{"batch", "input: {probe_input: {}}\noutput: {batch_output: {}, processors: [{counted_cleanup: {}}, {failed_cleanup: {}}]}\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				env := service.NewEnvironment()
				input := &probeInput{release: make(chan struct{}), closed: make(chan struct{})}
				processor := &countedCleanupProcessor{closeErr: closeErr}
				output := &countedCleanupOutput{}
				var processorBuilt, outputBuilt bool
				t.Cleanup(func() {
					// Release the input's read loop even if construction lost its owner.
					// This is fixture cleanup, not credited to Run/Stop.
					close(input.release)
					synctest.Wait()
				})
				if err := env.RegisterInput("probe_input", service.NewConfigSpec(), func(*service.ParsedConfig, *service.Resources) (service.Input, error) {
					return input, nil
				}); err != nil {
					t.Fatal(err)
				}
				if err := env.RegisterOutput("failed_output", service.NewConfigSpec(), func(*service.ParsedConfig, *service.Resources) (service.Output, int, error) {
					return nil, 0, constructionErr
				}); err != nil {
					t.Fatal(err)
				}
				if err := env.RegisterOutput("probe_output", service.NewConfigSpec(), func(*service.ParsedConfig, *service.Resources) (service.Output, int, error) {
					outputBuilt = true
					return output, 1, nil
				}); err != nil {
					t.Fatal(err)
				}
				if err := env.RegisterBatchOutput("batch_output", service.NewConfigSpec(), func(*service.ParsedConfig, *service.Resources) (service.BatchOutput, service.BatchPolicy, int, error) {
					outputBuilt = true
					return output, service.BatchPolicy{Count: 2}, 1, nil
				}); err != nil {
					t.Fatal(err)
				}
				if err := env.RegisterProcessor("counted_cleanup", service.NewConfigSpec(), func(*service.ParsedConfig, *service.Resources) (service.Processor, error) {
					processorBuilt = true
					return processor, nil
				}); err != nil {
					t.Fatal(err)
				}
				if err := env.RegisterProcessor("failed_cleanup", service.NewConfigSpec(), func(*service.ParsedConfig, *service.Resources) (service.Processor, error) {
					return nil, constructionErr
				}); err != nil {
					t.Fatal(err)
				}
				builder := env.NewStreamBuilder()
				builder.SetLogger(slog.New(slog.NewTextHandler(io.Discard, nil)))
				if err := builder.SetYAML("http: {enabled: false}\n" + tc.yaml); err != nil {
					t.Fatal(err)
				}
				stream, err := builder.Build()
				if err != nil {
					t.Fatal(err)
				}
				runErr := stream.Run(context.Background())
				if !errors.Is(runErr, constructionErr) {
					t.Errorf("Run(failed processor construction) = %v, want original construction cause", runErr)
				}
				if closeErr != nil && !errors.Is(runErr, closeErr) {
					t.Errorf("Run(failed processor construction) = %v, want cleanup cause too", runErr)
				}
				synctest.Wait()
				if !processorBuilt {
					t.Fatal("first processor was not constructed; invalid proof")
				}
				if got := processor.closes.Load(); got != 1 {
					t.Errorf("first processor Close calls = %d after %s construction failure, want 1", got, tc.name)
				}
				if got := input.closeCalls.Load(); got != 1 {
					t.Errorf("input Close calls = %d after %s construction failure, want 1", got, tc.name)
				}
				if outputBuilt {
					if got := output.closes.Load(); got != 1 {
						t.Errorf("output Close calls = %d after %s construction failure, want 1", got, tc.name)
					}
				}
			})
		})
	}
}

type countedCleanupProcessor struct {
	noopProc
	closes   atomic.Int64
	closeErr error
}

func (p *countedCleanupProcessor) Close(context.Context) error {
	p.closes.Add(1)
	return p.closeErr
}

type countedCleanupOutput struct {
	probeOutput
	closes atomic.Int64
}

func (o *countedCleanupOutput) Close(context.Context) error {
	o.closes.Add(1)
	return nil
}

func (o *countedCleanupOutput) WriteBatch(context.Context, service.MessageBatch) error {
	return errors.New("unexpected write during construction")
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
	proc := &countedCleanupProcessor{closeErr: want}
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
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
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
