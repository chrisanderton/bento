package service

import (
	"context"
	"errors"
	"sync"
	"time"

	"go.opentelemetry.io/otel/trace"

	"github.com/Jeffail/shutdown"

	"github.com/warpstreamlabs/bento/internal/api"
	"github.com/warpstreamlabs/bento/internal/component/metrics"
	"github.com/warpstreamlabs/bento/internal/log"
	"github.com/warpstreamlabs/bento/internal/manager"
	"github.com/warpstreamlabs/bento/internal/stream"
)

// Stream executes a full Bento stream and provides methods for performing
// status checks, terminating the stream, and blocking until the stream ends.
type Stream struct {
	strm        *stream.Type
	httpAPI     *api.Type
	strmMut     sync.Mutex
	hasRun      bool
	shutSig     *shutdown.Signaller
	onStart     func()
	initialized chan struct{}

	conf   stream.Config
	mgr    *manager.Type
	stats  metrics.Type
	tracer trace.TracerProvider
	logger log.Modular
}

func newStream(
	conf stream.Config,
	httpAPI *api.Type,
	mgr *manager.Type,
	stats metrics.Type,
	tracer trace.TracerProvider,
	logger log.Modular,
	onStart func(),
) *Stream {
	return &Stream{
		conf:        conf,
		httpAPI:     httpAPI,
		mgr:         mgr,
		stats:       stats,
		tracer:      tracer,
		logger:      logger,
		shutSig:     shutdown.NewSignaller(),
		onStart:     onStart,
		initialized: make(chan struct{}),
	}
}

// Run attempts to start the stream pipeline and blocks until either the stream
// has gracefully come to a stop, or the provided context is cancelled.
// A Stream can be run only once, including when pipeline construction fails.
// On construction failure, Run closes built resources and returns the startup
// error together with any cleanup error. Stop can retry incomplete cleanup.
func (s *Stream) Run(ctx context.Context) (err error) {
	s.strmMut.Lock()
	if s.hasRun {
		s.strmMut.Unlock()
		return errors.New("stream has already been run")
	}
	s.hasRun = true
	s.strm, err = stream.New(s.conf, s.mgr,
		stream.OptOnClose(func() {
			s.shutSig.TriggerHasStopped()
		}))
	s.strmMut.Unlock()
	if err != nil {
		// Build creates shared resources before Run constructs the pipeline.
		// A constructor error must not strand those resources behind a nil strm.
		if stopErr := s.Stop(ctx); stopErr != nil {
			return errors.Join(err, stopErr)
		}
		return err
	}

	close(s.initialized)
	if s.httpAPI != nil {
		go func() {
			_ = s.httpAPI.ListenAndServe()
		}()
	}
	go s.onStart()

	select {
	case <-s.shutSig.HasStoppedChan():
		return s.Stop(ctx)
	case <-ctx.Done():
	}
	return ctx.Err()
}

// Initialized returns a channel closed after successful pipeline construction
// and Consume wiring, before the asynchronous function consumer is launched.
// The channel is available before Run and remains open if construction fails.
// It records initialization, not current connectivity, consumer activity, or
// HTTP listener readiness. Observe Run's return separately for failure or exit.
func (s *Stream) Initialized() <-chan struct{} {
	return s.initialized
}

// StopWithin attempts to close the stream within the specified timeout period.
// Initially the attempt is graceful, but as the timeout draws close the attempt
// becomes progressively less graceful.
//
// An ungraceful shutdown increases the likelihood of processing duplicate
// messages on the next start up, but never results in dropped messages as long
// as the input source supports at-least-once delivery.
func (s *Stream) StopWithin(timeout time.Duration) error {
	ctx, done := context.WithTimeout(context.Background(), timeout)
	defer done()
	return s.Stop(ctx)
}

// Stop attempts to close the stream gracefully, but if the context is closed or
// draws near to a deadline the attempt becomes less graceful.
//
// An ungraceful shutdown increases the likelihood of processing duplicate
// messages on the next start up, but never results in dropped messages as long
// as the input source supports at-least-once delivery.
func (s *Stream) Stop(ctx context.Context) (err error) {
	s.strmMut.Lock()
	strm := s.strm
	hasRun := s.hasRun
	s.strmMut.Unlock()
	if !hasRun {
		return errors.New("stream has not been run yet")
	}

	stopStats := s.stats
	closeStats := func() error {
		if stopStats == nil {
			return nil
		}
		err := stopStats.Close()
		stopStats = nil
		return err
	}

	stopTracer := s.tracer
	closeTracer := func(ctx context.Context) error {
		if stopTracer == nil {
			return nil
		}
		if shutter, ok := stopTracer.(interface {
			Shutdown(context.Context) error
		}); ok {
			return shutter.Shutdown(ctx)
		}
		return nil
	}

	stopHTTP := s.httpAPI
	closeHTTP := func(ctx context.Context) error {
		if stopHTTP == nil {
			return nil
		}
		err := s.httpAPI.Shutdown(ctx)
		stopHTTP = nil
		return err
	}

	defer func() {
		if err == nil {
			return
		}

		// Still attempt to shut down other resources on an error, but do not
		// block.
		s.mgr.TriggerStopConsuming()
		_ = closeStats()
		_ = closeTracer(context.Background())
		_ = closeHTTP(context.Background())
	}()

	if strm != nil {
		if err = strm.Stop(ctx); err != nil && ctx.Err() != nil {
			return
		}
	}

	s.mgr.TriggerStopConsuming()
	// A failed processor close must not skip shared resource cleanup.
	managerErr := s.mgr.WaitForClose(ctx)
	if err != nil {
		return errors.Join(err, managerErr)
	}
	if managerErr != nil {
		return managerErr
	}

	if err = closeStats(); err != nil {
		return
	}

	if err = closeTracer(ctx); err != nil {
		return
	}

	err = closeHTTP(ctx)
	return
}

// IsReady returns a boolean indicating whether both the input and output layers
// of the stream are connected.
func (s *Stream) IsReady() bool {
	s.strmMut.Lock()
	strm := s.strm
	s.strmMut.Unlock()
	if strm == nil {
		return false
	}
	return strm.IsReady()
}
