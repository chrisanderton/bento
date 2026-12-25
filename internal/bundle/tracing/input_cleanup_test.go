package tracing

import (
	"testing"
	"testing/synctest"

	"github.com/warpstreamlabs/bento/internal/component/input"
	"github.com/warpstreamlabs/bento/internal/manager/mock"
	"github.com/warpstreamlabs/bento/internal/message"
)

var inputWrappers = []struct {
	name string
	wrap func(input.Streamed) input.Streamed
}{
	{"flow", wrapWithFlowID},
	{"trace", func(i input.Streamed) input.Streamed {
		var count uint64
		return traceInput(&events{}, &count, i)
	}},
}

func TestInputWaitJoinsForwarder(t *testing.T) {
	for _, tc := range inputWrappers {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				source := &mock.Input{TChan: make(chan message.Transaction)}
				wrapped := tc.wrap(source)
				synctest.Wait() // Forwarder is parked reading its source.
				if err := wrapped.WaitForClose(t.Context()); err != nil {
					t.Fatal(err)
				}
				select {
				case _, open := <-wrapped.TransactionChan():
					if open {
						t.Error("WaitForClose returned with an open forwarding channel")
					}
				default:
					t.Error("WaitForClose returned before its forwarding worker stopped")
				}
				source.TriggerCloseNow()
				synctest.Wait()
			})
		})
	}
}
