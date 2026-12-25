package output

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/warpstreamlabs/bento/internal/component"
)

// A processor constructor can fail before the output receives Consume. Its
// already-created single-payload adapter must still release the underlying writer.
func TestNotBatchedCloseBeforeConsume(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		writer := &mockNBWriter{t: t}
		out, err := NewAsyncWriter("probe", 1, writer, component.NoopObservability())
		if err != nil {
			t.Fatal(err)
		}
		wrapped := OnlySinglePayloads(out)
		wrapped.TriggerCloseNow()
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := wrapped.WaitForClose(ctx); err != nil {
			t.Errorf("unstarted adapter WaitForClose = %v, want completed cleanup", err)
		}
		writer.mut.Lock()
		closed := writer.closeCalled
		writer.mut.Unlock()
		if !closed {
			t.Error("unstarted adapter did not close its writer")
		}
	})
}
