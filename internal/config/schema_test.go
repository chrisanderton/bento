package config

import (
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/warpstreamlabs/bento/internal/docs"
)

func TestSpecIsThreadSafe(t *testing.T) {
	t.Parallel()

	// use a loop to increase the chance of reproducing the data race
	for range 100 {
		var wg sync.WaitGroup
		goroutines := 2
		wg.Add(goroutines)
		for range goroutines {
			go func() {
				defer wg.Done()
				newSpec := Spec()
				newSpec.SetDefault(false, "http", "enabled")
			}()
		}

		wg.Wait()
	}
}

func TestSpecFieldDefaultsAndLintRules(t *testing.T) {
	first, second := Spec(), Spec()
	provider := docs.NewMappedDocsProvider()
	for _, tc := range []struct {
		path    []string
		invalid any
	}{
		{[]string{"logger", "file", "rotate_max_size_mb"}, 0},
		{[]string{"logger", "file", "rotate_max_backups"}, -1},
		{[]string{"error_handling", "log", "sampling_ratio"}, -0.5},
	} {
		t.Run(strings.Join(tc.path, "."), func(t *testing.T) {
			a, err := first.GetDocsForPath(provider, tc.path...)
			require.NoError(t, err)
			b, err := second.GetDocsForPath(provider, tc.path...)
			require.NoError(t, err)
			require.NotNil(t, a.Default)
			require.NotSame(t, a.Default, b.Default)
			require.Equal(t, a.Default, b.Default)

			ctx := docs.NewLintContext(docs.NewLintConfig(provider))
			require.Len(t, a.GetLintFunc()(ctx, 1, 1, tc.invalid), 1)
			require.Empty(t, b.GetLintFunc()(ctx, 1, 1, *b.Default))
		})
	}
}
