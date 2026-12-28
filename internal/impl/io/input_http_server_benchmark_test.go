package io

import (
	"bytes"
	"fmt"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/warpstreamlabs/bento/internal/manager/mock"
)

func BenchmarkHTTPServerMultipartMetadata(b *testing.B) {
	h := &httpServerInput{mgr: mock.NewManager()}
	for _, count := range []int{1, 2, 10} {
		var body bytes.Buffer
		w := multipart.NewWriter(&body)
		for range count {
			require.NoError(b, w.WriteField("event", "hello"))
		}
		require.NoError(b, w.Close())

		for _, tc := range []struct {
			name           string
			queryAndCookie bool
			write          bool
		}{
			{name: "plain"},
			{name: "query_and_cookie", queryAndCookie: true},
			{name: "query_and_cookie_write", queryAndCookie: true, write: true},
		} {
			b.Run(fmt.Sprintf("parts=%d/%s", count, tc.name), func(b *testing.B) {
				reader := bytes.NewReader(body.Bytes())
				req := httptest.NewRequest(http.MethodPost, "/events", reader)
				req.Header.Set("Content-Type", w.FormDataContentType())
				if tc.queryAndCookie {
					req.URL.RawQuery = "category=news"
					req.Header.Set("Cookie", "lang=en")
				}
				b.ReportAllocs()
				for b.Loop() {
					reader.Reset(body.Bytes())
					msg, err := h.extractMessageFromRequest(req)
					if err != nil || len(msg) != count {
						b.Fatalf("expected %d parts, got %d (error %v)", count, len(msg), err)
					}
					if tc.write {
						for _, p := range msg {
							p.MetaSetMut("processed", "true")
						}
					}
				}
			})
		}
	}
}
