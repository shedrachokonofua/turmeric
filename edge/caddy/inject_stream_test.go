package turmeric

import (
	"bytes"
	"compress/gzip"
	"compress/zlib"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func streamTestWriter(w http.ResponseWriter, kind decodeKind) *injectWriter {
	return &injectWriter{underlying: w, header: make(http.Header), status: 200, plan: &injectionPlan{kind: kind, insert: []byte("INJECT")}}
}

func TestStreamHugeWriteFindsEarlyHead(t *testing.T) {
	rec := httptest.NewRecorder()
	iw := streamTestWriter(rec, decodeIdentity)
	body := "<head>" + strings.Repeat("x", headScanMax*4)
	if n, err := iw.Write([]byte(body)); err != nil || n != len(body) {
		t.Fatalf("Write = %d, %v", n, err)
	}
	if err := iw.finish(); err != nil {
		t.Fatal(err)
	}
	if got := rec.Body.String(); got != "<head>INJECT"+body[6:] {
		t.Fatal("large write missed injection")
	}
	if len(iw.raw) > headScanMax {
		t.Fatal("unbounded scan buffer")
	}
}

func TestStreamPartialDeflateHeader(t *testing.T) {
	var raw bytes.Buffer
	zw := zlib.NewWriter(&raw)
	_, _ = zw.Write([]byte("<head>small</head>"))
	_ = zw.Close()
	rec := httptest.NewRecorder()
	iw := streamTestWriter(rec, decodeDeflate)
	for _, b := range raw.Bytes() {
		if _, err := iw.Write([]byte{b}); err != nil {
			t.Fatal(err)
		}
	}
	if err := iw.finish(); err != nil {
		t.Fatal(err)
	}
	if rec.Body.String() != "<head>INJECTsmall</head>" {
		t.Fatalf("body = %q", rec.Body.String())
	}
}

func TestStreamTruncatedFinalReplays(t *testing.T) {
	var raw bytes.Buffer
	zw := gzip.NewWriter(&raw)
	_, _ = zw.Write([]byte("<head>small</head>"))
	_ = zw.Close()
	body := raw.Bytes()[:raw.Len()-4]
	rec := httptest.NewRecorder()
	iw := streamTestWriter(rec, decodeGzip)
	iw.header.Set("Content-Encoding", "gzip")
	if _, err := iw.Write(body); err != nil {
		t.Fatal(err)
	}
	if err := iw.finish(); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(rec.Body.Bytes(), body) || rec.Header().Get("Content-Encoding") != "gzip" {
		t.Fatal("truncated stream was transformed")
	}
}

type streamErrorWriter struct {
	header http.Header
	err    error
}

func (w *streamErrorWriter) Header() http.Header       { return w.header }
func (w *streamErrorWriter) WriteHeader(int)           {}
func (w *streamErrorWriter) Write([]byte) (int, error) { return 0, w.err }

func TestStreamFinishPropagatesWriteErrors(t *testing.T) {
	for _, body := range []string{"no head", "<head>small"} {
		t.Run(body, func(t *testing.T) {
			sentinel := errors.New("write failed")
			iw := streamTestWriter(&streamErrorWriter{make(http.Header), sentinel}, decodeIdentity)
			if _, err := iw.Write([]byte(body)); err != nil {
				t.Fatal(err)
			}
			if err := iw.finish(); !errors.Is(err, sentinel) {
				t.Fatalf("finish = %v", err)
			}
		})
	}
}

func TestStreamPumpEOFUnblocksWrites(t *testing.T) {
	var raw bytes.Buffer
	zw := zlib.NewWriter(&raw)
	_, _ = zw.Write([]byte("<head>" + strings.Repeat("x", headWindow)))
	_ = zw.Close()
	iw := streamTestWriter(httptest.NewRecorder(), decodeDeflate)
	if _, err := iw.Write(raw.Bytes()); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { _, err := iw.Write([]byte("trailing")); done <- err }()
	select {
	case err := <-done:
		if !errors.Is(err, io.ErrClosedPipe) {
			t.Fatalf("Write = %v", err)
		}
	case <-time.After(2 * time.Second):
		_ = iw.pipeRd.Close()
		t.Fatal("write blocked after decoder EOF")
	}
	if err := iw.finish(); err != nil {
		t.Fatal(err)
	}
}
