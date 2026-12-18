package main

import (
	"crypto/tls"
	"crypto/x509"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

func TestTLS(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		// Kernel-enforced omac sessions permit only explicitly granted loopback ports.
		listener, err = net.Listen("tcp", "127.0.0.1:3000")
	}
	if err != nil {
		t.Fatal(err)
	}
	var hits atomic.Int32
	server := &httptest.Server{Listener: listener, Config: &http.Server{ErrorLog: silentLog, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		if r.Header.Get("Authorization") != "Bearer mock" || r.Header.Get("X-Omac-Facade-Token") != "" || r.URL.RequestURI() != "/v1/a%20b?q=ok" {
			t.Error("unexpected request at TLS upstream")
		}
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, "data: hello\n\n")
	})}}
	server.StartTLS()
	defer server.Close()
	base, err := baseURL(server.URL + "/v1/")
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AddCert(server.Certificate())
	for _, tc := range []struct {
		name     string
		roots    *x509.CertPool
		hostname string
		status   int
	}{
		{"trusted", roots, "", 200},
		{"untrusted", x509.NewCertPool(), "", 502},
		{"wrong hostname", roots, "mismatch.invalid", 502},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := config{timeout: 3 * time.Second, concurrency: 1, routes: []route{{"test", base, "mock"}}}
			tr := newTransport(c)
			defer tr.CloseIdleConnections()
			tr.TLSClientConfig = &tls.Config{RootCAs: tc.roots, ServerName: tc.hostname}
			req := httptest.NewRequest("GET", "/test/a%20b?q=ok", nil)
			req.Header.Set("X-Omac-Facade-Token", "dummy")
			rec := httptest.NewRecorder()
			newSidecar(c, tr).ServeHTTP(rec, req)
			if rec.Code != tc.status {
				t.Fatalf("got %d: %s", rec.Code, rec.Body.String())
			}
			if rec.Code == 200 && rec.Body.String() != "data: hello\n\n" {
				t.Error("stream changed")
			}
		})
	}
	if got := hits.Load(); got != 1 {
		t.Errorf("received %d HTTP requests, expected only the trusted one", got)
	}
}

type roundTrip func(*http.Request) (*http.Response, error)

func (f roundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func testSidecar(t *testing.T, timeout time.Duration, rt roundTrip) *sidecar {
	t.Helper()
	base, err := baseURL("https://example.org")
	if err != nil {
		t.Fatal(err)
	}
	return newSidecar(config{timeout: timeout, concurrency: 1, routes: []route{{"test", base, "mock"}}}, rt)
}

func TestHeaderDeadline(t *testing.T) {
	s := testSidecar(t, 30*time.Millisecond, func(r *http.Request) (*http.Response, error) {
		select {
		case <-r.Context().Done():
			return nil, r.Context().Err()
		case <-time.After(time.Second):
			t.Fatal("upstream not canceled")
			return nil, nil
		}
	})
	w := httptest.NewRecorder()
	s.ServeHTTP(w, httptest.NewRequest("GET", "/test/models", nil))
	if w.Code != 504 {
		t.Fatalf("got %d", w.Code)
	}
}

func TestConcurrencyIncludesStreams(t *testing.T) {
	started := make(chan struct{})
	reader, writer := io.Pipe()
	defer writer.Close()
	s := testSidecar(t, time.Second, func(r *http.Request) (*http.Response, error) {
		close(started)
		return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"text/event-stream"}}, Body: reader, ContentLength: -1}, nil
	})
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", "/test/chat", nil))
	}()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("stream did not start")
	}
	if _, err := io.WriteString(writer, "data: one\n\n"); err != nil {
		t.Fatal(err)
	}
	for path, want := range map[string]int{"/test/models": 503, "/status": 200} {
		w := httptest.NewRecorder()
		s.ServeHTTP(w, httptest.NewRequest("GET", path, nil))
		if w.Code != want {
			t.Errorf("%s: got %d want %d", path, w.Code, want)
		}
	}
	writer.Close()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("stream did not finish")
	}
	if len(s.slots) != 0 {
		t.Fatal("slot not released")
	}
}

func TestUploadStreamsBeforeEOF(t *testing.T) {
	reader, writer := io.Pipe()
	defer writer.Close()
	arrived := make(chan struct{})
	s := testSidecar(t, time.Second, func(r *http.Request) (*http.Response, error) {
		defer r.Body.Close()
		buf := make([]byte, 3)
		if _, err := io.ReadFull(r.Body, buf); err != nil || string(buf) != "abc" {
			t.Error("missing first bytes")
		}
		close(arrived)
		rest, err := io.ReadAll(r.Body)
		if err != nil || string(rest) != "def" {
			t.Error("missing final bytes")
		}
		return &http.Response{StatusCode: 200, Header: make(http.Header), Body: http.NoBody}, nil
	})
	req := httptest.NewRequest("POST", "/test/files", reader)
	req.ContentLength = 6
	done := make(chan struct{})
	go func() { defer close(done); s.ServeHTTP(httptest.NewRecorder(), req) }()
	go func() { _, _ = io.WriteString(writer, "abc") }()
	select {
	case <-arrived:
	case <-time.After(time.Second):
		t.Fatal("body buffered before forwarding")
	}
	io.WriteString(writer, "def")
	writer.Close()
	<-done
}
