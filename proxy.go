package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httputil"
	"regexp"
	"strings"
	"time"
)

type sidecar struct {
	config
	transport      http.RoundTripper
	slots          chan struct{}
	names          []string
	status, whoami []map[string]any
}

func newSidecar(c config, t http.RoundTripper) *sidecar {
	s := &sidecar{config: c, transport: t, slots: make(chan struct{}, c.concurrency)}
	for _, r := range c.routes {
		s.names = append(s.names, r.name)
		s.status = append(s.status, map[string]any{"name": r.name, "base_url": r.base.String(), "token_present": true})
		digest := sha256.Sum256([]byte(r.token))
		s.whoami = append(s.whoami, map[string]any{"name": r.name, "token": fmt.Sprintf("sha256:%x", digest[:6])})
	}
	return s
}

func reply(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func fail(w http.ResponseWriter, status int, message string) {
	reply(w, status, map[string]string{"error": message})
}

var fieldName = regexp.MustCompile("^[!#$%&'*+.^_`|~0-9A-Za-z-]+$")

func validHeaders(h http.Header, limit int) bool {
	count, size := 0, 0
	for name, values := range h {
		count += len(values)
		if count > 64 || len(name) >= limit || !fieldName.MatchString(name) {
			return false
		}
		for _, v := range values {
			size += len(name) + len(v) + 4 // ": " and CRLF
			if len(v) >= limit || size > 64<<10 {
				return false
			}
		}
	}
	return true
}

func (s *sidecar) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method == "CONNECT" || r.Header.Get("Upgrade") != "" || r.URL.IsAbs() {
		fail(w, 400, "tunnels and protocol upgrades are not supported")
		return
	}
	if !validHeaders(r.Header, 1024) || len(r.Host) >= 1024 || !printable(r.RequestURI) {
		fail(w, 400, "invalid request target or headers")
		return
	}
	if len(r.TransferEncoding) > 0 {
		fail(w, 411, "request body requires Content-Length")
		return
	}
	if r.ContentLength > 256<<20 {
		fail(w, 413, "request body larger than 256 MiB")
		return
	}
	path := r.URL.EscapedPath()
	if r.Method == http.MethodGet {
		switch path {
		case "/status":
			reply(w, 200, map[string]any{"ok": true, "skill": "omac-llm-proxy", "routes": s.status})
			return
		case "/whoami":
			reply(w, 200, map[string]any{"routes": s.whoami})
			return
		}
	}
	if !validPath(path) || strings.Contains(r.URL.Path, "\\") {
		fail(w, 400, "unsafe path: invalid segment, separator or escape")
		return
	}
	route, rest := s.match(path)
	if route == nil || rest == "" || rest == "/" {
		msg := "no route matches this path"
		hint := "prefix the path with a configured route"
		if route != nil {
			msg = "that path is a route, not an endpoint"
			hint = "append your endpoint's path, e.g. /v1/chat/completions"
		}
		reply(w, 404, map[string]any{"error": msg, "routes": s.names, "hint": hint})
		return
	}
	if len(route.base.String())+len(r.RequestURI)-len(route.name)-1 > 4095 {
		fail(w, 414, "upstream URL longer than 4095 bytes")
		return
	}
	select {
	case s.slots <- struct{}{}:
		defer func() { <-s.slots }()
	default:
		fail(w, 503, "too many active requests")
		return
	}
	s.forward(w, r, route, rest)
}

// ReverseProxy diagnostics may include upstream headers or an untrusted URL.
var silentLog = log.New(io.Discard, "", 0)

// A single Server.WriteTimeout would also cut off healthy long-lived streams.
type streamWriter struct {
	http.ResponseWriter
}

func (w streamWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w streamWriter) Write(p []byte) (int, error) {
	_ = http.NewResponseController(w.ResponseWriter).SetWriteDeadline(time.Now().Add(30 * time.Second))
	return w.ResponseWriter.Write(p)
}

func (s *sidecar) forward(w http.ResponseWriter, r *http.Request, route *route, rest string) {
	ctx, cancel := context.WithCancelCause(r.Context())
	defer cancel(nil)
	// Bound the full upload and wait for headers, not the lifetime of an SSE stream.
	timer := time.AfterFunc(s.timeout, func() { cancel(context.DeadlineExceeded) })
	defer timer.Stop()

	target := *route.base
	target.RawPath = route.base.EscapedPath() + rest
	target.Path = route.base.Path + strings.TrimPrefix(r.URL.Path, "/"+route.name)
	target.RawQuery = r.URL.RawQuery
	target.ForceQuery = r.URL.ForceQuery
	proxy := httputil.ReverseProxy{
		Transport:     s.transport,
		FlushInterval: -1,
		ErrorLog:      silentLog,
		Rewrite: func(pr *httputil.ProxyRequest) {
			out := pr.Out
			out.URL = &target
			out.Host = target.Host
			for key := range out.Header {
				if strings.HasPrefix(strings.ToLower(key), "x-omac-") {
					out.Header.Del(key)
				}
			}
			out.Header.Del("Expect")
			out.Header.Del("X-Forwarded-Prefix")
			out.Header.Del("Te")
			out.Header.Set("Authorization", "Bearer "+route.token)
			out.Header.Set("User-Agent", "omac-llm-proxy")
		},
		ModifyResponse: func(resp *http.Response) error {
			if !timer.Stop() {
				return context.DeadlineExceeded
			}
			if resp.StatusCode == http.StatusSwitchingProtocols || !validHeaders(resp.Header, 8192) {
				return errors.New("malformed upstream response")
			}
			_ = http.NewResponseController(w).SetReadDeadline(time.Time{})
			return nil
		},
		ErrorHandler: func(w http.ResponseWriter, _ *http.Request, err error) {
			if errors.Is(context.Cause(ctx), context.DeadlineExceeded) || errors.Is(err, context.DeadlineExceeded) {
				fail(w, 504, "upstream response timeout")
				return
			}
			fail(w, 502, "upstream unavailable or malformed upstream response")
		},
	}
	proxy.ServeHTTP(streamWriter{w}, r.WithContext(ctx))
}
