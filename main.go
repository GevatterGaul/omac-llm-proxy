package main

import (
	"context"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"strings"
	"time"
)

func main() {
	log.SetFlags(0)
	log.SetPrefix("[omac-llm-proxy] ")
	c, err := loadConfig()
	if err != nil {
		log.Print(err)
		os.Exit(2)
	}
	srv := &http.Server{
		Addr:              fmt.Sprintf("127.0.0.1:%d", c.port),
		Handler:           newSidecar(c, newTransport(c)),
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       c.timeout,
		IdleTimeout:       30 * time.Second,
		MaxHeaderBytes:    64 << 10,
	}
	log.Printf("listening on %s", srv.Addr)
	log.Fatal(srv.ListenAndServe())
}

func newTransport(c config) *http.Transport {
	dialer := net.Dialer{Timeout: c.timeout, KeepAlive: 30 * time.Second}
	return &http.Transport{
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			host, port, err := net.SplitHostPort(addr)
			if err != nil {
				return nil, err
			}
			// Never allow DNS configuration to send a localhost credential off machine.
			if strings.EqualFold(host, "localhost") {
				addr = net.JoinHostPort("127.0.0.1", port)
			}
			return dialer.DialContext(ctx, network, addr)
		},
		ForceAttemptHTTP2:      true,
		DisableCompression:     true,
		MaxResponseHeaderBytes: 64 << 10,
		MaxIdleConnsPerHost:    c.concurrency,
		IdleConnTimeout:        90 * time.Second,
		TLSHandshakeTimeout:    c.timeout,
	}
}
