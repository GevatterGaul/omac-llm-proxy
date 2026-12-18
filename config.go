package main

import (
	"errors"
	"fmt"
	"log"
	"net/netip"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"
)

type route struct {
	name  string
	base  *url.URL
	token string
}

type config struct {
	port        int
	timeout     time.Duration
	concurrency int
	routes      []route
}

var (
	routeName   = regexp.MustCompile("^[a-z0-9][a-z0-9-]{0,31}(/[a-z0-9][a-z0-9-]{0,31}){0,3}$")
	slotName    = regexp.MustCompile("^LLM_ROUTE_[1-4]_(NAME|BASE_URL|TOKEN)$")
	riskyEscape = regexp.MustCompile("(?i)%(2e|2f|5c|25|00)")
)

func validPath(path string) bool {
	if strings.Contains(path, "//") || riskyEscape.MatchString(path) {
		return false
	}
	for _, part := range strings.Split(path, "/") {
		if part == "." || part == ".." {
			return false
		}
	}
	return true
}

func printable(s string) bool {
	for _, c := range s {
		if c < 33 || c > 126 {
			return false
		}
	}
	return true
}

func baseURL(raw string) (*url.URL, error) {
	invalid := errors.New("expected an HTTPS API root without credentials, query or fragment (HTTP only on loopback)")
	if len(raw) > 2047 || !printable(raw) || strings.ContainsAny(raw, "?#") {
		return nil, invalid
	}
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" || u.User != nil || strings.HasSuffix(u.Host, ":") || !validPath(u.EscapedPath()) || strings.Contains(u.Path, "\\") {
		return nil, invalid
	}
	if port := u.Port(); port != "" {
		n, err := strconv.ParseUint(port, 10, 16)
		if err != nil || n == 0 {
			return nil, invalid
		}
	}
	if u.Scheme != "https" {
		ip, _ := netip.ParseAddr(u.Hostname())
		if u.Scheme != "http" || !(ip.IsLoopback() || strings.EqualFold(u.Hostname(), "localhost")) {
			return nil, invalid
		}
	}
	u.Path = strings.TrimSuffix(u.Path, "/")
	u.RawPath = strings.TrimSuffix(u.RawPath, "/")
	return u, nil
}

func number(name string, fallback, max int) (int, error) {
	raw := os.Getenv(name)
	if raw == "" && fallback > 0 {
		return fallback, nil
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < 1 || n > max {
		return 0, fmt.Errorf("%s must be between 1 and %d", name, max)
	}
	return n, nil
}

func loadConfig() (config, error) {
	var c config
	port, err := number("SIDECAR_PORT", 0, 65535)
	if err != nil {
		return c, err
	}
	c.port = port
	ms, err := number("LLM_TIMEOUT_MS", 300000, 2147483647)
	if err != nil {
		return c, err
	}
	c.timeout = time.Duration(ms) * time.Millisecond
	c.concurrency, err = number("LLM_MAX_CONCURRENT", 32, 1024)
	if err != nil {
		return c, err
	}
	for _, entry := range os.Environ() {
		key, _, _ := strings.Cut(entry, "=")
		if strings.HasPrefix(key, "LLM_ROUTE_") && !slotName.MatchString(key) {
			log.Printf("ignoring unknown setting %q", key)
		}
	}
	seen := make(map[string]string)
	for i := 1; i <= 4; i++ {
		prefix := fmt.Sprintf("LLM_ROUTE_%d_", i)
		name, raw, token := os.Getenv(prefix+"NAME"), os.Getenv(prefix+"BASE_URL"), os.Getenv(prefix+"TOKEN")
		if name == "" && raw == "" && token == "" {
			continue
		}
		if name == "" || raw == "" || token == "" {
			return c, fmt.Errorf("set %sNAME, %sBASE_URL and %sTOKEN together", prefix, prefix, prefix)
		}
		if !routeName.MatchString(name) || name == "status" || name == "whoami" {
			return c, fmt.Errorf("invalid %sNAME", prefix)
		}
		if prev, ok := seen[name]; ok {
			return c, fmt.Errorf("duplicate %sNAME and %sNAME", prev, prefix)
		}
		seen[name] = prefix
		if strings.IndexFunc(token, func(r rune) bool { return r < 32 || r == 127 }) >= 0 {
			return c, fmt.Errorf("invalid %sTOKEN", prefix)
		}
		base, err := baseURL(raw)
		if err != nil {
			return c, fmt.Errorf("%sBASE_URL: %w", prefix, err)
		}
		if base.Scheme == "http" {
			log.Printf("route %s uses cleartext HTTP over loopback", name)
		}
		c.routes = append(c.routes, route{name, base, token})
	}
	if len(c.routes) == 0 {
		return c, errors.New("no routes configured; run omac register omac-llm-proxy")
	}
	return c, nil
}

func (c config) match(path string) (*route, string) {
	var best *route
	var rest string
	for i := range c.routes {
		r := &c.routes[i]
		tail, ok := strings.CutPrefix(path, "/"+r.name)
		if ok && (tail == "" || strings.HasPrefix(tail, "/")) && (best == nil || len(r.name) > len(best.name)) {
			best, rest = r, tail
		}
	}
	return best, rest
}
