# omac-llm-proxy

An omac sidecar that lets sandboxed clients call up to four OpenAI-compatible
APIs without storing provider keys in their configuration. It uses the Go
standard library. There are no runtime dependencies beyond the system CA
certificates for HTTPS.

## Install or migrate from the C sidecar

1. On the host, use a supported Go release (minimum 1.22). Build from the
   repository root with `go build -trimpath -o scripts/omac-llm-proxy .` or
   `make -C scripts`.
2. Put the built directory in your harness's skill directory under the name
   `omac-llm-proxy`, for example `.opencode/skills/omac-llm-proxy/`. Include the binary:
   it is ignored by Git. If a symlink already points here, check its target.
3. If migrating from `llm-proxy`, deregister the old skill before registering
   the new one. Both use the same `/llm` mount. Have your provider keys ready:
   omac stores secrets by skill name, so the new registration will not reuse
   the old keychain entries.
4. Run `omac register omac-llm-proxy` from your project on the host. Enter the
   routes and keys, then restart omac.
5. Follow [SKILL.md](SKILL.md) to check the routes and configure the client.

The mount and four sets of route fields are unchanged from 0.2.
Remote HTTP roots now require HTTPS. Remove query strings and fragments
from base URLs. The Go proxy no longer injects SSE comments or reads
`SIDECAR_SSE_KEEPALIVE_S`. Clients should read HTTP response framing normally
rather than relying on connection close.

## Design

- `config.go` validates the complete environment before listening. A route binds
  a name to a fixed upstream URL and key. Longest whole-segment match wins.
- `main.go` listens on IPv4 loopback at omac's assigned port. A shared HTTP
  transport pools upstream connections and verifies TLS using the system roots.
- `proxy.go` handles health and fingerprint requests locally. The reverse proxy
  streams request and response bodies, replaces the bearer header, removes
  internal headers and returns redirects without following them. Canceling a
  request cancels the provider call. A slot is held until the response ends.

The sidecar trusts local processes that can reach its port, the omac host and
the configured providers. It is not an endpoint allowlist. Use narrowly scoped
keys and trusted providers: they receive the credential and the full request,
and their responses are not redacted.

## Test

Run `make -C scripts test`, or run the suites separately from this directory:

```sh
go test -race ./...
python3 -m unittest discover -s tests -v
```

The Go tests cover TLS, timeouts, streaming uploads and concurrency. The Python
3.10+ tests build the binary and run it against local fake providers. They
include the route and authorization contract from the C implementation at
`d07be35`, plus fragmented requests, cancellation, compressed streams and
interrupted responses. No provider account or real key is needed.
