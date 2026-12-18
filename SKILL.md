---
name: omac-llm-proxy
description: Call OpenAI-compatible providers through omac without putting API keys in the sandbox. Supports streaming chat completions, models and embeddings.
license: Apache-2.0
---

# omac-llm-proxy

Use the omac facade to call a configured provider. The sidecar replaces the
client's Authorization header with the key for the selected route. You do not
need the provider key. Never send the facade token to a provider directly.

## Check the configured routes

In a single-workdir session, use the mount URL or derive it from the facade:

```sh
base="${OMAC_LLM_BASE:-${OMAC_BASE%/}/llm}"
auth="X-Omac-Facade-Token: $OMAC_FACADE_TOKEN"
curl -sS -H "$auth" "$base/status"
curl -sS -H "$auth" "$base/whoami"
```

`/status` lists route names, API roots and whether each token is present.
It does not test provider connectivity. `/whoami` returns the first 12 hex
digits of each token's SHA-256 fingerprint, not the token itself.

For a route named `openai` with API root `https://api.openai.com/v1`:

```sh
curl -sS -H "$auth" "$base/openai/models"
curl -sSN -H "$auth" -H 'Content-Type: application/json' \
  -d '{"model":"<model>","stream":true,"messages":[{"role":"user","content":"hi"}]}' \
  "$base/openai/chat/completions"
```

Do not use curl's `-L`: a redirect could take the custom facade header to a
different host. Use a known request length, for example `--data-binary @file`.

## Configure OpenCode

Set the provider options in your OpenCode configuration. This example assumes
the API root already includes `/v1`. Include the version exactly once.

```json
{
  "provider": {
    "openai": {
      "npm": "@ai-sdk/openai-compatible",
      "name": "OpenAI via omac-llm-proxy",
      "options": {
        "baseURL": "{env:OMAC_LLM_BASE}/openai",
        "apiKey": "replaced-by-sidecar",
        "headers": { "X-Omac-Facade-Token": "{env:OMAC_FACADE_TOKEN}" }
      },
      "models": { "<model>": { "name": "My model" } }
    }
  }
}
```

If the harness lacks `OMAC_LLM_BASE`, use `{env:OMAC_BASE}llm/openai` when
`OMAC_BASE` ends in a slash. Use the advertised mount for multi-directory
sessions. Disable automatic cross-host redirects in clients using custom headers.

## Host configuration

Build and register the sidecar as described in the README. For each slot
`n` from 1 through 4, provide all three fields or leave them all empty.

| Field | Example | Meaning |
|---|---|---|
| `LLM_ROUTE_<n>_NAME` | `openai` | Path prefix, without a leading slash |
| `LLM_ROUTE_<n>_BASE_URL` | `https://api.openai.com/v1` | Non-secret API root |
| `LLM_ROUTE_<n>_TOKEN` | Enter at the masked prompt | Bearer key in the OS keychain |

Names have one to four slash-separated segments of up to 32 lowercase letters,
digits or hyphens. Start each segment with a letter or digit. Names must be
unique; `status` and `whoami` are reserved. The longest matching whole prefix
wins: `openai/v2/models` uses `openai/v2` if present, not `openai`. A bare
route name returns 404. Append the endpoint, for example `/models`.

Use HTTPS without URL credentials, query or fragment. Plain HTTP is allowed
only on loopback; `localhost` connects to 127.0.0.1. All endpoints under the
root are accessible with the key's permissions. Use limited credentials.
The sidecar does not follow redirects, log request bodies or add stream events.
It forwards provider responses without inspecting their content.

## Limits and errors

- `LLM_MAX_CONCURRENT` defaults to 32 across all routes, including streams.
  Excess requests return 503. Local status checks do not consume a slot.
- `LLM_TIMEOUT_MS` defaults to 300000. It covers uploading and waiting for
  provider headers, not the duration of a stream. The omac facade has its
  own 30-second response-header timeout. A timeout can return 504.
- The sidecar rejects chunked uploads (411) and bodies above 256 MiB (413).
  The facade may enforce a lower limit. Use normal paths without dot segments,
  repeated separators or encoded slashes. The facade may normalize paths before
  they reach the sidecar.
- An invalid or missing facade token returns 401. A provider connection,
  certificate or response error can return 502. If an HTTP stream breaks
  after headers, expect a read error rather than a replacement JSON response.
