<p align="center">
  <a href="https://pengby.com">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset=".github/assets/banner-dark.png">
      <img alt="Pengby Router — one endpoint, every model provider." src=".github/assets/banner-light.png" width="100%">
    </picture>
  </a>
</p>

<p align="center">
  <a href="#quick-start"><b>Quick start</b></a>&nbsp;&nbsp;·&nbsp;&nbsp;<a href="docs/README.md"><b>Docs</b></a>&nbsp;&nbsp;·&nbsp;&nbsp;<a href="docs/configuration.md"><b>Configuration</b></a>&nbsp;&nbsp;·&nbsp;&nbsp;<a href="docs/security.md"><b>Security model</b></a>&nbsp;&nbsp;·&nbsp;&nbsp;<a href="docs/pengby.md"><b>Use with Pengby</b></a>&nbsp;&nbsp;·&nbsp;&nbsp;<a href="https://pengby.com"><b>pengby.com</b></a>
</p>

<p align="center">
  <a href="LICENSE"><img alt="License: MIT" src="https://img.shields.io/badge/license-MIT-dba273?style=flat-square&labelColor=232120"></a>
  <img alt="Written in Rust" src="https://img.shields.io/badge/Rust-1.94-eae5dd?style=flat-square&labelColor=232120&logo=rust&logoColor=eae5dd">
  <img alt="OpenAI-compatible API" src="https://img.shields.io/badge/API-OpenAI--compatible-eae5dd?style=flat-square&labelColor=232120">
</p>

**Pengby Router is one OpenAI-compatible endpoint in front of every model provider you use.** Point any
OpenAI SDK at it and call OpenAI, Anthropic, Gemini (or Vertex AI), Amazon Bedrock, Groq, Mistral, xAI,
DeepSeek, Together, Fireworks, Z.ai or any OpenAI-compatible server by name, with aliases and fallback between
them. It is a single stateless Rust binary with a built-in dashboard, and it deliberately has **no billing,
user database, provider marketplace or prompt storage** — it routes, and that is all.

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset=".github/assets/web-ui-dark.png">
    <img alt="The Pengby Router dashboard: the endpoint, each provider's key and circuit state, live activity and the commands to connect a client" src=".github/assets/web-ui-light.png" width="100%">
  </picture>
</p>

## Why Pengby Router

<table>
<tr>
<td width="50%" valign="top">

**Native adapters, not shims.** Anthropic Messages, Gemini GenerateContent, Bedrock Converse and OpenAI's
Responses API are spoken natively behind Chat Completions: tools, structured output, reasoning (thought
signatures included), images, PDFs, audio and video are translated, or refused with a 400 before any
upstream call.

</td>
<td width="50%" valign="top">

**Aliases and safe fallback.** `fast` can mean "this model, else that one". Targets are filtered by what
the request needs, and the router falls back only on connection failures or 408/429/5xx before the first
event, behind a per-target circuit breaker.

</td>
</tr>
<tr>
<td valign="top">

**Keys stay on the server.** Clients present an optional router key that is never forwarded; provider
credentials are read once from environment variables and are never returned or logged.

</td>
<td valign="top">

**Built for load.** Bounded bodies and SSE frames, connection and idle deadlines, backpressure and
cancellation on disconnect. A local ten-minute soak held 10,000 streams with 0 errors and a 4 ms p99
router-added first-chunk latency ([record](docs/records/2026-08-23-local-benchmark.md)).

</td>
</tr>
<tr>
<td valign="top">

**A dashboard in the same binary.** `/ui` shows provider health, models and routes, live metrics, a
playground and process-local router keys — nothing extra to deploy.

</td>
<td valign="top">

**Operable from day one.** Starts from your provider keys alone, or from layered TOML with typed `--set`
overrides validated before startup. Prometheus metrics with bounded labels, one log line per chat request
(JSON when not on a terminal), and request IDs you can correlate.

</td>
</tr>
</table>

## Quick start

Install the router with one command. It goes into `~/.local/bin` (on Windows, `%LOCALAPPDATA%\Pengby\bin`):

```bash
curl -fsSL https://pengby.com/install-router.sh | sh
```

```powershell
irm https://pengby.com/install-router.ps1 | iex     # Windows PowerShell
```

Then set the API key of any provider you use and start it. No configuration file is needed: the router
sets up one provider for each key it finds and lists every model those providers offer.

```bash
export OPENAI_API_KEY='...'          # and/or ANTHROPIC_API_KEY, GEMINI_API_KEY, GROQ_API_KEY, …
pengby-router
```

```text
  Pengby Router <version>

  API        http://127.0.0.1:8080/v1
  Dashboard  http://127.0.0.1:8080/ui
  Providers  openai
  Config     provider keys in the environment

  Connect Pengby:
  pengby provider connect-router http://127.0.0.1:8080
```

It listens on loopback only. Without any key it still starts and its dashboard says what to set; the keys
it looks for are listed in [configuration](docs/configuration.md#starting-without-a-configuration-file).
Call any model as `provider/model`:

```bash
curl http://127.0.0.1:8080/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -d '{"model":"openai/gpt-5-nano","messages":[{"role":"user","content":"Hello"}],"stream":true}'
```

For aliases with fallback, declared models and every other setting, start from
[`config.example.toml`](config.example.toml): save it as `config.toml` in the folder you start the router
from, or pass `--config <file>`. Every provider in a file needs its key variable set, or startup stops and
names the missing one.

**From source**, with a stable Rust toolchain (CI uses 1.94; the workspace declares 1.88 as its minimum):

```bash
git clone https://github.com/pengby-ai/pengby-router && cd pengby-router
cargo run --release --bin pengby-router
```

Any OpenAI client works unchanged — see the [Python](examples/openai_python.py) and
[JavaScript](examples/openai_typescript.mjs) examples:

```python
import os
from openai import OpenAI

client = OpenAI(base_url="http://127.0.0.1:8080/v1", api_key=os.getenv("PENGBY_ROUTER_KEY", "unused"))
client.chat.completions.create(model="openai/gpt-5-nano", messages=[{"role": "user", "content": "Hi"}])
```

A self-hosted router accepts requests without a key by default. Before exposing it beyond loopback, start
it with `--require-key` (it then reads the key from `PENGBY_ROUTER_KEY`) or set `[auth]`, and read the
[security model](docs/security.md).

## How it fits

```text
client  -- Authorization: Bearer <router key, optional> -->  pengby-router  -- provider credential -->  provider
                                                                  |
                                                  /ui dashboard · /metrics · /healthz
```

| Endpoint | What it does |
| --- | --- |
| `POST /v1/chat/completions` | Streaming and non-streaming Chat Completions, routed to an exact `provider/model` or an alias. |
| `GET /v1/models` | Configured aliases and models, plus live catalogs discovered from each provider (cached five minutes). |
| `GET /healthz`, `GET /readyz` | Unauthenticated health checks; both answer `{"status":"ok"}` while the process serves. |
| `GET /metrics` | Prometheus text; behind the router key (or a scrape-only token) when authentication is on. |
| `/ui` | The embedded dashboard; optional HTTP Basic protection, or `web_ui.enabled = false` to remove it. |

Configuration is the provider keys in the environment, or one TOML file, plus repeatable `--set`/`--unset`
overrides and `--host`/`--port`/`--bind`; values only *name* the environment variables that hold secrets.
See [configuration](docs/configuration.md) and the [API reference](docs/api.md).

**From Pengby**, connect the router by address — **Settings → Providers → Connect Pengby Router** in
Desktop, **/providers → Connect Pengby Router** in the terminal UI, or
`pengby provider connect-router http://127.0.0.1:8080` — and its models appear on their own. See
[Use with Pengby](docs/pengby.md).

## Workspace

| Crate | Role |
| --- | --- |
| `router-protocol` | The public OpenAI/OpenRouter-shaped request and response types. |
| `router-core` | Configuration, capabilities, authentication, routing, fallback and circuit breakers. |
| `router-providers` | The OpenAI-compatible, OpenAI Responses, Anthropic, Gemini and Bedrock adapters, SSE, PDFs and model discovery. |
| `router-server` | The Axum HTTP/SSE surface, metrics and the embedded dashboard. |
| `haarness-router` | The `pengby-router` server binary, plus the `live-smoke`, `mock-provider` and `load-test` tools. |

[Pengby Cloud](https://pengby.com/product/cloud) builds its managed, metered router on
`router-protocol`, `router-core` and `router-providers`; nothing billing-related lives here.

## Documentation

The [docs index](docs/README.md) lists every page. The most used:

- [Configuration](docs/configuration.md) — layered TOML, overrides, every key and its default.
- [API reference](docs/api.md) — endpoints, headers, request features and limits.
- [Providers](docs/providers.md) — built-in kinds, Vertex AI and Bedrock, capabilities, adding an adapter.
- [Security model](docs/security.md) and [observability](docs/observability.md) — what is protected, logged and measured.
- [Development](docs/development.md) and [testing](docs/testing.md) — building, running, the test suites and the load harness.

## The Pengby family

| Repository | What it is |
| --- | --- |
| **[pengby](https://github.com/pengby-ai/pengby)** | Pengby Agent, with Pengby CLI, Pengby Desktop, Pengby for Chrome, the server and the SDKs. Apache 2.0. |
| **[pengby-router](https://github.com/pengby-ai/pengby-router)** | This repository, Pengby Router: a stateless, OpenAI-compatible model router you can host yourself. MIT. |

[Pengby Cloud](https://pengby.com/product/cloud) is the hosted service at pengby.com. Pengby for
[iPhone and iPad](https://apps.apple.com/app/haarness/id6824975500) is free on the App Store, and [Android](https://pengby.com/product/android) is coming soon.

## Contributing

Read [CONTRIBUTING.md](CONTRIBUTING.md) for the checks every change runs. Everyone taking part follows
the Pengby [Code of Conduct](https://github.com/pengby-ai/.github/blob/main/CODE_OF_CONDUCT.md); report
security problems privately as described in [SECURITY.md](https://github.com/pengby-ai/.github/blob/main/SECURITY.md).

## License

Pengby Router is licensed under the [MIT License](LICENSE). The Pengby name and logo are trademarks
and are not covered by the license.
