# Agent Context: HF-Mirror

## Project Overview

HF-Mirror is a single-binary cache/mirror for Hugging Face Hub. It intercepts traffic between `hf_hub` clients and Hugging Face's infrastructure, enabling offline operation, bandwidth savings, and access control.

**Key characteristics:**
- Rust project using axum, tokio, reqwest
- Transparent proxy with local filesystem caching
- Uses `hf-hub` crate for all downloads (handles Xet protocol transparently)
- Access control via whitelist/blacklist with regex patterns
- Docker-ready with bind-mounted cache

## Architecture

```
Client → hf-mirror → Local Cache (SSD)
                ↓
          Hugging Face Hub (on miss)
```

For horizontal scaling, run multiple instances behind HAProxy:

```
                       ┌─→ hf-mirror-1 → Local Cache
Client → HAProxy ──────┼─→ hf-mirror-2 → Local Cache
                       └─→ hf-mirror-N → Local Cache
```

## Domain Language

| Term | Meaning |
|------|---------|
| **Cache** | Local filesystem storage for downloaded models/files |
| **Proxy** | Forward requests to upstream Hugging Face Hub |
| **Whitelist** | Allowed repo patterns (empty = allow all) |
| **Blacklist** | Blocked repo patterns (checked first) |
| **Passthrough** | Proxy mode with no local caching |

## Crate Structure

```
src/
├── main.rs           # CLI + tokio runtime
├── config.rs         # Config parsing (incl. access rules)
├── proxy.rs          # HTTP proxy, access control, download endpoints
└── lib.rs            # Library exports for testing
```

## Key Decisions

1. **Uses `hf-hub` crate** — Handles Xet protocol transparently, no manual chunk deduplication needed
2. **Flat files for cache** — `hf-hub` native format (blobs + snapshots + refs), trivial to backup
3. **Blacklist checked before whitelist** — Fail-closed security. Deny rules take precedence.
4. **Regex pattern matching** — `*` wildcard converted to `.*` for simple glob-like behavior
5. **Atomic downloads** — `hf-hub` handles partial download safety

## External Dependencies

- `axum`, `tokio`, `tower-http` — HTTP server
- `reqwest` — Upstream HTTP client
- `serde`, `serde_json` — JSON handling
- `clap` — CLI
- `tracing`, `tracing-subscriber` — Observability
- `regex` — Pattern matching for access rules
- `hf-hub` — Hugging Face Hub client with transparent Xet support

## Access Control Implementation

### Pattern Matching

- `*` wildcard is converted to `.*` regex
- Patterns are compiled once at startup
- Match order: blacklist first, then whitelist
- Empty whitelist = allow all repos

### Example Config

```toml
[access]
whitelist = [
    "meta-llama/*",
    "microsoft/*",
]

blacklist = [
    "*/private-*",
    "banned-org/*",
]
```

## API Endpoints

| Method | Path | Description |
|--------|------|-------------|
| GET | `/` | Health check |
| GET | `/health` | Health check (JSON) |
| GET | `/ready` | Readiness probe |
| GET | `/live` | Liveness probe |
| GET | `/_hf/download?repo=org/name&file=file.bin` | Download file |
| GET | `/_hf/files?repo=org/name` | List cached files |
| GET | `/{*path}` | Proxy to Hugging Face Hub |

## Error Handling

| Scenario | Response | Action |
|----------|----------|--------|
| Repo matches blacklist | 403 Forbidden | Log access attempt |
| Repo not in whitelist | 403 Forbidden | Log access attempt |
| Download failure | 502 Bad Gateway | Log error |
| Invalid request | 400 Bad Request | Log error |

## Testing

Run tests with: `cargo test`

Current test coverage:
- Config loading and defaults
- Access control pattern compilation
- Health endpoint structure

## Common Tasks

### Adding a new endpoint

1. Add route in `proxy.rs`
2. Implement handler following existing patterns
3. Add access control check if repo-specific
4. Update tests

### Adding access control rules

Edit `config.toml` and restart, or use `config.example.toml` as template.

### Debugging cache issues

Check cache directory structure:
```bash
ls -la /var/lib/hf-mirror/models--org--repo/
```

## Reference

- Full documentation: [README.md](README.md)
- Hugging Face Hub: https://github.com/huggingface/hf-hub