# Roadmap & Feature Tracking

A living checklist of hf-mirror features, their status, and — most importantly —
how we verify each one keeps working. Update this doc whenever a feature lands or
its verification changes.

## How we ensure it keeps working

Every feature below is guarded by at least one automated check. Run them all with:

```bash
cargo fmt --check          # formatting
cargo clippy --all-targets # lints (treat warnings as issues)
cargo test                 # unit + integration (offline, deterministic)
scripts/swarm-e2e.sh       # multi-process swarm end-to-end (offline, CI-friendly)
```

`cargo test` covers logic and single-process HTTP behavior; `scripts/swarm-e2e.sh`
covers the real multi-instance deployment shape (separate master + peer processes).

## Status legend

- [x] done and guarded by tests
- [~] partial / MVP
- [ ] planned (not yet implemented)

## Core mirror

| Feature | Status | Verified by |
|---|---|---|
| Config load/defaults + `[access]`/`[swarm]` | [x] | `config::tests`, `tests/config_and_access.rs` |
| Access control (blacklist-first, whitelist), all Hub URL shapes | [x] | `access::tests`, `tests/access_control.rs`, `proxy::tests` |
| Download + cache (hf-hub layout), range/`206`, HEAD | [x] | `tests/proxy_endpoints.rs`, `tests/health.rs` |
| Passthrough mode | [x] | `tests/proxy_endpoints.rs::passthrough_*` |
| Health/readiness endpoints | [x] | `tests/health.rs` |
| Prometheus metrics (`/metrics`) | [x] | `tests/metrics.rs` |

## P2P swarm

| Feature | Status | Verified by |
|---|---|---|
| Chunking + BLAKE3 manifests (per-chunk + root) | [x] | `chunk::tests` |
| Master tracker: manifest/announce/peers | [x] | `tests/swarm.rs` |
| Master fallback seed (`/_swarm/chunk`) | [x] | `tests/swarm.rs::manifest_and_chunk_served_by_master` |
| Regen-from-upstream on manifest miss | [~] | manual (needs network); demo in PR history |
| Client `swarm_get`: parallel, verified, multi-source | [x] | `tests/swarm.rs`, `scripts/swarm-e2e.sh` |
| Prefer peers, master as fallback | [x] | `tests/swarm.rs::swarm_get_prefers_peers_over_master` / `..._falls_back_to_master_for_missing_chunks` |
| Partial-file peers (subset have-sets) | [x] | `tests/swarm.rs::swarm_get_assembles_from_two_partial_peers` |
| Resumable downloads | [x] | `tests/swarm.rs::swarm_get_resumes_existing_chunks`, `scripts/swarm-e2e.sh` |
| Rarest-first scheduling + peer-failure backoff | [x] | `tests/swarm.rs` (multi-peer distribution) |
| Peer daemon + keepalive re-announce | [x] | `tests/swarm.rs::announce_local_registers_partial_holdings` |
| Per-chunk timeout + failover (slow-tail mitigation) | [x] | `tests/swarm.rs::slow_peer_times_out_and_fails_over_to_master` |
| Global cache inventory (`/_hf/catalog`, `client catalog`) | [x] | `tests/swarm.rs::catalog_lists_cached_files`, `catalog::tests` |
| Local-first search (`client search`) | [~] | `client::tests::merge_*`, `scripts/swarm-e2e.sh` |
| Autocomplete / typeahead (`client autocomplete`) | [x] | `client::tests::autocomplete_*`, `tests/swarm.rs::autocomplete_ranks_local_catalog` |
| Quant discovery/selection (`client quants`) | [x] | `quant::tests`, `tests/quants.rs` |
| Model Intelligence + Agentic scores (`client scores`, Artificial Analysis) | [x] | `scores::tests`, `tests/scores.rs` |

## Planned (not yet implemented)

Each planned item lists its intended acceptance criteria so we know when it is
"done" and how it will be verified.

| Feature | Notes / design decision needed | Acceptance criteria (future test) |
|---|---|---|
| Peer-provided manifests (tracker works when master lacks the bytes) | Needs a trust model — a malicious manifest passes per-chunk verification since clients trust it. Pair with signing or quorum. | With the master not holding a file but a peer does, a manifest is available and a download completes with verified chunks. |
| Signed manifests + peer identity | Key distribution / trust model TBD (master-signed vs. web-of-trust). | Tampered/forged manifests are rejected; a signed manifest verifies against a configured key. |
| NAT traversal / relay for cross-internet swarms | Relay vs. hole-punching decision. | Two peers behind NAT exchange chunks through the chosen mechanism. |
| Endgame mode (race the last outstanding chunks across peers) | Builds on per-chunk timeout+failover, which already mitigates a hung peer. Endgame targets the slow (not hung) tail by racing duplicate requests. | Under an injected slow (not hung) peer, tail latency improves vs. naive selection. |
| Regen-from-upstream integration test | Requires a mock upstream that serves Hub `resolve` paths + metadata `hf-hub` expects. | `swarm manifest` on an uncached file triggers a fetch from the mock upstream, then seeds. |
| Show scores inline in `client search`/`autocomplete` results | Builds on `client scores`; needs HF-repo to Artificial-Analysis matching to be reliable enough for bulk annotation. | Search results are annotated with intelligence/agentic where a confident match exists. |
| Cross-repo quant discovery (sibling `-GGUF`/`-AWQ`/`-GPTQ` repos) | Builds on `client quants` (currently within-repo). Search the Hub for related quant repos of a base model. | Given a base model, list quant repos and their files. |

## Notes

- `swarm.chunk_size` must be identical across a cluster (documented in
  [p2p-swarm.md](p2p-swarm.md)).
- Nodes are assumed mutually reachable (LAN / overlay / VPN) until NAT traversal
  lands.
