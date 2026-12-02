//! Model Context Protocol endpoint (`POST /mcp`, streamable HTTP transport, JSON responses).
//!
//! Lets an AI agent ask what the mirror holds and warm it ahead of time. It deliberately
//! exposes no file contents, no deletion, no access-rule changes and no Hub writes. Same
//! `admin_token` as the admin API; disabled when that is unset.

use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use axum::{Json, Router};
use serde_json::{json, Value};

use crate::admin::{self, parse_type, OpError};
use crate::server::SharedState;

const PROTOCOL_VERSIONS: &[&str] = &["2025-06-18", "2025-03-26", "2024-11-05"];

pub fn routes() -> Router<SharedState> {
    Router::new().route(
        "/mcp",
        post(handle).get(|State(s): State<SharedState>, h: HeaderMap| async move {
            // No server-initiated stream: GET is not supported (spec allows 405).
            match admin::authorize(&s, &h) {
                Err(r) => r,
                Ok(()) => StatusCode::METHOD_NOT_ALLOWED.into_response(),
            }
        }),
    )
}

async fn handle(
    State(state): State<SharedState>,
    headers: HeaderMap,
    Json(msg): Json<Value>,
) -> Response {
    if let Err(r) = admin::authorize(&state, &headers) {
        return r;
    }
    let id = msg.get("id").cloned();
    let method = msg["method"].as_str().unwrap_or_default();
    // Notifications (no id) get 202 and no body.
    let Some(id) = id else {
        return StatusCode::ACCEPTED.into_response();
    };
    let params = msg.get("params").cloned().unwrap_or(Value::Null);
    let result = match method {
        "initialize" => Ok(initialize(&params)),
        "ping" => Ok(json!({})),
        "tools/list" => Ok(json!({ "tools": tools() })),
        "tools/call" => Ok(call_tool(&state, &params).await),
        other => Err((-32601, format!("method not found: {other}"))),
    };
    let body = match result {
        Ok(result) => json!({ "jsonrpc": "2.0", "id": id, "result": result }),
        Err((code, message)) => {
            json!({ "jsonrpc": "2.0", "id": id, "error": { "code": code, "message": message } })
        }
    };
    Json(body).into_response()
}

fn initialize(params: &Value) -> Value {
    let requested = params["protocolVersion"].as_str().unwrap_or_default();
    let version = PROTOCOL_VERSIONS
        .iter()
        .find(|v| **v == requested)
        .unwrap_or(&PROTOCOL_VERSIONS[0]);
    json!({
        "protocolVersion": version,
        "capabilities": { "tools": {} },
        "serverInfo": { "name": "hf-mirror", "version": env!("CARGO_PKG_VERSION") },
        "instructions": "Local Hugging Face Hub mirror. Use is_cached before large downloads, \
            prefetch to warm the mirror in the background (then download_status to follow it), \
            search_hub to find repos the mirror is allowed to fetch, and replication projects \
            (list_projects, set_project, sync_project) for repos that must stay in the mirror. Clients download through \
            the mirror by setting HF_ENDPOINT to its URL."
    })
}

fn repo_props() -> Value {
    json!({
        "repo": { "type": "string", "description": "Repo id, e.g. Qwen/Qwen3-0.6B" },
        "repo_type": { "type": "string", "enum": ["model", "dataset", "space"], "default": "model" },
        "revision": { "type": "string", "default": "main", "description": "Branch, tag or commit" },
        "include": {
            "type": "array", "items": { "type": "string" },
            "description": "Only these files (fnmatch patterns like *.safetensors, *Q4_K_M*.gguf). Default: all files."
        }
    })
}

fn tools() -> Value {
    let read_only = json!({ "readOnlyHint": true, "openWorldHint": false });
    json!([
        {
            "name": "list_cached",
            "description": "List repos and revisions the mirror has cached, with file counts and bytes on disk.",
            "inputSchema": { "type": "object", "properties": {} },
            "annotations": read_only,
        },
        {
            "name": "is_cached",
            "description": "Check which files of a repo revision are already in the mirror (and their sizes), before downloading.",
            "inputSchema": { "type": "object", "properties": repo_props(), "required": ["repo"] },
            "annotations": { "readOnlyHint": true, "openWorldHint": true },
        },
        {
            "name": "prefetch",
            "description": "Start downloading a repo (or matching files) into the mirror in the background, verifying checksums. Returns a job; follow it with download_status. Respects the mirror's allow/deny rules.",
            "inputSchema": { "type": "object", "properties": repo_props(), "required": ["repo"] },
            "annotations": { "readOnlyHint": false, "destructiveHint": false, "idempotentHint": true, "openWorldHint": true },
        },
        {
            "name": "download_status",
            "description": "Progress of prefetch jobs: one job by id, or all recent jobs.",
            "inputSchema": { "type": "object", "properties": { "job_id": { "type": "integer" } } },
            "annotations": read_only,
        },
        {
            "name": "cache_stats",
            "description": "Disk usage of the mirror and its counters (hits, misses, bytes pulled from Hugging Face).",
            "inputSchema": { "type": "object", "properties": {} },
            "annotations": read_only,
        },
        {
            "name": "disk_usage",
            "description": "Disk space: free space on the cache filesystem, cache size vs its limit (remaining room), pinned vs evictable bytes, quota use per replication project, and how much each cached repo takes (largest first).",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "repo": { "type": "string", "description": "Only repos whose id contains this" },
                    "limit": { "type": "integer", "default": 20, "description": "Max repos listed" }
                }
            },
            "annotations": read_only,
        },
        {
            "name": "list_projects",
            "description": "List replication projects: repo sets the mirror keeps pinned (never evicted), with quota, schedule, pinned bytes and last sync result.",
            "inputSchema": { "type": "object", "properties": { "name": { "type": "string", "description": "Only this project" } } },
            "annotations": read_only,
        },
        {
            "name": "set_project",
            "description": "Create or replace a replication project (not one defined in the config file). Repos are synced and pinned by sync_project or by the daily schedule window.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "name": { "type": "string", "description": "Letters, digits, '-', '_', '.'" },
                    "quota": { "type": "string", "description": "Max bytes pinned, e.g. 500GB" },
                    "schedule": { "type": "string", "description": "Daily window in server local time, e.g. 01:00-06:00, or 03:00 to start at 3 AM and run to completion" },
                    "bandwidth_limit": { "type": "string", "description": "Download speed cap for syncs, e.g. 20MB/s" },
                    "repos": {
                        "type": "array",
                        "items": { "type": "object", "properties": repo_props(), "required": ["repo"] }
                    }
                },
                "required": ["name", "repos"]
            },
            "annotations": { "readOnlyHint": false, "destructiveHint": true, "idempotentHint": true, "openWorldHint": false },
        },
        {
            "name": "sync_project",
            "description": "Sync a replication project now (ignores its schedule window, keeps its bandwidth cap). Returns the run; follow it with list_projects.",
            "inputSchema": { "type": "object", "properties": { "name": { "type": "string" } }, "required": ["name"] },
            "annotations": { "readOnlyHint": false, "destructiveHint": false, "idempotentHint": true, "openWorldHint": true },
        },
        {
            "name": "search_hub",
            "description": "Search the Hugging Face Hub by name. Only repos the mirror is allowed to fetch are returned, flagged when already cached.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "query": { "type": "string" },
                    "repo_type": { "type": "string", "enum": ["model", "dataset", "space"], "default": "model" },
                    "limit": { "type": "integer", "default": 10, "maximum": 50 }
                },
                "required": ["query"]
            },
            "annotations": { "readOnlyHint": true, "openWorldHint": true },
        },
    ])
}

async fn call_tool(state: &SharedState, params: &Value) -> Value {
    let name = params["name"].as_str().unwrap_or_default();
    let args = &params["arguments"];
    let result = run_tool(state, name, args).await;
    match result {
        Ok(v) => json!({
            "content": [{ "type": "text", "text": serde_json::to_string_pretty(&v).unwrap_or_default() }],
            "structuredContent": v,
            "isError": false,
        }),
        Err(e) => json!({
            "content": [{ "type": "text", "text": e.message }],
            "isError": true,
        }),
    }
}

async fn run_tool(state: &SharedState, name: &str, args: &Value) -> admin::OpResult {
    let s = |key: &str| args[key].as_str();
    let include = || -> Vec<String> {
        args["include"]
            .as_array()
            .map(|a| {
                a.iter()
                    .filter_map(|v| v.as_str().map(str::to_string))
                    .collect()
            })
            .unwrap_or_default()
    };
    let repo = || s("repo").ok_or_else(|| bad_request("missing 'repo'"));
    match name {
        "list_cached" => admin::list_cached(state).await,
        "is_cached" => {
            let t = parse_type(s("repo_type"))?;
            admin::repo_status(
                state,
                t,
                repo()?,
                s("revision").unwrap_or("main"),
                &include(),
            )
            .await
        }
        "prefetch" => {
            let t = parse_type(s("repo_type"))?;
            admin::prefetch(
                state,
                t,
                repo()?,
                s("revision").unwrap_or("main"),
                include(),
            )
            .await
        }
        "download_status" => admin::job_status(state, args["job_id"].as_u64()),
        "cache_stats" => admin::stats(state).await,
        "disk_usage" => {
            let limit = args["limit"].as_u64().unwrap_or(20) as usize;
            crate::usage::disk_usage(state, limit, s("repo")).await
        }
        "search_hub" => {
            let t = parse_type(s("repo_type"))?;
            let query = s("query").ok_or_else(|| bad_request("missing 'query'"))?;
            admin::search(state, query, t, args["limit"].as_u64().unwrap_or(10)).await
        }
        "list_projects" => match s("name") {
            Some(name) => crate::projects::get_project(state, name).await,
            None => crate::projects::list(state).await,
        },
        "set_project" => {
            let mut args = args.clone();
            // MCP clients send `repo_type`; the spec calls it `type` (alias accepted).
            let spec: crate::projects::ProjectSpec = serde_json::from_value(args.take())
                .map_err(|e| bad_request(&format!("invalid project: {e}")))?;
            crate::projects::put(state, spec).await
        }
        "sync_project" => {
            let name = s("name").ok_or_else(|| bad_request("missing 'name'"))?;
            crate::projects::sync(state, name).await
        }
        other => Err(bad_request(&format!("unknown tool '{other}'"))),
    }
}

fn bad_request(msg: &str) -> OpError {
    OpError {
        status: StatusCode::BAD_REQUEST,
        message: msg.to_string(),
    }
}
