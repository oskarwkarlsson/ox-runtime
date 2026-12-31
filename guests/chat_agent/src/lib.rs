use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::alloc::{alloc, dealloc, Layout};
use std::collections::BTreeMap;
use std::slice;

const SCHEMA_VERSION: u32 = 2;
const MAX_HISTORY: usize = 60;
const MAX_CHANNEL_HISTORY: usize = 36;
const MAX_CHANNEL_HISTORY_BYTES: usize = 96 * 1024;
const MAX_TOTAL_CHANNEL_BYTES: usize = 1024 * 1024;
const MAX_CONVERSATIONS: usize = 16;
const MAX_EFFECT_CHANNEL_ENTRIES: usize = 256;

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct Conversation {
    #[serde(default)]
    channel_name: String,
    #[serde(default)]
    channel_topic: String,
    #[serde(default)]
    channel_members: Vec<String>,
    #[serde(default)]
    messages: Vec<Value>,
    #[serde(default)]
    memory_summary: String,
    #[serde(default)]
    pending_tools: BTreeMap<String, String>,
    #[serde(default)]
    tool_round: u32,
    #[serde(default)]
    hop_count: u64,
    #[serde(default)]
    last_turn: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct State {
    schema_version: u32,
    system_prompt: String,
    model: String,
    #[serde(default)]
    provider: Option<String>,
    owner: String,
    turn: u64,
    #[serde(default)]
    enable_tools: bool,
    #[serde(default)]
    enabled_tools: Option<Vec<String>>,
    #[serde(default = "default_max_tool_rounds")]
    max_tool_rounds: u32,
    #[serde(default)]
    tool_round: u32,
    #[serde(default)]
    pending_tools: BTreeMap<String, String>,
    #[serde(default)]
    memory_summary: String,
    messages: Vec<Value>,
    pending_reply_to: Option<String>,
    #[serde(default)]
    next_effect_seq: u64,
    #[serde(default)]
    conversations: BTreeMap<String, Conversation>,
    #[serde(default)]
    effect_channels: BTreeMap<String, String>,
}

fn next_eff_seq(state: &mut State) -> u64 {
    state.next_effect_seq = state.next_effect_seq.saturating_add(1);
    state.next_effect_seq
}

#[derive(Debug, Deserialize)]
struct InitConfig {
    #[serde(default = "default_owner")]
    owner: String,
    #[serde(default = "default_system")]
    system_prompt: String,
    #[serde(default = "default_model")]
    model: String,
    #[serde(default)]
    provider: Option<String>,
    #[serde(default)]
    enable_tools: bool,
    #[serde(default)]
    enabled_tools: Option<Vec<String>>,
    #[serde(default)]
    greeting: Option<String>,
    #[serde(default = "default_max_tool_rounds")]
    max_tool_rounds: u32,
}

fn default_owner() -> String {
    "operator:local".to_string()
}
fn default_system() -> String {
    "You are a concise, accurate agent running inside ox-runtime. When computation or data processing is needed, use eval_code.".to_string()
}
fn default_model() -> String {
    "default".to_string()
}
fn default_max_tool_rounds() -> u32 {
    8
}

#[derive(Debug, Deserialize)]
struct InboundEvent {
    #[serde(default)]
    from: String,
    #[serde(default)]
    kind: String,
    #[serde(default)]
    body: Value,
}

#[no_mangle]
pub extern "C" fn ox_alloc(size: i32) -> i32 {
    if size <= 0 {
        return 0;
    }
    let layout = Layout::from_size_align(size as usize, 1).expect("valid layout");
    unsafe { alloc(layout) as i32 }
}

#[no_mangle]
pub extern "C" fn ox_free(ptr: i32, size: i32) {
    if ptr == 0 || size <= 0 {
        return;
    }
    let layout = Layout::from_size_align(size as usize, 1).expect("valid layout");
    unsafe { dealloc(ptr as *mut u8, layout) };
}

fn read_bytes<'a>(ptr: i32, len: i32) -> &'a [u8] {
    if ptr == 0 || len <= 0 {
        return &[];
    }
    unsafe { slice::from_raw_parts(ptr as *const u8, len as usize) }
}

fn write_output(bytes: &[u8]) -> i64 {
    let len = bytes.len();
    let ptr = ox_alloc(len as i32);
    if ptr == 0 {
        return 0;
    }
    unsafe { std::ptr::copy_nonoverlapping(bytes.as_ptr(), ptr as *mut u8, len) };
    ((ptr as u32 as u64) << 32 | (len as u32 as u64)) as i64
}

fn ok_json(value: Value) -> i64 {
    write_output(json!({ "ok": value }).to_string().as_bytes())
}

fn err_json(msg: &str) -> i64 {
    write_output(json!({ "err": msg }).to_string().as_bytes())
}

fn tool_definitions() -> Value {
    json!([
        {
            "type": "function",
            "function": {
                "name": "eval_code",
                "description": "Execute code inside an isolated WebAssembly sandbox to compute, parse, filter, or derive answers. Supports runtime=\"js\" (ES2023 JavaScript, preferred for JSON processing; use `return <value>;` or expression; global `input` holds parsed JSON input) and runtime=\"cpp\" or \"c\" (C++23/C23 compiled by sandboxed ftlc.wasm to WASM and executed in Wasmtime; ONLY standard C/C++23 library headers are available — NO third-party libraries such as nlohmann/json.hpp or Boost; print JSON or text to stdout with printf/std::printf/std::cout; in cpp snippet mode, `std::string input` holds the raw input string).",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "code": { "type": "string", "description": "Source code to evaluate in the chosen runtime" },
                        "input": { "description": "Optional JSON input passed to the sandbox" },
                        "runtime": { "type": "string", "enum": ["js", "cpp", "c"], "default": "js" }
                    },
                    "required": ["code"]
                }
            }
        },
        {
            "type": "function",
            "function": {
                "name": "http_get",
                "description": "Send an allowlisted HTTPS GET request through the host egress proxy.",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "url": { "type": "string" }
                    },
                    "required": ["url"]
                }
            }
        },
        {
            "type": "function",
            "function": {
                "name": "aws_request",
                "description": "Call an allowlisted AWS service endpoint signed with the pod IAM role.",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "service": { "type": "string" },
                        "region": { "type": "string" },
                        "method": { "type": "string", "default": "GET" },
                        "path": { "type": "string", "default": "/" },
                        "query": { "type": "object" },
                        "headers": { "type": "object" },
                        "body": { "type": "string" }
                    },
                    "required": ["service"]
                }
            }
        },
        {
            "type": "function",
            "function": {
                "name": "kv_get",
                "description": "Read a JSON value from this agent's scoped key-value store.",
                "parameters": {
                    "type": "object",
                    "properties": { "key": { "type": "string" } },
                    "required": ["key"]
                }
            }
        },
        {
            "type": "function",
            "function": {
                "name": "kv_put",
                "description": "Write a JSON value to this agent's scoped key-value store.",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "key": { "type": "string" },
                        "value": {}
                    },
                    "required": ["key", "value"]
                }
            }
        },
        {
            "type": "function",
            "function": {
                "name": "kv_list",
                "description": "List keys stored in this agent's scoped key-value store (optionally filtered by prefix).",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "prefix": { "type": "string" },
                        "limit": { "type": "integer", "default": 50 }
                    }
                }
            }
        },
        {
            "type": "function",
            "function": {
                "name": "duckdb_query",
                "description": "Run a read-only analytical SQL query in a sandboxed DuckDB engine against allowlisted Hive-partitioned S3 Parquet views or prefixes. Supports SELECT, WITH, JOIN, DESCRIBE, SUMMARIZE, and SHOW.",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "sql": { "type": "string", "description": "Single read-only DuckDB SQL query" },
                        "max_rows": { "type": "integer", "description": "Optional row limit (clamped to capability ceiling)" },
                        "region": { "type": "string", "description": "Optional allowlisted AWS region" }
                    },
                    "required": ["sql"]
                }
            }
        },
        {
            "type": "function",
            "function": {
                "name": "s3_list",
                "description": "List folders/Hive partitions (prefixes) and objects under an allowlisted S3 prefix using ListObjectsV2, returned as clean JSON.",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "uri": { "type": "string", "description": "S3 prefix URI such as s3://bucket/lake/events/" },
                        "delimiter": { "type": "string", "default": "/", "description": "Hierarchy delimiter ('/' to list folders/Hive partitions, '' for recursive listing)" },
                        "max_keys": { "type": "integer", "default": 100 },
                        "continuation_token": { "type": "string", "description": "Pagination token from a prior truncated s3_list response" },
                        "region": { "type": "string" }
                    },
                    "required": ["uri"]
                }
            }
        },
        {
            "type": "function",
            "function": {
                "name": "s3_head",
                "description": "Inspect S3 object metadata (size, content_type, etag, last_modified) without downloading the object.",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "uri": { "type": "string", "description": "S3 object URI such as s3://bucket/lake/config.json" },
                        "region": { "type": "string" }
                    },
                    "required": ["uri"]
                }
            }
        },
        {
            "type": "function",
            "function": {
                "name": "s3_get",
                "description": "Read a UTF-8 text, JSON, YAML, CSV, or log object from an allowlisted S3 prefix (size-capped; use duckdb_query for Parquet or large datasets).",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "uri": { "type": "string", "description": "S3 object URI such as s3://bucket/lake/README.md" },
                        "offset": { "type": "integer", "description": "Optional byte offset for partial range reads" },
                        "length": { "type": "integer", "description": "Optional byte length for partial range reads" },
                        "max_bytes": { "type": "integer" },
                        "region": { "type": "string" }
                    },
                    "required": ["uri"]
                }
            }
        },
        {
            "type": "function",
            "function": {
                "name": "s3_put",
                "description": "Write a text, CSV, or JSON object to an explicitly allowlisted S3 write prefix (may require operator approval).",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "uri": { "type": "string", "description": "Destination S3 URI inside allow_write_prefixes" },
                        "body": { "description": "UTF-8 string or JSON value to upload" },
                        "content_type": { "type": "string", "description": "Optional MIME content type" },
                        "region": { "type": "string" }
                    },
                    "required": ["uri", "body"]
                }
            }
        },
        {
            "type": "function",
            "function": {
                "name": "memory_put",
                "description": "Save or update a searchable long-term memory note (e.g., S3 Parquet schemas, partition keys, learned patterns, user preferences) in this agent's SQLite FTS5 memory store.",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "key": { "type": "string", "description": "Unique stable key for this note (e.g. 'schema/events')" },
                        "content": { "type": "string", "description": "Distilled note content to remember" },
                        "tags": {
                            "type": "array",
                            "items": { "type": "string" },
                            "description": "Optional tags for filtering (e.g. ['schema', 's3', 'parquet'])"
                        }
                    },
                    "required": ["key", "content"]
                }
            }
        },
        {
            "type": "function",
            "function": {
                "name": "memory_search",
                "description": "Full-text BM25 search over this agent's durable long-term memory notes.",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "query": { "type": "string", "description": "Keywords or question to search in memory" },
                        "tag": { "type": "string", "description": "Optional tag filter" },
                        "limit": { "type": "integer", "default": 10 }
                    },
                    "required": ["query"]
                }
            }
        },
        {
            "type": "function",
            "function": {
                "name": "memory_list",
                "description": "List recent durable long-term memory notes (optionally filtered by tag).",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "tag": { "type": "string" },
                        "limit": { "type": "integer", "default": 25 }
                    }
                }
            }
        },
        {
            "type": "function",
            "function": {
                "name": "memory_delete",
                "description": "Delete an obsolete long-term memory note by key.",
                "parameters": {
                    "type": "object",
                    "properties": { "key": { "type": "string" } },
                    "required": ["key"]
                }
            }
        },
        {
            "type": "function",
            "function": {
                "name": "history_search",
                "description": "Inspect this agent's own durable past event log (previous turns, tool results, SQL runs, purpose updates) beyond the recent chat window.",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "query": { "type": "string", "description": "Optional search keywords" },
                        "kinds": {
                            "type": "array",
                            "items": { "type": "string" },
                            "description": "Optional event kinds filter (e.g. ['chat.message', 'effect.completed'])"
                        },
                        "since_seq": { "type": "integer", "default": 0 },
                        "limit": { "type": "integer", "default": 20 }
                    }
                }
            }
        },
        {
            "type": "function",
            "function": {
                "name": "schedule_timer",
                "description": "Schedule a durable future wakeup timer that survives hibernation/restarts and delivers a prompt back to this agent.",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "delay_ms": { "type": "integer", "description": "Milliseconds until wakeup" },
                        "prompt": { "type": "string", "description": "Instruction to execute when the timer fires" },
                        "timer_id": { "type": "string", "description": "Optional deterministic timer ID (overwrites existing timer with same ID)" }
                    },
                    "required": ["delay_ms", "prompt"]
                }
            }
        },
        {
            "type": "function",
            "function": {
                "name": "cancel_timer",
                "description": "Cancel a previously scheduled durable timer by timer_id.",
                "parameters": {
                    "type": "object",
                    "properties": { "timer_id": { "type": "string" } },
                    "required": ["timer_id"]
                }
            }
        },
        {
            "type": "function",
            "function": {
                "name": "compile_wasm_agent",
                "description": "Compile C++23 or C23 source implementing the ox-step-v0 ABI (ox_alloc, ox_free, ox_init, ox_step, ox_migrate) inside sandboxed ftlc.wasm into a content-addressed .wasm artifact sha256.",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "code": { "type": "string" },
                        "runtime": { "type": "string", "enum": ["cpp", "c"], "default": "cpp" }
                    },
                    "required": ["code"]
                }
            }
        },
        {
            "type": "function",
            "function": {
                "name": "spawn_agent",
                "description": "Spawn a supervised, capability-attenuated child actor from a registered WASM artifact sha256.",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "name": { "type": "string" },
                        "artifact_sha256": { "type": "string" },
                        "capabilities": { "type": "object" },
                        "limits": { "type": "object" },
                        "init": { "type": "object" }
                    },
                    "required": ["name", "capabilities"]
                }
            }
        },
        {
            "type": "function",
            "function": {
                "name": "send_agent_message",
                "description": "Send a chat/actor message to another allowlisted agent or principal address.",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "to": { "type": "string" },
                        "text": { "type": "string" }
                    },
                    "required": ["to", "text"]
                }
            }
        },
        {
            "type": "function",
            "function": {
                "name": "update_purpose",
                "description": "Persist a refined system prompt / purpose into this agent's durable checkpointed state so it stays active across future turns and hibernation.",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "system_prompt": { "type": "string", "description": "Updated durable system prompt describing this agent's purpose and boundaries" }
                    },
                    "required": ["system_prompt"]
                }
            }
        }
    ])
}

fn build_llm_effect(state: &State, suffix: &str) -> Value {
    let effective_system = if state.memory_summary.trim().is_empty() {
        state.system_prompt.clone()
    } else {
        format!(
            "{}\n\n## Working Memory Digest (earlier compacted turns)\n{}",
            state.system_prompt, state.memory_summary
        )
    };

    let mut llm_messages = vec![json!({
        "role": "system",
        "content": effective_system
    })];
    llm_messages.extend(state.messages.iter().cloned());

    let mut llm_input = json!({
        "model": state.model,
        "messages": llm_messages,
        "stream": true,
        "_ox_allow_plugins": state.enable_tools
    });

    if let Some(ref prov) = state.provider {
        llm_input["provider"] = json!(prov);
    }

    if state.enable_tools {
        let defs = match &state.enabled_tools {
            Some(allowed) => {
                let filtered: Vec<Value> = tool_definitions()
                    .as_array()
                    .cloned()
                    .unwrap_or_default()
                    .into_iter()
                    .filter(|d| {
                        d.get("function")
                            .and_then(|f| f.get("name"))
                            .and_then(|n| n.as_str())
                            .map(|name| allowed.iter().any(|a| a == name))
                            .unwrap_or(false)
                    })
                    .collect();
                Value::Array(filtered)
            }
            None => tool_definitions(),
        };
        if defs.as_array().map(|a| !a.is_empty()).unwrap_or(false) {
            llm_input["tools"] = defs;
            llm_input["tool_choice"] = json!("auto");
        }
    }

    json!({
        "effect_id": format!("eff_llm_{}_{}", state.turn, suffix),
        "kind": "llm.invoke",
        "input": llm_input
    })
}

fn build_channel_llm_effect(
    state: &mut State,
    channel_id: &str,
    conv: &Conversation,
    suffix: &str,
) -> (String, Value) {
    let mut effective_system = state.system_prompt.clone();
    if !conv.channel_name.is_empty() {
        effective_system.push_str(&format!("\n\n## Active Channel: #{}", conv.channel_name));
        if !conv.channel_topic.is_empty() {
            effective_system.push_str(&format!("\nTopic: {}", conv.channel_topic));
        }
        if !conv.channel_members.is_empty() {
            effective_system.push_str(&format!("\nMembers: {}", conv.channel_members.join(", ")));
        }
        effective_system.push_str(
            "\nMessages are prefixed with [speaker]. Reply directly to the channel; mention another agent with @name only when delegating or asking them a question."
        );
    }
    if !conv.memory_summary.trim().is_empty() {
        effective_system.push_str("\n\n## Working Memory Digest (earlier channel turns)\n");
        effective_system.push_str(&conv.memory_summary);
    }

    let mut llm_messages = vec![json!({
        "role": "system",
        "content": effective_system
    })];
    llm_messages.extend(conv.messages.iter().cloned());

    let mut llm_input = json!({
        "model": state.model,
        "messages": llm_messages,
        "stream": true,
        "_ox_allow_plugins": state.enable_tools
    });

    if let Some(ref prov) = state.provider {
        llm_input["provider"] = json!(prov);
    }

    if state.enable_tools {
        let defs = match &state.enabled_tools {
            Some(allowed) => {
                let filtered: Vec<Value> = tool_definitions()
                    .as_array()
                    .cloned()
                    .unwrap_or_default()
                    .into_iter()
                    .filter(|d| {
                        d.get("function")
                            .and_then(|f| f.get("name"))
                            .and_then(|n| n.as_str())
                            .map(|name| name != "update_purpose" && allowed.iter().any(|a| a == name))
                            .unwrap_or(false)
                    })
                    .collect();
                Value::Array(filtered)
            }
            None => {
                let filtered: Vec<Value> = tool_definitions()
                    .as_array()
                    .cloned()
                    .unwrap_or_default()
                    .into_iter()
                    .filter(|d| {
                        d.get("function")
                            .and_then(|f| f.get("name"))
                            .and_then(|n| n.as_str())
                            != Some("update_purpose")
                    })
                    .collect();
                Value::Array(filtered)
            }
        };
        if defs.as_array().map(|a| !a.is_empty()).unwrap_or(false) {
            llm_input["tools"] = defs;
            llm_input["tool_choice"] = json!("auto");
        }
    }

    let eff_seq = next_eff_seq(state);
    let eff_id = format!("eff_ch_llm_{}_{}_{}", state.turn, eff_seq, suffix);
    let effect = json!({
        "effect_id": eff_id,
        "kind": "llm.invoke",
        "channel_id": channel_id,
        "input": llm_input
    });
    (eff_id, effect)
}

#[no_mangle]
pub extern "C" fn ox_init(ptr: i32, len: i32) -> i64 {
    let raw = read_bytes(ptr, len);
    let cfg: InitConfig = if raw.is_empty() {
        InitConfig {
            owner: default_owner(),
            system_prompt: default_system(),
            model: default_model(),
            provider: None,
            enable_tools: false,
            enabled_tools: None,
            greeting: None,
            max_tool_rounds: default_max_tool_rounds(),
        }
    } else {
        match serde_json::from_slice(raw) {
            Ok(c) => c,
            Err(e) => return err_json(&format!("invalid init config: {e}")),
        }
    };

    let owner_clone = cfg.owner.clone();
    let mut effects = Vec::new();
    let mut messages = Vec::new();

    if let Some(greeting) = cfg.greeting {
        if !greeting.trim().is_empty() {
            messages.push(json!({
                "role": "assistant",
                "content": greeting.clone()
            }));
            effects.push(json!({
                "effect_id": "eff_init_greeting",
                "kind": "send_message",
                "input": {
                    "to": owner_clone,
                    "kind": "chat.message",
                    "body": { "text": greeting }
                }
            }));
        }
    }

    let state = State {
        schema_version: SCHEMA_VERSION,
        system_prompt: cfg.system_prompt,
        model: cfg.model,
        provider: cfg.provider,
        owner: cfg.owner,
        turn: 0,
        enable_tools: cfg.enable_tools,
        enabled_tools: cfg.enabled_tools,
        max_tool_rounds: cfg.max_tool_rounds,
        tool_round: 0,
        pending_tools: BTreeMap::new(),
        memory_summary: String::new(),
        messages,
        pending_reply_to: None,
        next_effect_seq: 0,
        conversations: BTreeMap::new(),
        effect_channels: BTreeMap::new(),
    };

    ok_json(json!({ "state": state, "effects": effects }))
}

const MAX_MEMORY_SUMMARY_CHARS: usize = 3500;
const MAX_HISTORY_BYTES: usize = 512 * 1024;
const MAX_TOOL_RESULT_CHARS: usize = 65_536;

fn close_orphaned_pending_tools(state: &mut State) {
    close_orphaned_tools_in(&mut state.pending_tools, &mut state.messages);
}

fn close_orphaned_tools_in(
    pending_tools: &mut BTreeMap<String, String>,
    messages: &mut Vec<Value>,
) {
    if pending_tools.is_empty() {
        return;
    }
    let pending: Vec<String> = pending_tools.values().cloned().collect();
    pending_tools.clear();
    for tc_id in pending {
        messages.push(json!({
            "role": "tool",
            "tool_call_id": tc_id,
            "content": "{\"status\":\"cancelled\",\"reason\":\"interrupted_by_new_message\"}"
        }));
    }
}

fn evict_stale_conversations(state: &mut State, protect_ch_id: Option<&str>) {
    let total_bytes = |convs: &BTreeMap<String, Conversation>| -> usize {
        convs
            .values()
            .map(|c| serde_json::to_string(c).map(|s| s.len()).unwrap_or(0))
            .sum()
    };

    while state.conversations.len() > MAX_CONVERSATIONS
        || (state.conversations.len() > 1
            && total_bytes(&state.conversations) > MAX_TOTAL_CHANNEL_BYTES)
    {
        let oldest = state
            .conversations
            .iter()
            .filter(|(k, _)| protect_ch_id.map(|p| p != k.as_str()).unwrap_or(true))
            .min_by_key(|(_, c)| c.last_turn)
            .map(|(k, _)| k.clone());
        if let Some(key) = oldest {
            state.conversations.remove(&key);
            state.effect_channels.retain(|_, v| v != &key);
        } else {
            break;
        }
    }

    // Prune effect_channels entries pointing to removed channels or exceeding hard cap.
    state
        .effect_channels
        .retain(|_, cid| state.conversations.contains_key(cid));
    while state.effect_channels.len() > MAX_EFFECT_CHANNEL_ENTRIES {
        if let Some(first_key) = state.effect_channels.keys().next().cloned() {
            state.effect_channels.remove(&first_key);
        } else {
            break;
        }
    }
}

fn append_memory_digest(summary: &mut String, dropped: &[Value]) {
    for msg in dropped {
        let role = msg.get("role").and_then(|r| r.as_str()).unwrap_or("");
        if role != "user" && role != "assistant" {
            continue;
        }
        let text = msg
            .get("content")
            .and_then(|c| c.as_str())
            .map(|s| s.trim())
            .unwrap_or("");
        if text.is_empty() {
            continue;
        }
        let snippet: String = text
            .chars()
            .map(|c| if c == '\n' || c == '\r' { ' ' } else { c })
            .take(180)
            .collect();
        if !summary.is_empty() {
            summary.push('\n');
        }
        summary.push_str(&format!("- {}: {}", role, snippet));
    }

    if summary.chars().count() > MAX_MEMORY_SUMMARY_CHARS {
        let lines: Vec<&str> = summary.lines().collect();
        let mut kept: Vec<&str> = Vec::new();
        let mut total = 0usize;
        for line in lines.iter().rev() {
            let line_len = line.chars().count() + 1;
            if total + line_len > MAX_MEMORY_SUMMARY_CHARS {
                break;
            }
            kept.push(*line);
            total += line_len;
        }
        kept.reverse();
        *summary = kept.join("\n");
    }
}

fn trim_history(messages: &mut Vec<Value>, memory_summary: &mut String) {
    trim_history_capped(messages, memory_summary, MAX_HISTORY, MAX_HISTORY_BYTES);
}

fn trim_history_capped(
    messages: &mut Vec<Value>,
    memory_summary: &mut String,
    max_messages: usize,
    max_bytes: usize,
) {
    if messages.len() > max_messages {
        let drop_count = messages.len() - max_messages;
        let dropped: Vec<Value> = messages.drain(0..drop_count).collect();
        append_memory_digest(memory_summary, &dropped);
    }

    // Also enforce an approximate serialized byte budget so large tool responses can never
    // permanently wedge the agent against max_state_bytes, while preserving the active turn
    // (from the last `role: "user"` message onward) so tool-result follow-ups never become empty.
    let mut est_bytes: usize = messages
        .iter()
        .map(|m| serde_json::to_string(m).map(|s| s.len()).unwrap_or(0))
        .sum();
    let mut dropped_for_size = Vec::new();
    while est_bytes > max_bytes && messages.len() > 2 {
        let last_user_idx = messages
            .iter()
            .rposition(|m| m.get("role").and_then(|r| r.as_str()) == Some("user"));
        if last_user_idx == Some(0) {
            break;
        }
        let removed = messages.remove(0);
        est_bytes = est_bytes.saturating_sub(
            serde_json::to_string(&removed).map(|s| s.len()).unwrap_or(0),
        );
        dropped_for_size.push(removed);
    }
    if !dropped_for_size.is_empty() {
        append_memory_digest(memory_summary, &dropped_for_size);
    }

    // Never leave orphaned `role: "tool"` messages at the start of the window
    // (OpenAI / LiteLLM / Anthropic reject tool results without a preceding assistant tool_calls).
    while messages
        .first()
        .and_then(|m| m.get("role"))
        .and_then(|r| r.as_str())
        == Some("tool")
    {
        messages.remove(0);
    }
}

fn translate_tool_call(
    state: &mut State,
    idx: usize,
    tc: &Value,
) -> Result<Value, String> {
    let tc_id = tc
        .get("id")
        .and_then(|v| v.as_str())
        .unwrap_or("call_0")
        .to_string();
    let func = tc.get("function").unwrap_or(&Value::Null);
    let name = func.get("name").and_then(|v| v.as_str()).unwrap_or("");
    if !state.enable_tools {
        return Err(format!("tools are disabled for this agent (requested {name})"));
    }
    let is_builtin = matches!(
        name,
        "eval_code"
            | "http_get"
            | "aws_request"
            | "kv_get"
            | "kv_put"
            | "kv_list"
            | "duckdb_query"
            | "s3_list"
            | "s3_head"
            | "s3_get"
            | "s3_put"
            | "memory_put"
            | "memory_search"
            | "memory_list"
            | "memory_delete"
            | "history_search"
            | "schedule_timer"
            | "cancel_timer"
            | "compile_wasm_agent"
            | "spawn_agent"
            | "send_agent_message"
            | "update_purpose"
    );
    if is_builtin {
        if let Some(ref allowed) = state.enabled_tools {
            if !allowed.iter().any(|a| a == name) {
                return Err(format!("tool {name} is not enabled for this agent"));
            }
        }
    }
    let raw_args = func.get("arguments").and_then(|v| v.as_str()).unwrap_or("{}");
    let args: Value = serde_json::from_str(raw_args)
        .map_err(|e| format!("invalid JSON arguments for tool {name}: {e}"))?;
    if !args.is_object() {
        return Err(format!("tool {name} arguments must be a JSON object"));
    }

    let eff_id = format!("eff_tc_{}_{}_{}", state.turn, state.tool_round, idx);

    let effect = match name {
        "eval_code" => {
            let code = args
                .get("code")
                .and_then(|v| v.as_str())
                .ok_or_else(|| "eval_code requires string 'code'".to_string())?;
            let runtime = args
                .get("runtime")
                .and_then(|v| v.as_str())
                .unwrap_or("js");
            let input = args.get("input").cloned().unwrap_or(Value::Null);
            json!({
                "effect_id": eff_id,
                "kind": "code.eval",
                "input": { "runtime": runtime, "code": code, "input": input }
            })
        }
        "http_get" => {
            let url = args
                .get("url")
                .and_then(|v| v.as_str())
                .ok_or_else(|| "http_get requires string 'url'".to_string())?;
            json!({
                "effect_id": eff_id,
                "kind": "http.request",
                "input": { "method": "GET", "url": url }
            })
        }
        "aws_request" => {
            json!({
                "effect_id": eff_id,
                "kind": "aws.request",
                "input": args
            })
        }
        "kv_get" => {
            let key = args
                .get("key")
                .and_then(|v| v.as_str())
                .ok_or_else(|| "kv_get requires string 'key'".to_string())?;
            json!({
                "effect_id": eff_id,
                "kind": "kv.get",
                "input": { "key": key }
            })
        }
        "kv_put" => {
            let key = args
                .get("key")
                .and_then(|v| v.as_str())
                .ok_or_else(|| "kv_put requires string 'key'".to_string())?;
            let val = args.get("value").cloned().unwrap_or(Value::Null);
            json!({
                "effect_id": eff_id,
                "kind": "kv.put",
                "input": { "key": key, "value": val }
            })
        }
        "kv_list" => {
            json!({
                "effect_id": eff_id,
                "kind": "kv.list",
                "input": args
            })
        }
        "duckdb_query" => {
            let sql = args
                .get("sql")
                .and_then(|v| v.as_str())
                .ok_or_else(|| "duckdb_query requires string 'sql'".to_string())?;
            let mut input = json!({ "sql": sql });
            if let Some(mr) = args.get("max_rows") {
                input["max_rows"] = mr.clone();
            }
            if let Some(reg) = args.get("region") {
                input["region"] = reg.clone();
            }
            json!({
                "effect_id": eff_id,
                "kind": "duckdb.query",
                "input": input
            })
        }
        "s3_list" => {
            json!({
                "effect_id": eff_id,
                "kind": "s3.list",
                "input": args
            })
        }
        "s3_head" => {
            json!({
                "effect_id": eff_id,
                "kind": "s3.head",
                "input": args
            })
        }
        "s3_get" => {
            json!({
                "effect_id": eff_id,
                "kind": "s3.get",
                "input": args
            })
        }
        "s3_put" => {
            json!({
                "effect_id": eff_id,
                "kind": "s3.put",
                "input": args
            })
        }
        "memory_put" => {
            let key = args
                .get("key")
                .and_then(|v| v.as_str())
                .ok_or_else(|| "memory_put requires string 'key'".to_string())?;
            let content = args
                .get("content")
                .and_then(|v| v.as_str())
                .ok_or_else(|| "memory_put requires string 'content'".to_string())?;
            let tags = args.get("tags").cloned().unwrap_or_else(|| json!([]));
            json!({
                "effect_id": eff_id,
                "kind": "memory.put",
                "input": { "key": key, "content": content, "tags": tags }
            })
        }
        "memory_search" => {
            let query = args
                .get("query")
                .and_then(|v| v.as_str())
                .ok_or_else(|| "memory_search requires string 'query'".to_string())?;
            let mut input = json!({ "query": query });
            if let Some(tag) = args.get("tag") {
                input["tag"] = tag.clone();
            }
            if let Some(limit) = args.get("limit") {
                input["limit"] = limit.clone();
            }
            json!({
                "effect_id": eff_id,
                "kind": "memory.search",
                "input": input
            })
        }
        "memory_list" => {
            json!({
                "effect_id": eff_id,
                "kind": "memory.list",
                "input": args
            })
        }
        "memory_delete" => {
            let key = args
                .get("key")
                .and_then(|v| v.as_str())
                .ok_or_else(|| "memory_delete requires string 'key'".to_string())?;
            json!({
                "effect_id": eff_id,
                "kind": "memory.delete",
                "input": { "key": key }
            })
        }
        "history_search" => {
            json!({
                "effect_id": eff_id,
                "kind": "history.search",
                "input": args
            })
        }
        "schedule_timer" => {
            let delay_ms = args
                .get("delay_ms")
                .and_then(|v| v.as_u64())
                .ok_or_else(|| "schedule_timer requires non-negative integer 'delay_ms'".to_string())?;
            let prompt = args
                .get("prompt")
                .and_then(|v| v.as_str())
                .ok_or_else(|| "schedule_timer requires string 'prompt'".to_string())?;
            let mut input = json!({
                "delay_ms": delay_ms,
                "payload": { "prompt": prompt }
            });
            if let Some(tid) = args.get("timer_id").and_then(|v| v.as_str()) {
                if !tid.trim().is_empty() {
                    input["timer_id"] = json!(tid.trim());
                }
            }
            json!({
                "effect_id": eff_id,
                "kind": "timer.schedule",
                "input": input
            })
        }
        "cancel_timer" => {
            let timer_id = args
                .get("timer_id")
                .and_then(|v| v.as_str())
                .ok_or_else(|| "cancel_timer requires string 'timer_id'".to_string())?;
            json!({
                "effect_id": eff_id,
                "kind": "timer.cancel",
                "input": { "timer_id": timer_id }
            })
        }
        "compile_wasm_agent" => {
            let code = args
                .get("code")
                .and_then(|v| v.as_str())
                .ok_or_else(|| "compile_wasm_agent requires string 'code'".to_string())?;
            let runtime = args
                .get("runtime")
                .and_then(|v| v.as_str())
                .unwrap_or("cpp");
            json!({
                "effect_id": eff_id,
                "kind": "wasm.compile",
                "input": { "runtime": runtime, "code": code }
            })
        }
        "spawn_agent" => {
            json!({
                "effect_id": eff_id,
                "kind": "actor.spawn",
                "input": args
            })
        }
        "send_agent_message" => {
            let to = args
                .get("to")
                .and_then(|v| v.as_str())
                .ok_or_else(|| "send_agent_message requires string 'to'".to_string())?;
            let text = args
                .get("text")
                .and_then(|v| v.as_str())
                .ok_or_else(|| "send_agent_message requires string 'text'".to_string())?;
            json!({
                "effect_id": eff_id,
                "kind": "send_message",
                "input": {
                    "to": to,
                    "kind": "chat.message",
                    "body": { "text": text }
                }
            })
        }
        "update_purpose" => {
            let next_prompt = args
                .get("system_prompt")
                .and_then(|v| v.as_str())
                .map(|s| s.trim())
                .filter(|s| !s.is_empty())
                .ok_or_else(|| "update_purpose requires non-empty string 'system_prompt'".to_string())?;
            state.system_prompt = next_prompt.to_string();
            json!({
                "effect_id": eff_id,
                "kind": "emit_event",
                "input": {
                    "kind": "app.purpose_updated",
                    "payload": { "system_prompt": state.system_prompt }
                }
            })
        }
        "read_skill" => {
            let skill_name = args
                .get("name")
                .and_then(|v| v.as_str())
                .map(|s| s.trim())
                .ok_or_else(|| "read_skill requires string 'name'".to_string())?;
            let valid_skill = !skill_name.is_empty()
                && skill_name.len() <= 64
                && skill_name
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-');
            if !valid_skill {
                return Err("read_skill 'name' must be a valid 1-64 char slug".to_string());
            }
            let mut input = json!({ "name": skill_name });
            if let Some(r) = args.get("reference").and_then(|v| v.as_str()) {
                let rt = r.trim();
                if !rt.is_empty() && rt.len() <= 64 {
                    input["reference"] = json!(rt);
                }
            }
            json!({
                "effect_id": eff_id,
                "kind": "skill.read",
                "input": input
            })
        }
        other => {
            // Dynamic out-of-band plugin tool (host strictly enforces agent_packages attachment).
            let valid_slug = !other.is_empty()
                && other.len() <= 64
                && other
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b == b'-');
            if !valid_slug {
                return Err(format!("unknown tool: {other}"));
            }
            json!({
                "effect_id": eff_id,
                "kind": "tool.invoke",
                "input": {
                    "name": other,
                    "arguments": args
                }
            })
        }
    };

    // kv.put, send_message, update_purpose, and timers complete synchronously without an effect.result callback.
    let sync_tool = matches!(
        name,
        "kv_put" | "send_agent_message" | "update_purpose" | "schedule_timer" | "cancel_timer"
    );

    if !sync_tool {
        state.pending_tools.insert(eff_id, tc_id);
    } else {
        state.messages.push(json!({
            "role": "tool",
            "tool_call_id": tc_id,
            "content": "{\"status\":\"ok\"}"
        }));
    }

    Ok(effect)
}

fn translate_channel_tool_call(
    state: &mut State,
    channel_id: &str,
    tool_round: u32,
    hop_count: u64,
    idx: usize,
    tc: &Value,
) -> Result<(String, String, bool, Value), String> {
    let tc_id = tc
        .get("id")
        .and_then(|v| v.as_str())
        .unwrap_or("call_0")
        .to_string();
    let func = tc.get("function").unwrap_or(&Value::Null);
    let name = func.get("name").and_then(|v| v.as_str()).unwrap_or("");
    // Prevent public/shared channel users from mutating the agent's global system_prompt.
    if name == "update_purpose" {
        return Err("update_purpose is only allowed in direct operator chat".to_string());
    }
    // Reuse translate_tool_call on temporary saved direct state fields so tool translation stays DRY.
    let saved_round = state.tool_round;
    let saved_pending = std::mem::take(&mut state.pending_tools);
    let saved_msgs_len = state.messages.len();
    state.tool_round = tool_round;

    let res = translate_tool_call(state, idx, tc);

    // Extract any newly registered pending tool or sync tool message
    let added_pending = std::mem::replace(&mut state.pending_tools, saved_pending);
    state.tool_round = saved_round;
    let sync_pushed = state.messages.len() > saved_msgs_len;
    if sync_pushed {
        state.messages.truncate(saved_msgs_len);
    }

    let mut effect = res?;
    let eff_seq = next_eff_seq(state);
    let eff_id = format!("eff_ch_tc_{}_{}_{}", state.turn, eff_seq, idx);
    if let Some(obj) = effect.as_object_mut() {
        obj.insert("effect_id".to_string(), json!(eff_id));
        obj.insert("channel_id".to_string(), json!(channel_id));
        // Propagate hop_count if an agent uses send_agent_message targeting a channel
        // so the tool cannot bypass the channel anti-loop hop guard.
        if obj.get("kind").and_then(|v| v.as_str()) == Some("send_message") {
            if let Some(inp) = obj.get_mut("input").and_then(|v| v.as_object_mut()) {
                let to_ch = inp
                    .get("to")
                    .and_then(|v| v.as_str())
                    .map(|s| s.starts_with("channel:"))
                    .unwrap_or(false);
                if to_ch {
                    inp.insert("hop_count".to_string(), json!(hop_count));
                }
            }
        }
    }
    let is_async = !added_pending.is_empty();
    Ok((eff_id, tc_id, is_async, effect))
}

#[no_mangle]
pub extern "C" fn ox_step(state_ptr: i32, state_len: i32, event_ptr: i32, event_len: i32) -> i64 {
    let mut state: State = match serde_json::from_slice(read_bytes(state_ptr, state_len)) {
        Ok(s) => s,
        Err(e) => return err_json(&format!("invalid state: {e}")),
    };
    let event: InboundEvent = match serde_json::from_slice(read_bytes(event_ptr, event_len)) {
        Ok(e) => e,
        Err(e) => return err_json(&format!("invalid event: {e}")),
    };

    let reply_to = if event.from.is_empty() {
        state.owner.clone()
    } else {
        event.from.clone()
    };

    match event.kind.as_str() {
        "purpose.update" => {
            let authorized = event.from == state.owner || event.from.starts_with("operator:");
            if !authorized {
                return err_json("purpose.update requires operator or owner principal");
            }

            let next_prompt = event
                .body
                .get("system_prompt")
                .or_else(|| event.body.get("text"))
                .and_then(|v| v.as_str())
                .map(|s| s.trim())
                .unwrap_or("");

            if next_prompt.is_empty() {
                return err_json("purpose.update requires non-empty system_prompt or text");
            }

            state.turn += 1;
            state.system_prompt = next_prompt.to_string();
            let char_count = state.system_prompt.chars().count();
            ok_json(json!({
                "state": state,
                "effects": [
                    {
                        "effect_id": format!("eff_purpose_ev_{}", state.turn),
                        "kind": "emit_event",
                        "input": {
                            "kind": "app.purpose_updated",
                            "payload": { "system_prompt": state.system_prompt }
                        }
                    },
                    {
                        "effect_id": format!("eff_purpose_ack_{}", state.turn),
                        "kind": "send_message",
                        "input": {
                            "to": reply_to,
                            "kind": "chat.message",
                            "body": { "text": format!("Updated durable purpose/system prompt ({} chars).", char_count) }
                        }
                    }
                ]
            }))
        }
        "timer.fired" if event.from == "runtime" => {
            let timer_id = event
                .body
                .get("timer_id")
                .and_then(|v| v.as_str())
                .unwrap_or("timer");
            let prompt = event
                .body
                .get("payload")
                .and_then(|p| p.get("prompt").or_else(|| p.get("text")))
                .or_else(|| event.body.get("prompt"))
                .or_else(|| event.body.get("text"))
                .and_then(|v| v.as_str())
                .map(|s| s.to_string())
                .unwrap_or_else(|| {
                    event
                        .body
                        .get("payload")
                        .unwrap_or(&event.body)
                        .to_string()
                });

            state.turn += 1;
            state.tool_round = 0;
            close_orphaned_pending_tools(&mut state);
            state.pending_reply_to = Some(state.owner.clone());

            state.messages.push(json!({
                "role": "user",
                "content": format!("[Scheduled timer '{}' fired]: {}", timer_id, prompt)
            }));
            trim_history(&mut state.messages, &mut state.memory_summary);

            let llm_effect = build_llm_effect(&state, "0");
            ok_json(json!({
                "state": state,
                "effects": [llm_effect]
            }))
        }
        "channel.message" if event.from == "runtime" => {
            let text = event
                .body
                .get("text")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string();

            let ch_id = match event
                .body
                .get("channel_id")
                .and_then(|v| v.as_str())
                .filter(|s| s.starts_with("chn_"))
            {
                Some(id) => id.to_string(),
                None => return err_json("channel.message missing valid channel_id"),
            };

            state.turn += 1;
            let ch_name = event
                .body
                .get("channel_name")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string();
            let ch_topic = event
                .body
                .get("channel_topic")
                .and_then(|v| v.as_str())
                .map(|s| s.to_string());
            let ch_members: Vec<String> = event
                .body
                .get("channel_members")
                .and_then(|v| v.as_array())
                .map(|arr| {
                    arr.iter()
                        .filter_map(|x| x.as_str().map(|s| s.to_string()))
                        .collect()
                })
                .unwrap_or_default();
            let sender_name = event
                .body
                .get("sender_name")
                .and_then(|v| v.as_str())
                .unwrap_or("member")
                .to_string();
            let hop_count = event
                .body
                .get("hop_count")
                .and_then(|v| v.as_u64())
                .unwrap_or(0);

            let mut conv = state.conversations.remove(&ch_id).unwrap_or_default();
            if !ch_name.is_empty() {
                conv.channel_name = ch_name;
            }
            if let Some(topic) = ch_topic {
                conv.channel_topic = topic;
            }
            if !ch_members.is_empty() {
                conv.channel_members = ch_members;
            }
            conv.hop_count = hop_count;
            conv.last_turn = state.turn;
            conv.tool_round = 0;
            // Prune stale LLM & tool effect mappings for this channel before starting the new turn.
            state
                .effect_channels
                .retain(|eid, cid| cid != &ch_id || (!eid.starts_with("eff_ch_llm_") && !conv.pending_tools.contains_key(eid)));
            for stale_eff_id in conv.pending_tools.keys() {
                state.effect_channels.remove(stale_eff_id);
            }
            close_orphaned_tools_in(&mut conv.pending_tools, &mut conv.messages);

            conv.messages.push(json!({
                "role": "user",
                "content": format!("[{}]: {}", sender_name, text)
            }));
            trim_history_capped(
                &mut conv.messages,
                &mut conv.memory_summary,
                MAX_CHANNEL_HISTORY,
                MAX_CHANNEL_HISTORY_BYTES,
            );

            let (llm_eff_id, llm_effect) = build_channel_llm_effect(&mut state, &ch_id, &conv, "0");
            state.conversations.insert(ch_id.clone(), conv);
            state.effect_channels.insert(llm_eff_id, ch_id.clone());
            evict_stale_conversations(&mut state, Some(&ch_id));

            ok_json(json!({
                "state": state,
                "effects": [llm_effect]
            }))
        }
        "chat.message" | "actor.message" => {
            let text = event
                .body
                .get("text")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string();

            state.turn += 1;
            state.tool_round = 0;
            close_orphaned_pending_tools(&mut state);
            state.pending_reply_to = Some(reply_to);

            let operator_chat = event.kind == "chat.message"
                && (event.from == state.owner || event.from.starts_with("operator:"));

            if operator_chat {
                if let Some(url) = text.strip_prefix("fetch ") {
                    return ok_json(json!({
                        "state": state,
                        "effects": [{
                            "effect_id": format!("eff_http_{}", state.turn),
                            "kind": "http.request",
                            "input": { "method": "GET", "url": url.trim() }
                        }]
                    }));
                }

                if let Some(rest) = text.strip_prefix("aws ") {
                    let mut parts = rest.splitn(2, ' ');
                    let service = parts.next().unwrap_or("s3").trim();
                    let path = parts.next().unwrap_or("/").trim();
                    return ok_json(json!({
                        "state": state,
                        "effects": [{
                            "effect_id": format!("eff_aws_{}", state.turn),
                            "kind": "aws.request",
                            "input": { "service": service, "method": "GET", "path": path }
                        }]
                    }));
                }

                if let Some(code) = text.strip_prefix("evalcpp ") {
                    return ok_json(json!({
                        "state": state,
                        "effects": [{
                            "effect_id": format!("eff_eval_{}", state.turn),
                            "kind": "code.eval",
                            "input": { "runtime": "cpp", "code": code }
                        }]
                    }));
                }

                if let Some(code) = text.strip_prefix("eval ") {
                    return ok_json(json!({
                        "state": state,
                        "effects": [{
                            "effect_id": format!("eff_eval_{}", state.turn),
                            "kind": "code.eval",
                            "input": { "runtime": "js", "code": code }
                        }]
                    }));
                }

                if let Some(rest) = text.strip_prefix("kvput ") {
                    let mut parts = rest.splitn(2, ' ');
                    let key = parts.next().unwrap_or("").trim();
                    let val = parts.next().unwrap_or("").trim();
                    return ok_json(json!({
                        "state": state,
                        "effects": [{
                            "effect_id": format!("eff_kvput_{}", state.turn),
                            "kind": "kv.put",
                            "input": { "key": key, "value": val }
                        }]
                    }));
                }

                if let Some(key) = text.strip_prefix("kvget ") {
                    return ok_json(json!({
                        "state": state,
                        "effects": [{
                            "effect_id": format!("eff_kvget_{}", state.turn),
                            "kind": "kv.get",
                            "input": { "key": key.trim() }
                        }]
                    }));
                }

                if let Some(sql) = text.strip_prefix("sql ") {
                    return ok_json(json!({
                        "state": state,
                        "effects": [{
                            "effect_id": format!("eff_sql_{}", state.turn),
                            "kind": "duckdb.query",
                            "input": { "sql": sql.trim() }
                        }]
                    }));
                }

                if text == "badkv" {
                    return ok_json(json!({
                        "state": state,
                        "effects": [{
                            "effect_id": format!("eff_badkv_{}", state.turn),
                            "kind": "kv.put",
                            "input": {}
                        }]
                    }));
                }
            }

            state.messages.push(json!({
                "role": "user",
                "content": text
            }));
            trim_history(&mut state.messages, &mut state.memory_summary);

            let llm_effect = build_llm_effect(&state, "0");
            ok_json(json!({
                "state": state,
                "effects": [llm_effect]
            }))
        }
        "effect.result" if event.from == "runtime" => {
            let effect_id = event
                .body
                .get("effect_id")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string();
            let kind = event.body.get("kind").and_then(|v| v.as_str()).unwrap_or("");
            let status = event.body.get("status").and_then(|v| v.as_str()).unwrap_or("");

            // Channel-scoped effect result handling (isolated per channel_id).
            // Guard `eff_ch_*` so stale/evicted channel callbacks never fall through to direct chat.
            if effect_id.starts_with("eff_ch_") || state.effect_channels.contains_key(&effect_id) {
                let ch_id = match state.effect_channels.remove(&effect_id) {
                    Some(c) => c,
                    None => return ok_json(json!({ "state": state, "effects": [] })),
                };
                let mut conv = match state.conversations.remove(&ch_id) {
                    Some(c) => c,
                    None => return ok_json(json!({ "state": state, "effects": [] })),
                };
                conv.last_turn = state.turn;
                let ch_to = format!("channel:{}", ch_id);

                if let Some(tool_call_id) = conv.pending_tools.remove(&effect_id) {
                    let raw_payload =
                        serde_json::to_string(&event.body).unwrap_or_else(|_| "{}".to_string());
                    let tool_payload = if raw_payload.chars().count() > MAX_TOOL_RESULT_CHARS {
                        let preview: String =
                            raw_payload.chars().take(MAX_TOOL_RESULT_CHARS).collect();
                        json!({
                            "status": status,
                            "truncated": true,
                            "preview": preview
                        })
                        .to_string()
                    } else {
                        raw_payload
                    };
                    conv.messages.push(json!({
                        "role": "tool",
                        "tool_call_id": tool_call_id,
                        "content": tool_payload
                    }));
                    trim_history_capped(
                        &mut conv.messages,
                        &mut conv.memory_summary,
                        MAX_CHANNEL_HISTORY,
                        MAX_CHANNEL_HISTORY_BYTES,
                    );

                    if conv.pending_tools.is_empty() {
                        let round_tag = conv.tool_round.to_string();
                        let (llm_eff_id, next_llm) =
                            build_channel_llm_effect(&mut state, &ch_id, &conv, &round_tag);
                        state.conversations.insert(ch_id.clone(), conv);
                        state.effect_channels.insert(llm_eff_id, ch_id.clone());
                        evict_stale_conversations(&mut state, Some(&ch_id));
                        return ok_json(json!({
                            "state": state,
                            "effects": [next_llm]
                        }));
                    } else {
                        state.conversations.insert(ch_id, conv);
                        return ok_json(json!({ "state": state, "effects": [] }));
                    }
                }

                match kind {
                    "llm.invoke" if status == "ok" => {
                        let reply = event
                            .body
                            .get("text")
                            .and_then(|v| v.as_str())
                            .unwrap_or("")
                            .to_string();
                        let tool_calls = event
                            .body
                            .get("tool_calls")
                            .and_then(|v| v.as_array())
                            .cloned()
                            .unwrap_or_default();

                        if !tool_calls.is_empty() && conv.tool_round < state.max_tool_rounds {
                            conv.tool_round += 1;
                            conv.messages.push(json!({
                                "role": "assistant",
                                "content": reply,
                                "tool_calls": tool_calls
                            }));

                            let mut effects = Vec::new();
                            for (idx, tc) in tool_calls.iter().enumerate() {
                                match translate_channel_tool_call(
                                    &mut state,
                                    &ch_id,
                                    conv.tool_round,
                                    conv.hop_count,
                                    idx,
                                    tc,
                                ) {
                                    Ok((eff_id, tc_id, is_async, eff)) => {
                                        if is_async {
                                            conv.pending_tools.insert(eff_id.clone(), tc_id);
                                            state.effect_channels.insert(eff_id, ch_id.clone());
                                        } else {
                                            conv.messages.push(json!({
                                                "role": "tool",
                                                "tool_call_id": tc_id,
                                                "content": "{\"status\":\"ok\"}"
                                            }));
                                        }
                                        effects.push(eff);
                                    }
                                    Err(err_msg) => {
                                        let tc_id = tc
                                            .get("id")
                                            .and_then(|v| v.as_str())
                                            .unwrap_or("call_0");
                                        conv.messages.push(json!({
                                            "role": "tool",
                                            "tool_call_id": tc_id,
                                            "content": json!({ "status": "error", "error": err_msg }).to_string()
                                        }));
                                    }
                                }
                            }
                            trim_history_capped(
                                &mut conv.messages,
                                &mut conv.memory_summary,
                                MAX_CHANNEL_HISTORY,
                                MAX_CHANNEL_HISTORY_BYTES,
                            );

                            if conv.pending_tools.is_empty() {
                                let round_tag = conv.tool_round.to_string();
                                let (llm_eff_id, next_llm) =
                                    build_channel_llm_effect(&mut state, &ch_id, &conv, &round_tag);
                                state.effect_channels.insert(llm_eff_id, ch_id.clone());
                                effects.push(next_llm);
                            }

                            state.conversations.insert(ch_id.clone(), conv);
                            evict_stale_conversations(&mut state, Some(&ch_id));
                            return ok_json(json!({
                                "state": state,
                                "effects": effects
                            }));
                        }

                        let final_reply = if reply.is_empty() && !tool_calls.is_empty() {
                            format!(
                                "Reached max tool rounds ({}) without a final response.",
                                state.max_tool_rounds
                            )
                        } else {
                            reply
                        };

                        conv.tool_round = 0;
                        let hop_count = conv.hop_count;
                        if final_reply.trim().is_empty() {
                            state.conversations.insert(ch_id.clone(), conv);
                            evict_stale_conversations(&mut state, Some(&ch_id));
                            return ok_json(json!({
                                "state": state,
                                "effects": []
                            }));
                        }

                        conv.messages.push(json!({
                            "role": "assistant",
                            "content": final_reply.clone()
                        }));
                        trim_history_capped(
                            &mut conv.messages,
                            &mut conv.memory_summary,
                            MAX_CHANNEL_HISTORY,
                            MAX_CHANNEL_HISTORY_BYTES,
                        );
                        state.conversations.insert(ch_id.clone(), conv);
                        evict_stale_conversations(&mut state, Some(&ch_id));
                        let reply_seq = next_eff_seq(&mut state);

                        return ok_json(json!({
                            "state": state,
                            "effects": [{
                                "effect_id": format!("eff_ch_reply_{}_{}", state.turn, reply_seq),
                                "kind": "send_message",
                                "channel_id": ch_id,
                                "input": {
                                    "to": ch_to,
                                    "kind": "chat.message",
                                    "hop_count": hop_count,
                                    "body": { "text": final_reply, "hop_count": hop_count }
                                }
                            }]
                        }));
                    }
                    "llm.invoke" => {
                        conv.tool_round = 0;
                        conv.pending_tools.clear();
                        let hop_count = conv.hop_count;
                        state.conversations.insert(ch_id.clone(), conv);
                        let err_detail = event
                            .body
                            .get("error")
                            .or_else(|| event.body.get("reason"))
                            .and_then(|v| v.as_str())
                            .unwrap_or("unknown llm error");
                        let err_seq = next_eff_seq(&mut state);

                        return ok_json(json!({
                            "state": state,
                            "effects": [{
                                "effect_id": format!("eff_ch_err_{}_{}", state.turn, err_seq),
                                "kind": "send_message",
                                "channel_id": ch_id,
                                "input": {
                                    "to": ch_to,
                                    "kind": "chat.message",
                                    "hop_count": hop_count,
                                    "body": { "text": format!("llm error: {err_detail}"), "hop_count": hop_count }
                                }
                            }]
                        }));
                    }
                    _ => {
                        state.conversations.insert(ch_id, conv);
                        return ok_json(json!({ "state": state, "effects": [] }));
                    }
                }
            }

            let to = state
                .pending_reply_to
                .clone()
                .unwrap_or_else(|| state.owner.clone());

            // If this effect was part of an active LLM tool-calling round, feed it back to the LLM.
            if let Some(tool_call_id) = state.pending_tools.remove(&effect_id) {
                let raw_payload =
                    serde_json::to_string(&event.body).unwrap_or_else(|_| "{}".to_string());
                let tool_payload = if raw_payload.chars().count() > MAX_TOOL_RESULT_CHARS {
                    let preview: String = raw_payload.chars().take(MAX_TOOL_RESULT_CHARS).collect();
                    json!({
                        "status": status,
                        "truncated": true,
                        "preview": preview
                    })
                    .to_string()
                } else {
                    raw_payload
                };
                state.messages.push(json!({
                    "role": "tool",
                    "tool_call_id": tool_call_id,
                    "content": tool_payload
                }));
                trim_history(&mut state.messages, &mut state.memory_summary);

                if state.pending_tools.is_empty() {
                    let round_tag = state.tool_round.to_string();
                    let next_llm = build_llm_effect(&state, &round_tag);
                    return ok_json(json!({
                        "state": state,
                        "effects": [next_llm]
                    }));
                } else {
                    return ok_json(json!({ "state": state, "effects": [] }));
                }
            }

            match kind {
                "llm.invoke" if status == "ok" => {
                    let reply = event
                        .body
                        .get("text")
                        .and_then(|v| v.as_str())
                        .unwrap_or("")
                        .to_string();
                    let tool_calls = event
                        .body
                        .get("tool_calls")
                        .and_then(|v| v.as_array())
                        .cloned()
                        .unwrap_or_default();

                    if !tool_calls.is_empty() && state.tool_round < state.max_tool_rounds {
                        state.tool_round += 1;
                        state.messages.push(json!({
                            "role": "assistant",
                            "content": reply,
                            "tool_calls": tool_calls
                        }));

                        let mut effects = Vec::new();
                        for (idx, tc) in tool_calls.iter().enumerate() {
                            match translate_tool_call(&mut state, idx, tc) {
                                Ok(eff) => effects.push(eff),
                                Err(err_msg) => {
                                    let tc_id = tc
                                        .get("id")
                                        .and_then(|v| v.as_str())
                                        .unwrap_or("call_0");
                                    state.messages.push(json!({
                                        "role": "tool",
                                        "tool_call_id": tc_id,
                                        "content": json!({ "status": "error", "error": err_msg }).to_string()
                                    }));
                                }
                            }
                        }
                        trim_history(&mut state.messages, &mut state.memory_summary);

                        if state.pending_tools.is_empty() {
                            let round_tag = state.tool_round.to_string();
                            effects.push(build_llm_effect(&state, &round_tag));
                        }

                        return ok_json(json!({
                            "state": state,
                            "effects": effects
                        }));
                    }

                    let final_reply = if reply.is_empty() && !tool_calls.is_empty() {
                        format!(
                            "Reached max tool rounds ({}) without a final response.",
                            state.max_tool_rounds
                        )
                    } else {
                        reply
                    };

                    state.tool_round = 0;
                    state.messages.push(json!({
                        "role": "assistant",
                        "content": final_reply.clone()
                    }));
                    trim_history(&mut state.messages, &mut state.memory_summary);

                    ok_json(json!({
                        "state": state,
                        "effects": [{
                            "effect_id": format!("eff_reply_{}", state.turn),
                            "kind": "send_message",
                            "input": {
                                "to": to,
                                "kind": "chat.message",
                                "body": { "text": final_reply }
                            }
                        }]
                    }))
                }
                "llm.invoke" => {
                    state.tool_round = 0;
                    state.pending_tools.clear();
                    let err_detail = event
                        .body
                        .get("error")
                        .or_else(|| event.body.get("reason"))
                        .and_then(|v| v.as_str())
                        .unwrap_or("unknown llm error");

                    ok_json(json!({
                        "state": state,
                        "effects": [{
                            "effect_id": format!("eff_llm_err_{}", state.turn),
                            "kind": "send_message",
                            "input": {
                                "to": to,
                                "kind": "chat.message",
                                "body": { "text": format!("llm error: {err_detail}") }
                            }
                        }]
                    }))
                }
                "code.eval" => {
                    let msg = if status == "ok" {
                        let res = event.body.get("result").cloned().unwrap_or(Value::Null);
                        format!("eval ok: {}", res)
                    } else {
                        let reason = event
                            .body
                            .get("reason")
                            .and_then(|v| v.as_str())
                            .unwrap_or("error");
                        format!("eval err: {reason}")
                    };

                    ok_json(json!({
                        "state": state,
                        "effects": [{
                            "effect_id": format!("eff_eval_note_{}", state.turn),
                            "kind": "send_message",
                            "input": {
                                "to": to,
                                "kind": "chat.message",
                                "body": { "text": msg }
                            }
                        }]
                    }))
                }
                "http.request" => {
                    let msg = if status == "ok" || status == "completed" {
                        if event.body.get("approved").and_then(|v| v.as_bool()) == Some(true) {
                            "http.request approved and completed".to_string()
                        } else {
                            let body = event.body.get("body").and_then(|v| v.as_str()).unwrap_or("");
                            format!("http ok: {body}")
                        }
                    } else {
                        "http.request was denied by operator".to_string()
                    };

                    ok_json(json!({
                        "state": state,
                        "effects": [{
                            "effect_id": format!("eff_http_note_{}", state.turn),
                            "kind": "send_message",
                            "input": {
                                "to": to,
                                "kind": "chat.message",
                                "body": { "text": msg }
                            }
                        }]
                    }))
                }
                "aws.request" => {
                    let msg = if status == "ok" {
                        let body = event.body.get("body").and_then(|v| v.as_str()).unwrap_or("");
                        format!("aws ok: {body}")
                    } else {
                        let reason = event.body.get("reason").and_then(|v| v.as_str()).unwrap_or("error");
                        format!("aws err: {reason}")
                    };

                    ok_json(json!({
                        "state": state,
                        "effects": [{
                            "effect_id": format!("eff_aws_note_{}", state.turn),
                            "kind": "send_message",
                            "input": {
                                "to": to,
                                "kind": "chat.message",
                                "body": { "text": msg }
                            }
                        }]
                    }))
                }
                "kv.get" => {
                    let val = event
                        .body
                        .get("value")
                        .map(|v| v.to_string())
                        .unwrap_or_else(|| "null".to_string());

                    ok_json(json!({
                        "state": state,
                        "effects": [{
                            "effect_id": format!("eff_kv_note_{}", state.turn),
                            "kind": "send_message",
                            "input": {
                                "to": to,
                                "kind": "chat.message",
                                "body": { "text": format!("kv={val}") }
                            }
                        }]
                    }))
                }
                "duckdb.query" => {
                    let msg = if status == "ok" {
                        let rows = event.body.get("rows").cloned().unwrap_or(json!([]));
                        format!("sql ok: {}", rows)
                    } else {
                        let reason = event
                            .body
                            .get("reason")
                            .and_then(|v| v.as_str())
                            .unwrap_or("error");
                        format!("sql err: {reason}")
                    };

                    ok_json(json!({
                        "state": state,
                        "effects": [{
                            "effect_id": format!("eff_sql_note_{}", state.turn),
                            "kind": "send_message",
                            "input": {
                                "to": to,
                                "kind": "chat.message",
                                "body": { "text": msg }
                            }
                        }]
                    }))
                }
                _ => ok_json(json!({ "state": state, "effects": [] })),
            }
        }
        other => err_json(&format!("unsupported event kind: {other}")),
    }
}

#[no_mangle]
pub extern "C" fn ox_migrate(_ver_ptr: i32, _ver_len: i32, state_ptr: i32, state_len: i32) -> i64 {
    let mut state: State = match serde_json::from_slice(read_bytes(state_ptr, state_len)) {
        Ok(s) => s,
        Err(e) => return err_json(&format!("invalid state for migration: {e}")),
    };
    state.schema_version = SCHEMA_VERSION;
    ok_json(json!({ "state": state }))
}
