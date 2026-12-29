use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::alloc::{alloc, dealloc, Layout};
use std::slice;

const SCHEMA_VERSION: u32 = 1;
const MAX_HISTORY: usize = 40;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ChatTurn {
    role: String,
    content: String,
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
    messages: Vec<ChatTurn>,
    pending_reply_to: Option<String>,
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
}

fn default_owner() -> String {
    "operator:local".to_string()
}
fn default_system() -> String {
    "You are a concise, helpful assistant running inside ox-runtime.".to_string()
}
fn default_model() -> String {
    "default".to_string()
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

#[no_mangle]
pub extern "C" fn ox_init(ptr: i32, len: i32) -> i64 {
    let raw = read_bytes(ptr, len);
    let cfg: InitConfig = if raw.is_empty() {
        InitConfig {
            owner: default_owner(),
            system_prompt: default_system(),
            model: default_model(),
            provider: None,
        }
    } else {
        match serde_json::from_slice(raw) {
            Ok(c) => c,
            Err(e) => return err_json(&format!("invalid init config: {e}")),
        }
    };

    let state = State {
        schema_version: SCHEMA_VERSION,
        system_prompt: cfg.system_prompt,
        model: cfg.model,
        provider: cfg.provider,
        owner: cfg.owner,
        turn: 0,
        messages: Vec::new(),
        pending_reply_to: None,
    };

    ok_json(json!({ "state": state, "effects": [] }))
}

fn trim_history(messages: &mut Vec<ChatTurn>) {
    if messages.len() > MAX_HISTORY {
        let drop_count = messages.len() - MAX_HISTORY;
        messages.drain(0..drop_count);
    }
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
        "chat.message" | "actor.message" => {
            let text = event
                .body
                .get("text")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string();

            state.turn += 1;
            state.pending_reply_to = Some(reply_to);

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

            state.messages.push(ChatTurn {
                role: "user".to_string(),
                content: text,
            });
            trim_history(&mut state.messages);

            let mut llm_messages = vec![json!({
                "role": "system",
                "content": state.system_prompt
            })];
            for m in &state.messages {
                llm_messages.push(json!({
                    "role": m.role,
                    "content": m.content
                }));
            }

            let mut llm_input = json!({
                "model": state.model,
                "messages": llm_messages,
                "stream": true,
                "max_tokens": 1024
            });
            if let Some(ref prov) = state.provider {
                llm_input["provider"] = json!(prov);
            }

            ok_json(json!({
                "state": state,
                "effects": [{
                    "effect_id": format!("eff_llm_{}", state.turn),
                    "kind": "llm.invoke",
                    "input": llm_input
                }]
            }))
        }
        "effect.result" => {
            let kind = event.body.get("kind").and_then(|v| v.as_str()).unwrap_or("");
            let status = event.body.get("status").and_then(|v| v.as_str()).unwrap_or("");
            let to = state
                .pending_reply_to
                .clone()
                .unwrap_or_else(|| state.owner.clone());

            match kind {
                "llm.invoke" if status == "ok" => {
                    let reply = event
                        .body
                        .get("text")
                        .and_then(|v| v.as_str())
                        .unwrap_or("")
                        .to_string();

                    state.messages.push(ChatTurn {
                        role: "assistant".to_string(),
                        content: reply.clone(),
                    });
                    trim_history(&mut state.messages);

                    ok_json(json!({
                        "state": state,
                        "effects": [{
                            "effect_id": format!("eff_reply_{}", state.turn),
                            "kind": "send_message",
                            "input": {
                                "to": to,
                                "kind": "chat.message",
                                "body": { "text": reply }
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
