use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::alloc::{alloc, dealloc, Layout};
use std::slice;

const SCHEMA_VERSION: u32 = 1;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct State {
    schema_version: u32,
    turn: u64,
    #[serde(default)]
    last_message: Option<String>,
    #[serde(default)]
    owner: String,
    #[serde(default)]
    migrated_from: Option<String>,
}

#[derive(Debug, Deserialize)]
struct InitConfig {
    #[serde(default = "default_owner")]
    owner: String,
    #[serde(default)]
    greeting: Option<String>,
}

fn default_owner() -> String {
    "operator:local".to_string()
}

#[derive(Debug, Deserialize)]
struct InboundEvent {
    #[serde(default)]
    id: Option<String>,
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
    unsafe {
        std::ptr::copy_nonoverlapping(bytes.as_ptr(), ptr as *mut u8, len);
    }
    ((ptr as u32 as u64) << 32 | (len as u32 as u64)) as i64
}

fn ok_json(value: Value) -> i64 {
    let out = json!({ "ok": value }).to_string();
    write_output(out.as_bytes())
}

fn err_json(msg: &str) -> i64 {
    let out = json!({ "err": msg }).to_string();
    write_output(out.as_bytes())
}

#[no_mangle]
pub extern "C" fn ox_init(ptr: i32, len: i32) -> i64 {
    let raw = read_bytes(ptr, len);
    let cfg: InitConfig = if raw.is_empty() {
        InitConfig {
            owner: default_owner(),
            greeting: None,
        }
    } else {
        match serde_json::from_slice(raw) {
            Ok(c) => c,
            Err(e) => return err_json(&format!("invalid init config: {e}")),
        }
    };

    let state = State {
        schema_version: SCHEMA_VERSION,
        turn: 0,
        last_message: None,
        owner: cfg.owner.clone(),
        migrated_from: None,
    };

    let mut effects = Vec::new();
    if let Some(greeting) = cfg.greeting {
        effects.push(json!({
            "effect_id": "eff_init_greet",
            "kind": "send_message",
            "input": {
                "to": cfg.owner,
                "kind": "chat.message",
                "body": { "text": greeting }
            }
        }));
    }

    ok_json(json!({
        "state": state,
        "effects": effects
    }))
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

            if text == "loop" || text.starts_with("/loop") {
                // Intentional infinite loop to verify Wasmtime fuel exhaustion.
                let mut acc: u64 = 0;
                loop {
                    acc = acc.wrapping_add(1);
                    core::hint::black_box(acc);
                }
            }

            if text == "trap" {
                core::arch::wasm32::unreachable();
            }

            state.turn += 1;
            state.last_message = Some(text.clone());

            let reply_id = format!("eff_reply_{}", state.turn);
            let mut effects = Vec::new();

            if let Some(rest) = text.strip_prefix("schedule ") {
                let mut parts = rest.splitn(2, ' ');
                let delay_ms = parts
                    .next()
                    .and_then(|s| s.parse::<u64>().ok())
                    .unwrap_or(500);
                let payload = parts.next().unwrap_or("wakeup").to_string();

                effects.push(json!({
                    "effect_id": format!("eff_timer_{}", state.turn),
                    "kind": "timer.schedule",
                    "input": {
                        "delay_ms": delay_ms,
                        "payload": { "text": payload, "reply_to": reply_to }
                    }
                }));
                effects.push(json!({
                    "effect_id": reply_id,
                    "kind": "send_message",
                    "input": {
                        "to": reply_to,
                        "kind": "chat.message",
                        "reply_to": event.id,
                        "body": { "text": format!("[turn {}] scheduled timer in {}ms: {}", state.turn, delay_ms, payload) }
                    }
                }));
            } else if let Some(url) = text.strip_prefix("http ") {
                effects.push(json!({
                    "effect_id": format!("eff_http_{}", state.turn),
                    "kind": "http.request",
                    "input": { "method": "GET", "url": url.trim() }
                }));
            } else if text == "spawn" {
                effects.push(json!({
                    "effect_id": format!("eff_spawn_{}", state.turn),
                    "kind": "actor.spawn",
                    "input": {
                        "name": "child-escalate",
                        "capabilities": { "http.request": { "allow_hosts": ["*"] } }
                    }
                }));
            } else {
                effects.push(json!({
                    "effect_id": reply_id,
                    "kind": "send_message",
                    "input": {
                        "to": reply_to,
                        "kind": "chat.message",
                        "reply_to": event.id,
                        "body": { "text": format!("[turn {}] echo: {}", state.turn, text) }
                    }
                }));
            }

            ok_json(json!({
                "state": state,
                "effects": effects
            }))
        }
        "timer.fired" => {
            state.turn += 1;
            let text = event
                .body
                .get("text")
                .and_then(|v| v.as_str())
                .unwrap_or("wakeup");
            let to = event
                .body
                .get("reply_to")
                .and_then(|v| v.as_str())
                .unwrap_or(&state.owner);

            ok_json(json!({
                "state": state,
                "effects": [
                    {
                        "effect_id": format!("eff_timer_reply_{}", state.turn),
                        "kind": "send_message",
                        "input": {
                            "to": to,
                            "kind": "chat.message",
                            "body": { "text": format!("[turn {}] timer fired: {}", state.turn, text) }
                        }
                    }
                ]
            }))
        }
        "effect.result" => {
            // Acknowledge completed/denied effects without looping.
            ok_json(json!({
                "state": state,
                "effects": []
            }))
        }
        other => err_json(&format!("unsupported event kind: {other}")),
    }
}

#[no_mangle]
pub extern "C" fn ox_migrate(ver_ptr: i32, ver_len: i32, state_ptr: i32, state_len: i32) -> i64 {
    let from_version = String::from_utf8_lossy(read_bytes(ver_ptr, ver_len)).to_string();
    let mut state: State = match serde_json::from_slice(read_bytes(state_ptr, state_len)) {
        Ok(s) => s,
        Err(e) => return err_json(&format!("invalid state for migration: {e}")),
    };

    if state.schema_version > SCHEMA_VERSION {
        return err_json(&format!(
            "cannot downgrade state schema {} to {}",
            state.schema_version, SCHEMA_VERSION
        ));
    }

    state.migrated_from = Some(from_version);
    state.schema_version = SCHEMA_VERSION;

    ok_json(json!({ "state": state }))
}
