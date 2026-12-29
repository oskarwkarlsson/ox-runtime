use boa_engine::context::time::FixedClock;
use boa_engine::context::{ContextBuilder, HostHooks};
use boa_engine::module::IdleModuleLoader;
use boa_engine::property::Attribute;
use boa_engine::{js_string, Context, JsValue, NativeFunction, Source};
use serde::Deserialize;
use serde_json::{json, Value};
use std::alloc::{alloc, dealloc, Layout};
use std::cell::RefCell;
use std::rc::Rc;
use std::slice;

// Deterministic custom getrandom backend so the sandbox requires ZERO WASI / JS / OS imports.
#[no_mangle]
pub unsafe extern "Rust" fn __getrandom_v03_custom(
    dest: *mut u8,
    len: usize,
) -> Result<(), getrandom::Error> {
    static mut SEED: u64 = 0x9E37_79B9_7F4A_7C15;
    let slice = slice::from_raw_parts_mut(dest, len);
    for byte in slice.iter_mut() {
        SEED = SEED
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        *byte = (SEED >> 33) as u8;
    }
    Ok(())
}

thread_local! {
    static LOGS: RefCell<Vec<String>> = const { RefCell::new(Vec::new()) };
}

const MAX_LOG_LINES: usize = 200;

#[derive(Debug, Deserialize)]
struct EvalRequest {
    code: String,
    #[serde(default)]
    input: Value,
    #[serde(default)]
    now_ms: u64,
}

#[derive(Debug, Clone, Copy)]
struct SandboxHooks {
    now_ms: i64,
}

impl HostHooks for SandboxHooks {
    fn utc_now(&self) -> i64 {
        self.now_ms
    }

    fn local_timezone_offset_seconds(&self, _unix_time_seconds: i64) -> i32 {
        0
    }

    fn max_buffer_size(&self, _context: &mut Context) -> u64 {
        16 * 1024 * 1024
    }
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

fn console_log(
    _this: &JsValue,
    args: &[JsValue],
    context: &mut Context,
) -> boa_engine::JsResult<JsValue> {
    let mut parts = Vec::with_capacity(args.len());
    for arg in args {
        let s = arg.to_string(context)?.to_std_string_escaped();
        parts.push(s);
    }
    let line = parts.join(" ");
    LOGS.with(|logs| {
        let mut guard = logs.borrow_mut();
        if guard.len() < MAX_LOG_LINES {
            guard.push(line);
        }
    });
    Ok(JsValue::undefined())
}

#[no_mangle]
pub extern "C" fn ox_eval(ptr: i32, len: i32) -> i64 {
    LOGS.with(|logs| logs.borrow_mut().clear());

    let req: EvalRequest = match serde_json::from_slice(read_bytes(ptr, len)) {
        Ok(r) => r,
        Err(e) => return err_json(&format!("invalid eval request: {e}")),
    };

    let mut context = match ContextBuilder::new()
        .clock(Rc::new(FixedClock::from_millis(req.now_ms)))
        .host_hooks(Rc::new(SandboxHooks {
            now_ms: req.now_ms as i64,
        }))
        .module_loader(Rc::new(IdleModuleLoader))
        .build()
    {
        Ok(ctx) => ctx,
        Err(e) => return err_json(&format!("failed to initialize JS context: {e}")),
    };

    // Register minimal console.log capturing output into LOGS.
    let console = boa_engine::object::ObjectInitializer::new(&mut context)
        .function(NativeFunction::from_fn_ptr(console_log), js_string!("log"), 0)
        .build();
    let _ = context.register_global_property(js_string!("console"), console, Attribute::all());

    // Inject `input` global from JSON via JSON.parse so arbitrary nested JSON works natively.
    let input_json = serde_json::to_string(&req.input).unwrap_or_else(|_| "null".to_string());
    let input_escaped = serde_json::to_string(&input_json).unwrap_or_else(|_| "\"null\"".to_string());
    let setup_src = format!("globalThis.input = JSON.parse({input_escaped});");
    if let Err(e) = context.eval(Source::from_bytes(setup_src.as_bytes())) {
        return err_json(&format!("failed to bind input: {e}"));
    }

    // Support both REPL-style scripts (last expression value) and function bodies using top-level `return`.
    // In ECMAScript, a top-level `return` is always an early parse-time SyntaxError (zero code executed),
    // so falling back to an IIFE on a return SyntaxError never double-executes user code.
    let eval_result = match context.eval(Source::from_bytes(req.code.as_bytes())) {
        Ok(val) => val,
        Err(first_err) => {
            let err_msg = format!("{first_err}");
            if err_msg.contains("SyntaxError") && err_msg.to_lowercase().contains("return") {
                let wrapped = format!("(() => {{\n{}\n}})()", req.code);
                match context.eval(Source::from_bytes(wrapped.as_bytes())) {
                    Ok(val) => val,
                    Err(e) => {
                        let logs = LOGS.with(|l| l.borrow().clone());
                        return write_output(
                            json!({ "err": format!("{e}"), "logs": logs })
                                .to_string()
                                .as_bytes(),
                        );
                    }
                }
            } else {
                let logs = LOGS.with(|l| l.borrow().clone());
                return write_output(
                    json!({ "err": err_msg, "logs": logs })
                        .to_string()
                        .as_bytes(),
                );
            }
        }
    };

    let result_json: Value = match eval_result.to_json(&mut context) {
        Ok(Some(v)) => v,
        Ok(None) => Value::Null,
        Err(_) => Value::String(
            eval_result
                .to_string(&mut context)
                .map(|s| s.to_std_string_escaped())
                .unwrap_or_else(|_| "undefined".to_string()),
        ),
    };

    let logs = LOGS.with(|l| l.borrow().clone());
    ok_json(json!({
        "result": result_json,
        "logs": logs
    }))
}
