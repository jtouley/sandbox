//! A C ABI over the read path for the Go MCP server: JSON text in, JSON text out (`include/hdr.h`).
//!
//! Nothing but JSON strings and one opaque handle cross the boundary, so the Go side needs no knowledge of Rust
//! types and there is no shared memory layout to keep in step. A panic never unwinds into the caller: each entry
//! point catches it and answers with a plain-words refusal instead.

use std::ffi::{c_char, CStr, CString};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::PathBuf;
use std::ptr;

use hdr_query::{tools, Engine};
use serde_json::{json, Value};

/// The opaque handle the C side holds.
pub struct HdrEngine(Engine);

/// Go calls one engine from many goroutines: this stops the build if the engine ever stops being `Send + Sync`.
const _: fn() = || {
    fn shared<T: Send + Sync>() {}
    shared::<Engine>();
};

fn refusal(code: &str, message: &str) -> Value {
    json!({"refusal": {"code": code, "message": message}})
}

fn into_c(v: &Value) -> *mut c_char {
    // serde_json never writes a NUL byte (it escapes U+0000 as \u0000), so this cannot fail.
    CString::new(v.to_string()).map_or(ptr::null_mut(), CString::into_raw)
}

/// Read a C string as JSON; a null pointer, bad UTF-8 or bad JSON is a refusal.
///
/// # Safety
/// `text` is null or points to a NUL-terminated string that stays valid for the call.
unsafe fn read_json(text: *const c_char) -> Result<Value, Value> {
    if text.is_null() {
        return Err(refusal("bad_request", "The request was empty."));
    }
    let s = CStr::from_ptr(text)
        .to_str()
        .map_err(|_| refusal("bad_request", "The request was not valid text."))?;
    serde_json::from_str(s).map_err(|_| refusal("bad_request", "The request was not valid JSON."))
}

const PANIC: &str = "Something went wrong inside the registry while answering, so there is no answer. Try again, \
                     or ask a narrower question; the maintainer can see the cause in the server's own log.";

/// # Safety
/// `config` is null or a NUL-terminated string; `error` is null or a valid place to write one pointer.
#[no_mangle]
pub unsafe extern "C" fn hdr_open(
    config: *const c_char,
    error: *mut *mut c_char,
) -> *mut HdrEngine {
    let result = catch_unwind(AssertUnwindSafe(|| -> Result<Box<HdrEngine>, Value> {
        let cfg = read_json(config)?;
        let path = |k: &str| {
            cfg.get(k)
                .and_then(Value::as_str)
                .map(PathBuf::from)
                .ok_or_else(|| {
                    refusal(
                        "bad_config",
                        &format!("The server's settings have no {k} folder."),
                    )
                })
        };
        let (root, lake) = (path("root")?, path("lake")?);
        let registry = hdr_registry::load_registry(&root).map_err(|e| {
            refusal(
                "registry_invalid",
                &format!("The catalog could not be loaded: {e}"),
            )
        })?;
        Ok(Box::new(HdrEngine(Engine::new(registry, lake))))
    }))
    .unwrap_or_else(|_| Err(refusal("internal", PANIC)));
    match result {
        Ok(engine) => Box::into_raw(engine),
        Err(e) => {
            if !error.is_null() {
                *error = into_c(&e);
            }
            ptr::null_mut()
        }
    }
}

/// # Safety
/// `engine` is null or a handle from `hdr_open` not yet closed; `request` is null or a NUL-terminated string.
#[no_mangle]
pub unsafe extern "C" fn hdr_call(engine: *const HdrEngine, request: *const c_char) -> *mut c_char {
    let answer = catch_unwind(AssertUnwindSafe(|| {
        let Some(engine) = engine.as_ref() else {
            return refusal("not_open", "The registry is not open.");
        };
        match read_json(request) {
            Err(e) => e,
            Ok(req) => match req.get("tool").and_then(Value::as_str) {
                None => refusal("bad_request", "The request names no tool."),
                Some(tool) => tools::call(&engine.0, tool, req.get("args").unwrap_or(&Value::Null)),
            },
        }
    }))
    .unwrap_or_else(|_| refusal("internal", PANIC));
    into_c(&answer)
}

#[no_mangle]
pub extern "C" fn hdr_tools() -> *mut c_char {
    into_c(&json!(tools::TOOLS))
}

/// # Safety
/// `text` is null or a string this library returned, freed once.
#[no_mangle]
pub unsafe extern "C" fn hdr_free(text: *mut c_char) {
    if !text.is_null() {
        drop(CString::from_raw(text));
    }
}

/// # Safety
/// `engine` is null or a handle from `hdr_open`, closed once, with no call on it still running.
#[no_mangle]
pub unsafe extern "C" fn hdr_close(engine: *mut HdrEngine) {
    if !engine.is_null() {
        drop(Box::from_raw(engine));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    unsafe fn take(p: *mut c_char) -> Value {
        let v = serde_json::from_str(CStr::from_ptr(p).to_str().unwrap()).unwrap();
        hdr_free(p);
        v
    }

    #[test]
    fn bad_input_is_a_refusal_not_a_crash() {
        unsafe {
            let mut err = ptr::null_mut();
            let cfg = CString::new("{\"root\": \"/nonexistent\"}").unwrap();
            assert!(hdr_open(cfg.as_ptr(), &mut err).is_null());
            assert_eq!(take(err)["refusal"]["code"], "bad_config");
            assert_eq!(
                take(hdr_call(ptr::null(), ptr::null()))["refusal"]["code"],
                "not_open"
            );
            let tools = take(hdr_tools());
            assert!(tools.as_array().unwrap().iter().any(|t| t == "get_rate"));
            hdr_free(ptr::null_mut());
            hdr_close(ptr::null_mut());
        }
    }

    #[test]
    fn opens_the_fixture_registry_and_answers() {
        let root = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../hdr-registry/tests/fixtures"
        );
        let lake = std::env::temp_dir().join(format!("hdr-ffi-test-{}", std::process::id()));
        unsafe {
            let cfg = CString::new(json!({"root": root, "lake": lake}).to_string()).unwrap();
            let mut err = ptr::null_mut();
            let e = hdr_open(cfg.as_ptr(), &mut err);
            assert!(
                !e.is_null(),
                "{}",
                if err.is_null() {
                    Value::Null
                } else {
                    take(err)
                }
            );
            let req = CString::new("{\"tool\": \"list_sources\"}").unwrap();
            assert!(take(hdr_call(e, req.as_ptr())).get("ok").is_some());
            let bad = CString::new("{\"tool\": \"get_series\", \"args\": {}}").unwrap();
            assert_eq!(
                take(hdr_call(e, bad.as_ptr()))["refusal"]["code"],
                "missing_argument"
            );
            let junk = CString::new("not json").unwrap();
            assert_eq!(
                take(hdr_call(e, junk.as_ptr()))["refusal"]["code"],
                "bad_request"
            );
            hdr_close(e);
        }
    }
}
