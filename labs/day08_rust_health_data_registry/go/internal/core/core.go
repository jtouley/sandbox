// Package core calls the Rust read path through its C ABI (crates/hdr-ffi/include/hdr.h): JSON text in, JSON text
// out, one opaque engine handle. Build the static library first (make build, or cargo build --release -p hdr-ffi).
package core

/*
#cgo CFLAGS: -I${SRCDIR}/../../../crates/hdr-ffi/include
#cgo LDFLAGS: ${SRCDIR}/../../../target/release/libhdr_ffi.a -ldl -lm -lpthread
#include <stdlib.h>
#include "hdr.h"
*/
import "C"

import (
	"encoding/json"
	"errors"
	"fmt"
	"runtime"
	"unsafe"
)

// Refusal is the core's plain-words answer when it can't answer: Code is for programs, Message for the person.
type Refusal struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

func (r *Refusal) Error() string { return r.Message }

// Engine is one open registry and lake. It is safe for concurrent use: the Rust side guards its own caches.
type Engine struct {
	h *C.HdrEngine
}

func take(p *C.char) []byte {
	defer C.hdr_free(p)
	return []byte(C.GoString(p))
}

// Open loads the registry at root (catalog/, contracts/, semantic/) and opens the lake at lake, read-only.
func Open(root, lake string) (*Engine, error) {
	cfg, err := json.Marshal(map[string]string{"root": root, "lake": lake})
	if err != nil {
		return nil, err
	}
	ccfg := C.CString(string(cfg))
	defer C.free(unsafe.Pointer(ccfg))
	var cerr *C.char
	h := C.hdr_open(ccfg, &cerr)
	if h == nil {
		if cerr == nil {
			return nil, errors.New("the registry could not be opened")
		}
		var out struct{ Refusal *Refusal }
		if json.Unmarshal(take(cerr), &out) == nil && out.Refusal != nil {
			return nil, out.Refusal
		}
		return nil, errors.New("the registry could not be opened")
	}
	e := &Engine{h: h}
	runtime.SetFinalizer(e, (*Engine).Close)
	return e, nil
}

// Close frees the engine. Calls after Close are refused, not undefined.
func (e *Engine) Close() {
	if e.h != nil {
		C.hdr_close(e.h)
		e.h = nil
	}
}

// Call runs one tool. It returns the tool's answer as JSON, or the core's refusal.
func (e *Engine) Call(tool string, args json.RawMessage) (json.RawMessage, *Refusal) {
	if len(args) == 0 {
		args = json.RawMessage("{}")
	}
	req, err := json.Marshal(struct {
		Tool string          `json:"tool"`
		Args json.RawMessage `json:"args"`
	}{tool, args})
	if err != nil {
		return nil, &Refusal{Code: "bad_request", Message: "The question's details were not valid JSON."}
	}
	creq := C.CString(string(req))
	defer C.free(unsafe.Pointer(creq))
	out := take(C.hdr_call(e.h, creq))
	runtime.KeepAlive(e)
	var answer struct {
		OK      json.RawMessage `json:"ok"`
		Refusal *Refusal        `json:"refusal"`
	}
	if err := json.Unmarshal(out, &answer); err != nil {
		return nil, &Refusal{Code: "internal", Message: fmt.Sprintf("The registry's answer could not be read (%d bytes).", len(out))}
	}
	if answer.Refusal != nil {
		return nil, answer.Refusal
	}
	return answer.OK, nil
}

// Tools lists the tool names the core answers.
func Tools() []string {
	var names []string
	_ = json.Unmarshal(take(C.hdr_tools()), &names)
	return names
}
