package viakite

import (
	"errors"
	"fmt"
	"os"
	"reflect"
	"runtime"
	"strings"
	"sync"
)

// maxFrames and maxChain are the server's limits: frames per exception and
// exceptions per chain.
const (
	maxFrames = 250
	maxChain  = 5
)

// frame is one stack frame as POST /v1/errors takes it.
type frame struct {
	AbsPath  string `json:"abs_path"`
	Function string `json:"function"`
	Module   string `json:"module,omitempty"`
	Lineno   int    `json:"lineno"`
	InApp    bool   `json:"in_app"`
}

// callerFrames is the stack of the code that called into the SDK, the
// oldest call first, without the SDK's own frames on top.
func callerFrames() []frame {
	pcs := make([]uintptr, maxFrames+16)
	n := runtime.Callers(2, pcs)
	raw := collect(pcs[:n])
	i := 0
	for i < len(raw) && isSDKFrame(raw[i]) {
		i++
	}
	return toFrames(raw[i:])
}

// panicFrames is the stack of a panic seen from a deferred function: the
// frames newer than runtime.gopanic are the SDK's and the deferred call's,
// so the stack starts at the function that panicked.
func panicFrames() []frame {
	pcs := make([]uintptr, maxFrames+16)
	n := runtime.Callers(2, pcs)
	raw := collect(pcs[:n])
	for i, f := range raw {
		if f.Function == "runtime.gopanic" {
			raw = raw[i+1:]
			break
		}
	}
	return toFrames(raw)
}

// collect reads the frames behind pcs, the newest first.
func collect(pcs []uintptr) []runtime.Frame {
	var out []runtime.Frame
	it := runtime.CallersFrames(pcs)
	for {
		f, more := it.Next()
		if f.Function != "" || f.File != "" {
			out = append(out, f)
		}
		if !more {
			return out
		}
	}
}

// toFrames turns frames (newest first) into the wire's frames, the oldest
// first, keeping the newest maxFrames.
func toFrames(raw []runtime.Frame) []frame {
	raw = raw[:min(len(raw), maxFrames)]
	out := make([]frame, len(raw))
	for i, f := range raw {
		module, function := splitFunction(f.Function)
		out[len(raw)-1-i] = frame{AbsPath: f.File, Function: function, Module: module, Lineno: f.Line,
			InApp: !isStdlib(f.File, module) && !isSDKFrame(f)}
	}
	return out
}

// splitFunction splits a full function name, such as
// "github.com/acme/shop/cart.(*Cart).Add", into its package path and the
// function: "github.com/acme/shop/cart" and "(*Cart).Add".
func splitFunction(name string) (module, function string) {
	slash := strings.LastIndex(name, "/")
	dot := strings.Index(name[slash+1:], ".")
	if dot < 0 {
		return "", name
	}
	cut := slash + 1 + dot
	return name[:cut], name[cut+1:]
}

// The SDK's package path and the standard library's source folder, worked
// out once from functions known to live there, so they hold with -trimpath
// and a moved GOROOT.
var (
	pathsOnce sync.Once
	sdkModule string
	stdlibDir string
)

func knownPaths() (sdk, stdlib string) {
	pathsOnce.Do(func() {
		sdkModule, _ = splitFunction(funcName(New))
		pc := reflect.ValueOf(strings.ToUpper).Pointer()
		if file, _ := runtime.FuncForPC(pc).FileLine(pc); strings.HasSuffix(file, "strings/strings.go") {
			stdlibDir = strings.TrimSuffix(file, "strings/strings.go")
		}
	})
	return sdkModule, stdlibDir
}

func funcName(fn any) string {
	return runtime.FuncForPC(reflect.ValueOf(fn).Pointer()).Name()
}

// isSDKFrame says whether f is the SDK's own code. The SDK's tests share
// its package and count as the caller's code.
func isSDKFrame(f runtime.Frame) bool {
	sdk, _ := knownPaths()
	module, _ := splitFunction(f.Function)
	return module == sdk && !strings.HasSuffix(f.File, "_test.go")
}

// isStdlib says whether a frame is the standard library's: its file is
// under GOROOT's source folder. A binary built with -trimpath has no such
// folder; there a package whose path's first part has no dot ("net/http",
// not "github.com/…") and isn't main is taken for the standard library.
func isStdlib(file, module string) bool {
	_, dir := knownPaths()
	if dir != "" {
		return strings.HasPrefix(file, dir)
	}
	first, _, _ := strings.Cut(module, "/")
	return module != "" && first != "main" && !strings.Contains(first, ".")
}

// exception is one error of the chain.
type exception struct {
	Type       string      `json:"type"`
	Value      string      `json:"value"`
	Mechanism  *mechanism  `json:"mechanism,omitempty"`
	Stacktrace *stacktrace `json:"stacktrace,omitempty"`
}

type mechanism struct {
	Type    string `json:"type"`
	Handled bool   `json:"handled"`
}

type stacktrace struct {
	Frames []frame `json:"frames"`
}

func stacktraceOf(frames []frame) *stacktrace {
	if len(frames) == 0 {
		return nil
	}
	return &stacktrace{Frames: frames}
}

// exceptionChain follows errors.Unwrap from err and lists the chain the
// cause first and err last (Sentry's order), keeping the maxChain errors
// nearest err. err, the one captured, carries the stack and the mechanism.
func exceptionChain(err error, frames []frame, m mechanism) []exception {
	var chain []exception
	for e := err; e != nil && len(chain) < maxChain; e = errors.Unwrap(e) {
		chain = append(chain, exception{Type: fmt.Sprintf("%T", e), Value: e.Error()})
	}
	chain[0].Mechanism = &m
	chain[0].Stacktrace = stacktraceOf(frames)
	for i, j := 0, len(chain)-1; i < j; i, j = i+1, j-1 {
		chain[i], chain[j] = chain[j], chain[i]
	}
	return chain
}

// hostname is the machine's name, read once.
var hostname = sync.OnceValue(func() string {
	name, _ := os.Hostname()
	return name
})

// runtimeContext tells the server which Go the program runs on.
func runtimeContext() map[string]any {
	return map[string]any{"runtime": map[string]string{"name": "go", "version": runtime.Version()}}
}
