# viakite-go

Viakite Analytics for Go servers: send purchases, signups and webhooks from your server with a secret key. Events are batched, sent in the background and retried, so none are lost to a passing network error. No dependencies beyond the standard library; Go 1.22 or later.

```go
import "github.com/viakite/viakite-go"
```

## Set up

Create a secret key with the `analytics.send` scope in **Settings → API keys**, and copy your project's id (`prj_…`).

```go
client, err := viakite.New(viakite.Options{
	SecretKey: os.Getenv("VIAKITE_SECRET_KEY"),
	Project:   "prj_…",
})
if err != nil {
	log.Fatal(err) // a wrong key or project
}
defer client.Shutdown(context.Background())
```

`Client` is safe to share between goroutines; make one for the program.

## Track an event

```go
client.Track(viakite.Event{
	Name:   "Purchase",
	UserID: "u_123",
	Props:  viakite.Props{"revenue": 49, "currency": "USD", "plan": "pro"},
})
```

Pass the visitor's address and user agent from the incoming request to tell visitors apart and to get their device and browser. They are hashed and dropped, never stored:

```go
client.Track(viakite.Event{
	Name:      "Signup",
	UserID:    user.ID,
	IP:        clientIP(r),
	UserAgent: r.UserAgent(),
})
```

Without them, an event with a `UserID` counts that user as one visitor for the day. Events from a server have no location.

## Identify a user

```go
client.Identify(viakite.Identify{UserID: "u_123", Traits: viakite.Props{"plan": "pro"}})
```

## Send before exit

Events go when 20 are waiting, every 10 seconds, and on `Flush`. Call `Shutdown` before the program exits, or the events still waiting are lost. In a short-lived job, call `client.Flush(ctx)` before it ends.

## Logs

Send log lines to Viakite Logs with the project's **public** key (`pk_live_…`, Settings → API keys):

```go
logs, err := viakite.NewLogs(os.Getenv("VIAKITE_PUBLIC_KEY"), viakite.WithService("api"))
if err != nil {
	log.Fatal(err)
}
defer logs.Close(context.Background())

logs.Info(ctx, "order paid", "order_id", 42, "user.id", "u_123")
logs.With("request_id", "r_1").Error(ctx, "payment failed", "err", err)

// Or send every log/slog call:
slog.SetDefault(slog.New(logs.Handler(&slog.HandlerOptions{AddSource: true})))
```

Lines go in batches (100 lines or every 2 seconds, gzipped over 8 KB) and failed requests are tried again. `Fatal` logs at level fatal and does not exit. Options: `WithService`, `WithEnvironment`, `WithRelease`, `WithHost`, `WithMinLevel`, `WithFlushAt`, `WithFlushInterval`, `WithMaxQueue`, `WithTraceContext`, `WithLogsEndpoint`, `WithLogsHTTPClient`, `WithLogsErrorHandler`.

## Release health (sessions)

With a public key (`PublicKey` or `VIAKITE_PUBLIC_KEY`), `client.Middleware` counts every request it serves so Viakite Errors can work out the crash-free rate per release:

```go
http.ListenAndServe(":8080", client.Middleware(mux))
```

Each request counts once, in the minute it ended: **crashed** when it panicked, **errored** when `CaptureError` was called with its context (`client.CaptureError(r.Context(), err)`) or with `viakite.WithRequest(r)`, else healthy. The counts go once a minute to the errors address plus `/sessions`, on `Flush` (the minutes that are over) and on `Shutdown` (all of them). Only counts are sent, nothing about the request itself. Turn it off with `DisableSessions: true`.

## Options

| Field | Default | Does |
|---|---|---|
| `SecretKey` | required | A secret key, `sk_live_…` or `sk_test_…`, with the `analytics.send` scope |
| `Project` | required | The project's id, `prj_…` |
| `Endpoint` | your region | Send to another address, such as a proxy |
| `FlushAt` | `20` | Send once this many events wait (at most 100) |
| `FlushInterval` | `10s` | Send what waits this often; negative turns it off |
| `MaxRetries` | `3` | Tries again after a network error, a timeout, `429` or `5xx`; negative turns it off |
| `Timeout` | `10s` | How long one request may take |
| `MaxQueueSize` | `10000` | The most events that may wait; `Track` answers `ErrQueueFull` past it |
| `OnError` | the standard logger | Hears about events the background sender couldn't send |
| `HTTPClient` | a client with `Timeout` | Sends the requests |
| `Debug` | `false` | Log every request and answer |
| `DisableSessions` | `false` | `true` stops `Middleware` counting requests for release health |
