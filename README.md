# logman-go

Sends log entries from Go programs to a logman server (a small log server with a web
interface), on its own or as a `log/slog` handler, and gets [browser grants](#browser-grants)
for your web pages to send logs with. It behaves like the PHP package `gregorbg/logman` and the
npm package `@gregorbg/logman`.

## Install

```sh
go get github.com/beyergoerges/logman-go
```

## Use

```go
import logman "github.com/beyergoerges/logman-go"

logger, err := logman.New(logman.Options{
	URL:     "https://logs.example.com",  // the logman server
	Token:   os.Getenv("LOGMAN_TOKEN"),   // an API token (lgm_…): web interface → API tokens
	App:     "shop",                      // optional, default: the token's name
	Channel: "checkout",                  // optional sub-division of the app
})
if err != nil {
	return err
}
defer logger.Close(context.Background()) // sends the rest

logger.Info("order {order} paid by {user}", logman.Context{"order": 42, "user": "ada"})
logger.Error("payment failed", logman.Context{"err": err, "order": 42})
```

Or configure it from `LOGMAN_URL`, `LOGMAN_TOKEN` and the optional `LOGMAN_APP`,
`LOGMAN_CHANNEL` and `LOGMAN_TIMEOUT` (in seconds), the same variables as the other packages:

```go
logger, err := logman.New(logman.OptionsFromEnv())
```

The levels are those of RFC 5424 and PSR-3: `Emergency`, `Alert`, `Critical`, `Error`,
`Warning`, `Notice`, `Info`, `Debug`, and `Log(level, message, context)`. The zero `Level` is
unset: entries are logged at `Info`.

### With log/slog

```go
slog.SetDefault(slog.New(logman.NewHandler(logger, nil)))

slog.Info("order paid", "order", 42, slog.Group("user", "id", 7))
slog.Log(ctx, logman.LevelCritical, "database down")
```

Attributes become the context (groups as nested objects); the message is sent as it is.
`HandlerOptions.Level` is the least severe level sent (default `slog.LevelInfo`). slog has no
names for notice, critical, alert and emergency: use `logman.LevelNotice`, `LevelCritical`,
`LevelAlert` and `LevelEmergency`.

## Behaviour

- **Context**: any values. They are shown with the entry in the web interface and fill
  `{placeholders}` in the message. Errors become `{class, message, previous}` (`errors` for
  joined ones); times are RFC 3339, durations like `1.5s`; structs and `json.Marshaler`s
  use their JSON form; integers beyond 2⁵³ become strings. Nesting deeper than 8 levels is
  cut off.
- **Traces**: a trace groups the entries of one request, job or other unit of work; the web
  interface shows all entries of a trace when you click its badge. `logger.WithTrace(id)` is a
  logger whose entries have that trace, sent together with the original's;
  `logger.SetTrace(id)` sets it for what is logged afterwards. With slog, put it in the
  request's context:

  ```go
  func traced(next http.Handler) http.Handler {
  	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
  		ctx := logman.ContextWithTrace(r.Context(), r.Header.Get("X-Request-Id"))
  		next.ServeHTTP(w, r.WithContext(ctx))
  	})
  }
  // then: slog.InfoContext(r.Context(), "checkout started")
  ```

  Any string up to 200 bytes works: a request id, an OpenTelemetry trace id, …
- **Batching**: entries are sent together after `FlushInterval` (default 1s), or once
  `BatchSize` (default 50) are waiting. `Error` and worse are sent right away. Batches go out
  one after the other, in order.
- **Failures**: logging never blocks on the server and never fails because of it. A batch
  that can't be delivered is dropped and passed to `OnError(err, dropped)`, which defaults to
  a line on standard error. When the server is slow, at most 100 batches wait; more are
  dropped the same way.
- **Ending**: Go doesn't run anything when a program exits: call `logger.Close(ctx)` (or
  `Flush`) first, or the last entries are lost.

| Option | Default | |
|---|---|---|
| `URL` | | Base URL of the logman server |
| `Token` | | API token |
| `App` | the token's name | Application name shown in the web interface |
| `Channel` | none | Sub-division of the app |
| `Timeout` | 5s | Per batch |
| `BatchSize` | 50 | At most 1000 |
| `FlushInterval` | 1s | How long an entry waits for others to join its batch |
| `OnError` | standard error | `func(err error, dropped int)` |
| `HTTPClient` | `http.DefaultClient` | For proxies, tests or custom transports |

## Browser grants

Web pages log with the TypeScript package (`@gregorbg/logman`), but shouldn't hold an API token,
which anyone could copy from the page. Instead, your backend gets a short-lived browser grant
for each browser and hands it to the page, which sends logs with it. Your handler decides who
gets one; the grant fixes the app, the most severe level and how many entries a minute the page
may send. See [Browser grants](../../README.md#browser-grants) for the details, and what to do on
public sites.

First allow the token to issue grants: web interface → *API tokens* → *Browser grants*. Then
answer grants from a handler:

```go
http.HandleFunc("GET /logman-grant", func(w http.ResponseWriter, r *http.Request) {
	user, ok := currentUser(r) // your sessions
	if !ok {
		http.Error(w, "sign in first", http.StatusUnauthorized)
		return
	}
	grant, err := logger.BrowserGrant(r.Context(), logman.GrantOptions{Subject: user.ID, App: "shop-web"})
	if err != nil {
		http.Error(w, "no grant", http.StatusServiceUnavailable)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	json.NewEncoder(w).Encode(grant) // {"grant":"lgg_…","expiresAt":"…"}
})
```

In the page: `new LogmanLogger({ url: "https://logs.example.com", grantUrl: "/logman-grant" })`.

| `GrantOptions` | Default | |
|---|---|---|
| `Subject` | none | Who the browser belongs to, e.g. a user id: stored and shown with its entries |
| `App` | the logger's app, else the token's name | The app its entries are logged under |
| `Channel` | the page's | Pins the channel of its entries |
| `MaxLevel` | `Error` | More severe entries are stored at this level |
| `TTL` | 15 minutes | A minute to an hour |
| `EntriesPerMinute` | 60 | 1 to 1000; more are dropped |

Unlike logging, `BrowserGrant` returns an error when the server refuses (the token may not issue
grants, this program isn't an allowed source, …) or can't be reached.

### Calling the API directly

The generated messages and the Connect client are in `gen/log/v1` and
`gen/log/v1/logv1connect`, for use with `connectrpc.com/connect`.

## Development

This module is developed in the logman repository (`packages/go`) and mirrored here on every
release; `gen/` is generated by buf from the server's proto files and never edited.

## License

MIT
