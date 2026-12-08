// Package logman sends log entries to a logman server (log.v1.LogService/Ingest, binary
// protobuf over the Connect protocol), like the PHP package gregorbg/logman and the npm
// package @gregorbg/logman.
//
// Entries are collected and sent in batches: once BatchSize are waiting, after
// FlushInterval, and right away for Error and worse. Logging never blocks on the server and
// never fails because of it: a batch that can't be delivered is dropped and reported to
// Options.OnError. Call Close before the program exits, or the last batch is lost.
//
// Use a Logger directly, or through log/slog with NewHandler.
package logman

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"connectrpc.com/connect"
	logv1 "github.com/beyergoerges/logman-go/gen/log/v1"
	"github.com/beyergoerges/logman-go/gen/log/v1/logv1connect"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// Level is an RFC 5424 (and PSR-3) severity: Emergency is the most severe. The zero value
// means unset (Info for entries, the default for GrantOptions.MaxLevel).
type Level int

const (
	Emergency Level = iota + 1
	Alert
	Critical
	Error
	Warning
	Notice
	Info
	Debug
)

var levelNames = [...]string{"emergency", "alert", "critical", "error", "warning", "notice", "info", "debug"}

func (l Level) String() string {
	if l < Emergency || l > Debug {
		return "level(" + strconv.Itoa(int(l)) + ")"
	}
	return levelNames[l-Emergency]
}

// ParseLevel reads a level's name ("error", "warn" or "warning", …).
func ParseLevel(s string) (Level, error) {
	s = strings.ToLower(strings.TrimSpace(s))
	if s == "warn" {
		return Warning, nil
	}
	for i, name := range levelNames {
		if s == name {
			return Emergency + Level(i), nil
		}
	}
	return 0, fmt.Errorf("logman: unknown log level %q", s)
}

func (l Level) proto() logv1.Level { return logv1.Level(l) }

// Context is extra data for an entry: shown with it in the web interface and filling
// {placeholders} in its message. Any value works; see the README for how values are sent.
type Context = map[string]any

// Options configure a Logger. URL and Token are required.
type Options struct {
	// Base URL of the logman server, e.g. https://logs.example.com
	URL string
	// API token (lgm_…) from the server's web interface or `logman token create`.
	Token string
	// Name of the application the logs come from (default: the token's name).
	App string
	// Optional sub-division of the app, e.g. "http" or "worker".
	Channel string
	// How long to wait for the server per batch (default 5s).
	Timeout time.Duration
	// Entries sent together, at most 1000 (default 50).
	BatchSize int
	// How long an entry may wait for more to join its batch (default 1s).
	FlushInterval time.Duration
	// Called when a batch couldn't be delivered; its entries are dropped, never retried.
	// Default: a line on standard error (not the log package, which may lead back here).
	OnError func(err error, dropped int)
	// The HTTP client to send with (default http.DefaultClient).
	HTTPClient *http.Client
}

// OptionsFromEnv reads LOGMAN_URL, LOGMAN_TOKEN and the optional LOGMAN_APP,
// LOGMAN_CHANNEL and LOGMAN_TIMEOUT (seconds), the same variables as the PHP and npm
// packages. Change the result before passing it to New to set more.
func OptionsFromEnv() Options {
	o := Options{
		URL:     os.Getenv("LOGMAN_URL"),
		Token:   os.Getenv("LOGMAN_TOKEN"),
		App:     os.Getenv("LOGMAN_APP"),
		Channel: os.Getenv("LOGMAN_CHANNEL"),
	}
	if s, err := strconv.ParseFloat(os.Getenv("LOGMAN_TIMEOUT"), 64); err == nil && s > 0 {
		o.Timeout = time.Duration(s * float64(time.Second))
	}
	return o
}

const maxBatch = 1000 // the server's limit per call

// A Logger sends log entries to a logman server. It is safe for concurrent use.
type Logger struct {
	core  *core
	trace atomic.Pointer[string]
}

// What a Logger and those WithTrace makes of it share.
type core struct {
	client        logv1connect.LogServiceClient
	token         string
	app           string
	channel       string
	timeout       time.Duration
	batchSize     int
	flushInterval time.Duration
	onError       func(error, int)

	mu     sync.Mutex
	buffer []*logv1.Entry
	timer  *time.Timer
	// Batches waiting to be sent, oldest first; one goroutine sends them, in order, while
	// there are any.
	queue   []batch
	sending bool
	// Closed when the last batch queued so far is answered.
	idle chan struct{}
}

type batch struct {
	entries []*logv1.Entry
	done    chan struct{}
}

// At most this many batches wait for a slow server; more are dropped (and reported).
const maxQueued = 100

// New makes a Logger. It doesn't contact the server.
func New(o Options) (*Logger, error) {
	if o.URL == "" {
		return nil, errors.New("logman: the URL is required")
	}
	if o.Token == "" {
		return nil, errors.New("logman: the token is required")
	}
	if u, err := url.Parse(o.URL); err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, fmt.Errorf("logman: %q isn't an http or https URL", o.URL)
	}
	c := &core{
		token:         o.Token,
		app:           o.App,
		channel:       o.Channel,
		timeout:       o.Timeout,
		batchSize:     o.BatchSize,
		flushInterval: o.FlushInterval,
		onError:       o.OnError,
	}
	if c.timeout <= 0 {
		c.timeout = 5 * time.Second
	}
	if c.batchSize <= 0 {
		c.batchSize = 50
	}
	c.batchSize = min(c.batchSize, maxBatch)
	if c.flushInterval <= 0 {
		c.flushInterval = time.Second
	}
	if c.onError == nil {
		c.onError = func(err error, dropped int) {
			fmt.Fprintf(os.Stderr, "logman: dropped %d log entries: %v\n", dropped, err)
		}
	}
	httpClient := o.HTTPClient
	if httpClient == nil {
		httpClient = http.DefaultClient
	}
	c.client = logv1connect.NewLogServiceClient(httpClient, strings.TrimRight(o.URL, "/")+"/api")
	return &Logger{core: c}, nil
}

func (l *Logger) Emergency(message string, ctx ...Context) { l.log(Emergency, message, ctx) }
func (l *Logger) Alert(message string, ctx ...Context)     { l.log(Alert, message, ctx) }
func (l *Logger) Critical(message string, ctx ...Context)  { l.log(Critical, message, ctx) }
func (l *Logger) Error(message string, ctx ...Context)     { l.log(Error, message, ctx) }
func (l *Logger) Warning(message string, ctx ...Context)   { l.log(Warning, message, ctx) }
func (l *Logger) Notice(message string, ctx ...Context)    { l.log(Notice, message, ctx) }
func (l *Logger) Info(message string, ctx ...Context)      { l.log(Info, message, ctx) }
func (l *Logger) Debug(message string, ctx ...Context)     { l.log(Debug, message, ctx) }

// Log logs at any level. {placeholders} in the message are replaced with the context's
// values of the same name (PSR-3 style); the whole context is sent along with the entry.
// Several contexts are merged, later keys winning.
func (l *Logger) Log(level Level, message string, ctx ...Context) { l.log(level, message, ctx) }

func (l *Logger) log(level Level, message string, ctxs []Context) {
	if level < Emergency || level > Debug {
		level = Info
	}
	var ctx Context
	switch len(ctxs) {
	case 0:
	case 1:
		ctx = ctxs[0]
	default:
		ctx = Context{}
		for _, c := range ctxs {
			for k, v := range c {
				ctx[k] = v
			}
		}
	}
	l.add(level, time.Now(), interpolate(message, ctx), ctx, l.Trace())
}

func (l *Logger) add(level Level, at time.Time, message string, ctx Context, trace string) {
	c := l.core
	e := &logv1.Entry{
		Time:    timestamppb.New(at),
		Level:   level.proto(),
		Message: message,
		Channel: c.channel,
		Trace:   trace,
	}
	if s := toStruct(ctx); s != nil {
		e.Context = s
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	c.buffer = append(c.buffer, e)
	if level <= Error || len(c.buffer) >= c.batchSize { // Emergency … Error
		c.sendLocked()
	} else if c.timer == nil {
		c.timer = time.AfterFunc(c.flushInterval, func() {
			c.mu.Lock()
			defer c.mu.Unlock()
			c.timer = nil
			c.sendLocked()
		})
	}
}

// SetTrace sets the trace of the entries logged from now on: e.g. a request id or an
// OpenTelemetry trace id; "" for none. The web interface shows all entries of a trace
// together. For concurrent requests, use WithTrace instead.
func (l *Logger) SetTrace(trace string) {
	l.trace.Store(&trace)
}

// Trace is the trace of the entries logged from now on; "" for none.
func (l *Logger) Trace() string {
	if t := l.trace.Load(); t != nil {
		return *t
	}
	return ""
}

// WithTrace is a Logger whose entries have this trace. It sends them together with l's
// (same batches, same settings); l's own trace stays as it is.
func (l *Logger) WithTrace(trace string) *Logger {
	traced := &Logger{core: l.core}
	traced.SetTrace(trace)
	return traced
}

// Flush sends what is buffered and waits until every batch sent so far is answered, or ctx
// ends (then it returns ctx's error; the batches are still sent).
func (l *Logger) Flush(ctx context.Context) error {
	c := l.core
	c.mu.Lock()
	c.sendLocked()
	var last chan struct{}
	if n := len(c.queue); n > 0 {
		last = c.queue[n-1].done
	} else if c.sending {
		last = c.idle
	}
	c.mu.Unlock()
	if last == nil {
		return nil
	}
	// Batches are sent in order: once the last is answered, all are.
	select {
	case <-last:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Close sends the rest, as Flush: call it before the program exits. The Logger still works
// afterwards.
func (l *Logger) Close(ctx context.Context) error {
	return l.Flush(ctx)
}

// sendLocked queues the buffer for sending, in batches. c.mu is held.
func (c *core) sendLocked() {
	if c.timer != nil {
		c.timer.Stop()
		c.timer = nil
	}
	for len(c.buffer) > 0 {
		n := min(len(c.buffer), c.batchSize)
		entries := c.buffer[:n:n]
		c.buffer = c.buffer[n:]
		if len(c.queue) >= maxQueued {
			go c.report(errors.New("too many batches waiting for the server"), len(entries))
			continue
		}
		c.queue = append(c.queue, batch{entries: entries, done: make(chan struct{})})
	}
	c.buffer = nil
	if len(c.queue) > 0 && !c.sending {
		c.sending = true
		go c.sendQueue()
	}
}

// sendQueue sends the queued batches one after the other, until none are left.
func (c *core) sendQueue() {
	for {
		c.mu.Lock()
		if len(c.queue) == 0 {
			c.sending = false
			c.mu.Unlock()
			return
		}
		b := c.queue[0]
		c.queue = c.queue[1:]
		c.idle = b.done
		c.mu.Unlock()

		if err := c.send(b.entries); err != nil {
			c.report(err, len(b.entries))
		}
		close(b.done)
	}
}

func (c *core) send(entries []*logv1.Entry) error {
	ctx, cancel := context.WithTimeout(context.Background(), c.timeout)
	defer cancel()
	req := connect.NewRequest(&logv1.IngestRequest{App: c.app, Entries: entries})
	req.Header().Set("Authorization", "Bearer "+c.token)
	_, err := c.client.Ingest(ctx, req)
	return err
}

func (c *core) report(err error, dropped int) {
	// An error handler that panics has nowhere left to report to.
	defer func() { _ = recover() }()
	c.onError(err, dropped)
}
