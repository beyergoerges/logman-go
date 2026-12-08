package logman

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	logv1 "github.com/beyergoerges/logman-go/gen/log/v1"
	"github.com/beyergoerges/logman-go/gen/log/v1/logv1connect"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// fakeServer answers like logman's LogService, recording what it was sent.
type fakeServer struct {
	logv1connect.UnimplementedLogServiceHandler
	mu       sync.Mutex
	requests []*logv1.IngestRequest
	headers  []http.Header
	fail     error
	grants   []*connect.Request[logv1.CreateBrowserGrantRequest]
}

func (s *fakeServer) CreateBrowserGrant(_ context.Context, req *connect.Request[logv1.CreateBrowserGrantRequest]) (*connect.Response[logv1.CreateBrowserGrantResponse], error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.fail != nil {
		return nil, s.fail
	}
	s.grants = append(s.grants, req)
	return connect.NewResponse(&logv1.CreateBrowserGrantResponse{
		Grant:     "lgg_issued",
		ExpiresAt: timestamppb.New(time.Date(2026, 12, 8, 12, 15, 0, 0, time.UTC)),
	}), nil
}

func (s *fakeServer) Ingest(_ context.Context, req *connect.Request[logv1.IngestRequest]) (*connect.Response[logv1.IngestResponse], error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.fail != nil {
		return nil, s.fail
	}
	s.requests = append(s.requests, req.Msg)
	s.headers = append(s.headers, req.Header().Clone())
	return connect.NewResponse(&logv1.IngestResponse{Accepted: int32(len(req.Msg.Entries))}), nil
}

func (s *fakeServer) sent() []*logv1.IngestRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]*logv1.IngestRequest(nil), s.requests...)
}

func (s *fakeServer) entries() []*logv1.Entry {
	var all []*logv1.Entry
	for _, r := range s.sent() {
		all = append(all, r.Entries...)
	}
	return all
}

func start(t *testing.T, o Options) (*Logger, *fakeServer) {
	t.Helper()
	srv := &fakeServer{}
	mux := http.NewServeMux()
	path, handler := logv1connect.NewLogServiceHandler(srv)
	mux.Handle("/api"+path, http.StripPrefix("/api", handler))
	ts := httptest.NewServer(mux)
	t.Cleanup(ts.Close)
	o.URL = ts.URL + "/"
	o.Token = "lgm_test"
	if o.FlushInterval == 0 {
		o.FlushInterval = time.Hour
	}
	l, err := New(o)
	if err != nil {
		t.Fatal(err)
	}
	return l, srv
}

func flush(t *testing.T, l *Logger) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := l.Flush(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestSendsBatchesWithTheToken(t *testing.T) {
	l, srv := start(t, Options{App: "shop", Channel: "http"})
	before := time.Now()
	l.Info("user {user} paid {amount}", Context{"user": "ada", "amount": 4.5, "order": map[string]int{"id": 42}})
	l.Debug("details")
	if len(srv.sent()) != 0 {
		t.Fatal("sent before the batch was due")
	}
	flush(t, l)

	sent := srv.sent()
	if len(sent) != 1 {
		t.Fatalf("%d requests, want 1", len(sent))
	}
	if got := srv.headers[0].Get("Authorization"); got != "Bearer lgm_test" {
		t.Errorf("authorization %q", got)
	}
	if got := srv.headers[0].Get("Content-Type"); got != "application/proto" {
		t.Errorf("content type %q", got)
	}
	r := sent[0]
	if r.App != "shop" || len(r.Entries) != 2 {
		t.Fatalf("request %v", r)
	}
	e := r.Entries[0]
	if e.Message != "user ada paid 4.5" || e.Level != logv1.Level_LEVEL_INFO || e.Channel != "http" || e.Trace != "" {
		t.Errorf("entry %v", e)
	}
	if at := e.Time.AsTime(); at.Before(before.Add(-time.Second)) || at.After(time.Now()) {
		t.Errorf("time %v", at)
	}
	ctx := e.Context.AsMap()
	if ctx["user"] != "ada" || ctx["order"].(map[string]any)["id"] != 42.0 {
		t.Errorf("context %v", ctx)
	}
	if r.Entries[1].Level != logv1.Level_LEVEL_DEBUG || r.Entries[1].Context != nil {
		t.Errorf("second entry %v", r.Entries[1])
	}
}

func TestErrorsAndWorseGoRightAway(t *testing.T) {
	l, srv := start(t, Options{})
	l.Info("before")
	l.Error("broken", Context{"err": fmt.Errorf("charging: %w", errors.New("card declined"))})
	flush(t, l)
	sent := srv.sent()
	if len(sent) != 1 || len(sent[0].Entries) != 2 {
		t.Fatalf("requests %v", sent)
	}
	if sent[0].App != "" {
		t.Errorf("app %q: unset leaves it to the server", sent[0].App)
	}
	err := sent[0].Entries[1].Context.AsMap()["err"].(map[string]any)
	if err["message"] != "charging: card declined" || err["previous"].(map[string]any)["message"] != "card declined" || err["class"] != "*fmt.wrapError" {
		t.Errorf("error %v", err)
	}
}

func TestUrgentLevelsDoNotWait(t *testing.T) {
	for _, level := range []Level{Emergency, Alert, Critical, Error} {
		l, srv := start(t, Options{})
		l.Log(level, "now")
		deadline := time.Now().Add(5 * time.Second)
		for len(srv.sent()) == 0 && time.Now().Before(deadline) {
			time.Sleep(5 * time.Millisecond)
		}
		if len(srv.sent()) != 1 {
			t.Errorf("%s wasn't sent without a flush", level)
		}
	}
}

func TestFullBatchesAndInterval(t *testing.T) {
	l, srv := start(t, Options{BatchSize: 3})
	for i := range 7 {
		l.Info(fmt.Sprintf("entry %d", i))
	}
	flush(t, l)
	var sizes []int
	for _, r := range srv.sent() {
		sizes = append(sizes, len(r.Entries))
	}
	if fmt.Sprint(sizes) != "[3 3 1]" {
		t.Errorf("batches %v", sizes)
	}

	l, srv = start(t, Options{FlushInterval: 10 * time.Millisecond})
	l.Info("soon")
	deadline := time.Now().Add(5 * time.Second)
	for len(srv.sent()) == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if len(srv.sent()) != 1 {
		t.Error("not sent after the interval")
	}
}

// recorder keeps what OnError was called with.
type recorder struct {
	mu      sync.Mutex
	err     error
	dropped int
}

func (r *recorder) onError(err error, n int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.err, r.dropped = err, r.dropped+n
}

func (r *recorder) get() (error, int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.err, r.dropped
}

func TestReportsAndDropsFailedBatches(t *testing.T) {
	rec := &recorder{}
	l, srv := start(t, Options{OnError: rec.onError})
	srv.fail = connect.NewError(connect.CodeUnauthenticated, errors.New("invalid API token"))
	l.Info("one")
	l.Info("two")
	flush(t, l)
	if err, n := rec.get(); connect.CodeOf(err) != connect.CodeUnauthenticated || n != 2 {
		t.Errorf("reported %v, %d dropped", err, n)
	}

	rec = &recorder{}
	l, err := New(Options{URL: "http://127.0.0.1:1", Token: "lgm_x", OnError: rec.onError})
	if err != nil {
		t.Fatal(err)
	}
	l.Info("lost")
	flush(t, l)
	if err, n := rec.get(); err == nil || n != 1 {
		t.Errorf("unreachable server: %v, %d dropped", err, n)
	}
}

func TestTraces(t *testing.T) {
	l, srv := start(t, Options{})
	l.Info("without")
	l.SetTrace("req-1")
	l.Info("first request")
	job := l.WithTrace("job-9")
	job.Info("in the job")
	l.Info("first request again")
	l.SetTrace("")
	l.Info("without again")
	if len(srv.sent()) != 0 {
		t.Fatal("sent before the batch was due")
	}
	flush(t, job)

	var traces []string
	for _, e := range srv.entries() {
		traces = append(traces, e.Trace)
	}
	if fmt.Sprintf("%q", traces) != `["" "req-1" "job-9" "req-1" ""]` || len(srv.sent()) != 1 {
		t.Errorf("traces %q in %d requests", traces, len(srv.sent()))
	}
	if job.Trace() != "job-9" || l.Trace() != "" {
		t.Errorf("Trace(): %q, %q", job.Trace(), l.Trace())
	}
}

func TestNormalize(t *testing.T) {
	type order struct {
		ID    int       `json:"id"`
		Paid  time.Time `json:"paid"`
		inner string
	}
	at := time.Date(2026, 12, 8, 10, 0, 0, 5e6, time.UTC)
	var nilPtr *order
	cyclic := map[string]any{}
	cyclic["self"] = cyclic
	got := toStruct(Context{
		"time":     at,
		"duration": 1500 * time.Millisecond,
		"struct":   order{ID: 7, Paid: at},
		"pointer":  &order{ID: 8},
		"nil":      nilPtr,
		"nan":      math.NaN(),
		"big":      int64(1) << 60,
		"bytes":    []byte("abc"),
		"slice":    []int{1, 2},
		"intmap":   map[int]string{1: "one"},
		"joined":   errors.Join(errors.New("a"), errors.New("b")),
		"func":     func() {},
		"cyclic":   cyclic,
		"slog":     slog.GroupValue(slog.String("k", "v")),
	}).AsMap()
	want := map[string]string{
		"time":     "2026-12-08T10:00:00.005Z",
		"duration": "1.5s",
		"struct":   "map[id:7 paid:2026-12-08T10:00:00.005Z]",
		"pointer":  "map[id:8 paid:0001-01-01T00:00:00Z]",
		"nil":      "<nil>",
		"nan":      "NaN",
		"big":      "1152921504606846976",
		"bytes":    "[3 bytes]",
		"slice":    "[1 2]",
		"intmap":   "map[1:one]",
		"joined":   "map[class:*errors.joinError errors:[map[class:*errors.errorString message:a] map[class:*errors.errorString message:b]] message:a\nb]",
		"func":     "[func()]",
		"slog":     "map[k:v]",
	}
	for k, w := range want {
		if s := fmt.Sprint(got[k]); s != w {
			t.Errorf("%s: %s, want %s", k, s, w)
		}
	}
	if s := fmt.Sprint(got["cyclic"]); len(s) > 400 || !contains(s, "[too deep]") {
		t.Errorf("cyclic: %s", s)
	}
}

func contains(s, sub string) bool {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}

func TestInterpolate(t *testing.T) {
	got := interpolate("{user} at {time} {missing} {n} {nil} {err} {list}", Context{
		"user": "ada", "time": time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC), "n": 3,
		"nil": nil, "err": errors.New("boom"), "list": []string{"a"},
	})
	if got != "ada at 2026-01-02T03:04:05Z {missing} 3 null boom [array]" {
		t.Errorf("got %q", got)
	}
}

func TestSlogHandler(t *testing.T) {
	l, srv := start(t, Options{})
	l.SetTrace("from-logger")
	log := slog.New(NewHandler(l, &HandlerOptions{Level: slog.LevelDebug}))
	log = log.With("service", "api").WithGroup("req").With("id", 7)
	log.WarnContext(ContextWithTrace(context.Background(), "req-7"), "slow {not} interpolated", "ms", 900, slog.Group("db", "rows", 3))
	log.Log(context.Background(), LevelCritical, "critical")
	log.Log(context.Background(), LevelNotice, "notice")
	log.Debug("debug")
	slog.New(NewHandler(l, nil)).Debug("below the default level")
	slog.New(NewHandler(l, nil)).WithGroup("empty").Info("no attrs")
	flush(t, l)

	entries := srv.entries()
	if len(entries) != 5 {
		t.Fatalf("%d entries, want 5", len(entries))
	}
	e := entries[0]
	if e.Message != "slow {not} interpolated" || e.Level != logv1.Level_LEVEL_WARNING || e.Trace != "req-7" {
		t.Errorf("entry %v", e)
	}
	if got := fmt.Sprint(e.Context.AsMap()); got != "map[req:map[db:map[rows:3] id:7 ms:900] service:api]" {
		t.Errorf("context %s", got)
	}
	var levels []string
	for _, e := range entries[1:] {
		levels = append(levels, e.Level.String()+"/"+e.Trace)
	}
	if fmt.Sprint(levels) != "[LEVEL_CRITICAL/from-logger LEVEL_NOTICE/from-logger LEVEL_DEBUG/from-logger LEVEL_INFO/from-logger]" {
		t.Errorf("levels %v", levels)
	}
	if entries[4].Context != nil {
		t.Errorf("an empty group was sent: %v", entries[4].Context)
	}
}

func TestLevels(t *testing.T) {
	for in, want := range map[slog.Level]Level{
		slog.LevelDebug: Debug, slog.LevelInfo: Info, slog.LevelInfo + 1: Info, LevelNotice: Notice,
		slog.LevelWarn: Warning, slog.LevelError: Error, slog.LevelError + 2: Error,
		LevelCritical: Critical, LevelAlert: Alert, LevelEmergency: Emergency, LevelEmergency + 10: Emergency,
	} {
		if got := FromSlog(in); got != want {
			t.Errorf("FromSlog(%v) = %v, want %v", in, got, want)
		}
	}
	if l, err := ParseLevel("WARN"); err != nil || l != Warning {
		t.Errorf("ParseLevel: %v %v", l, err)
	}
	if _, err := ParseLevel("verbose"); err == nil {
		t.Error("ParseLevel accepted verbose")
	}
	if Critical.String() != "critical" || Critical.proto() != logv1.Level_LEVEL_CRITICAL || Debug.proto() != logv1.Level_LEVEL_DEBUG ||
		Emergency.String() != "emergency" || Level(0).proto() != logv1.Level_LEVEL_UNSPECIFIED || Level(0).String() != "level(0)" {
		t.Error("level names or proto values")
	}
	if l, err := ParseLevel("emergency"); err != nil || l != Emergency {
		t.Errorf("ParseLevel(emergency): %v %v", l, err)
	}
}

func TestOptions(t *testing.T) {
	for _, o := range []Options{{Token: "lgm_x"}, {URL: "https://logs.example.com"}, {URL: "logs.example.com", Token: "lgm_x"}} {
		if _, err := New(o); err == nil {
			t.Errorf("New(%+v) accepted", o)
		}
	}
	t.Setenv("LOGMAN_URL", "https://logs.example.com")
	t.Setenv("LOGMAN_TOKEN", "lgm_env")
	t.Setenv("LOGMAN_APP", "shop")
	t.Setenv("LOGMAN_CHANNEL", "cron")
	t.Setenv("LOGMAN_TIMEOUT", "1.5")
	o := OptionsFromEnv()
	if o.URL != "https://logs.example.com" || o.Token != "lgm_env" || o.App != "shop" || o.Channel != "cron" || o.Timeout != 1500*time.Millisecond {
		t.Errorf("from env: %+v", o)
	}
}

func TestUnsetLevelLogsAtInfo(t *testing.T) {
	l, srv := start(t, Options{})
	l.Log(0, "unset")
	l.Log(Level(99), "unknown")
	flush(t, l)
	for _, e := range srv.entries() {
		if e.Level != logv1.Level_LEVEL_INFO {
			t.Errorf("%q at %v, want info", e.Message, e.Level)
		}
	}
}

func TestBrowserGrant(t *testing.T) {
	l, srv := start(t, Options{App: "shop"})
	g, err := l.BrowserGrant(context.Background(), GrantOptions{
		Subject: "user-42", Channel: "web", MaxLevel: Warning, TTL: 10 * time.Minute, EntriesPerMinute: 30,
	})
	if err != nil {
		t.Fatal(err)
	}
	if g.Grant != "lgg_issued" || !g.ExpiresAt.Equal(time.Date(2026, 12, 8, 12, 15, 0, 0, time.UTC)) {
		t.Errorf("grant %+v", g)
	}
	b, _ := json.Marshal(g)
	if string(b) != `{"grant":"lgg_issued","expiresAt":"2026-12-08T12:15:00Z"}` {
		t.Errorf("JSON %s", b)
	}
	req := srv.grants[0]
	if req.Header().Get("Authorization") != "Bearer lgm_test" {
		t.Errorf("authorization %q", req.Header().Get("Authorization"))
	}
	m := req.Msg
	if m.App != "shop" || m.Channel != "web" || m.Subject != "user-42" || m.MaxLevel != logv1.Level_LEVEL_WARNING || m.TtlSeconds != 600 || m.EntriesPerMinute != 30 {
		t.Errorf("request %v", m)
	}

	// Unset options are left to the server.
	if _, err := l.BrowserGrant(context.Background(), GrantOptions{App: "shop-web"}); err != nil {
		t.Fatal(err)
	}
	m = srv.grants[1].Msg
	if m.App != "shop-web" || m.Channel != "" || m.Subject != "" || m.MaxLevel != logv1.Level_LEVEL_UNSPECIFIED || m.TtlSeconds != 0 || m.EntriesPerMinute != 0 {
		t.Errorf("defaults %v", m)
	}

	for _, o := range []GrantOptions{{MaxLevel: 9}, {TTL: 30 * time.Second}, {TTL: 2 * time.Hour}, {EntriesPerMinute: 1001}, {EntriesPerMinute: -1}} {
		if _, err := l.BrowserGrant(context.Background(), o); err == nil {
			t.Errorf("%+v: accepted", o)
		}
	}
	if len(srv.grants) != 2 {
		t.Errorf("%d requests sent for refused options", len(srv.grants)-2)
	}

	srv.fail = connect.NewError(connect.CodePermissionDenied, errors.New(`the API token "shop" may not issue browser grants`))
	if _, err := l.BrowserGrant(context.Background(), GrantOptions{}); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Errorf("refused: %v", err)
	}
}
