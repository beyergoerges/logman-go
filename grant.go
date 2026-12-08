package logman

import (
	"context"
	"errors"
	"fmt"
	"time"

	"connectrpc.com/connect"
	logv1 "github.com/beyergoerges/logman-go/gen/log/v1"
)

// GrantOptions are the limits of a browser grant. The zero value asks for the defaults.
type GrantOptions struct {
	// Who the browser belongs to, e.g. a user id: stored and shown with its entries (better
	// an id than an email).
	Subject string
	// The app its entries are logged under (default: the Logger's app, else the token's
	// name).
	App string
	// Pins the channel of its entries (default: the browser chooses).
	Channel string
	// The most severe level it may send; more severe entries are stored at it (default
	// Error).
	MaxLevel Level
	// How long the grant is valid, a minute to an hour (default 15 minutes).
	TTL time.Duration
	// Entries it may send a minute, 1 to 1000 (default 60); more are dropped.
	EntriesPerMinute int
}

// A BrowserGrant is a short-lived credential a browser sends logs with instead of an API
// token. Its JSON is what the TypeScript package's grantUrl expects:
// {"grant":"lgg_…","expiresAt":"…"}.
type BrowserGrant struct {
	Grant     string    `json:"grant"`
	ExpiresAt time.Time `json:"expiresAt"`
}

// BrowserGrant gets a browser grant from the server, so the page never holds the API token.
// Call it in a handler of your own and answer the result as JSON; decide there who may have
// one. The token has to be allowed to issue grants (web interface → API tokens), and this
// program's address has to be an allowed source. Unlike logging, this returns the error.
//
//	http.HandleFunc("GET /logman-grant", func(w http.ResponseWriter, r *http.Request) {
//		grant, err := logger.BrowserGrant(r.Context(), logman.GrantOptions{Subject: userID(r)})
//		if err != nil {
//			http.Error(w, "no grant", http.StatusServiceUnavailable)
//			return
//		}
//		w.Header().Set("Cache-Control", "no-store")
//		json.NewEncoder(w).Encode(grant)
//	})
func (l *Logger) BrowserGrant(ctx context.Context, o GrantOptions) (BrowserGrant, error) {
	c := l.core
	if o.MaxLevel != 0 && (o.MaxLevel < Emergency || o.MaxLevel > Debug) {
		return BrowserGrant{}, fmt.Errorf("logman: unknown log level %d", o.MaxLevel)
	}
	if o.TTL < 0 || (o.TTL != 0 && o.TTL < time.Minute) || o.TTL > time.Hour || o.EntriesPerMinute < 0 || o.EntriesPerMinute > 1000 {
		return BrowserGrant{}, errors.New("logman: a grant is valid for a minute to an hour, for 1 to 1000 entries a minute")
	}
	app := o.App
	if app == "" {
		app = c.app
	}
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	req := connect.NewRequest(&logv1.CreateBrowserGrantRequest{
		App:              app,
		Channel:          o.Channel,
		MaxLevel:         o.MaxLevel.proto(),
		Subject:          o.Subject,
		TtlSeconds:       int32(o.TTL / time.Second),
		EntriesPerMinute: int32(o.EntriesPerMinute),
	})
	req.Header().Set("Authorization", "Bearer "+c.token)
	res, err := c.client.CreateBrowserGrant(ctx, req)
	if err != nil {
		return BrowserGrant{}, fmt.Errorf("logman: getting a browser grant: %w", err)
	}
	if res.Msg.Grant == "" || res.Msg.ExpiresAt == nil {
		return BrowserGrant{}, errors.New("logman: the server answered no browser grant")
	}
	return BrowserGrant{Grant: res.Msg.Grant, ExpiresAt: res.Msg.ExpiresAt.AsTime()}, nil
}
