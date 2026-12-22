package api

import (
	"context"
	"io"
	"log/slog"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gsid-nl/lessormq/server/internal/app"
	"github.com/gsid-nl/lessormq/server/internal/coord"
	"github.com/gsid-nl/lessormq/server/internal/db"
)

// A message is not due before the time asked for: available_at keeps its milliseconds and
// a delay counts from the moment of the publish, not from the start of its second.
func TestAMessageIsNotDueEarly(t *testing.T) {
	ctx := context.Background()
	database, err := db.Open(ctx, "sqlite:///"+t.TempDir()+"/lmq.db", db.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	if err := database.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	a := app.New(database, coord.NewMemory(), log, app.Config{LeaseSweepSeconds: 60})
	srv := httptest.NewServer((&Server{App: a, Log: log}).Handler())
	defer srv.Close()
	_, operator, err := a.CreateOperatorKey(ctx, "test")
	if err != nil {
		t.Fatal(err)
	}
	c := caller{t: t, url: srv.URL}
	status, body := c.call(operator, "POST", "/v1/tenants", map[string]any{"id": "ta", "name": "ta"}, "")
	if status != 201 {
		t.Fatalf("tenant: %d %v", status, body)
	}
	key := body["admin_key"].(map[string]any)["secret"].(string)
	claim := func() int {
		t.Helper()
		status, out := c.call(key, "POST", "/v1/queues/main/claims", nil, "")
		if status == 200 {
			if s, _ := c.call(key, "POST", "/v1/messages/"+out["message"].(map[string]any)["id"].(string)+"/ack",
				map[string]any{"receipt": out["receipt"]}, ""); s != 204 {
				t.Fatalf("ack: %d", s)
			}
		}
		return status
	}
	publish := func(options map[string]any) {
		t.Helper()
		options["body"] = map[string]any{}
		if status, out := c.call(key, "POST", "/v1/queues/main/messages", options, ""); status != 201 {
			t.Fatalf("publish: %d %v", status, out)
		}
	}
	sleepUntil := func(at time.Time) { time.Sleep(time.Until(at)) }

	// Due at .900 of a second: cut to the second it was due 0.9 s early.
	second := time.Now().Truncate(time.Second).Add(2 * time.Second)
	due := second.Add(900 * time.Millisecond)
	publish(map[string]any{"available_at": due.UTC().Format("2006-01-02T15:04:05.000Z")})
	sleepUntil(second.Add(200 * time.Millisecond))
	if got := claim(); got != 204 {
		t.Fatalf("available_at: claimed %d at %s, due at %s", got, time.Now().Format("15:04:05.000"), due.Format("15:04:05.000"))
	}
	sleepUntil(due.Add(150 * time.Millisecond))
	if got := claim(); got != 200 {
		t.Fatalf("available_at: claim after it was due: %d", got)
	}

	// A delay of a second from late in a second: cut to the second it was due at once.
	sleepUntil(time.Now().Truncate(time.Second).Add(1600 * time.Millisecond))
	published := time.Now()
	publish(map[string]any{"delay_seconds": 1})
	sleepUntil(published.Add(700 * time.Millisecond))
	if got := claim(); got != 204 {
		t.Fatalf("delay_seconds: claimed %d after %s", got, time.Since(published))
	}
	sleepUntil(published.Add(1150 * time.Millisecond))
	if got := claim(); got != 200 {
		t.Fatalf("delay_seconds: claim after it was due: %d", got)
	}
}
