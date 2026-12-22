package app

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/gsid-nl/lessormq/server/internal/coord"
)

func TestDropStaleWorkers(t *testing.T) {
	ctx := context.Background()
	c := coord.NewMemory()
	a := &App{Coord: c}
	now := time.Now()
	entry := func(age time.Duration) string {
		return fmt.Sprintf(`{"seen":%f}`, float64(now.Add(-age).UnixMicro())/1e6)
	}
	key := seenKey("t", "q")
	c.HSet(ctx, key, "fresh", entry(time.Minute), time.Hour)
	c.HSet(ctx, key, "gone", entry(time.Hour), time.Hour)
	c.HSet(ctx, key, "holds", entry(time.Hour), time.Hour)
	c.HSet(ctx, key, "garbage", "{}", time.Hour)
	seen := c.HGetAll(ctx, key)[0]
	// A worker that claims again between the read and the clean-up stays.
	c.HSet(ctx, key, "back", entry(time.Hour), time.Hour)
	seen["back"] = entry(time.Hour)
	c.HSet(ctx, key, "back", entry(0), time.Hour)

	a.dropStaleWorkers(ctx, key, seen, map[string]int64{"holds": 1}, now)

	got := c.HGetAll(ctx, key)[0]
	for _, name := range []string{"fresh", "holds", "back"} {
		if _, ok := got[name]; !ok {
			t.Errorf("%s was removed", name)
		}
	}
	for _, name := range []string{"gone", "garbage"} {
		if _, ok := got[name]; ok {
			t.Errorf("%s was kept", name)
		}
		if _, ok := seen[name]; ok {
			t.Errorf("%s is still in what was read", name)
		}
	}
}
