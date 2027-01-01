package relaytor

import (
	"context"
	"fmt"
	"net"
	"runtime"
	"testing"
	"time"
)

func TestIdleSessionResources(t *testing.T) {
	for _, paths := range []int{1, 3} {
		t.Run(fmt.Sprintf("%d-paths", paths), func(t *testing.T) {
			runtime.GC()
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			baseline := runtime.NumGoroutine()
			const pairs = 50
			sessions := make([]*Session, 0, 2*pairs)
			for range pairs {
				sender, receiver := newSession(context.Background(), "peer"), newSession(context.Background(), "peer")
				sessions = append(sessions, sender, receiver)
				for range paths {
					left, right := net.Pipe()
					sender.addPath(left, true)
					receiver.addPath(right, false)
				}
			}
			runtime.GC()
			runtime.ReadMemStats(&after)
			t.Logf("%d idle endpoint sessions: goroutines=%d heap_delta=%d bytes", len(sessions), runtime.NumGoroutine()-baseline, int64(after.HeapAlloc)-int64(before.HeapAlloc))
			for _, session := range sessions {
				session.cancel()
			}
			deadline := time.After(5 * time.Second)
			for _, session := range sessions {
				select {
				case <-session.stopped:
				case <-deadline:
					t.Fatal("session shutdown blocked")
				}
			}
			for runtime.NumGoroutine() > baseline+4 {
				select {
				case <-deadline:
					t.Fatal("idle paths leaked goroutines")
				case <-time.After(10 * time.Millisecond):
				}
			}
		})
	}
}
