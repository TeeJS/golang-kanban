package main

// Live updates: every open board listens on /events and reloads its cards
// when anybody, or the API, changes something.

import (
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"
)

// eventHub hands "board-updated" to every listening browser.
type eventHub struct {
	mu      sync.Mutex
	clients map[chan string]struct{}
}

func newEventHub() *eventHub {
	return &eventHub{clients: map[chan string]struct{}{}}
}

func (h *eventHub) broadcast() {
	h.mu.Lock()
	defer h.mu.Unlock()
	for ch := range h.clients {
		select {
		case ch <- "board-updated":
		default: // one is already waiting for this listener
		}
	}
}

func (h *eventHub) add() chan string {
	ch := make(chan string, 1)
	h.mu.Lock()
	h.clients[ch] = struct{}{}
	h.mu.Unlock()
	return ch
}

func (h *eventHub) remove(ch chan string) {
	h.mu.Lock()
	delete(h.clients, ch)
	h.mu.Unlock()
}

// eventsHandler is the Server-Sent Events stream. A comment line every 30
// seconds keeps proxies from closing it, and X-Accel-Buffering stops nginx
// from holding events back.
func (a *app) eventsHandler(w http.ResponseWriter, r *http.Request) {
	rc := http.NewResponseController(w)
	// The server's write timeout is for ordinary pages; this one stays open.
	// A writer without deadlines has none to lift.
	_ = rc.SetWriteDeadline(time.Time{})
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	if err := rc.Flush(); err != nil {
		return
	}

	ch := a.events.add()
	defer a.events.remove(ch)
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-r.Context().Done():
			return
		case msg := <-ch:
			_, _ = fmt.Fprintf(w, "event: %s\ndata: {}\n\n", msg)
		case <-ticker.C:
			_, _ = fmt.Fprint(w, ": keepalive\n\n")
		}
		if err := rc.Flush(); err != nil {
			return
		}
	}
}

// statusWriter remembers the status a handler answered with.
type statusWriter struct {
	http.ResponseWriter
	status int
}

func (w *statusWriter) WriteHeader(status int) {
	if w.status == 0 {
		w.status = status
	}
	w.ResponseWriter.WriteHeader(status)
}

func (w *statusWriter) Write(b []byte) (int, error) {
	if w.status == 0 {
		w.status = http.StatusOK
	}
	return w.ResponseWriter.Write(b)
}

// Unwrap lets http.ResponseController reach the real writer.
func (w *statusWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

// notifyChanges tells every listening board after a request that changed
// something: any write (POST, PATCH, DELETE) that did not fail. Signing in
// and out change nothing on a board.
func (a *app) notifyChanges(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet || r.Method == http.MethodHead || r.Method == http.MethodOptions ||
			r.URL.Path == "/login" || r.URL.Path == "/logout" || strings.HasPrefix(r.URL.Path, "/api/rotate-key") {
			next.ServeHTTP(w, r)
			return
		}
		sw := &statusWriter{ResponseWriter: w}
		next.ServeHTTP(sw, r)
		if sw.status < 400 {
			a.events.broadcast()
		}
	})
}
