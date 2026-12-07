package service

import (
	"context"
	"encoding/json"
	"log"
	"sync"
	"time"
)

// subscriberBuffer is the per-client SSE queue depth. A slow consumer skips
// intermediate updates rather than blocking the whole broadcast loop.
const subscriberBuffer = 16

// Hub periodically collects a Snapshot and fans it out to SSE subscribers.
type Hub struct {
	svc         Service
	refresh     time.Duration
	nameServers []string

	mu          sync.RWMutex
	latest      *Snapshot
	subscribers map[chan []byte]struct{}
}

// NewHub creates a Hub around the given Service. nameServers is stamped onto
// the error-only snapshot emitted when collection fully fails, so the UI can
// show the target cluster alongside the connection error.
func NewHub(svc Service, refresh time.Duration, nameServers []string) *Hub {
	return &Hub{
		svc:         svc,
		refresh:     refresh,
		nameServers: append([]string(nil), nameServers...),
		subscribers: make(map[chan []byte]struct{}),
	}
}

// Start runs the collection loop until ctx is cancelled. The first snapshot
// is collected immediately so clients never wait a full refresh interval.
func (h *Hub) Start(ctx context.Context) {
	h.collect(ctx)
	ticker := time.NewTicker(h.refresh)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			h.collect(ctx)
		}
	}
}

func (h *Hub) collect(ctx context.Context) {
	snap, err := h.svc.Snapshot(ctx)
	if err != nil {
		// No simulated fallback: emit an error-only, empty snapshot so the
		// UI renders empty tables/charts plus the connection error instead
		// of silently keeping stale data.
		log.Printf("snapshot collection failed: %v", err)
		snap = &Snapshot{
			Mode:        h.svc.Mode(),
			GeneratedAt: time.Now(),
			NameServers: append([]string(nil), h.nameServers...),
			Clusters:    []ClusterView{},
			Brokers:     []BrokerView{},
			Topics:      []TopicView{},
			Groups:      []GroupView{},
			Error:       err.Error(),
		}
	}
	payload, err := json.Marshal(snap)
	if err != nil {
		log.Printf("marshal snapshot: %v", err)
		return
	}
	h.mu.Lock()
	h.latest = snap
	for ch := range h.subscribers {
		select {
		case ch <- payload:
		default:
			// Slow consumer: drop this update; its previous data stays visible.
		}
	}
	h.mu.Unlock()
}

// Latest returns the most recent successful snapshot, or nil before the
// first collection completes.
func (h *Hub) Latest() *Snapshot {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.latest
}

// Subscribe registers an SSE client. The returned channel receives every
// subsequent snapshot; the cancel function must be called on disconnect.
func (h *Hub) Subscribe() (<-chan []byte, func()) {
	ch := make(chan []byte, subscriberBuffer)
	h.mu.Lock()
	h.subscribers[ch] = struct{}{}
	h.mu.Unlock()

	cancel := func() {
		h.mu.Lock()
		if _, ok := h.subscribers[ch]; ok {
			delete(h.subscribers, ch)
			close(ch)
		}
		h.mu.Unlock()
	}
	return ch, cancel
}
