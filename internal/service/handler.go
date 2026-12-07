package service

import (
	"context"
	"encoding/json"
	"io/fs"
	"log"
	"net/http"
	"net/url"
	"strconv"
	"time"
)

// apiTimeout bounds on-demand management calls (offset walks can fan out
// into many broker RPCs).
const apiTimeout = 10 * time.Second

// heartbeatInterval keeps SSE connections alive through proxies that idle
// out silent streams.
const heartbeatInterval = 15 * time.Second

// Handler exposes the dashboard REST API, SSE stream and static assets.
type Handler struct {
	svc   Service
	hub   *Hub
	webFS fs.FS
}

// NewHandler wires routes and returns a ready-to-serve http.Handler.
func NewHandler(svc Service, hub *Hub, webFS fs.FS) http.Handler {
	h := &Handler{svc: svc, hub: hub, webFS: webFS}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/health", h.health)
	mux.HandleFunc("GET /api/snapshot", h.snapshot)
	mux.HandleFunc("GET /api/events", h.events)
	mux.HandleFunc("POST /api/topics", h.createTopic)
	mux.HandleFunc("DELETE /api/topics/{name}", h.deleteTopic)
	mux.HandleFunc("GET /api/topics/{name}/route", h.topicRoute)
	mux.HandleFunc("GET /api/groups/{name}/progress", h.groupProgress)
	mux.HandleFunc("GET /api/messages", h.messages)
	mux.HandleFunc("POST /api/messages/send", h.sendMessage)
	mux.HandleFunc("GET /api/messages/by-id", h.messageByID)
	mux.HandleFunc("GET /api/messages/by-key", h.messageByKey)
	mux.HandleFunc("GET /api/messages/trace", h.messageTrace)
	mux.Handle("GET /", http.FileServer(http.FS(webFS)))
	return mux
}

func (h *Handler) health(w http.ResponseWriter, r *http.Request) {
	resp := map[string]any{
		"mode":        h.svc.Mode(),
		"status":      "ok",
		"generatedAt": nil,
	}
	if latest := h.hub.Latest(); latest != nil {
		resp["generatedAt"] = latest.GeneratedAt
		resp["nameServers"] = latest.NameServers
		if latest.Error != "" {
			resp["status"] = "degraded"
			resp["lastError"] = latest.Error
		}
	}
	writeJSON(w, http.StatusOK, resp)
}

func (h *Handler) snapshot(w http.ResponseWriter, r *http.Request) {
	latest := h.hub.Latest()
	if latest == nil {
		writeError(w, http.StatusServiceUnavailable, "snapshot not ready, retry shortly")
		return
	}
	writeJSON(w, http.StatusOK, latest)
}

// events serves Server-Sent Events. Each event's data is a full Snapshot.
func (h *Handler) events(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		writeError(w, http.StatusInternalServerError, "streaming unsupported")
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")

	ch, cancel := h.hub.Subscribe()
	defer cancel()

	// Push the current snapshot immediately so the UI renders on load.
	if latest := h.hub.Latest(); latest != nil {
		if data, err := json.Marshal(latest); err == nil {
			writeSSE(w, data)
			flusher.Flush()
		}
	}

	heartbeat := time.NewTicker(heartbeatInterval)
	defer heartbeat.Stop()
	for {
		select {
		case <-r.Context().Done():
			return
		case data, ok := <-ch:
			if !ok {
				return
			}
			writeSSE(w, data)
			flusher.Flush()
		case <-heartbeat.C:
			if _, err := w.Write([]byte(": heartbeat\n\n")); err != nil {
				return
			}
			flusher.Flush()
		}
	}
}

func (h *Handler) createTopic(w http.ResponseWriter, r *http.Request) {
	var req CreateTopicRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body: "+err.Error())
		return
	}
	ctx, cancel := contextWithTimeout(r)
	defer cancel()
	if err := h.svc.CreateTopic(ctx, req); err != nil {
		writeError(w, http.StatusBadGateway, err.Error())
		return
	}
	writeJSON(w, http.StatusCreated, map[string]string{"status": "created", "topic": req.Topic})
}

func (h *Handler) deleteTopic(w http.ResponseWriter, r *http.Request) {
	topic := r.PathValue("name")
	cluster := r.URL.Query().Get("cluster")
	ctx, cancel := contextWithTimeout(r)
	defer cancel()
	if err := h.svc.DeleteTopic(ctx, topic, cluster); err != nil {
		writeError(w, http.StatusBadGateway, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "deleted", "topic": topic})
}

func (h *Handler) topicRoute(w http.ResponseWriter, r *http.Request) {
	topic := r.PathValue("name")
	ctx, cancel := contextWithTimeout(r)
	defer cancel()
	route, err := h.svc.TopicRoute(ctx, topic)
	if err != nil {
		writeError(w, http.StatusBadGateway, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, route)
}

func (h *Handler) groupProgress(w http.ResponseWriter, r *http.Request) {
	group := r.PathValue("name")
	ctx, cancel := contextWithTimeout(r)
	defer cancel()
	progress, err := h.svc.GroupProgress(ctx, group)
	if err != nil {
		writeError(w, http.StatusBadGateway, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, progress)
}

// messages serves GET /api/messages?topic=&group=&queueId=&position=&limit=.
func (h *Handler) messages(w http.ResponseWriter, r *http.Request) {
	topic := r.URL.Query().Get("topic")
	if topic == "" {
		writeError(w, http.StatusBadRequest, "topic query parameter is required")
		return
	}
	queueID := -1 // -1 means every queue of the topic.
	if raw := r.URL.Query().Get("queueId"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < -1 {
			writeError(w, http.StatusBadRequest, "queueId must be -1 (all queues) or a non-negative integer")
			return
		}
		queueID = n
	}
	limit := 16
	if raw := r.URL.Query().Get("limit"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n <= 0 {
			writeError(w, http.StatusBadRequest, "limit must be a positive integer")
			return
		}
		limit = n
	}
	q := MessageQuery{
		Topic:    topic,
		Group:    r.URL.Query().Get("group"),
		QueueID:  queueID,
		Position: r.URL.Query().Get("position"),
		Limit:    limit,
	}
	ctx, cancel := contextWithTimeout(r)
	defer cancel()
	page, err := h.svc.Messages(ctx, q)
	if err != nil {
		writeError(w, http.StatusBadGateway, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, page)
}

// sendMessage serves POST /api/messages/send and publishes one message
// through the live RocketMQ cluster.
func (h *Handler) sendMessage(w http.ResponseWriter, r *http.Request) {
	var req SendMessageRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4*1024*1024+1024)).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body: "+err.Error())
		return
	}
	ctx, cancel := contextWithTimeout(r)
	defer cancel()
	view, err := h.svc.SendMessage(ctx, req)
	if err != nil {
		writeError(w, http.StatusBadGateway, err.Error())
		return
	}
	writeJSON(w, http.StatusCreated, view)
}

// messageByID serves GET /api/messages/by-id?msgId=... (VIEW_MESSAGE_BY_ID).
func (h *Handler) messageByID(w http.ResponseWriter, r *http.Request) {
	msgID := r.URL.Query().Get("msgId")
	ctx, cancel := contextWithTimeout(r)
	defer cancel()
	view, err := h.svc.QueryMessageByID(ctx, msgID)
	if err != nil {
		writeError(w, http.StatusBadGateway, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, view)
}

// messageByKey serves GET /api/messages/by-key?topic=&key=&begin=&end=&maxNum=.
func (h *Handler) messageByKey(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	req := QueryMessageByKeyRequest{
		Topic:  q.Get("topic"),
		Key:    q.Get("key"),
		Begin:  parseInt64Query(q, "begin"),
		End:    parseInt64Query(q, "end"),
		MaxNum: int(parseInt64Query(q, "maxNum")),
	}
	ctx, cancel := contextWithTimeout(r)
	defer cancel()
	page, err := h.svc.QueryMessageByKey(ctx, req)
	if err != nil {
		writeError(w, http.StatusBadGateway, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, page)
}

// messageTrace serves GET /api/messages/trace?msgId=... and returns the
// decoded produce/consume audit records from RMQ_SYS_TRACE_TOPIC.
func (h *Handler) messageTrace(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	msgID := q.Get("msgId")
	uniqID := q.Get("uniqId")
	ctx, cancel := contextWithTimeout(r)
	defer cancel()
	events, err := h.svc.QueryMessageTrace(ctx, msgID, uniqID)
	if err != nil {
		writeError(w, http.StatusBadGateway, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"events": events})
}

func parseInt64Query(q url.Values, key string) int64 {
	raw := q.Get(key)
	if raw == "" {
		return 0
	}
	n, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return 0
	}
	return n
}

func contextWithTimeout(r *http.Request) (context.Context, context.CancelFunc) {
	return context.WithTimeout(r.Context(), apiTimeout)
}

func writeSSE(w http.ResponseWriter, data []byte) {
	if _, err := w.Write(append([]byte("data: "), data...)); err != nil {
		log.Printf("sse write: %v", err)
		return
	}
	if _, err := w.Write([]byte("\n\n")); err != nil {
		log.Printf("sse write: %v", err)
	}
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(v); err != nil {
		log.Printf("write json: %v", err)
	}
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}
