package dashboard

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"time"
)

// NodeStatus is a JSON-serializable view of a single Raft node's live state.
type NodeStatus struct {
	ID            uint64 `json:"id"`
	Alive         bool   `json:"alive"`
	Role          string `json:"role"`
	Term          uint64 `json:"term"`
	CommitIndex   uint64 `json:"commitIndex"`
	LastApplied   uint64 `json:"lastApplied"`
	LogLength     int    `json:"logLength"`
	SnapshotIndex uint64 `json:"snapshotIndex"`
	Isolated      bool   `json:"isolated"`
}

// ClusterStatus aggregates live state across all nodes in the cluster.
type ClusterStatus struct {
	Timestamp string       `json:"timestamp"`
	Nodes     []NodeStatus `json:"nodes"`
}

// ClusterController decouples the dashboard HTTP server from the underlying
// simulated or real Raft cluster.
type ClusterController interface {
	Status() ClusterStatus
	Crash(id uint64) error
	Restart(id uint64) error
	Isolate(id uint64) error
	Heal() error
	Put(ctx context.Context, key, value string) error
	Get(ctx context.Context, key string) (string, bool, error)
	Delete(ctx context.Context, key string) error
}

// Server serves the live dashboard UI, JSON status API, SSE event stream, and demo controls.
type Server struct {
	ctrl         ClusterController
	pollInterval time.Duration
	mux          *http.ServeMux
}

// NewServer constructs a dashboard HTTP handler backed by ctrl.
func NewServer(ctrl ClusterController, pollInterval time.Duration) *Server {
	if pollInterval <= 0 {
		pollInterval = 150 * time.Millisecond
	}
	s := &Server{
		ctrl:         ctrl,
		pollInterval: pollInterval,
		mux:          http.NewServeMux(),
	}
	s.mux.HandleFunc("/", s.handleIndex)
	s.mux.HandleFunc("/api/status", s.handleStatus)
	s.mux.HandleFunc("/events", s.handleSSE)
	s.mux.HandleFunc("/api/crash", s.handleNodeAction(ctrl.Crash))
	s.mux.HandleFunc("/api/restart", s.handleNodeAction(ctrl.Restart))
	s.mux.HandleFunc("/api/isolate", s.handleNodeAction(ctrl.Isolate))
	s.mux.HandleFunc("/api/heal", s.handleHeal)
	s.mux.HandleFunc("/api/kv", s.handleKV)
	return s
}

// ServeHTTP implements http.Handler.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mux.ServeHTTP(w, r)
}

func (s *Server) handleIndex(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/" {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = w.Write([]byte(dashboardHTML))
}

func (s *Server) handleStatus(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(s.ctrl.Status())
}

func (s *Server) handleSSE(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")

	sendStatus := func() bool {
		payload, err := json.Marshal(s.ctrl.Status())
		if err != nil {
			return false
		}
		if _, err := fmt.Fprintf(w, "data: %s\n\n", payload); err != nil {
			return false
		}
		flusher.Flush()
		return true
	}

	if !sendStatus() {
		return
	}

	ticker := time.NewTicker(s.pollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-r.Context().Done():
			return
		case <-ticker.C:
			if !sendStatus() {
				return
			}
		}
	}
}

func (s *Server) handleNodeAction(fn func(uint64) error) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		idStr := r.URL.Query().Get("id")
		id, err := strconv.ParseUint(idStr, 10, 64)
		if err != nil || id == 0 {
			http.Error(w, "invalid node id", http.StatusBadRequest)
			return
		}
		if err := fn(id); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}
}

func (s *Server) handleHeal(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if err := s.ctrl.Heal(); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(`{"ok":true}`))
}

type kvActionRequest struct {
	Op    string `json:"op"`
	Key   string `json:"key"`
	Value string `json:"value"`
}

type kvActionResponse struct {
	OK    bool   `json:"ok"`
	Value string `json:"value,omitempty"`
	Found bool   `json:"found,omitempty"`
	Error string `json:"error,omitempty"`
}

func (s *Server) handleKV(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	var req kvActionRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid json", http.StatusBadRequest)
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()

	w.Header().Set("Content-Type", "application/json")
	switch req.Op {
	case "put":
		if err := s.ctrl.Put(ctx, req.Key, req.Value); err != nil {
			_ = json.NewEncoder(w).Encode(kvActionResponse{Error: err.Error()})
			return
		}
		_ = json.NewEncoder(w).Encode(kvActionResponse{OK: true})
	case "get":
		val, found, err := s.ctrl.Get(ctx, req.Key)
		if err != nil {
			_ = json.NewEncoder(w).Encode(kvActionResponse{Error: err.Error()})
			return
		}
		_ = json.NewEncoder(w).Encode(kvActionResponse{OK: true, Value: val, Found: found})
	case "delete":
		if err := s.ctrl.Delete(ctx, req.Key); err != nil {
			_ = json.NewEncoder(w).Encode(kvActionResponse{Error: err.Error()})
			return
		}
		_ = json.NewEncoder(w).Encode(kvActionResponse{OK: true})
	default:
		http.Error(w, "unknown op (want get, put, delete)", http.StatusBadRequest)
	}
}

const dashboardHTML = `<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8"/>
<meta name="viewport" content="width=device-width, initial-scale=1"/>
<title>Raft KV Cluster Dashboard</title>
<style>
  :root { --bg: #0f172a; --card: #1e293b; --text: #f1f5f9; --muted: #94a3b8; --leader: #10b981; --follower: #3b82f6; --cand: #f59e0b; --dead: #ef4444; }
  body { margin: 0; font-family: ui-sans-serif, system-ui, -apple-system, sans-serif; background: var(--bg); color: var(--text); padding: 24px; }
  h1 { margin: 0 0 8px; font-size: 22px; }
  .sub { color: var(--muted); margin-bottom: 20px; font-size: 14px; }
  .grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(220px, 1fr)); gap: 16px; margin-bottom: 24px; }
  .card { background: var(--card); border-radius: 10px; padding: 16px; border: 1px solid #334155; }
  .badge { display: inline-block; padding: 3px 8px; border-radius: 999px; font-size: 12px; font-weight: 600; }
  .Leader { background: rgba(16,185,129,.2); color: var(--leader); }
  .Follower { background: rgba(59,130,246,.2); color: var(--follower); }
  .Candidate { background: rgba(245,158,11,.2); color: var(--cand); }
  .Crashed { background: rgba(239,68,68,.2); color: var(--dead); }
  .meta { margin: 10px 0; font-family: ui-monospace, monospace; font-size: 13px; color: var(--muted); line-height: 1.6; }
  .actions { display: flex; gap: 8px; flex-wrap: wrap; }
  button { background: #334155; color: var(--text); border: none; border-radius: 6px; padding: 6px 10px; cursor: pointer; font-size: 12px; }
  button:hover { background: #475569; }
  .panel { background: var(--card); border-radius: 10px; padding: 16px; border: 1px solid #334155; display: flex; gap: 10px; align-items: center; flex-wrap: wrap; }
  input { background: #0f172a; color: var(--text); border: 1px solid #334155; border-radius: 6px; padding: 6px 10px; font-size: 13px; }
  #kvOut { font-family: ui-monospace, monospace; font-size: 13px; color: var(--leader); }
</style>
</head>
<body>
  <h1>Raft-Replicated KV Cluster — Live Dashboard</h1>
  <div class="sub">Real-time SSE telemetry · <span id="ts">connecting...</span> · <button onclick="post('/api/heal')">Heal All Partitions</button></div>
  <div id="nodes" class="grid"></div>
  <div class="panel">
    <input id="k" placeholder="key" value="demo"/>
    <input id="v" placeholder="value" value="hello-raft"/>
    <button onclick="kvOp('put')">Put</button>
    <button onclick="kvOp('get')">Get</button>
    <button onclick="kvOp('delete')">Delete</button>
    <span id="kvOut"></span>
  </div>
<script>
async function post(url) { await fetch(url, { method: 'POST' }); }
async function kvOp(op) {
  const key = document.getElementById('k').value;
  const value = document.getElementById('v').value;
  const res = await fetch('/api/kv', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ op, key, value })
  });
  const data = await res.json();
  document.getElementById('kvOut').textContent = JSON.stringify(data);
}
function render(status) {
  document.getElementById('ts').textContent = 'Updated ' + status.timestamp;
  const grid = document.getElementById('nodes');
  grid.textContent = '';
  for (const n of status.nodes) {
    const card = document.createElement('div');
    card.className = 'card';
    const hdr = document.createElement('div');
    const title = document.createElement('strong');
    title.textContent = 'Node ' + n.id + ' ';
    const badge = document.createElement('span');
    const roleLabel = n.alive ? n.role : 'Crashed';
    badge.className = 'badge ' + roleLabel;
    badge.textContent = roleLabel + (n.isolated ? ' (Isolated)' : '');
    hdr.appendChild(title);
    hdr.appendChild(badge);
    const meta = document.createElement('div');
    meta.className = 'meta';
    meta.textContent = 'Term: ' + n.term + ' | Commit: ' + n.commitIndex + ' | Applied: ' + n.lastApplied + ' | Log: ' + n.logLength + ' | Snap: ' + n.snapshotIndex;
    const acts = document.createElement('div');
    acts.className = 'actions';
    const bCrash = document.createElement('button');
    bCrash.textContent = n.alive ? 'Crash' : 'Restart';
    bCrash.onclick = () => post((n.alive ? '/api/crash?id=' : '/api/restart?id=') + n.id);
    const bIso = document.createElement('button');
    bIso.textContent = 'Isolate';
    bIso.onclick = () => post('/api/isolate?id=' + n.id);
    acts.appendChild(bCrash);
    acts.appendChild(bIso);
    card.appendChild(hdr);
    card.appendChild(meta);
    card.appendChild(acts);
    grid.appendChild(card);
  }
}
const es = new EventSource('/events');
es.onmessage = (e) => render(JSON.parse(e.data));
</script>
</body>
</html>`
