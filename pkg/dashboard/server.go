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
	s.mux.HandleFunc("/api/burst", s.handleBurst)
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

func (s *Server) handleBurst(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	count := 25
	if nStr := r.URL.Query().Get("n"); nStr != "" {
		if parsed, err := strconv.Atoi(nStr); err == nil && parsed > 0 && parsed <= 100 {
			count = parsed
		}
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()

	start := time.Now()
	written := 0
	for i := 0; i < count; i++ {
		key := fmt.Sprintf("burst-%d", i%12)
		val := fmt.Sprintf("v-%d-%d", start.Unix()%10000, i)
		if err := s.ctrl.Put(ctx, key, val); err != nil {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"ok":      false,
				"written": written,
				"error":   err.Error(),
			})
			return
		}
		written++
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"ok":         true,
		"written":    written,
		"elapsed_ms": float64(time.Since(start).Microseconds()) / 1000.0,
	})
}

type kvActionRequest struct {
	Op    string `json:"op"`
	Key   string `json:"key"`
	Value string `json:"value"`
}

type kvActionResponse struct {
	OK        bool    `json:"ok"`
	Value     string  `json:"value,omitempty"`
	Found     bool    `json:"found,omitempty"`
	LatencyMs float64 `json:"latency_ms,omitempty"`
	Error     string  `json:"error,omitempty"`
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

	start := time.Now()
	w.Header().Set("Content-Type", "application/json")
	switch req.Op {
	case "put":
		if err := s.ctrl.Put(ctx, req.Key, req.Value); err != nil {
			_ = json.NewEncoder(w).Encode(kvActionResponse{Error: err.Error()})
			return
		}
		_ = json.NewEncoder(w).Encode(kvActionResponse{
			OK:        true,
			LatencyMs: float64(time.Since(start).Microseconds()) / 1000.0,
		})
	case "get":
		val, found, err := s.ctrl.Get(ctx, req.Key)
		if err != nil {
			_ = json.NewEncoder(w).Encode(kvActionResponse{Error: err.Error()})
			return
		}
		_ = json.NewEncoder(w).Encode(kvActionResponse{
			OK:        true,
			Value:     val,
			Found:     found,
			LatencyMs: float64(time.Since(start).Microseconds()) / 1000.0,
		})
	case "delete":
		if err := s.ctrl.Delete(ctx, req.Key); err != nil {
			_ = json.NewEncoder(w).Encode(kvActionResponse{Error: err.Error()})
			return
		}
		_ = json.NewEncoder(w).Encode(kvActionResponse{
			OK:        true,
			LatencyMs: float64(time.Since(start).Microseconds()) / 1000.0,
		})
	default:
		http.Error(w, "unknown op (want get, put, delete)", http.StatusBadRequest)
	}
}

const dashboardHTML = `<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8"/>
<meta name="viewport" content="width=device-width, initial-scale=1"/>
<title>Raft KV Cluster — Control Plane</title>
<style>
  :root {
    --bg: #070b14;
    --bg-elev: #0e1525;
    --card: #121b2e;
    --border: #1e2d4a;
    --border-bright: #2e436d;
    --text: #f1f5f9;
    --muted: #8b9bb4;
    --leader: #10b981;
    --leader-glow: rgba(16, 185, 129, 0.25);
    --follower: #3b82f6;
    --cand: #f59e0b;
    --dead: #ef4444;
    --accent: #6366f1;
  }
  * { box-sizing: border-box; }
  body {
    margin: 0;
    font-family: -apple-system, BlinkMacSystemFont, "Inter", "Segoe UI", Roboto, sans-serif;
    background: radial-gradient(circle at 20% 0%, #0f1b35 0%, var(--bg) 55%);
    color: var(--text);
    min-height: 100vh;
    padding: 24px 28px 40px;
  }
  .shell { max-width: 1280px; margin: 0 auto; }
  header {
    display: flex;
    justify-content: space-between;
    align-items: center;
    gap: 16px;
    flex-wrap: wrap;
    padding-bottom: 18px;
    border-bottom: 1px solid var(--border);
    margin-bottom: 20px;
  }
  .brand { display: flex; align-items: center; gap: 12px; }
  .logo {
    width: 36px; height: 36px; border-radius: 10px;
    background: linear-gradient(135deg, #10b981, #3b82f6);
    display: grid; place-items: center; font-weight: 800; font-size: 16px; color: #05101c;
    box-shadow: 0 0 20px rgba(16, 185, 129, 0.3);
  }
  h1 { margin: 0; font-size: 20px; font-weight: 700; letter-spacing: -0.02em; }
  .subtitle { color: var(--muted); font-size: 12.5px; margin-top: 2px; }
  .toolbar { display: flex; gap: 8px; flex-wrap: wrap; align-items: center; }
  .btn {
    background: var(--card);
    color: var(--text);
    border: 1px solid var(--border-bright);
    border-radius: 8px;
    padding: 7px 13px;
    font-size: 12.5px;
    font-weight: 600;
    cursor: pointer;
    transition: all 0.15s ease;
  }
  .btn:hover { background: #1a2742; border-color: #4b679e; transform: translateY(-1px); }
  .btn-primary { background: #1d4ed8; border-color: #3b82f6; }
  .btn-primary:hover { background: #2563eb; }
  .btn-danger { background: rgba(239, 68, 68, 0.14); border-color: rgba(239, 68, 68, 0.45); color: #fca5a5; }
  .btn-danger:hover { background: rgba(239, 68, 68, 0.25); }
  .btn-success { background: rgba(16, 185, 129, 0.14); border-color: rgba(16, 185, 129, 0.45); color: #6ee7b7; }
  .btn-success:hover { background: rgba(16, 185, 129, 0.25); }

  .metrics {
    display: grid;
    grid-template-columns: repeat(auto-fit, minmax(175px, 1fr));
    gap: 12px;
    margin-bottom: 20px;
  }
  .metric {
    background: var(--card);
    border: 1px solid var(--border);
    border-radius: 12px;
    padding: 14px 16px;
  }
  .metric-label { font-size: 11px; text-transform: uppercase; letter-spacing: 0.06em; color: var(--muted); }
  .metric-value { font-size: 22px; font-weight: 700; margin-top: 6px; font-variant-numeric: tabular-nums; }
  .ok-text { color: var(--leader); }
  .warn-text { color: var(--dead); }

  .main-grid {
    display: grid;
    grid-template-columns: 360px 1fr;
    gap: 18px;
    margin-bottom: 20px;
  }
  @media (max-width: 960px) { .main-grid { grid-template-columns: 1fr; } }

  .panel {
    background: var(--card);
    border: 1px solid var(--border);
    border-radius: 14px;
    padding: 16px 18px;
  }
  .panel-title {
    font-size: 13px;
    font-weight: 700;
    text-transform: uppercase;
    letter-spacing: 0.05em;
    color: var(--muted);
    margin: 0 0 14px;
    display: flex;
    justify-content: space-between;
    align-items: center;
  }
  .live-dot {
    display: inline-flex; align-items: center; gap: 6px; font-size: 11px; color: var(--leader); text-transform: none; letter-spacing: 0;
  }
  .live-dot::before {
    content: ""; width: 7px; height: 7px; border-radius: 50%; background: var(--leader);
    box-shadow: 0 0 8px var(--leader);
  }

  #topology { width: 100%; height: 290px; display: block; }
  .link-active { stroke: #10b981; stroke-width: 2; stroke-dasharray: 6 6; animation: dash 1.1s linear infinite; opacity: 0.85; }
  .link-idle { stroke: #1e2d4a; stroke-width: 1.25; }
  .link-broken { stroke: #ef4444; stroke-width: 1.25; stroke-dasharray: 3 5; opacity: 0.35; }
  @keyframes dash { to { stroke-dashoffset: -24; } }

  .nodes-grid {
    display: grid;
    grid-template-columns: repeat(auto-fill, minmax(230px, 1fr));
    gap: 12px;
  }
  .node-card {
    background: var(--bg-elev);
    border: 1px solid var(--border);
    border-radius: 12px;
    padding: 14px;
    transition: border-color 0.2s, box-shadow 0.2s;
  }
  .node-card.is-leader { border-color: rgba(16, 185, 129, 0.6); box-shadow: 0 0 18px rgba(16, 185, 129, 0.12); }
  .node-card.is-dead { opacity: 0.72; border-color: rgba(239, 68, 68, 0.45); }
  .node-head { display: flex; justify-content: space-between; align-items: center; margin-bottom: 10px; }
  .node-id { font-weight: 700; font-size: 15px; }
  .badge {
    padding: 3px 9px; border-radius: 999px; font-size: 11px; font-weight: 700; letter-spacing: 0.02em;
  }
  .badge-Leader { background: rgba(16,185,129,0.18); color: #34d399; border: 1px solid rgba(16,185,129,0.4); }
  .badge-Follower { background: rgba(59,130,246,0.18); color: #60a5fa; border: 1px solid rgba(59,130,246,0.35); }
  .badge-Candidate { background: rgba(245,158,11,0.18); color: #fbbf24; border: 1px solid rgba(245,158,11,0.4); }
  .badge-Crashed { background: rgba(239,68,68,0.18); color: #f87171; border: 1px solid rgba(239,68,68,0.4); }

  .kv-stats {
    display: grid; grid-template-columns: 1fr 1fr; gap: 6px 10px;
    font-family: ui-monospace, SFMono-Regular, Menlo, monospace; font-size: 12px; color: var(--muted);
    margin-bottom: 10px;
  }
  .kv-stats strong { color: var(--text); font-weight: 600; }
  .bar-track { height: 6px; background: #1b2842; border-radius: 999px; overflow: hidden; margin-bottom: 12px; }
  .bar-fill { height: 100%; background: linear-gradient(90deg, #3b82f6, #10b981); transition: width 0.2s ease; }
  .node-actions { display: flex; gap: 6px; }
  .node-actions .btn { flex: 1; padding: 5px 8px; font-size: 11.5px; }

  .bottom-grid { display: grid; grid-template-columns: 1fr 1fr; gap: 18px; }
  @media (max-width: 900px) { .bottom-grid { grid-template-columns: 1fr; } }

  .kv-form { display: flex; gap: 8px; flex-wrap: wrap; margin-bottom: 12px; }
  input {
    flex: 1; min-width: 120px;
    background: var(--bg); color: var(--text);
    border: 1px solid var(--border-bright); border-radius: 8px;
    padding: 8px 11px; font-size: 13px; font-family: ui-monospace, monospace;
  }
  input:focus { outline: none; border-color: var(--follower); }
  .console-out {
    background: var(--bg); border: 1px solid var(--border); border-radius: 8px;
    padding: 10px 12px; font-family: ui-monospace, monospace; font-size: 12.5px;
    color: #6ee7b7; min-height: 44px; white-space: pre-wrap; word-break: break-word;
  }
  .event-log {
    background: var(--bg); border: 1px solid var(--border); border-radius: 8px;
    padding: 10px 12px; height: 130px; overflow-y: auto;
    font-family: ui-monospace, monospace; font-size: 12px; line-height: 1.55; color: var(--muted);
  }
  .event-line { border-bottom: 1px solid rgba(30,45,74,0.45); padding: 2px 0; }
  .event-ts { color: #64748b; margin-right: 8px; }
</style>
</head>
<body>
<div class="shell">
  <header>
    <div class="brand">
      <div class="logo">R</div>
      <div>
        <h1>Raft-Replicated Key-Value Store</h1>
        <div class="subtitle">Live Consensus Control Plane · <span id="ts">connecting...</span></div>
      </div>
    </div>
    <div class="toolbar">
      <button class="btn btn-primary" onclick="burstWrites()">Burst 25 Writes</button>
      <button class="btn btn-danger" onclick="crashLeader()">Crash Active Leader</button>
      <button class="btn btn-success" onclick="healAll()">Heal All Partitions</button>
    </div>
  </header>

  <section class="metrics">
    <div class="metric"><div class="metric-label">Quorum Health</div><div id="mQuorum" class="metric-value">—</div></div>
    <div class="metric"><div class="metric-label">Active Leader</div><div id="mLeader" class="metric-value">—</div></div>
    <div class="metric"><div class="metric-label">Current Term</div><div id="mTerm" class="metric-value">0</div></div>
    <div class="metric"><div class="metric-label">Commit Index</div><div id="mCommit" class="metric-value">0</div></div>
    <div class="metric"><div class="metric-label">Latest Snapshot</div><div id="mSnap" class="metric-value">0</div></div>
  </section>

  <section class="main-grid">
    <div class="panel">
      <div class="panel-title">Cluster Topology <span class="live-dot">SSE Live</span></div>
      <svg id="topology" viewBox="0 0 320 290"></svg>
    </div>
    <div class="panel">
      <div class="panel-title">Cluster Nodes</div>
      <div id="nodes" class="nodes-grid"></div>
    </div>
  </section>

  <section class="bottom-grid">
    <div class="panel">
      <div class="panel-title">Linearizable KV Console</div>
      <div class="kv-form">
        <input id="k" placeholder="key" value="demo-key"/>
        <input id="v" placeholder="value" value="hello-raft"/>
      </div>
      <div class="toolbar" style="margin-bottom:12px;">
        <button class="btn btn-primary" onclick="kvOp('put')">Put</button>
        <button class="btn" onclick="kvOp('get')">Get</button>
        <button class="btn btn-danger" onclick="kvOp('delete')">Delete</button>
      </div>
      <div id="kvOut" class="console-out">Ready — issue a linearizable Get, Put, or Delete.</div>
    </div>
    <div class="panel">
      <div class="panel-title">Live Cluster Event Log</div>
      <div id="events" class="event-log"></div>
    </div>
  </section>
</div>

<script>
let lastStatus = null;
let prevRoles = {};
let prevMaxSnap = 0;

function addEvent(msg) {
  const el = document.getElementById('events');
  const row = document.createElement('div');
  row.className = 'event-line';
  const ts = document.createElement('span');
  ts.className = 'event-ts';
  ts.textContent = new Date().toLocaleTimeString();
  const body = document.createElement('span');
  body.textContent = msg;
  row.appendChild(ts);
  row.appendChild(body);
  el.prepend(row);
  while (el.children.length > 40) el.removeChild(el.lastChild);
}

async function post(url, label) {
  await fetch(url, { method: 'POST' });
  if (label) addEvent(label);
}

async function healAll() {
  await post('/api/heal', 'Healed all network partitions');
}

async function crashLeader() {
  if (!lastStatus) return;
  const leader = lastStatus.nodes.find(n => n.alive && n.role === 'Leader');
  if (!leader) { addEvent('No active leader to crash'); return; }
  await post('/api/crash?id=' + leader.id, 'Injected crash on Leader Node ' + leader.id);
}

async function burstWrites() {
  const out = document.getElementById('kvOut');
  out.textContent = 'Running burst of 25 linearizable writes...';
  const res = await fetch('/api/burst?n=25', { method: 'POST' });
  const data = await res.json();
  out.textContent = JSON.stringify(data, null, 2);
  addEvent('Burst write complete: ' + (data.written || 0) + ' ops in ' + (data.elapsed_ms ? data.elapsed_ms.toFixed(1) + ' ms' : '?'));
}

async function kvOp(op) {
  const key = document.getElementById('k').value;
  const value = document.getElementById('v').value;
  const res = await fetch('/api/kv', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ op, key, value })
  });
  const data = await res.json();
  document.getElementById('kvOut').textContent = JSON.stringify(data, null, 2);
  addEvent(op.toUpperCase() + '(' + key + ') -> ' + (data.ok ? 'OK' : (data.error || 'ERR')));
}

function renderTopology(nodes) {
  const svg = document.getElementById('topology');
  const ns = 'http://www.w3.org/2000/svg';
  while (svg.firstChild) svg.removeChild(svg.firstChild);

  const cx = 160, cy = 145, r = 98;
  const pos = nodes.map((n, i) => {
    const angle = (-Math.PI / 2) + (2 * Math.PI * i / nodes.length);
    return { node: n, x: cx + r * Math.cos(angle), y: cy + r * Math.sin(angle) };
  });

  // Draw pairwise mesh / active leader replication links.
  for (let i = 0; i < pos.length; i++) {
    for (let j = i + 1; j < pos.length; j++) {
      const a = pos[i], b = pos[j];
      const line = document.createElementNS(ns, 'line');
      line.setAttribute('x1', a.x); line.setAttribute('y1', a.y);
      line.setAttribute('x2', b.x); line.setAttribute('y2', b.y);
      const broken = !a.node.alive || !b.node.alive || a.node.isolated || b.node.isolated;
      const isLeaderLink = !broken && (a.node.role === 'Leader' || b.node.role === 'Leader');
      line.setAttribute('class', broken ? 'link-broken' : (isLeaderLink ? 'link-active' : 'link-idle'));
      svg.appendChild(line);
    }
  }

  for (const p of pos) {
    const g = document.createElementNS(ns, 'g');
    const fill = !p.node.alive ? '#1f1520' : (p.node.role === 'Leader' ? '#0b2f26' : (p.node.role === 'Candidate' ? '#2e220b' : '#122240'));
    const stroke = !p.node.alive ? '#ef4444' : (p.node.role === 'Leader' ? '#10b981' : (p.node.role === 'Candidate' ? '#f59e0b' : '#3b82f6'));

    const c = document.createElementNS(ns, 'circle');
    c.setAttribute('cx', p.x); c.setAttribute('cy', p.y); c.setAttribute('r', 26);
    c.setAttribute('fill', fill); c.setAttribute('stroke', stroke);
    c.setAttribute('stroke-width', p.node.role === 'Leader' ? '3' : '2');
    if (p.node.isolated || !p.node.alive) c.setAttribute('stroke-dasharray', '4 3');
    g.appendChild(c);

    const t1 = document.createElementNS(ns, 'text');
    t1.setAttribute('x', p.x); t1.setAttribute('y', p.y - 2);
    t1.setAttribute('text-anchor', 'middle'); t1.setAttribute('fill', '#f1f5f9');
    t1.setAttribute('font-size', '12'); t1.setAttribute('font-weight', '700');
    t1.textContent = 'N' + p.node.id;
    g.appendChild(t1);

    const t2 = document.createElementNS(ns, 'text');
    t2.setAttribute('x', p.x); t2.setAttribute('y', p.y + 12);
    t2.setAttribute('text-anchor', 'middle'); t2.setAttribute('fill', stroke);
    t2.setAttribute('font-size', '9.5'); t2.setAttribute('font-weight', '600');
    t2.textContent = p.node.alive ? p.node.role.slice(0, 6) : 'DOWN';
    g.appendChild(t2);

    svg.appendChild(g);
  }
}

function render(status) {
  lastStatus = status;
  document.getElementById('ts').textContent = 'Updated ' + new Date(status.timestamp).toLocaleTimeString();

  const quorumNeeded = Math.floor(status.nodes.length / 2) + 1;
  const healthyCount = status.nodes.filter(n => n.alive && !n.isolated).length;
  const leader = status.nodes.find(n => n.alive && n.role === 'Leader');
  const maxTerm = Math.max(0, ...status.nodes.map(n => n.term));
  const maxCommit = Math.max(0, ...status.nodes.map(n => n.commitIndex));
  const maxSnap = Math.max(0, ...status.nodes.map(n => n.snapshotIndex));

  const mQ = document.getElementById('mQuorum');
  mQ.textContent = healthyCount >= quorumNeeded ? ('OK (' + healthyCount + '/' + status.nodes.length + ')') : ('NO QUORUM (' + healthyCount + '/' + status.nodes.length + ')');
  mQ.className = 'metric-value ' + (healthyCount >= quorumNeeded ? 'ok-text' : 'warn-text');

  document.getElementById('mLeader').textContent = leader ? ('Node ' + leader.id) : 'Electing...';
  document.getElementById('mTerm').textContent = String(maxTerm);
  document.getElementById('mCommit').textContent = String(maxCommit);
  document.getElementById('mSnap').textContent = String(maxSnap);

  // Detect interesting transitions for the event log.
  for (const n of status.nodes) {
    const key = n.alive ? (n.role + '@T' + n.term) : 'Crashed';
    if (prevRoles[n.id] && prevRoles[n.id] !== key) {
      addEvent('Node ' + n.id + ': ' + prevRoles[n.id] + ' -> ' + key);
    }
    prevRoles[n.id] = key;
  }
  if (maxSnap > prevMaxSnap) {
    addEvent('Log compacted via snapshot at index ' + maxSnap);
    prevMaxSnap = maxSnap;
  }

  renderTopology(status.nodes);

  const grid = document.getElementById('nodes');
  grid.textContent = '';
  for (const n of status.nodes) {
    const roleLabel = n.alive ? n.role : 'Crashed';
    const card = document.createElement('div');
    card.className = 'node-card' + (n.alive && n.role === 'Leader' ? ' is-leader' : '') + (!n.alive ? ' is-dead' : '');

    const head = document.createElement('div');
    head.className = 'node-head';
    const nid = document.createElement('span');
    nid.className = 'node-id';
    nid.textContent = 'Node ' + n.id;
    const badge = document.createElement('span');
    badge.className = 'badge badge-' + roleLabel;
    badge.textContent = roleLabel + (n.isolated ? ' · Isolated' : '');
    head.appendChild(nid);
    head.appendChild(badge);

    const stats = document.createElement('div');
    stats.className = 'kv-stats';
    const pairs = [
      ['Term', n.term],
      ['Commit', n.commitIndex],
      ['Applied', n.lastApplied],
      ['Log / Snap', n.logLength + ' / ' + n.snapshotIndex]
    ];
    for (const [k, v] of pairs) {
      const cell = document.createElement('div');
      cell.textContent = k + ': ';
      const strong = document.createElement('strong');
      strong.textContent = String(v);
      cell.appendChild(strong);
      stats.appendChild(cell);
    }

    const track = document.createElement('div');
    track.className = 'bar-track';
    const fill = document.createElement('div');
    fill.className = 'bar-fill';
    const pct = maxCommit > 0 ? Math.min(100, Math.round((n.lastApplied / maxCommit) * 100)) : 100;
    fill.style.width = (n.alive ? pct : 0) + '%';
    track.appendChild(fill);

    const acts = document.createElement('div');
    acts.className = 'node-actions';
    const bCrash = document.createElement('button');
    bCrash.className = n.alive ? 'btn btn-danger' : 'btn btn-success';
    bCrash.textContent = n.alive ? 'Crash' : 'Restart';
    bCrash.onclick = () => post((n.alive ? '/api/crash?id=' : '/api/restart?id=') + n.id, (n.alive ? 'Crashed' : 'Restarted') + ' Node ' + n.id);

    const bIso = document.createElement('button');
    bIso.className = 'btn';
    bIso.textContent = n.isolated ? 'Heal' : 'Isolate';
    bIso.onclick = () => post(n.isolated ? '/api/heal' : ('/api/isolate?id=' + n.id), (n.isolated ? 'Healed' : 'Isolated') + ' Node ' + n.id);

    acts.appendChild(bCrash);
    acts.appendChild(bIso);

    card.appendChild(head);
    card.appendChild(stats);
    card.appendChild(track);
    card.appendChild(acts);
    grid.appendChild(card);
  }
}

const es = new EventSource('/events');
es.onmessage = (e) => render(JSON.parse(e.data));
es.onerror = () => { document.getElementById('ts').textContent = 'reconnecting...'; };
</script>
</body>
</html>`
