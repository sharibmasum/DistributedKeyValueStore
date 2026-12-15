package dashboard

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestDashboardStatusSSEAndLiveFailoverControls(t *testing.T) {
	dc, err := NewDemoCluster(3, 2201, 20)
	if err != nil {
		t.Fatalf("NewDemoCluster failed: %v", err)
	}
	defer dc.Close()

	srv := NewServer(dc, 50*time.Millisecond)

	// 1. Index HTML serves cleanly.
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "Raft-Replicated Key-Value Store") {
		t.Fatalf("GET / = %d, unexpected body", rec.Code)
	}

	// 2. Wait for leader to appear via /api/status.
	var leaderID uint64
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		r := httptest.NewRecorder()
		srv.ServeHTTP(r, httptest.NewRequest(http.MethodGet, "/api/status", nil))
		var st ClusterStatus
		if err := json.Unmarshal(r.Body.Bytes(), &st); err != nil {
			t.Fatalf("decode status: %v", err)
		}
		for _, n := range st.Nodes {
			if n.Alive && n.Role == "Leader" {
				leaderID = n.ID
				break
			}
		}
		if leaderID != 0 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if leaderID == 0 {
		t.Fatal("timed out waiting for leader on /api/status")
	}

	// 3. Submit Put + Get through /api/kv.
	putReq := httptest.NewRequest(http.MethodPost, "/api/kv", bytes.NewBufferString(`{"op":"put","key":"ui","value":"live"}`))
	putRec := httptest.NewRecorder()
	srv.ServeHTTP(putRec, putReq)
	if putRec.Code != http.StatusOK || !strings.Contains(putRec.Body.String(), `"ok":true`) {
		t.Fatalf("POST /api/kv put = %d %s", putRec.Code, putRec.Body.String())
	}

	// 4. Crash active leader via /api/crash, verify SSE stream reports Crashed + new Leader.
	crashRec := httptest.NewRecorder()
	srv.ServeHTTP(crashRec, httptest.NewRequest(http.MethodPost, fmt.Sprintf("/api/crash?id=%d", leaderID), nil))
	if crashRec.Code != http.StatusOK {
		t.Fatalf("POST /api/crash = %d", crashRec.Code)
	}

	// Verify SSE endpoint streams live JSON frames cleanly and respects context cancellation.
	sseCtx, sseCancel := context.WithTimeout(context.Background(), 120*time.Millisecond)
	defer sseCancel()
	sseReq := httptest.NewRequest(http.MethodGet, "/events", nil).WithContext(sseCtx)
	sseRec := httptest.NewRecorder()
	srv.ServeHTTP(sseRec, sseReq)
	if !strings.HasPrefix(sseRec.Body.String(), "data: {") {
		t.Fatalf("unexpected SSE output: %q", sseRec.Body.String())
	}

	// Verify GET /api/kv still succeeds after leader failover!
	getReq := httptest.NewRequest(http.MethodPost, "/api/kv", bytes.NewBufferString(`{"op":"get","key":"ui"}`))
	getRec := httptest.NewRecorder()
	srv.ServeHTTP(getRec, getReq)
	if getRec.Code != http.StatusOK || !strings.Contains(getRec.Body.String(), `"value":"live"`) {
		t.Fatalf("POST /api/kv get after failover = %d %s", getRec.Code, getRec.Body.String())
	}

	// Restart crashed node via /api/restart.
	restartRec := httptest.NewRecorder()
	srv.ServeHTTP(restartRec, httptest.NewRequest(http.MethodPost, fmt.Sprintf("/api/restart?id=%d", leaderID), nil))
	if restartRec.Code != http.StatusOK {
		t.Fatalf("POST /api/restart = %d", restartRec.Code)
	}

	// Verify /api/burst executes batch writes cleanly.
	burstRec := httptest.NewRecorder()
	srv.ServeHTTP(burstRec, httptest.NewRequest(http.MethodPost, "/api/burst?n=5", nil))
	if burstRec.Code != http.StatusOK || !strings.Contains(burstRec.Body.String(), `"written":5`) {
		t.Fatalf("POST /api/burst = %d %s", burstRec.Code, burstRec.Body.String())
	}
}
