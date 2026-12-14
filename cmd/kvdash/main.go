// Command kvdash launches a local simulated 5-node Raft KV cluster alongside a live
// HTTP/SSE web dashboard for interactive failover and partition demonstrations.
package main

import (
	"context"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/sharibmasum/DistributedKeyValueStore/pkg/dashboard"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:8080", "HTTP listen address for the dashboard")
	nodes := flag.Int("nodes", 5, "number of simulated Raft nodes (3 or 5)")
	seed := flag.Int64("seed", 42, "PRNG seed for simulated network")
	snapThreshold := flag.Int("snapshot-threshold", 25, "entries between snapshots")
	flag.Parse()

	dc, err := dashboard.NewDemoCluster(*nodes, *seed, *snapThreshold)
	if err != nil {
		fmt.Fprintf(os.Stderr, "kvdash: init demo cluster: %v\n", err)
		os.Exit(1)
	}
	defer dc.Close()

	httpSrv := &http.Server{
		Addr:              *addr,
		Handler:           dashboard.NewServer(dc, 150*time.Millisecond),
		ReadHeaderTimeout: 5 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		fmt.Printf("kvdash: serving %d-node Raft KV dashboard at http://%s\n", *nodes, *addr)
		if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			errCh <- err
		}
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	select {
	case err := <-errCh:
		fmt.Fprintf(os.Stderr, "kvdash: server error: %v\n", err)
		os.Exit(1)
	case <-sigCh:
		fmt.Println("\nkvdash: shutting down...")
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = httpSrv.Shutdown(ctx)
	}
}
