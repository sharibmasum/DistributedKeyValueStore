// Command kvnode runs a Raft-replicated KV cluster node over TCP with DiskStorage,
// or acts as a CLI client (--client) issuing Get, Put, and Delete commands.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/sharibmasum/DistributedKeyValueStore/pkg/client"
	"github.com/sharibmasum/DistributedKeyValueStore/pkg/kv"
	"github.com/sharibmasum/DistributedKeyValueStore/pkg/raft"
	"github.com/sharibmasum/DistributedKeyValueStore/pkg/storage"
	"github.com/sharibmasum/DistributedKeyValueStore/pkg/transport"
)

func parsePeers(spec string) (map[uint64]string, []uint64, error) {
	peers := make(map[uint64]string)
	var ids []uint64
	for _, part := range strings.Split(spec, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		kvPair := strings.SplitN(part, "=", 2)
		if len(kvPair) != 2 {
			return nil, nil, fmt.Errorf("invalid peer entry %q (want id=host:port)", part)
		}
		id, err := strconv.ParseUint(strings.TrimSpace(kvPair[0]), 10, 64)
		if err != nil || id == 0 {
			return nil, nil, fmt.Errorf("invalid peer id %q", kvPair[0])
		}
		addr := strings.TrimSpace(kvPair[1])
		peers[id] = addr
		ids = append(ids, id)
	}
	if len(ids) == 0 {
		return nil, nil, fmt.Errorf("at least one peer must be specified in --peers")
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return peers, ids, nil
}

func runClient(peerMap map[uint64]string, peerIDs []uint64, clientID uint64, args []string) error {
	if len(args) < 2 {
		return fmt.Errorf("usage: kvnode --client --peers=... <get|put|delete> <key> [value]")
	}
	tr, err := transport.NewTCP("", peerMap)
	if err != nil {
		return err
	}
	defer tr.Close()

	cli, err := client.New(client.Config{
		ClientID: clientID,
		Peers:    peerIDs,
		Endpoint: tr,
		Seed:     time.Now().UnixNano(),
	})
	if err != nil {
		return err
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	op := strings.ToLower(args[0])
	key := args[1]
	switch op {
	case "get":
		val, found, err := cli.Get(ctx, key)
		if err != nil {
			return err
		}
		if !found {
			fmt.Println("<not found>")
		} else {
			fmt.Println(val)
		}
		return nil
	case "put":
		if len(args) < 3 {
			return fmt.Errorf("put requires <key> <value>")
		}
		if err := cli.Put(ctx, key, args[2]); err != nil {
			return err
		}
		fmt.Println("OK")
		return nil
	case "delete", "del":
		if err := cli.Delete(ctx, key); err != nil {
			return err
		}
		fmt.Println("OK")
		return nil
	default:
		return fmt.Errorf("unknown command %q (want get, put, or delete)", op)
	}
}

func main() {
	id := flag.Uint64("id", 0, "node ID (non-zero, required in server mode)")
	addr := flag.String("addr", "", "TCP listen address (defaults to this node's address in --peers)")
	peersSpec := flag.String("peers", "", "comma-separated peer list: 1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003")
	dataDir := flag.String("data", "./data", "directory for DiskStorage WAL, metadata, and snapshots")
	snapThreshold := flag.Int("snapshot-threshold", 200, "entries applied between snapshots (0 disables)")
	clientMode := flag.Bool("client", false, "run as a KV client instead of a server node")
	clientID := flag.Uint64("client-id", uint64(os.Getpid()), "client ID used in --client mode")
	flag.Parse()

	peerMap, peerIDs, err := parsePeers(*peersSpec)
	if err != nil {
		fmt.Fprintf(os.Stderr, "kvnode: %v\n", err)
		os.Exit(1)
	}

	if *clientMode {
		if err := runClient(peerMap, peerIDs, *clientID, flag.Args()); err != nil {
			fmt.Fprintf(os.Stderr, "kvnode client error: %v\n", err)
			os.Exit(1)
		}
		return
	}

	if *id == 0 {
		fmt.Fprintln(os.Stderr, "kvnode: --id must be non-zero in server mode")
		os.Exit(1)
	}
	listenAddr := *addr
	if listenAddr == "" {
		listenAddr = peerMap[*id]
	}
	if listenAddr == "" {
		fmt.Fprintf(os.Stderr, "kvnode: no --addr provided and node %d not found in --peers\n", *id)
		os.Exit(1)
	}

	ds, err := storage.OpenDisk(*dataDir)
	if err != nil {
		fmt.Fprintf(os.Stderr, "kvnode: open storage: %v\n", err)
		os.Exit(1)
	}
	defer ds.Close()

	tr, err := transport.NewTCP(listenAddr, peerMap)
	if err != nil {
		fmt.Fprintf(os.Stderr, "kvnode: start TCP transport: %v\n", err)
		os.Exit(1)
	}
	defer tr.Close()

	applyCh := make(chan raft.ApplyMsg, 512)
	node, err := raft.NewNode(raft.Config{
		ID:                 *id,
		Peers:              peerIDs,
		ElectionTimeoutMin: 200 * time.Millisecond,
		ElectionTimeoutMax: 400 * time.Millisecond,
		HeartbeatInterval:  50 * time.Millisecond,
		Seed:               time.Now().UnixNano() ^ int64(*id),
		Transport:          tr,
		Storage:            ds,
		ApplyCh:            applyCh,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "kvnode: init raft node: %v\n", err)
		os.Exit(1)
	}

	srv := kv.NewServerWithOptions(node, applyCh, kv.ServerOptions{
		SnapshotThreshold: *snapThreshold,
	})
	tr.SetHandlers(node, srv)
	node.Start()

	fmt.Printf("kvnode %d listening on %s (peers=%v, data=%s)\n", *id, tr.Addr(), peerIDs, *dataDir)

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh

	fmt.Printf("kvnode %d shutting down...\n", *id)
	node.Stop()
	srv.Stop()
}
