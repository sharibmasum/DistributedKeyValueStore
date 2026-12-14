package transport

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/gob"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"time"

	"github.com/sharibmasum/DistributedKeyValueStore/pkg/kv"
	"github.com/sharibmasum/DistributedKeyValueStore/pkg/raft"
)

const (
	rpcRequestVote     uint8 = 1
	rpcAppendEntries   uint8 = 2
	rpcInstallSnapshot uint8 = 3
	rpcClientKV        uint8 = 4

	maxFrameBytes = 32 * 1024 * 1024 // 32 MiB safety cap
)

// KVHandler handles inbound KV client requests arriving over TCP.
type KVHandler interface {
	Handle(ctx context.Context, req kv.ClientRequest) kv.ClientReply
}

// TCPTransport implements raft.Transport and client.ServerEndpoint using
// length-prefixed binary frames over TCP connections.
type TCPTransport struct {
	mu          sync.RWMutex
	peers       map[uint64]string
	raftHandler raft.RPCHandler
	kvHandler   KVHandler

	listener net.Listener
	stopCh   chan struct{}
	stopOnce sync.Once
	wg       sync.WaitGroup
}

// NewTCP creates and starts a TCPTransport listening on listenAddr (e.g. "127.0.0.1:0").
// If listenAddr is empty, the transport runs in client-only mode (no listener).
func NewTCP(listenAddr string, peers map[uint64]string) (*TCPTransport, error) {
	peerCopy := make(map[uint64]string, len(peers))
	for k, v := range peers {
		peerCopy[k] = v
	}
	t := &TCPTransport{
		peers:  peerCopy,
		stopCh: make(chan struct{}),
	}
	if listenAddr != "" {
		ln, err := net.Listen("tcp", listenAddr)
		if err != nil {
			return nil, fmt.Errorf("transport: listen %s: %w", listenAddr, err)
		}
		t.listener = ln
		t.wg.Add(1)
		go t.acceptLoop()
	}
	return t, nil
}

// Addr returns the bound listener address, or "" in client-only mode.
func (t *TCPTransport) Addr() string {
	if t.listener == nil {
		return ""
	}
	return t.listener.Addr().String()
}

// SetHandlers attaches the Raft and KV RPC handlers for inbound requests.
func (t *TCPTransport) SetHandlers(rh raft.RPCHandler, kh KVHandler) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.raftHandler = rh
	t.kvHandler = kh
}

// SetPeer adds or updates the TCP address for peerID.
func (t *TCPTransport) SetPeer(peerID uint64, addr string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.peers[peerID] = addr
}

// RemovePeer removes peerID from the routing table.
func (t *TCPTransport) RemovePeer(peerID uint64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.peers, peerID)
}

// Close shuts down the listener and waits for active connection handlers to exit.
func (t *TCPTransport) Close() error {
	var closeErr error
	t.stopOnce.Do(func() {
		close(t.stopCh)
		if t.listener != nil {
			closeErr = t.listener.Close()
		}
	})
	t.wg.Wait()
	return closeErr
}

func (t *TCPTransport) acceptLoop() {
	defer t.wg.Done()
	for {
		conn, err := t.listener.Accept()
		if err != nil {
			select {
			case <-t.stopCh:
				return
			default:
				if errors.Is(err, net.ErrClosed) {
					return
				}
				continue
			}
		}
		t.wg.Add(1)
		go t.handleConn(conn)
	}
}

func (t *TCPTransport) handleConn(conn net.Conn) {
	defer t.wg.Done()
	defer conn.Close()

	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	rpcType, payload, err := readFrame(conn)
	if err != nil {
		return
	}

	t.mu.RLock()
	rh := t.raftHandler
	kh := t.kvHandler
	t.mu.RUnlock()

	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()

	var respBytes []byte
	switch rpcType {
	case rpcRequestVote:
		if rh == nil {
			return
		}
		var args raft.RequestVoteArgs
		if err := gobDecode(payload, &args); err != nil {
			return
		}
		rep := rh.HandleRequestVote(ctx, args)
		respBytes, err = gobEncode(rep)
	case rpcAppendEntries:
		if rh == nil {
			return
		}
		var args raft.AppendEntriesArgs
		if err := gobDecode(payload, &args); err != nil {
			return
		}
		rep := rh.HandleAppendEntries(ctx, args)
		respBytes, err = gobEncode(rep)
	case rpcInstallSnapshot:
		if rh == nil {
			return
		}
		var args raft.InstallSnapshotArgs
		if err := gobDecode(payload, &args); err != nil {
			return
		}
		rep := rh.HandleInstallSnapshot(ctx, args)
		respBytes, err = gobEncode(rep)
	case rpcClientKV:
		if kh == nil {
			return
		}
		var req kv.ClientRequest
		if err := gobDecode(payload, &req); err != nil {
			return
		}
		rep := kh.Handle(ctx, req)
		respBytes, err = gobEncode(rep)
	default:
		return
	}
	if err != nil {
		return
	}
	_ = writeFrame(conn, rpcType, respBytes)
}

func (t *TCPTransport) SendRequestVote(ctx context.Context, peerID uint64, args raft.RequestVoteArgs) (raft.RequestVoteReply, error) {
	var reply raft.RequestVoteReply
	err := t.roundTrip(ctx, peerID, rpcRequestVote, args, &reply)
	return reply, err
}

func (t *TCPTransport) SendAppendEntries(ctx context.Context, peerID uint64, args raft.AppendEntriesArgs) (raft.AppendEntriesReply, error) {
	var reply raft.AppendEntriesReply
	err := t.roundTrip(ctx, peerID, rpcAppendEntries, args, &reply)
	return reply, err
}

func (t *TCPTransport) SendInstallSnapshot(ctx context.Context, peerID uint64, args raft.InstallSnapshotArgs) (raft.InstallSnapshotReply, error) {
	var reply raft.InstallSnapshotReply
	err := t.roundTrip(ctx, peerID, rpcInstallSnapshot, args, &reply)
	return reply, err
}

// Call implements client.ServerEndpoint over TCP.
func (t *TCPTransport) Call(ctx context.Context, nodeID uint64, req kv.ClientRequest) (kv.ClientReply, error) {
	var reply kv.ClientReply
	err := t.roundTrip(ctx, nodeID, rpcClientKV, req, &reply)
	return reply, err
}

func (t *TCPTransport) roundTrip(ctx context.Context, peerID uint64, rpcType uint8, req any, resp any) error {
	t.mu.RLock()
	addr, ok := t.peers[peerID]
	t.mu.RUnlock()
	if !ok || addr == "" {
		return raft.ErrPeerUnreachable
	}

	payload, err := gobEncode(req)
	if err != nil {
		return err
	}

	var dialer net.Dialer
	conn, err := dialer.DialContext(ctx, "tcp", addr)
	if err != nil {
		return fmt.Errorf("%w: %v", raft.ErrPeerUnreachable, err)
	}
	defer conn.Close()

	if deadline, hasDeadline := ctx.Deadline(); hasDeadline {
		_ = conn.SetDeadline(deadline)
	} else {
		_ = conn.SetDeadline(time.Now().Add(2 * time.Second))
	}

	if err := writeFrame(conn, rpcType, payload); err != nil {
		return fmt.Errorf("%w: %v", raft.ErrPeerUnreachable, err)
	}

	_, respPayload, err := readFrame(conn)
	if err != nil {
		return fmt.Errorf("%w: %v", raft.ErrPeerUnreachable, err)
	}
	return gobDecode(respPayload, resp)
}

func writeFrame(w io.Writer, rpcType uint8, payload []byte) error {
	frameLen := uint32(1 + len(payload))
	hdr := make([]byte, 5)
	binary.LittleEndian.PutUint32(hdr[0:4], frameLen)
	hdr[4] = rpcType
	if _, err := w.Write(hdr); err != nil {
		return err
	}
	if len(payload) > 0 {
		_, err := w.Write(payload)
		return err
	}
	return nil
}

func readFrame(r io.Reader) (uint8, []byte, error) {
	var lenBuf [4]byte
	if _, err := io.ReadFull(r, lenBuf[:]); err != nil {
		return 0, nil, err
	}
	frameLen := binary.LittleEndian.Uint32(lenBuf[:])
	if frameLen < 1 || frameLen > maxFrameBytes {
		return 0, nil, fmt.Errorf("transport: invalid frame length %d", frameLen)
	}
	buf := make([]byte, frameLen)
	if _, err := io.ReadFull(r, buf); err != nil {
		return 0, nil, err
	}
	return buf[0], buf[1:], nil
}

func gobEncode(v any) ([]byte, error) {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(v); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func gobDecode(data []byte, dst any) error {
	return gob.NewDecoder(bytes.NewReader(data)).Decode(dst)
}
