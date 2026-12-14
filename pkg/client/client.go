package client

import (
	"context"
	"errors"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sharibmasum/DistributedKeyValueStore/pkg/kv"
)

// ServerEndpoint abstracts RPC dispatch from a KV client to a specific cluster node.
type ServerEndpoint interface {
	Call(ctx context.Context, nodeID uint64, req kv.ClientRequest) (kv.ClientReply, error)
}

// OpHook observes client operation start and completion events (used by the P2
// Porcupine linearizability recorder and benchmark latency tracker).
type OpHook interface {
	OnOpStart(clientID uint64, req kv.ClientRequest) any
	OnOpEnd(token any, reply kv.ClientReply, err error)
}

// Config configures a KV Client instance.
type Config struct {
	ClientID       uint64
	Peers          []uint64
	Endpoint       ServerEndpoint
	PerCallTimeout time.Duration
	InitialBackoff time.Duration
	MaxBackoff     time.Duration
	Seed           int64
	Hook           OpHook
}

// Client issues linearizable Get, Put, and Delete operations against a Raft KV cluster,
// transparently handling leader discovery, LeaderHint redirects, and retry backoff.
type Client struct {
	id             uint64
	peers          []uint64
	peerIdxByID    map[uint64]int
	endpoint       ServerEndpoint
	perCallTimeout time.Duration
	initialBackoff time.Duration
	maxBackoff     time.Duration
	hook           OpHook

	seqNum atomic.Uint64

	mu         sync.Mutex
	leaderIdx  int
	rng        *rand.Rand
}

// New constructs a KV Client.
func New(cfg Config) (*Client, error) {
	if cfg.ClientID == 0 {
		return nil, errors.New("client: ClientID must be non-zero")
	}
	if len(cfg.Peers) == 0 {
		return nil, errors.New("client: Peers must be non-empty")
	}
	if cfg.Endpoint == nil {
		return nil, errors.New("client: Endpoint must be non-nil")
	}
	if cfg.PerCallTimeout <= 0 {
		cfg.PerCallTimeout = 500 * time.Millisecond
	}
	if cfg.InitialBackoff <= 0 {
		cfg.InitialBackoff = 15 * time.Millisecond
	}
	if cfg.MaxBackoff < cfg.InitialBackoff {
		cfg.MaxBackoff = 150 * time.Millisecond
	}

	peers := append([]uint64(nil), cfg.Peers...)
	idxByID := make(map[uint64]int, len(peers))
	for i, id := range peers {
		idxByID[id] = i
	}

	s1 := uint64(cfg.Seed) ^ (cfg.ClientID * 0x9e3779b97f4a7c15)
	s2 := uint64(cfg.Seed)*0xbf58476d1ce4e5b9 + cfg.ClientID

	return &Client{
		id:             cfg.ClientID,
		peers:          peers,
		peerIdxByID:    idxByID,
		endpoint:       cfg.Endpoint,
		perCallTimeout: cfg.PerCallTimeout,
		initialBackoff: cfg.InitialBackoff,
		maxBackoff:     cfg.MaxBackoff,
		hook:           cfg.Hook,
		rng:            rand.New(rand.NewPCG(s1, s2)),
	}, nil
}

// ID returns this client's unique identifier.
func (c *Client) ID() uint64 {
	return c.id
}

// Get performs a linearizable read for key.
func (c *Client) Get(ctx context.Context, key string) (string, bool, error) {
	rep, err := c.do(ctx, kv.OpGet, key, "")
	if err != nil {
		return "", false, err
	}
	return rep.Value, rep.Found, nil
}

// Put performs a linearizable, at-most-once write setting key = value.
func (c *Client) Put(ctx context.Context, key, value string) error {
	_, err := c.do(ctx, kv.OpPut, key, value)
	return err
}

// Delete performs a linearizable, at-most-once removal of key.
func (c *Client) Delete(ctx context.Context, key string) error {
	_, err := c.do(ctx, kv.OpDelete, key, "")
	return err
}

func (c *Client) do(ctx context.Context, op kv.OpType, key, value string) (kv.ClientReply, error) {
	seq := c.seqNum.Add(1)
	req := kv.ClientRequest{
		Op:       op,
		Key:      key,
		Value:    value,
		ClientID: c.id,
		SeqNum:   seq,
	}

	var hookToken any
	if c.hook != nil {
		hookToken = c.hook.OnOpStart(c.id, req)
	}

	backoff := c.initialBackoff
	for {
		if err := ctx.Err(); err != nil {
			if c.hook != nil {
				c.hook.OnOpEnd(hookToken, kv.ClientReply{}, err)
			}
			return kv.ClientReply{}, err
		}

		targetIdx := c.currentLeaderIdx()
		targetID := c.peers[targetIdx]

		callCtx, cancel := context.WithTimeout(ctx, c.perCallTimeout)
		reply, err := c.endpoint.Call(callCtx, targetID, req)
		cancel()

		if err == nil && reply.Err == kv.OK {
			if c.hook != nil {
				c.hook.OnOpEnd(hookToken, reply, nil)
			}
			return reply, nil
		}

		// Route immediately to LeaderHint if valid and different from the node we just tried.
		if err == nil && reply.LeaderHint != 0 {
			if hintIdx, ok := c.peerIdxByID[reply.LeaderHint]; ok && hintIdx != targetIdx {
				c.setLeaderIdx(hintIdx)
				continue
			}
		}

		// Otherwise advance round-robin and sleep with bounded jittered backoff.
		c.advanceLeaderIdx(targetIdx)
		if err := c.sleepBackoff(ctx, backoff); err != nil {
			if c.hook != nil {
				c.hook.OnOpEnd(hookToken, kv.ClientReply{}, err)
			}
			return kv.ClientReply{}, err
		}
		backoff *= 2
		if backoff > c.maxBackoff {
			backoff = c.maxBackoff
		}
	}
}

func (c *Client) currentLeaderIdx() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.leaderIdx
}

func (c *Client) setLeaderIdx(idx int) {
	c.mu.Lock()
	c.leaderIdx = idx
	c.mu.Unlock()
}

func (c *Client) advanceLeaderIdx(prev int) {
	c.mu.Lock()
	if c.leaderIdx == prev {
		c.leaderIdx = (c.leaderIdx + 1) % len(c.peers)
	}
	c.mu.Unlock()
}

func (c *Client) sleepBackoff(ctx context.Context, base time.Duration) error {
	c.mu.Lock()
	jitter := time.Duration(c.rng.Int64N(int64(base/2) + 1))
	c.mu.Unlock()

	timer := time.NewTimer(base + jitter)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
