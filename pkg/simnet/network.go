package simnet

import (
	"context"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/sharibmasum/DistributedKeyValueStore/pkg/raft"
)

type nodeSlot struct {
	handler raft.RPCHandler
	alive   bool
	epoch   uint64
}

// Network is a deterministic, seed-driven in-memory RPC network for Raft nodes.
// All fault decisions (drops, delays) draw from a local PRNG seeded at construction.
type Network struct {
	mu     sync.Mutex
	seed   int64
	rng    *rand.Rand
	nodes  map[uint64]*nodeSlot
	faults FaultConfig
	links  map[LinkKey]LinkPolicy
	stats  Stats
}

// New creates a new simulated network driven by the provided seed.
func New(seed int64) *Network {
	s1 := uint64(seed)
	s2 := s1 ^ 0x9e3779b97f4a7c15
	return &Network{
		seed:  seed,
		rng:   rand.New(rand.NewPCG(s1, s2)),
		nodes: make(map[uint64]*nodeSlot),
		links: make(map[LinkKey]LinkPolicy),
	}
}

// Seed returns the seed used to initialize this network's PRNG.
func (n *Network) Seed() int64 {
	return n.seed
}

// Stats returns a snapshot of aggregate RPC delivery counters.
func (n *Network) Stats() Stats {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.stats
}

// Register attaches a node handler to the network and returns its scoped Transport.
func (n *Network) Register(id uint64, handler raft.RPCHandler) raft.Transport {
	n.mu.Lock()
	defer n.mu.Unlock()

	slot, ok := n.nodes[id]
	if !ok {
		slot = &nodeSlot{}
		n.nodes[id] = slot
	}
	slot.handler = handler
	slot.alive = true
	slot.epoch++

	return &peerTransport{
		net:    n,
		fromID: id,
	}
}

// CrashNode marks node id as down and bumps its epoch so in-flight RPCs to or
// from it fail immediately.
func (n *Network) CrashNode(id uint64) {
	n.mu.Lock()
	defer n.mu.Unlock()

	if slot, ok := n.nodes[id]; ok {
		slot.alive = false
		slot.handler = nil
		slot.epoch++
	}
}

// RestartNode brings a previously crashed node back online with a fresh handler.
func (n *Network) RestartNode(id uint64, handler raft.RPCHandler) raft.Transport {
	return n.Register(id, handler)
}

type hopDecision struct {
	drop  bool
	delay time.Duration
}

// evaluateHopLocked decides whether a one-way message from -> to is dropped
// and how long it is delayed. Caller must hold n.mu.
func (n *Network) evaluateHopLocked(from, to uint64) hopDecision {
	dropRate := n.faults.DropRate
	minDelay := n.faults.MinDelay
	maxDelay := n.faults.MaxDelay

	if policy, ok := n.links[LinkKey{From: from, To: to}]; ok {
		if policy.Blocked {
			return hopDecision{drop: true}
		}
		if policy.HasDrop {
			dropRate = policy.DropRate
		}
		if policy.HasDelay {
			minDelay = policy.MinDelay
			maxDelay = policy.MaxDelay
		}
	}

	if dropRate > 0 && n.rng.Float64() < dropRate {
		return hopDecision{drop: true}
	}

	var delay time.Duration
	if maxDelay > minDelay && maxDelay > 0 {
		span := maxDelay - minDelay
		delay = minDelay + time.Duration(n.rng.Int64N(int64(span)+1))
	} else if minDelay > 0 {
		delay = minDelay
	}
	return hopDecision{drop: false, delay: delay}
}

func waitDelay(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
			return nil
		}
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// prepareRequest checks sender/receiver liveness and evaluates the outbound hop.
// Returns the target handler, target epoch, outbound delay, or an error if dropped.
func (n *Network) prepareRequest(from, to uint64) (raft.RPCHandler, uint64, uint64, time.Duration, error) {
	n.mu.Lock()
	defer n.mu.Unlock()

	n.stats.Sent++

	src, ok := n.nodes[from]
	if !ok || !src.alive {
		n.stats.Dropped++
		return nil, 0, 0, 0, raft.ErrNodeStopped
	}
	srcEpoch := src.epoch

	dst, ok := n.nodes[to]
	if !ok || !dst.alive || dst.handler == nil {
		n.stats.Dropped++
		return nil, 0, 0, 0, raft.ErrPeerUnreachable
	}

	hop := n.evaluateHopLocked(from, to)
	if hop.drop {
		n.stats.Dropped++
		return nil, 0, 0, 0, raft.ErrPeerUnreachable
	}

	return dst.handler, srcEpoch, dst.epoch, hop.delay, nil
}

// verifyTargetAlive re-checks target liveness and epoch after network transit delay.
func (n *Network) verifyTargetAlive(to, expectedEpoch uint64) (raft.RPCHandler, error) {
	n.mu.Lock()
	defer n.mu.Unlock()

	dst, ok := n.nodes[to]
	if !ok || !dst.alive || dst.epoch != expectedEpoch || dst.handler == nil {
		n.stats.Dropped++
		return nil, raft.ErrPeerUnreachable
	}
	return dst.handler, nil
}

// prepareReply evaluates the return hop from target -> sender after the handler runs.
func (n *Network) prepareReply(from, to, expectedSrcEpoch uint64) (time.Duration, error) {
	n.mu.Lock()
	defer n.mu.Unlock()

	src, ok := n.nodes[from]
	if !ok || !src.alive || src.epoch != expectedSrcEpoch {
		n.stats.Dropped++
		return 0, raft.ErrNodeStopped
	}

	hop := n.evaluateHopLocked(to, from)
	if hop.drop {
		n.stats.Dropped++
		return 0, raft.ErrPeerUnreachable
	}
	return hop.delay, nil
}

func (n *Network) recordDelivered() {
	n.mu.Lock()
	n.stats.Delivered++
	n.mu.Unlock()
}

type peerTransport struct {
	net    *Network
	fromID uint64
}

func (p *peerTransport) SendRequestVote(ctx context.Context, peerID uint64, args raft.RequestVoteArgs) (raft.RequestVoteReply, error) {
	_, srcEpoch, dstEpoch, reqDelay, err := p.net.prepareRequest(p.fromID, peerID)
	if err != nil {
		return raft.RequestVoteReply{}, err
	}
	if err := waitDelay(ctx, reqDelay); err != nil {
		return raft.RequestVoteReply{}, err
	}
	handler, err := p.net.verifyTargetAlive(peerID, dstEpoch)
	if err != nil {
		return raft.RequestVoteReply{}, err
	}

	reply := handler.HandleRequestVote(ctx, cloneRequestVoteArgs(args))

	repDelay, err := p.net.prepareReply(p.fromID, peerID, srcEpoch)
	if err != nil {
		return raft.RequestVoteReply{}, err
	}
	if err := waitDelay(ctx, repDelay); err != nil {
		return raft.RequestVoteReply{}, err
	}
	p.net.recordDelivered()
	return cloneRequestVoteReply(reply), nil
}

func (p *peerTransport) SendAppendEntries(ctx context.Context, peerID uint64, args raft.AppendEntriesArgs) (raft.AppendEntriesReply, error) {
	_, srcEpoch, dstEpoch, reqDelay, err := p.net.prepareRequest(p.fromID, peerID)
	if err != nil {
		return raft.AppendEntriesReply{}, err
	}
	if err := waitDelay(ctx, reqDelay); err != nil {
		return raft.AppendEntriesReply{}, err
	}
	handler, err := p.net.verifyTargetAlive(peerID, dstEpoch)
	if err != nil {
		return raft.AppendEntriesReply{}, err
	}

	reply := handler.HandleAppendEntries(ctx, cloneAppendEntriesArgs(args))

	repDelay, err := p.net.prepareReply(p.fromID, peerID, srcEpoch)
	if err != nil {
		return raft.AppendEntriesReply{}, err
	}
	if err := waitDelay(ctx, repDelay); err != nil {
		return raft.AppendEntriesReply{}, err
	}
	p.net.recordDelivered()
	return cloneAppendEntriesReply(reply), nil
}

func (p *peerTransport) SendInstallSnapshot(ctx context.Context, peerID uint64, args raft.InstallSnapshotArgs) (raft.InstallSnapshotReply, error) {
	_, srcEpoch, dstEpoch, reqDelay, err := p.net.prepareRequest(p.fromID, peerID)
	if err != nil {
		return raft.InstallSnapshotReply{}, err
	}
	if err := waitDelay(ctx, reqDelay); err != nil {
		return raft.InstallSnapshotReply{}, err
	}
	handler, err := p.net.verifyTargetAlive(peerID, dstEpoch)
	if err != nil {
		return raft.InstallSnapshotReply{}, err
	}

	reply := handler.HandleInstallSnapshot(ctx, cloneInstallSnapshotArgs(args))

	repDelay, err := p.net.prepareReply(p.fromID, peerID, srcEpoch)
	if err != nil {
		return raft.InstallSnapshotReply{}, err
	}
	if err := waitDelay(ctx, repDelay); err != nil {
		return raft.InstallSnapshotReply{}, err
	}
	p.net.recordDelivered()
	return cloneInstallSnapshotReply(reply), nil
}
