package simnet

import "time"

// LinkKey identifies a directed network path from one node to another.
type LinkKey struct {
	From uint64
	To   uint64
}

// FaultConfig defines default network-wide fault injection parameters.
type FaultConfig struct {
	// DropRate is the probability in [0, 1] that an RPC request or reply is dropped.
	DropRate float64
	// MinDelay and MaxDelay bound the simulated one-way delivery latency.
	MinDelay time.Duration
	MaxDelay time.Duration
}

// LinkPolicy overrides default network behavior for a specific directed link.
type LinkPolicy struct {
	Blocked  bool
	DropRate float64
	MinDelay time.Duration
	MaxDelay time.Duration
	HasDrop  bool
	HasDelay bool
}

// Stats tracks aggregate RPC delivery counters for diagnostics and tests.
type Stats struct {
	Sent      uint64
	Delivered uint64
	Dropped   uint64
}

// SetFaultConfig updates the default drop and delay settings for the network.
func (n *Network) SetFaultConfig(cfg FaultConfig) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.faults = cfg
}

// SetLinkPolicy applies a custom fault policy to the directed link from -> to.
func (n *Network) SetLinkPolicy(from, to uint64, policy LinkPolicy) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.links[LinkKey{From: from, To: to}] = policy
}

// BlockLink drops all traffic in one direction (from -> to), creating an asymmetric fault.
func (n *Network) BlockLink(from, to uint64) {
	n.mu.Lock()
	defer n.mu.Unlock()
	key := LinkKey{From: from, To: to}
	p := n.links[key]
	p.Blocked = true
	n.links[key] = p
}

// UnblockLink removes a directional block on from -> to.
func (n *Network) UnblockLink(from, to uint64) {
	n.mu.Lock()
	defer n.mu.Unlock()
	key := LinkKey{From: from, To: to}
	p, ok := n.links[key]
	if !ok {
		return
	}
	p.Blocked = false
	if !p.HasDrop && !p.HasDelay {
		delete(n.links, key)
	} else {
		n.links[key] = p
	}
}

// Partition symmetrically blocks all traffic between nodes in groupA and nodes in groupB.
func (n *Network) Partition(groupA, groupB []uint64) {
	n.mu.Lock()
	defer n.mu.Unlock()
	for _, a := range groupA {
		for _, b := range groupB {
			if a == b {
				continue
			}
			ka := LinkKey{From: a, To: b}
			pa := n.links[ka]
			pa.Blocked = true
			n.links[ka] = pa

			kb := LinkKey{From: b, To: a}
			pb := n.links[kb]
			pb.Blocked = true
			n.links[kb] = pb
		}
	}
}

// Isolate disconnects nodeID from all currently registered peers in both directions.
func (n *Network) Isolate(nodeID uint64) {
	n.mu.Lock()
	defer n.mu.Unlock()
	for peerID := range n.nodes {
		if peerID == nodeID {
			continue
		}
		k1 := LinkKey{From: nodeID, To: peerID}
		p1 := n.links[k1]
		p1.Blocked = true
		n.links[k1] = p1

		k2 := LinkKey{From: peerID, To: nodeID}
		p2 := n.links[k2]
		p2.Blocked = true
		n.links[k2] = p2
	}
}

// Heal removes all link blocks/policies and clears the global drop rate.
func (n *Network) Heal() {
	n.mu.Lock()
	defer n.mu.Unlock()
	clear(n.links)
	n.faults.DropRate = 0
}
