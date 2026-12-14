package client

import (
	"context"
	"errors"
	"hash/fnv"
	"sort"
)

// ShardGroup defines one independent Raft consensus group backing a shard.
type ShardGroup struct {
	// StartKey is the inclusive lower bound for key-range routing.
	// If all ShardGroups leave StartKey empty, FNV-1a hash routing is used instead.
	StartKey string
	Client   *Client
}

// ShardedClient routes Get, Put, and Delete operations across M independent Raft
// groups using either lexicographic key ranges or uniform FNV-1a hashing.
type ShardedClient struct {
	shards    []ShardGroup
	rangeMode bool
}

// NewSharded constructs a ShardedClient over one or more independent Raft groups.
func NewSharded(groups []ShardGroup) (*ShardedClient, error) {
	if len(groups) == 0 {
		return nil, errors.New("client: at least one shard group is required")
	}
	copied := make([]ShardGroup, len(groups))
	rangeMode := false
	for i, g := range groups {
		if g.Client == nil {
			return nil, errors.New("client: shard group Client must be non-nil")
		}
		if g.StartKey != "" {
			rangeMode = true
		}
		copied[i] = g
	}
	if rangeMode {
		sort.Slice(copied, func(i, j int) bool {
			return copied[i].StartKey < copied[j].StartKey
		})
	}
	return &ShardedClient{
		shards:    copied,
		rangeMode: rangeMode,
	}, nil
}

// NumShards returns the number of independent Raft groups managed by this router.
func (sc *ShardedClient) NumShards() int {
	return len(sc.shards)
}

// ShardForKey returns the shard index [0, NumShards) responsible for key.
func (sc *ShardedClient) ShardForKey(key string) int {
	if len(sc.shards) == 1 {
		return 0
	}
	if sc.rangeMode {
		// Find the last shard whose StartKey <= key.
		idx := sort.Search(len(sc.shards), func(i int) bool {
			return sc.shards[i].StartKey > key
		}) - 1
		if idx < 0 {
			return 0
		}
		return idx
	}
	h := fnv.New64a()
	_, _ = h.Write([]byte(key))
	return int(h.Sum64() % uint64(len(sc.shards)))
}

// Get routes a linearizable read for key to its owning Raft shard.
func (sc *ShardedClient) Get(ctx context.Context, key string) (string, bool, error) {
	return sc.shards[sc.ShardForKey(key)].Client.Get(ctx, key)
}

// Put routes a linearizable write for key to its owning Raft shard.
func (sc *ShardedClient) Put(ctx context.Context, key, value string) error {
	return sc.shards[sc.ShardForKey(key)].Client.Put(ctx, key, value)
}

// Delete routes a linearizable delete for key to its owning Raft shard.
func (sc *ShardedClient) Delete(ctx context.Context, key string) error {
	return sc.shards[sc.ShardForKey(key)].Client.Delete(ctx, key)
}
