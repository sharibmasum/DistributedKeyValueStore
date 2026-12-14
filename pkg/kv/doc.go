// Package kv implements the replicated key-value state machine (Get, Put, Delete),
// (ClientID, SeqNum) deduplication, and log-compaction snapshotting on top of pkg/raft.
package kv
