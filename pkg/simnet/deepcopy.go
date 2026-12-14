package simnet

import "github.com/sharibmasum/DistributedKeyValueStore/pkg/raft"

func cloneBytes(src []byte) []byte {
	if src == nil {
		return nil
	}
	dst := make([]byte, len(src))
	copy(dst, src)
	return dst
}

func cloneLogEntries(src []raft.LogEntry) []raft.LogEntry {
	if src == nil {
		return nil
	}
	dst := make([]raft.LogEntry, len(src))
	for i, e := range src {
		dst[i] = raft.LogEntry{
			Index:      e.Index,
			Term:       e.Term,
			Command:    cloneBytes(e.Command),
			NoOp:       e.NoOp,
			ConfigOp:   e.ConfigOp,
			ConfigPeer: e.ConfigPeer,
		}
	}
	return dst
}

func cloneRequestVoteArgs(a raft.RequestVoteArgs) raft.RequestVoteArgs {
	return a
}

func cloneRequestVoteReply(r raft.RequestVoteReply) raft.RequestVoteReply {
	return r
}

func cloneAppendEntriesArgs(a raft.AppendEntriesArgs) raft.AppendEntriesArgs {
	a.Entries = cloneLogEntries(a.Entries)
	return a
}

func cloneAppendEntriesReply(r raft.AppendEntriesReply) raft.AppendEntriesReply {
	return r
}

func cloneInstallSnapshotArgs(a raft.InstallSnapshotArgs) raft.InstallSnapshotArgs {
	a.Data = cloneBytes(a.Data)
	return a
}

func cloneInstallSnapshotReply(r raft.InstallSnapshotReply) raft.InstallSnapshotReply {
	return r
}
