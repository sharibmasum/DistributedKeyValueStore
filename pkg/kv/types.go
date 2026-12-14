package kv

// OpType identifies a KV state-machine operation.
type OpType uint8

const (
	OpGet OpType = iota + 1
	OpPut
	OpDelete
)

func (o OpType) String() string {
	switch o {
	case OpGet:
		return "Get"
	case OpPut:
		return "Put"
	case OpDelete:
		return "Delete"
	default:
		return "Unknown"
	}
}

// ErrorCode classifies KV server responses to clients.
type ErrorCode uint8

const (
	OK ErrorCode = iota
	ErrNotLeader
	ErrTimeout
	ErrWrongTerm
	ErrStopped
)

func (e ErrorCode) String() string {
	switch e {
	case OK:
		return "OK"
	case ErrNotLeader:
		return "ErrNotLeader"
	case ErrTimeout:
		return "ErrTimeout"
	case ErrWrongTerm:
		return "ErrWrongTerm"
	case ErrStopped:
		return "ErrStopped"
	default:
		return "ErrUnknown"
	}
}

// Command is the replicated state-machine payload committed through Raft.
type Command struct {
	Op       OpType
	Key      string
	Value    string
	ClientID uint64
	SeqNum   uint64
}

// ClientRequest is submitted by pkg/client to a KV server.
type ClientRequest struct {
	Op       OpType
	Key      string
	Value    string
	ClientID uint64
	SeqNum   uint64
}

// ClientReply is returned by a KV server to pkg/client.
type ClientReply struct {
	Err        ErrorCode
	LeaderHint uint64 // 0 if unknown
	Value      string // populated on OpGet
	Found      bool   // populated on OpGet
}
