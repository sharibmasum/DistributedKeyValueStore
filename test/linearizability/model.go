package linearizability

import (
	"fmt"

	"github.com/anishathalye/porcupine"
	"github.com/sharibmasum/DistributedKeyValueStore/pkg/kv"
)

// kvInput represents a client operation submitted to the KV store.
type kvInput struct {
	Op    kv.OpType
	Key   string
	Value string
}

// kvOutput represents the observed result of a KV operation.
type kvOutput struct {
	Value string
	Found bool
}

// keyState is the per-key state tracked by the partitioned Porcupine KV model.
type keyState struct {
	Present bool
	Value   string
}

// kvModel defines the linearizable specification for single-key Get, Put, and Delete.
// Partitioning by key is exact for single-key operations and keeps Porcupine checking fast.
var kvModel = porcupine.Model{
	Partition: func(history []porcupine.Operation) [][]porcupine.Operation {
		byKey := make(map[string][]porcupine.Operation)
		for _, op := range history {
			in := op.Input.(kvInput)
			byKey[in.Key] = append(byKey[in.Key], op)
		}
		partitions := make([][]porcupine.Operation, 0, len(byKey))
		for _, ops := range byKey {
			partitions = append(partitions, ops)
		}
		return partitions
	},
	Init: func() interface{} {
		return keyState{}
	},
	Step: func(state, input, output interface{}) (bool, interface{}) {
		st := state.(keyState)
		in := input.(kvInput)
		out := output.(kvOutput)

		switch in.Op {
		case kv.OpGet:
			if out.Found != st.Present {
				return false, st
			}
			if st.Present && out.Value != st.Value {
				return false, st
			}
			return true, st
		case kv.OpPut:
			return true, keyState{Present: true, Value: in.Value}
		case kv.OpDelete:
			return true, keyState{Present: false, Value: ""}
		default:
			return false, st
		}
	},
	Equal: func(state1, state2 interface{}) bool {
		return state1.(keyState) == state2.(keyState)
	},
	DescribeOperation: func(input, output interface{}) string {
		in := input.(kvInput)
		out := output.(kvOutput)
		switch in.Op {
		case kv.OpGet:
			if out.Found {
				return fmt.Sprintf("Get(%q) -> %q", in.Key, out.Value)
			}
			return fmt.Sprintf("Get(%q) -> <missing>", in.Key)
		case kv.OpPut:
			return fmt.Sprintf("Put(%q, %q)", in.Key, in.Value)
		case kv.OpDelete:
			return fmt.Sprintf("Delete(%q)", in.Key)
		default:
			return fmt.Sprintf("Op(%d, %q)", in.Op, in.Key)
		}
	},
	DescribeState: func(state interface{}) string {
		st := state.(keyState)
		if !st.Present {
			return "<empty>"
		}
		return fmt.Sprintf("%q", st.Value)
	},
}
