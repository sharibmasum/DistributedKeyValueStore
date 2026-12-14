package linearizability

import (
	"sync"
	"time"

	"github.com/anishathalye/porcupine"
	"github.com/sharibmasum/DistributedKeyValueStore/pkg/kv"
)

type pendingOp struct {
	clientID int
	input    kvInput
	callTime int64
}

// Recorder implements client.OpHook and captures a thread-safe linearizability
// operation history with monotonic nanosecond timestamps.
type Recorder struct {
	start time.Time

	mu      sync.Mutex
	ops     []porcupine.Operation
	openOps []pendingOp // timed-out writes whose commit status is indeterminate
	maxTime int64
}

// NewRecorder creates a fresh operation history recorder.
func NewRecorder() *Recorder {
	return &Recorder{start: time.Now()}
}

func (r *Recorder) nowNano() int64 {
	return time.Since(r.start).Nanoseconds()
}

// OnOpStart records the invocation timestamp before an operation is dispatched.
func (r *Recorder) OnOpStart(clientID uint64, req kv.ClientRequest) any {
	return pendingOp{
		clientID: int(clientID),
		input: kvInput{
			Op:    req.Op,
			Key:   req.Key,
			Value: req.Value,
		},
		callTime: r.nowNano(),
	}
}

// OnOpEnd records the completion timestamp and output of an operation.
// Failed reads have no side effect and are omitted; indeterminate timed-out writes
// are retained with an open completion horizon so Porcupine can linearize them
// either at their actual commit point or after all completed operations.
func (r *Recorder) OnOpEnd(token any, reply kv.ClientReply, err error) {
	p, ok := token.(pendingOp)
	if !ok {
		return
	}
	ret := r.nowNano()

	r.mu.Lock()
	defer r.mu.Unlock()

	if ret > r.maxTime {
		r.maxTime = ret
	}

	if err != nil {
		if p.input.Op == kv.OpPut || p.input.Op == kv.OpDelete {
			r.openOps = append(r.openOps, p)
		}
		return
	}

	r.ops = append(r.ops, porcupine.Operation{
		ClientId: p.clientID,
		Input:    p.input,
		Call:     p.callTime,
		Output: kvOutput{
			Value: reply.Value,
			Found: reply.Found,
		},
		Return: ret,
	})
}

// Operations returns the finalized slice of Porcupine operations for checking.
func (r *Recorder) Operations() []porcupine.Operation {
	r.mu.Lock()
	defer r.mu.Unlock()

	horizon := r.maxTime + 1
	out := make([]porcupine.Operation, 0, len(r.ops)+len(r.openOps))
	out = append(out, r.ops...)
	for _, p := range r.openOps {
		out = append(out, porcupine.Operation{
			ClientId: p.clientID,
			Input:    p.input,
			Call:     p.callTime,
			Output:   kvOutput{},
			Return:   horizon,
		})
	}
	return out
}
