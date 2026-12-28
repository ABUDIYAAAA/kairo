package raft

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/ABUDIYAAAA/kairo/internal/state"
	"github.com/ABUDIYAAAA/kairo/internal/storage"
	"github.com/ABUDIYAAAA/kairo/internal/transport"
)

// ClientRouter handles transparent follower-to-leader request forwarding and
// leader-side execution of forwarded client operations.
type ClientRouter struct {
	server *RaftServer
}

func newClientRouter(s *RaftServer) *ClientRouter {
	return &ClientRouter{server: s}
}

func encodeForwardError(err error) transport.ForwardErrorCode {
	switch {
	case err == nil:
		return transport.FwdErrNone
	case errors.Is(err, ErrNotLeader):
		return transport.FwdErrNotLeader
	case errors.Is(err, state.ErrKeyNotFound):
		return transport.FwdErrKeyNotFound
	case errors.Is(err, state.ErrVersionMismatch):
		return transport.FwdErrVersionMismatch
	case errors.Is(err, state.ErrMemoryLimitExceeded):
		return transport.FwdErrMemoryLimit
	case errors.Is(err, ErrPendingConfChange):
		return transport.FwdErrPendingConfChange
	case errors.Is(err, ErrNoCurrentTermEntry):
		return transport.FwdErrNoCurrentTermEntry
	case errors.Is(err, ErrInvalidNodeID):
		return transport.FwdErrInvalidNodeID
	case errors.Is(err, ErrNodeExists):
		return transport.FwdErrNodeExists
	case errors.Is(err, ErrNodeNotFound):
		return transport.FwdErrNodeNotFound
	case errors.Is(err, ErrLearnerNotCaughtUp):
		return transport.FwdErrLearnerNotCaughtUp
	default:
		return transport.FwdErrUnknown
	}
}

func decodeForwardError(code transport.ForwardErrorCode, msg string) error {
	switch code {
	case transport.FwdErrNone:
		if msg == "" {
			return nil
		}
		return errors.New(msg)
	case transport.FwdErrNotLeader:
		return ErrNotLeader
	case transport.FwdErrKeyNotFound:
		return state.ErrKeyNotFound
	case transport.FwdErrVersionMismatch:
		return state.ErrVersionMismatch
	case transport.FwdErrMemoryLimit:
		return state.ErrMemoryLimitExceeded
	case transport.FwdErrPendingConfChange:
		return ErrPendingConfChange
	case transport.FwdErrNoCurrentTermEntry:
		return ErrNoCurrentTermEntry
	case transport.FwdErrInvalidNodeID:
		return ErrInvalidNodeID
	case transport.FwdErrNodeExists:
		return ErrNodeExists
	case transport.FwdErrNodeNotFound:
		return ErrNodeNotFound
	case transport.FwdErrLearnerNotCaughtUp:
		return ErrLearnerNotCaughtUp
	default:
		if msg == "" {
			return errors.New("forwarded operation failed")
		}
		return errors.New(msg)
	}
}

func setReplyError(reply *transport.ClientForwardReply, err error) {
	reply.ErrorCode = encodeForwardError(err)
	reply.Error = err.Error()
}

// HandleClientForward handles forwarded operations from follower nodes to the leader.
// Domain errors are returned inside reply.ErrorCode/reply.Error with a nil transport error
// so the typed ErrorCode survives the RPC framing seam intact.
func (r *ClientRouter) HandleClientForward(args *transport.ClientForwardArgs, reply *transport.ClientForwardReply) error {
	s := r.server
	if s.Role() != state.Leader {
		setReplyError(reply, ErrNotLeader)
		return nil
	}

	switch args.Op {
	case "PUT":
		item, err := s.Propose(state.Command{
			Op:              state.OpPut,
			Key:             args.Key,
			Value:           args.Value,
			ClientID:        args.ClientID,
			SequenceNum:     args.SeqNum,
			ExpectedVersion: args.ExpectedVersion,
		})
		if err != nil {
			setReplyError(reply, err)
			return nil
		}
		reply.Item = item
		reply.Status = "ok"
		return nil

	case "DELETE":
		item, err := s.Propose(state.Command{
			Op:          state.OpDelete,
			Key:         args.Key,
			ClientID:    args.ClientID,
			SequenceNum: args.SeqNum,
		})
		if err != nil {
			setReplyError(reply, err)
			return nil
		}
		reply.Item = item
		reply.Status = "deleted"
		return nil

	case "BATCH":
		items, err := s.BatchWrite(args.BatchOps)
		if err != nil {
			setReplyError(reply, err)
			return nil
		}
		reply.BatchItems = items
		reply.Status = "ok"
		return nil

	case "READ_INDEX":
		readIndex, err := s.LinearizableReadIndex(s.proposeTimeout)
		if err != nil {
			setReplyError(reply, err)
			return nil
		}
		reply.ReadIndex = readIndex
		reply.Status = "ok"
		return nil

	case "CONF_CHANGE":
		if args.ConfChange == nil {
			setReplyError(reply, errors.New("missing ConfChange in forwarded request"))
			return nil
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := s.ProposeConfChange(ctx, *args.ConfChange); err != nil {
			setReplyError(reply, err)
			return nil
		}
		reply.Status = "applied"
		reply.ConfState = s.node.ConfState()
		return nil

	default:
		setReplyError(reply, fmt.Errorf("unknown forwarded operation: %s", args.Op))
		return nil
	}
}

func (r *ClientRouter) forwardToLeader(args transport.ClientForwardArgs) (transport.ClientForwardReply, error) {
	s := r.server
	leaderID := s.Leader()
	if leaderID == storage.NoVote {
		return transport.ClientForwardReply{}, ErrNotLeader
	}

	leaderAddr, ok := s.directory.PeerAddr(leaderID)
	if !ok || leaderAddr == "" {
		return transport.ClientForwardReply{}, fmt.Errorf("leader address for node %d unknown", leaderID)
	}

	var reply transport.ClientForwardReply
	if err := s.transport.ClientForward(leaderAddr, &args, &reply); err != nil {
		return transport.ClientForwardReply{}, fmt.Errorf("failed to forward %s to leader %d: %w", args.Op, leaderID, err)
	}
	return reply, nil
}

// ExecuteOrForwardPutWithClient executes a deduplicated PUT if leader, or forwards to the cluster leader if follower.
func (r *ClientRouter) ExecuteOrForwardPutWithClient(clientID string, seqNum uint64, key, value string, expectedVersion *uint64) (state.Item, error) {
	s := r.server
	if s.Role() == state.Leader {
		return s.PutWithClientAndVersion(clientID, seqNum, key, value, expectedVersion)
	}

	reply, err := r.forwardToLeader(transport.ClientForwardArgs{
		Op:              "PUT",
		Key:             key,
		Value:           value,
		ClientID:        clientID,
		SeqNum:          seqNum,
		ExpectedVersion: expectedVersion,
	})
	if err != nil {
		return state.Item{}, err
	}
	if reply.ErrorCode != transport.FwdErrNone || reply.Error != "" {
		return state.Item{}, decodeForwardError(reply.ErrorCode, reply.Error)
	}
	return reply.Item, nil
}

// ExecuteOrForwardPut executes a PUT if leader, or transparently forwards to the cluster leader if follower.
func (r *ClientRouter) ExecuteOrForwardPut(key, value string, expectedVersion *uint64) (state.Item, error) {
	return r.ExecuteOrForwardPutWithClient("", 0, key, value, expectedVersion)
}

// ExecuteOrForwardDeleteWithClient executes a deduplicated DELETE if leader, or forwards to the cluster leader if follower.
func (r *ClientRouter) ExecuteOrForwardDeleteWithClient(clientID string, seqNum uint64, key string) (state.Item, error) {
	s := r.server
	if s.Role() == state.Leader {
		return s.DeleteWithClient(clientID, seqNum, key)
	}

	reply, err := r.forwardToLeader(transport.ClientForwardArgs{
		Op:       "DELETE",
		Key:      key,
		ClientID: clientID,
		SeqNum:   seqNum,
	})
	if err != nil {
		return state.Item{}, err
	}
	if reply.ErrorCode != transport.FwdErrNone || reply.Error != "" {
		return state.Item{}, decodeForwardError(reply.ErrorCode, reply.Error)
	}
	return reply.Item, nil
}

// ExecuteOrForwardDelete executes a DELETE if leader, or transparently forwards to the cluster leader if follower.
func (r *ClientRouter) ExecuteOrForwardDelete(key string) (state.Item, error) {
	return r.ExecuteOrForwardDeleteWithClient("", 0, key)
}

// ExecuteOrForwardLinearizableGet executes a linearizable read.
func (r *ClientRouter) ExecuteOrForwardLinearizableGet(key string) (state.Item, error) {
	s := r.server
	if s.Role() == state.Leader {
		return s.LinearizableGet(key)
	}

	reply, err := r.forwardToLeader(transport.ClientForwardArgs{Op: "READ_INDEX"})
	if err != nil {
		return state.Item{}, err
	}
	if reply.ErrorCode != transport.FwdErrNone || reply.Error != "" {
		return state.Item{}, decodeForwardError(reply.ErrorCode, reply.Error)
	}

	return s.waitAppliedAndGet(key, reply.ReadIndex, s.proposeTimeout)
}

// ExecuteOrForwardLinearizableScanPrefix executes a strictly linearizable, atomic prefix scan.
func (r *ClientRouter) ExecuteOrForwardLinearizableScanPrefix(prefix string) (map[string]state.Item, uint64, error) {
	s := r.server
	if s.Role() == state.Leader {
		return s.LinearizableScanPrefix(prefix)
	}

	reply, err := r.forwardToLeader(transport.ClientForwardArgs{Op: "READ_INDEX"})
	if err != nil {
		return nil, 0, err
	}
	if reply.ErrorCode != transport.FwdErrNone || reply.Error != "" {
		return nil, 0, decodeForwardError(reply.ErrorCode, reply.Error)
	}

	return s.waitAppliedAndScanPrefix(prefix, reply.ReadIndex, s.proposeTimeout)
}

// ExecuteOrForwardBatchWrite executes an atomic multi-key write batch if leader, or forwards to leader.
func (r *ClientRouter) ExecuteOrForwardBatchWrite(ops []state.Command) ([]state.Item, error) {
	s := r.server
	if s.Role() == state.Leader {
		return s.BatchWrite(ops)
	}

	reply, err := r.forwardToLeader(transport.ClientForwardArgs{
		Op:       "BATCH",
		BatchOps: ops,
	})
	if err != nil {
		return nil, err
	}
	if reply.ErrorCode != transport.FwdErrNone || reply.Error != "" {
		return nil, decodeForwardError(reply.ErrorCode, reply.Error)
	}
	return reply.BatchItems, nil
}

// ExecuteOrForwardConfChange executes a membership change if leader, or transparently forwards to leader if follower.
func (r *ClientRouter) ExecuteOrForwardConfChange(ctx context.Context, cc storage.ConfChange) (storage.ConfState, error) {
	s := r.server
	if s.Role() == state.Leader {
		if err := s.ProposeConfChange(ctx, cc); err != nil {
			return storage.ConfState{}, err
		}
		return s.node.ConfState(), nil
	}

	reply, err := r.forwardToLeader(transport.ClientForwardArgs{
		Op:         "CONF_CHANGE",
		ConfChange: &cc,
	})
	if err != nil {
		return storage.ConfState{}, err
	}
	if reply.ErrorCode != transport.FwdErrNone || reply.Error != "" {
		return storage.ConfState{}, decodeForwardError(reply.ErrorCode, reply.Error)
	}
	return reply.ConfState, nil
}
