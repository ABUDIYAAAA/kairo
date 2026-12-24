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

// HandleClientForward handles forwarded operations from follower nodes to the leader.
func (r *ClientRouter) HandleClientForward(args *transport.ClientForwardArgs, reply *transport.ClientForwardReply) error {
	s := r.server
	if s.Role() != state.Leader {
		reply.Error = ErrNotLeader.Error()
		return ErrNotLeader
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
			reply.Error = err.Error()
			return err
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
			reply.Error = err.Error()
			return err
		}
		reply.Item = item
		reply.Status = "deleted"
		return nil

	case "READ_INDEX":
		readIndex, err := s.LinearizableReadIndex(s.proposeTimeout)
		if err != nil {
			reply.Error = err.Error()
			return err
		}
		reply.ReadIndex = readIndex
		reply.Status = "ok"
		return nil

	case "CONF_CHANGE":
		if args.ConfChange == nil {
			return errors.New("missing ConfChange in forwarded request")
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := s.ProposeConfChange(ctx, *args.ConfChange); err != nil {
			reply.Error = err.Error()
			return err
		}
		reply.Status = "applied"
		reply.ConfState = s.node.ConfState()
		return nil

	default:
		return fmt.Errorf("unknown forwarded operation: %s", args.Op)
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
		return transport.ClientForwardReply{}, translateForwardedError(err.Error(), fmt.Errorf("failed to forward %s to leader %d: %w", args.Op, leaderID, err))
	}
	return reply, nil
}

// translateForwardedError restores known domain sentinel errors serialized across the forward RPC seam.
func translateForwardedError(msg string, fallback error) error {
	switch msg {
	case state.ErrVersionMismatch.Error():
		return state.ErrVersionMismatch
	case state.ErrMemoryLimitExceeded.Error():
		return state.ErrMemoryLimitExceeded
	case state.ErrKeyNotFound.Error():
		return state.ErrKeyNotFound
	case ErrNotLeader.Error():
		return ErrNotLeader
	case ErrPendingConfChange.Error():
		return ErrPendingConfChange
	case ErrNoCurrentTermEntry.Error():
		return ErrNoCurrentTermEntry
	case ErrInvalidNodeID.Error():
		return ErrInvalidNodeID
	case ErrNodeExists.Error():
		return ErrNodeExists
	case ErrNodeNotFound.Error():
		return ErrNodeNotFound
	case ErrLearnerNotCaughtUp.Error():
		return ErrLearnerNotCaughtUp
	default:
		if fallback != nil {
			return fallback
		}
		return errors.New(msg)
	}
}

// ExecuteOrForwardPut executes a PUT if leader, or transparently forwards to the cluster leader if follower.
func (r *ClientRouter) ExecuteOrForwardPut(key, value string, expectedVersion *uint64) (state.Item, error) {
	s := r.server
	if s.Role() == state.Leader {
		return s.PutWithVersion(key, value, expectedVersion)
	}

	reply, err := r.forwardToLeader(transport.ClientForwardArgs{
		Op:              "PUT",
		Key:             key,
		Value:           value,
		ExpectedVersion: expectedVersion,
	})
	if err != nil {
		return state.Item{}, err
	}
	if reply.Error != "" {
		return state.Item{}, translateForwardedError(reply.Error, nil)
	}
	return reply.Item, nil
}

// ExecuteOrForwardDelete executes a DELETE if leader, or transparently forwards to the cluster leader if follower.
func (r *ClientRouter) ExecuteOrForwardDelete(key string) (state.Item, error) {
	s := r.server
	if s.Role() == state.Leader {
		return s.Delete(key)
	}

	reply, err := r.forwardToLeader(transport.ClientForwardArgs{
		Op:  "DELETE",
		Key: key,
	})
	if err != nil {
		return state.Item{}, err
	}
	if reply.Error != "" {
		return state.Item{}, translateForwardedError(reply.Error, nil)
	}
	return reply.Item, nil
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
	if reply.Error != "" {
		return state.Item{}, translateForwardedError(reply.Error, nil)
	}

	return s.waitAppliedAndGet(key, reply.ReadIndex, s.proposeTimeout)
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
	if reply.Error != "" {
		return storage.ConfState{}, translateForwardedError(reply.Error, nil)
	}
	return reply.ConfState, nil
}
