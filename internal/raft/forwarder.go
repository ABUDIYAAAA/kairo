package raft

import (
	"context"
	"encoding/json"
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
	case errors.Is(err, state.ErrLeaseNotFound):
		return transport.FwdErrLeaseNotFound
	case errors.Is(err, state.ErrLeaseForbidden):
		return transport.FwdErrLeaseForbidden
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
	case transport.FwdErrLeaseNotFound:
		return state.ErrLeaseNotFound
	case transport.FwdErrLeaseForbidden:
		return state.ErrLeaseForbidden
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

	// Raft §3.10 MsgTimeoutNow is sent by the current leader TO a follower target.
	if args.Op == "TIMEOUT_NOW" {
		_ = s.node.Step(Message{
			Type: MsgTimeoutNow,
			From: s.Leader(),
			To:   s.id,
			Term: args.SeqNum,
		})
		reply.Status = "ok"
		return nil
	}

	if s.Role() != state.Leader {
		setReplyError(reply, ErrNotLeader)
		return nil
	}

	switch args.Op {
	case "PUT":
		item, err := s.PutFull(args.ClientID, args.SeqNum, args.Key, args.Value, args.ExpectedVersion, args.TTLMs, args.LeaseID)
		if err != nil {
			setReplyError(reply, err)
			return nil
		}
		reply.Item = item
		reply.Status = "ok"
		return nil

	case "LEASE_GRANT":
		info, err := s.GrantLease(args.TTLMs, args.Key)
		if err != nil {
			setReplyError(reply, err)
			return nil
		}
		reply.Item = state.Item{LeaseID: info.ID, ExpiresAt: info.ExpiresAt}
		reply.Status = "ok"
		return nil

	case "LEASE_KEEPALIVE":
		info, err := s.KeepAliveLease(args.LeaseID, args.Key)
		if err != nil {
			setReplyError(reply, err)
			return nil
		}
		reply.Item = state.Item{LeaseID: info.ID, ExpiresAt: info.ExpiresAt}
		reply.Status = "ok"
		return nil

	case "LEASE_REVOKE":
		if err := s.RevokeLease(args.LeaseID, args.Key); err != nil {
			setReplyError(reply, err)
			return nil
		}
		reply.Status = "revoked"
		return nil

	case "TRANSFER_LEADER":
		if err := s.TransferLeader(int(args.SeqNum)); err != nil {
			setReplyError(reply, err)
			return nil
		}
		reply.Status = "transferring"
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

	case "TXN":
		res, err := s.ExecuteTxn(args.ClientID, args.SeqNum, args.Txn)
		if err != nil {
			setReplyError(reply, err)
			return nil
		}
		reply.TxnResult = &res
		reply.Status = "ok"
		return nil

	case "AUTH_SYNC":
		if err := s.SyncAuth([]byte(args.Value)); err != nil {
			setReplyError(reply, err)
			return nil
		}
		reply.Status = "ok"
		return nil

	case "AUTH_UPSERT_USER":
		var rec state.AuthUserRecord
		if err := json.Unmarshal([]byte(args.Value), &rec); err != nil {
			setReplyError(reply, err)
			return nil
		}
		if err := s.AuthUpsertUser(rec); err != nil {
			setReplyError(reply, err)
			return nil
		}
		reply.Status = "ok"
		return nil

	case "AUTH_DELETE_USER":
		if err := s.AuthDeleteUser(args.Key); err != nil {
			setReplyError(reply, err)
			return nil
		}
		reply.Status = "ok"
		return nil

	case "AUTH_ROTATE_PASSWORD":
		if err := s.AuthRotatePassword(args.Key, args.Value); err != nil {
			setReplyError(reply, err)
			return nil
		}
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

// ExecuteOrForwardPutWithOptions executes a PUT with optional dedup, CAS, TTL, and lease.
func (r *ClientRouter) ExecuteOrForwardPutWithOptions(clientID string, seqNum uint64, key, value string, expectedVersion *uint64, ttlMs int64, leaseID uint64) (state.Item, error) {
	s := r.server
	if s.Role() == state.Leader {
		return s.PutFull(clientID, seqNum, key, value, expectedVersion, ttlMs, leaseID)
	}

	reply, err := r.forwardToLeader(transport.ClientForwardArgs{
		Op:              "PUT",
		Key:             key,
		Value:           value,
		ClientID:        clientID,
		SeqNum:          seqNum,
		ExpectedVersion: expectedVersion,
		TTLMs:           ttlMs,
		LeaseID:         leaseID,
	})
	if err != nil {
		return state.Item{}, err
	}
	if reply.ErrorCode != transport.FwdErrNone || reply.Error != "" {
		return state.Item{}, decodeForwardError(reply.ErrorCode, reply.Error)
	}
	return reply.Item, nil
}

// ExecuteOrForwardAuthSync replicates auth users through Raft locally if leader, or forwards to the leader.
func (r *ClientRouter) ExecuteOrForwardAuthSync(data []byte) error {
	s := r.server
	if s.Role() == state.Leader {
		return s.SyncAuth(data)
	}
	reply, err := r.forwardToLeader(transport.ClientForwardArgs{
		Op:    "AUTH_SYNC",
		Value: string(data),
	})
	if err != nil {
		return err
	}
	if reply.ErrorCode != transport.FwdErrNone || reply.Error != "" {
		return decodeForwardError(reply.ErrorCode, reply.Error)
	}
	return nil
}

// ExecuteOrForwardAuthUpsertUser replicates a single-user upsert delta through Raft (forwarding if follower).
func (r *ClientRouter) ExecuteOrForwardAuthUpsertUser(rec state.AuthUserRecord) error {
	s := r.server
	if s.Role() == state.Leader {
		return s.AuthUpsertUser(rec)
	}
	b, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	reply, err := r.forwardToLeader(transport.ClientForwardArgs{
		Op:    "AUTH_UPSERT_USER",
		Value: string(b),
	})
	if err != nil {
		return err
	}
	if reply.ErrorCode != transport.FwdErrNone || reply.Error != "" {
		return decodeForwardError(reply.ErrorCode, reply.Error)
	}
	return nil
}

// ExecuteOrForwardAuthDeleteUser replicates a single-user deletion delta through Raft (forwarding if follower).
func (r *ClientRouter) ExecuteOrForwardAuthDeleteUser(username string) error {
	s := r.server
	if s.Role() == state.Leader {
		return s.AuthDeleteUser(username)
	}
	reply, err := r.forwardToLeader(transport.ClientForwardArgs{
		Op:  "AUTH_DELETE_USER",
		Key: username,
	})
	if err != nil {
		return err
	}
	if reply.ErrorCode != transport.FwdErrNone || reply.Error != "" {
		return decodeForwardError(reply.ErrorCode, reply.Error)
	}
	return nil
}

// ExecuteOrForwardAuthRotatePassword replicates a single-user password rotation delta through Raft (forwarding if follower).
func (r *ClientRouter) ExecuteOrForwardAuthRotatePassword(username, newHash string) error {
	s := r.server
	if s.Role() == state.Leader {
		return s.AuthRotatePassword(username, newHash)
	}
	reply, err := r.forwardToLeader(transport.ClientForwardArgs{
		Op:    "AUTH_ROTATE_PASSWORD",
		Key:   username,
		Value: newHash,
	})
	if err != nil {
		return err
	}
	if reply.ErrorCode != transport.FwdErrNone || reply.Error != "" {
		return decodeForwardError(reply.ErrorCode, reply.Error)
	}
	return nil
}

// ExecuteOrForwardPutWithClient executes a deduplicated PUT if leader, or forwards to the cluster leader if follower.
func (r *ClientRouter) ExecuteOrForwardPutWithClient(clientID string, seqNum uint64, key, value string, expectedVersion *uint64) (state.Item, error) {
	return r.ExecuteOrForwardPutWithOptions(clientID, seqNum, key, value, expectedVersion, 0, 0)
}

// ExecuteOrForwardTxn executes an atomic multi-key If/Then/Else transaction if leader,
// or forwards it to the cluster leader if follower.
func (r *ClientRouter) ExecuteOrForwardTxn(clientID string, seqNum uint64, txn *state.TxnCommand) (state.TxnResult, error) {
	s := r.server
	if s.Role() == state.Leader {
		return s.ExecuteTxn(clientID, seqNum, txn)
	}
	reply, err := r.forwardToLeader(transport.ClientForwardArgs{
		Op:       "TXN",
		ClientID: clientID,
		SeqNum:   seqNum,
		Txn:      txn,
	})
	if err != nil {
		return state.TxnResult{}, err
	}
	if reply.ErrorCode != transport.FwdErrNone || reply.Error != "" {
		return state.TxnResult{}, decodeForwardError(reply.ErrorCode, reply.Error)
	}
	if reply.TxnResult == nil {
		return state.TxnResult{}, nil
	}
	return *reply.TxnResult, nil
}

func (r *ClientRouter) ExecuteOrForwardLeaseGrant(ttlMs int64) (state.LeaseInfo, error) {
	return r.ExecuteOrForwardLeaseGrantWithOwner(ttlMs, "")
}

func (r *ClientRouter) ExecuteOrForwardLeaseGrantWithOwner(ttlMs int64, owner string) (state.LeaseInfo, error) {
	s := r.server
	if s.Role() == state.Leader {
		return s.GrantLease(ttlMs, owner)
	}
	reply, err := r.forwardToLeader(transport.ClientForwardArgs{
		Op:    "LEASE_GRANT",
		Key:   owner,
		TTLMs: ttlMs,
	})
	if err != nil {
		return state.LeaseInfo{}, err
	}
	if reply.ErrorCode != transport.FwdErrNone || reply.Error != "" {
		return state.LeaseInfo{}, decodeForwardError(reply.ErrorCode, reply.Error)
	}
	return state.LeaseInfo{ID: reply.Item.LeaseID, TTLMs: ttlMs, ExpiresAt: reply.Item.ExpiresAt, Owner: owner}, nil
}

func (r *ClientRouter) ExecuteOrForwardLeaseKeepAlive(leaseID uint64) (state.LeaseInfo, error) {
	return r.ExecuteOrForwardLeaseKeepAliveWithOwner(leaseID, "")
}

func (r *ClientRouter) ExecuteOrForwardLeaseKeepAliveWithOwner(leaseID uint64, callerOwner string) (state.LeaseInfo, error) {
	s := r.server
	if s.Role() == state.Leader {
		return s.KeepAliveLease(leaseID, callerOwner)
	}
	reply, err := r.forwardToLeader(transport.ClientForwardArgs{
		Op:      "LEASE_KEEPALIVE",
		Key:     callerOwner,
		LeaseID: leaseID,
	})
	if err != nil {
		return state.LeaseInfo{}, err
	}
	if reply.ErrorCode != transport.FwdErrNone || reply.Error != "" {
		return state.LeaseInfo{}, decodeForwardError(reply.ErrorCode, reply.Error)
	}
	return state.LeaseInfo{ID: reply.Item.LeaseID, ExpiresAt: reply.Item.ExpiresAt, Owner: callerOwner}, nil
}

func (r *ClientRouter) ExecuteOrForwardLeaseRevoke(leaseID uint64) error {
	return r.ExecuteOrForwardLeaseRevokeWithOwner(leaseID, "")
}

func (r *ClientRouter) ExecuteOrForwardLeaseRevokeWithOwner(leaseID uint64, callerOwner string) error {
	s := r.server
	if s.Role() == state.Leader {
		return s.RevokeLease(leaseID, callerOwner)
	}
	reply, err := r.forwardToLeader(transport.ClientForwardArgs{
		Op:      "LEASE_REVOKE",
		Key:     callerOwner,
		LeaseID: leaseID,
	})
	if err != nil {
		return err
	}
	if reply.ErrorCode != transport.FwdErrNone || reply.Error != "" {
		return decodeForwardError(reply.ErrorCode, reply.Error)
	}
	return nil
}

func (r *ClientRouter) ExecuteOrForwardTransferLeader(targetID int) error {
	s := r.server
	if s.Role() == state.Leader {
		return s.TransferLeader(targetID)
	}
	reply, err := r.forwardToLeader(transport.ClientForwardArgs{
		Op:     "TRANSFER_LEADER",
		SeqNum: uint64(targetID),
	})
	if err != nil {
		return err
	}
	if reply.ErrorCode != transport.FwdErrNone || reply.Error != "" {
		return decodeForwardError(reply.ErrorCode, reply.Error)
	}
	return nil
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

// ExecuteOrForwardLinearizableRange executes a strictly linearizable, atomic sorted range query.
func (r *ClientRouter) ExecuteOrForwardLinearizableRange(opts state.RangeOptions) (state.RangeResult, error) {
	s := r.server
	if s.Role() == state.Leader {
		return s.LinearizableRange(opts)
	}

	reply, err := r.forwardToLeader(transport.ClientForwardArgs{Op: "READ_INDEX"})
	if err != nil {
		return state.RangeResult{}, err
	}
	if reply.ErrorCode != transport.FwdErrNone || reply.Error != "" {
		return state.RangeResult{}, decodeForwardError(reply.ErrorCode, reply.Error)
	}

	return s.waitAppliedAndRange(opts, reply.ReadIndex, s.proposeTimeout)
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
