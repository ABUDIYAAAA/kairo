package client

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
)

// ClusterStatus represents the status response from GET /status.
type ClusterStatus struct {
	NodeID           int             `json:"node_id"`
	Role             string          `json:"role"`
	Term             uint64          `json:"term"`
	LeaderID         int             `json:"leader_id"`
	LastApplied      uint64          `json:"last_applied"`
	Revision         uint64          `json:"revision"`
	ConfRev          uint64          `json:"conf_rev"`
	PeerHealth       map[string]bool `json:"peer_health,omitempty"`
	UsedMemoryBytes  int64           `json:"used_memory_bytes,omitempty"`
	MaxMemoryBytes   int64           `json:"max_memory_bytes,omitempty"`
	EvictionPolicy   string          `json:"eviction_policy,omitempty"`
}

// ClusterMembers represents the membership topology response from GET /cluster/members.
type ClusterMembers struct {
	LeaderID int            `json:"leader_id"`
	Term     uint64         `json:"term"`
	Voters   []int          `json:"voters"`
	Learners []int          `json:"learners,omitempty"`
	Peers    map[int]string `json:"peers,omitempty"`
}

// ConfChangeResult represents the result of a dynamic membership change operation.
type ConfChangeResult struct {
	Status   string `json:"status"`
	Voters   []int  `json:"voters,omitempty"`
	Learners []int  `json:"learners,omitempty"`
}

// ClusterClient provides cluster observability, snapshotting, and dynamic membership APIs
// matching the TypeScript SDK's client.cluster surface.
type ClusterClient struct {
	c *Client
}

// Cluster returns the ClusterClient for admin and cluster observability operations.
func (c *Client) Cluster() *ClusterClient {
	return &ClusterClient{c: c}
}

// Status returns the cluster status from an available node (GET /status).
func (cc *ClusterClient) Status(ctx context.Context) (*ClusterStatus, error) {
	body, code, err := cc.c.doRequest(ctx, http.MethodGet, "/status", nil)
	if err != nil {
		return nil, err
	}
	if code != http.StatusOK {
		return nil, fmt.Errorf("kairo: status failed with status %d: %s", code, extractErrorMessage(body))
	}
	var st ClusterStatus
	if err := json.Unmarshal(body, &st); err != nil {
		return nil, fmt.Errorf("kairo: failed to decode status response: %w", err)
	}
	return &st, nil
}

// Members returns the active Raft cluster membership and peer addresses (GET /cluster/members).
func (cc *ClusterClient) Members(ctx context.Context) (*ClusterMembers, error) {
	body, code, err := cc.c.doRequest(ctx, http.MethodGet, "/cluster/members", nil)
	if err != nil {
		return nil, err
	}
	if code != http.StatusOK {
		return nil, fmt.Errorf("kairo: members failed with status %d: %s", code, extractErrorMessage(body))
	}
	var m ClusterMembers
	if err := json.Unmarshal(body, &m); err != nil {
		return nil, fmt.Errorf("kairo: failed to decode members response: %w", err)
	}
	return &m, nil
}

// AddMember adds a new non-voting learner node to the cluster (POST /cluster/add).
func (cc *ClusterClient) AddMember(ctx context.Context, nodeID int, addr, clientAddr string) (*ConfChangeResult, error) {
	reqBytes, err := json.Marshal(map[string]any{
		"node_id":     nodeID,
		"addr":        addr,
		"client_addr": clientAddr,
	})
	if err != nil {
		return nil, err
	}
	body, code, err := cc.c.doRequest(ctx, http.MethodPost, "/cluster/add", reqBytes)
	if err != nil {
		return nil, err
	}
	if code != http.StatusOK {
		return nil, fmt.Errorf("kairo: addMember failed with status %d: %s", code, extractErrorMessage(body))
	}
	var res ConfChangeResult
	if err := json.Unmarshal(body, &res); err != nil {
		return nil, fmt.Errorf("kairo: failed to decode addMember response: %w", err)
	}
	return &res, nil
}

// PromoteMember promotes a caught-up learner node to a full voting member (POST /cluster/promote).
func (cc *ClusterClient) PromoteMember(ctx context.Context, nodeID int) (*ConfChangeResult, error) {
	reqBytes, err := json.Marshal(map[string]any{"node_id": nodeID})
	if err != nil {
		return nil, err
	}
	body, code, err := cc.c.doRequest(ctx, http.MethodPost, "/cluster/promote", reqBytes)
	if err != nil {
		return nil, err
	}
	if code != http.StatusOK {
		return nil, fmt.Errorf("kairo: promoteMember failed with status %d: %s", code, extractErrorMessage(body))
	}
	var res ConfChangeResult
	if err := json.Unmarshal(body, &res); err != nil {
		return nil, fmt.Errorf("kairo: failed to decode promoteMember response: %w", err)
	}
	return &res, nil
}

// RemoveMember removes a node from the Raft cluster (POST /cluster/remove).
func (cc *ClusterClient) RemoveMember(ctx context.Context, nodeID int) (*ConfChangeResult, error) {
	reqBytes, err := json.Marshal(map[string]any{"node_id": nodeID})
	if err != nil {
		return nil, err
	}
	body, code, err := cc.c.doRequest(ctx, http.MethodPost, "/cluster/remove", reqBytes)
	if err != nil {
		return nil, err
	}
	if code != http.StatusOK {
		return nil, fmt.Errorf("kairo: removeMember failed with status %d: %s", code, extractErrorMessage(body))
	}
	var res ConfChangeResult
	if err := json.Unmarshal(body, &res); err != nil {
		return nil, fmt.Errorf("kairo: failed to decode removeMember response: %w", err)
	}
	return &res, nil
}

// Snapshot triggers a synchronous Raft snapshot and log compaction (POST /snapshot).
func (cc *ClusterClient) Snapshot(ctx context.Context) error {
	body, code, err := cc.c.doRequest(ctx, http.MethodPost, "/snapshot", nil)
	if err != nil {
		return err
	}
	if code != http.StatusOK {
		return fmt.Errorf("kairo: snapshot failed with status %d: %s", code, extractErrorMessage(body))
	}
	return nil
}

// TransferLeader initiates a graceful Raft §3.10 leadership transfer (POST /cluster/transfer-leader).
// Pass targetID == 0 to automatically transfer to the most caught-up voter.
func (cc *ClusterClient) TransferLeader(ctx context.Context, targetID int) error {
	reqBytes, err := json.Marshal(map[string]any{"target_id": targetID})
	if err != nil {
		return err
	}
	body, code, err := cc.c.doRequest(ctx, http.MethodPost, "/cluster/transfer-leader", reqBytes)
	if err != nil {
		return err
	}
	if code != http.StatusOK {
		return fmt.Errorf("kairo: transferLeader failed with status %d: %s", code, extractErrorMessage(body))
	}
	return nil
}

// Backup downloads a live CRC32C-checksummed v2 hot backup snapshot (GET /backup) into w.
func (cc *ClusterClient) Backup(ctx context.Context, w io.Writer) (int, error) {
	body, code, err := cc.c.doRequest(ctx, http.MethodGet, "/backup", nil)
	if err != nil {
		return 0, err
	}
	if code != http.StatusOK {
		return 0, fmt.Errorf("kairo: backup failed with status %d: %s", code, extractErrorMessage(body))
	}
	return w.Write(body)
}
