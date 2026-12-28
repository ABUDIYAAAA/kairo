package client

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"time"
)

// ErrLeaseNotFound indicates the referenced distributed lease does not exist or has expired.
var ErrLeaseNotFound = errors.New("kairo: lease not found")

// Lease describes an active distributed lease returned by GrantLease / KeepAliveLease.
type Lease struct {
	ID        uint64 `json:"lease_id"`
	TTLMs     int64  `json:"ttl_ms"`
	ExpiresAt int64  `json:"expires_at"`
}

// PutOptions configures optional TTL and distributed Lease attachment on Put.
type PutOptions struct {
	TTL     time.Duration
	LeaseID uint64
}

// PutOption configures a Put operation.
type PutOption func(*PutOptions)

// WithTTL sets a standalone per-key expiration duration on Put.
func WithTTL(ttl time.Duration) PutOption {
	return func(o *PutOptions) {
		o.TTL = ttl
	}
}

// WithLease attaches a distributed lease to the key written by Put.
func WithLease(leaseID uint64) PutOption {
	return func(o *PutOptions) {
		o.LeaseID = leaseID
	}
}

// GrantLease creates a new distributed lease with the specified TTL.
func (c *Client) GrantLease(ctx context.Context, ttl time.Duration) (*Lease, error) {
	if ttl <= 0 {
		return nil, errors.New("kairo: lease ttl must be > 0")
	}
	reqBytes, err := json.Marshal(map[string]any{"ttl_ms": ttl.Milliseconds()})
	if err != nil {
		return nil, err
	}
	body, code, err := c.doRequest(ctx, http.MethodPost, "/lease/grant", reqBytes)
	if err != nil {
		return nil, err
	}
	if code != http.StatusOK {
		return nil, fmt.Errorf("kairo: GrantLease failed with status %d: %s", code, extractErrorMessage(body))
	}
	var lease Lease
	if err := json.Unmarshal(body, &lease); err != nil {
		return nil, fmt.Errorf("kairo: failed to decode GrantLease response: %w", err)
	}
	return &lease, nil
}

// KeepAliveLease refreshes an active distributed lease's expiration timer.
func (c *Client) KeepAliveLease(ctx context.Context, leaseID uint64) (*Lease, error) {
	reqBytes, err := json.Marshal(map[string]any{"lease_id": leaseID})
	if err != nil {
		return nil, err
	}
	body, code, err := c.doRequest(ctx, http.MethodPost, "/lease/keepalive", reqBytes)
	if err != nil {
		return nil, err
	}
	if code == http.StatusNotFound {
		return nil, ErrLeaseNotFound
	}
	if code != http.StatusOK {
		return nil, fmt.Errorf("kairo: KeepAliveLease failed with status %d: %s", code, extractErrorMessage(body))
	}
	var lease Lease
	if err := json.Unmarshal(body, &lease); err != nil {
		return nil, fmt.Errorf("kairo: failed to decode KeepAliveLease response: %w", err)
	}
	return &lease, nil
}

// RevokeLease revokes a distributed lease and immediately deletes all keys attached to it.
func (c *Client) RevokeLease(ctx context.Context, leaseID uint64) error {
	reqBytes, err := json.Marshal(map[string]any{"lease_id": leaseID})
	if err != nil {
		return err
	}
	body, code, err := c.doRequest(ctx, http.MethodPost, "/lease/revoke", reqBytes)
	if err != nil {
		return err
	}
	if code == http.StatusNotFound {
		return ErrLeaseNotFound
	}
	if code != http.StatusOK {
		return fmt.Errorf("kairo: RevokeLease failed with status %d: %s", code, extractErrorMessage(body))
	}
	return nil
}
