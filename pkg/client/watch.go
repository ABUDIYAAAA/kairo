package client

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/ABUDIYAAAA/kairo/internal/wire"
)

// Watch monitors real-time mutations to a key or key prefix and delivers them over a channel.
//
// Key Features:
//   - Zero Missed Events: Tracks the highest ModRevision seen. If the network drops or a node restarts,
//     the client automatically switches to another cluster endpoint and reconnects with `since_rev = lastSeenRevision`,
//     replaying any mutations that occurred during the disconnection.
//   - Clean Cancellation: Cancelling ctx or calling client.Close() cleanly shuts down the stream
//     and closes the returned channel.
//   - Historical Replay: Pass WithSinceRevision(rev) to replay historical revisions from Raft log.
//   - Prefix Matching: Pass WithPrefix(true) to watch all keys matching a prefix.
func (c *Client) Watch(ctx context.Context, key string, opts ...WatchOption) <-chan WatchResponse {
	ch := make(chan WatchResponse, 128)
	if len(key) > wire.MaxKeyBytes {
		ch <- WatchResponse{Err: ErrKeyTooLarge}
		close(ch)
		return ch
	}

	var options WatchOptions
	for _, opt := range opts {
		opt(&options)
	}

	go c.runWatchStream(ctx, key, options, ch)
	return ch
}

func wireEventTypeToClient(t byte) WatchEventType {
	switch t {
	case wire.WatchEventPut:
		return WatchPut
	case wire.WatchEventDelete:
		return WatchDelete
	case wire.WatchEventProgress:
		return WatchProgress
	default:
		return WatchError
	}
}

func (c *Client) runBinaryWatchStream(
	streamCtx context.Context,
	key string,
	opts WatchOptions,
	lastSeenRev *uint64,
	ch chan<- WatchResponse,
) (fallbackHTTP bool) {
	for {
		if streamCtx.Err() != nil {
			return false
		}

		wid, bc, wch, st, err := c.binPool.openWatch(streamCtx, key, opts.Prefix, opts.ProgressNotify, *lastSeenRev)
		if errors.Is(err, errNotBinaryServer) {
			return true
		}
		if st == wire.StatusUnauthorized {
			select {
			case ch <- WatchResponse{Err: fmt.Errorf("kairo: authentication failed: %v", err)}:
			case <-streamCtx.Done():
			}
			return false
		}
		if st == wire.StatusCompacted {
			if opts.AutoResync {
				if resyncErr := c.resyncWatch(streamCtx, key, opts, ch, lastSeenRev); resyncErr != nil {
					select {
					case ch <- WatchResponse{Err: fmt.Errorf("kairo: auto-resync failed: %w", resyncErr)}:
					case <-streamCtx.Done():
					}
					return false
				}
				continue
			}
			select {
			case ch <- WatchResponse{Err: ErrCompacted}:
			case <-streamCtx.Done():
			}
			return false
		}
		if err != nil || st != wire.StatusOK {
			backoff := 200 * time.Millisecond
			if st == wire.StatusMaxWatchers {
				backoff = 200 * time.Millisecond
			}
			if c.sleep(streamCtx, backoff) != nil {
				return false
			}
			continue
		}

		// Consume binary watch events until disconnect, cancellation, or error
		streamBroken := false
		var watchTermErr error
		for !streamBroken {
			select {
			case <-streamCtx.Done():
				bc.unregisterWatch(wid)
				_, _, _ = bc.call(context.Background(), wire.OpUnwatch, wire.EncodeWatchID(wid), 500*time.Millisecond)
				return false
			case wev, ok := <-wch:
				if !ok {
					streamBroken = true
					break
				}
				ev := WatchEvent{
					Type:        wireEventTypeToClient(wev.EventType),
					Key:         wev.Key,
					Value:       wev.Value,
					PrevValue:   wev.PrevValue,
					Version:     wev.Version,
					ModRevision: wev.ModRevision,
				}
				if ev.Type == WatchProgress {
					if ev.ModRevision > *lastSeenRev {
						*lastSeenRev = ev.ModRevision
					}
					if !opts.ProgressNotify {
						continue
					}
				} else if ev.Type == WatchError {
					if strings.Contains(strings.ToLower(ev.Value), "compacted") {
						watchTermErr = ErrCompacted
					} else {
						watchTermErr = ErrSlowConsumer
					}
					streamBroken = true
					break
				} else if ev.ModRevision > *lastSeenRev {
					*lastSeenRev = ev.ModRevision
				}

				select {
				case ch <- WatchResponse{Event: ev}:
				case <-streamCtx.Done():
					bc.unregisterWatch(wid)
					_, _, _ = bc.call(context.Background(), wire.OpUnwatch, wire.EncodeWatchID(wid), 500*time.Millisecond)
					return false
				}
			}
		}

		bc.unregisterWatch(wid)
		if watchTermErr != nil {
			if opts.AutoResync {
				if resyncErr := c.resyncWatch(streamCtx, key, opts, ch, lastSeenRev); resyncErr != nil {
					select {
					case ch <- WatchResponse{Err: fmt.Errorf("kairo: auto-resync failed: %w", resyncErr)}:
					case <-streamCtx.Done():
					}
					return false
				}
				continue
			}
			select {
			case ch <- WatchResponse{Err: watchTermErr}:
			case <-streamCtx.Done():
			}
			return false
		}

		if c.sleep(streamCtx, 100*time.Millisecond) != nil {
			return false
		}
	}
}

func (c *Client) runWatchStream(
	ctx context.Context,
	key string,
	opts WatchOptions,
	ch chan<- WatchResponse,
) {
	defer close(ch)

	// Combine caller's ctx with client closeCh so closing client terminates active connections immediately
	streamCtx, cancelStream := context.WithCancel(ctx)
	defer cancelStream()

	go func() {
		select {
		case <-c.closeCh:
			cancelStream()
		case <-streamCtx.Done():
		}
	}()

	lastSeenRev := opts.SinceRevision

	if c.useBinary() {
		if !c.runBinaryWatchStream(streamCtx, key, opts, &lastSeenRev, ch) {
			return
		}
	}

	if c.pool == nil {
		select {
		case ch <- WatchResponse{Err: ErrHTTPNotConfigured}:
		case <-ctx.Done():
		}
		return
	}

	for {
		if streamCtx.Err() != nil {
			return
		}

		ep, idx := c.pool.Pick()
		if ep == "" {
			select {
			case ch <- WatchResponse{Err: ErrNoHealthyEndpoints}:
			case <-streamCtx.Done():
				return
			}
			if c.sleep(streamCtx, 500*time.Millisecond) != nil {
				return
			}
			continue
		}

		params := url.Values{}
		params.Set("key", key)
		if opts.Prefix {
			params.Set("prefix", "true")
		}
		if opts.ProgressNotify {
			params.Set("progress", "true")
		}
		if lastSeenRev > 0 {
			params.Set("since_rev", fmt.Sprintf("%d", lastSeenRev))
		}
		params.Set("stream", "true")

		reqURL := ep + "/watch?" + params.Encode()

		req, err := http.NewRequestWithContext(streamCtx, http.MethodGet, reqURL, nil)
		if err != nil {
			c.pool.MarkFailed(idx)
			if c.sleep(streamCtx, 200*time.Millisecond) != nil {
				return
			}
			continue
		}
		req.Header.Set("Accept", "text/event-stream")
		if c.cfg.Protocol != "" {
			req.Header.Set("X-Kairo-Protocol", c.cfg.Protocol)
		}
		if c.cfg.Username != "" || c.cfg.Password != "" {
			req.SetBasicAuth(c.cfg.Username, c.cfg.Password)
		}

		resp, err := c.httpClient.Do(req)
		if err != nil {
			c.pool.MarkFailed(idx)
			if c.sleep(streamCtx, 200*time.Millisecond) != nil {
				return
			}
			continue
		}

		if resp.StatusCode == http.StatusGone {
			_ = resp.Body.Close()
			if opts.AutoResync {
				if err := c.resyncWatch(streamCtx, key, opts, ch, &lastSeenRev); err != nil {
					select {
					case ch <- WatchResponse{Err: fmt.Errorf("kairo: auto-resync failed: %w", err)}:
					case <-streamCtx.Done():
					}
					return
				}
				continue
			}
			select {
			case ch <- WatchResponse{Err: ErrCompacted}:
			case <-streamCtx.Done():
			}
			return
		}

		if resp.StatusCode == http.StatusUnauthorized {
			errBody, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			select {
			case ch <- WatchResponse{Err: fmt.Errorf("kairo: authentication failed: %s", extractErrorMessage(errBody))}:
			case <-streamCtx.Done():
			}
			return
		}

		if resp.StatusCode != http.StatusOK {
			c.pool.MarkFailed(idx)
			_ = resp.Body.Close()
			backoff := 300 * time.Millisecond
			if resp.StatusCode == http.StatusTooManyRequests {
				backoff = 200 * time.Millisecond
			}
			if c.sleep(streamCtx, backoff) != nil {
				return
			}
			continue
		}

		// Connected successfully: reset failure status
		c.pool.MarkSuccess(idx)

		// Read SSE stream
		streamErr := c.consumeSSE(streamCtx, resp.Body, &lastSeenRev, opts, ch)
		_ = resp.Body.Close()

		if streamErr == nil || errors.Is(streamErr, context.Canceled) {
			return
		}

		if errors.Is(streamErr, ErrSlowConsumer) {
			if opts.AutoResync {
				if err := c.resyncWatch(streamCtx, key, opts, ch, &lastSeenRev); err != nil {
					select {
					case ch <- WatchResponse{Err: fmt.Errorf("kairo: auto-resync failed: %w", err)}:
					case <-streamCtx.Done():
					}
					return
				}
				continue
			}
			return
		}

		// Connection dropped: brief backoff before transparently reconnecting
		if c.sleep(streamCtx, 100*time.Millisecond) != nil {
			return
		}
	}
}

func (c *Client) consumeSSE(
	ctx context.Context,
	body io.Reader,
	lastSeenRev *uint64,
	opts WatchOptions,
	ch chan<- WatchResponse,
) error {
	reader := bufio.NewReader(body)
	var currentData strings.Builder

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-c.closeCh:
			return ErrClientClosed
		default:
		}

		line, err := reader.ReadString('\n')
		if err != nil {
			return err
		}

		trimmed := strings.TrimRight(line, "\r\n")

		if strings.HasPrefix(trimmed, "data:") {
			dataPayload := strings.TrimSpace(strings.TrimPrefix(trimmed, "data:"))
			if currentData.Len() > 0 {
				currentData.WriteByte('\n')
			}
			currentData.WriteString(dataPayload)
		} else if trimmed == "" && currentData.Len() > 0 {
			// Double newline signals completion of an SSE message block
			var ev WatchEvent
			rawPayload := currentData.String()
			currentData.Reset()

			if err := json.Unmarshal([]byte(rawPayload), &ev); err != nil {
				// Alert caller on unmarshal failure to preserve zero missed events guarantee
				select {
				case ch <- WatchResponse{Err: fmt.Errorf("kairo: failed to unmarshal watch event: %w", err)}:
				case <-ctx.Done():
					return ctx.Err()
				case <-c.closeCh:
					return ErrClientClosed
				}
				continue
			}

			if ev.Type == WatchProgress {
				if ev.ModRevision > *lastSeenRev {
					*lastSeenRev = ev.ModRevision
				}
				if !opts.ProgressNotify {
					continue
				}
			} else if ev.Type == WatchError {
				if !opts.AutoResync {
					select {
					case ch <- WatchResponse{Err: ErrSlowConsumer}:
					case <-ctx.Done():
						return ctx.Err()
					case <-c.closeCh:
						return ErrClientClosed
					}
				}
				return ErrSlowConsumer
			} else {
				if ev.ModRevision > *lastSeenRev {
					*lastSeenRev = ev.ModRevision
				}
			}

			select {
			case ch <- WatchResponse{Event: ev}:
			case <-ctx.Done():
				return ctx.Err()
			case <-c.closeCh:
				return ErrClientClosed
			}
		}
	}
}

func (c *Client) resyncWatch(
	ctx context.Context,
	key string,
	opts WatchOptions,
	ch chan<- WatchResponse,
	lastSeenRev *uint64,
) error {
	var kvs []KeyValue
	if opts.Prefix {
		var err error
		kvs, err = c.PrefixScan(ctx, key)
		if err != nil {
			return err
		}
		if len(kvs) == 0 {
			// All matching keys were deleted prior to compaction; resume from head instead of looping on 410
			*lastSeenRev = 0
			return nil
		}
	} else {
		kv, err := c.Get(ctx, key)
		if err != nil {
			if errors.Is(err, ErrKeyNotFound) {
				// Key was deleted prior to compaction; resume from head instead of looping 410 -> 404 -> 410
				*lastSeenRev = 0
				return nil
			}
			return err
		}
		kvs = []KeyValue{*kv}
	}

	for _, kv := range kvs {
		if kv.ModRevision > *lastSeenRev {
			*lastSeenRev = kv.ModRevision
		}
		ev := WatchEvent{
			Type:        WatchSync,
			Key:         kv.Key,
			Value:       kv.Value,
			Version:     kv.Version,
			ModRevision: kv.ModRevision,
		}
		select {
		case ch <- WatchResponse{Event: ev}:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}
