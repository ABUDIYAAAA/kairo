package state

import (
	"sort"

	"github.com/ABUDIYAAAA/kairo/internal/lsm"
)

// AttachLSM attaches a disk-backed zero-dependency LSM+MVCC database to KVStore.
// When attached, all mutations persist MVCC versions to the LSM and historical/pinned-revision
// reads query the LSM directly.
func (s *KVStore) AttachLSM(db *lsm.DB) {
	s.writeMu.Lock()
	s.lsmDB = db
	s.writeMu.Unlock()
}

func (s *KVStore) recordMVCCLocked(rec lsm.Record) {
	if s.lsmDB != nil {
		_ = s.lsmDB.Put(rec)
		return
	}
	if s.mvccMem == nil {
		s.mvccMem = make(map[string][]lsm.Record)
	}
	s.mvccMem[rec.Key] = append(s.mvccMem[rec.Key], rec)
}

// GetAtRevision retrieves the value of key as it existed at MVCC revision rev.
// If rev == 0, behaves identically to Get(key).
// Returns ErrCompacted if rev > 0 and rev < compactedRev.
func (s *KVStore) GetAtRevision(key string, rev uint64) (Item, error) {
	if rev == 0 {
		return s.Get(key)
	}
	s.writeMu.RLock()
	defer s.writeMu.RUnlock()

	if rev < s.compactedRev {
		return Item{}, ErrCompacted
	}

	nowMs := MonotonicNowMs()
	if s.lsmDB != nil {
		rec, ok, err := s.lsmDB.GetAt(key, rev)
		if err != nil {
			return Item{}, err
		}
		if !ok || (rec.ExpiresAt > 0 && rec.ExpiresAt <= nowMs) {
			return Item{}, ErrKeyNotFound
		}
		return Item{
			Value:       rec.Value,
			Version:     rec.Version,
			ModRevision: rec.ModRevision,
			ExpiresAt:   rec.ExpiresAt,
			LeaseID:     rec.LeaseID,
		}, nil
	}

	hist := s.mvccMem[key]
	for i := len(hist) - 1; i >= 0; i-- {
		r := hist[i]
		if r.ModRevision <= rev {
			if r.Tombstone || (r.ExpiresAt > 0 && r.ExpiresAt <= nowMs) {
				return Item{}, ErrKeyNotFound
			}
			return Item{
				Value:       r.Value,
				Version:     r.Version,
				ModRevision: r.ModRevision,
				ExpiresAt:   r.ExpiresAt,
				LeaseID:     r.LeaseID,
			}, nil
		}
	}
	return Item{}, ErrKeyNotFound
}

// RangeAtRevision executes a strictly consistent, lexicographically sorted half-open [StartKey, EndKey)
// range scan pinned to MVCC revision opts.Rev (if opts.Rev == 0, delegates to live Range).
// Returns ErrCompacted if opts.Rev > 0 and opts.Rev < compactedRev.
func (s *KVStore) RangeAtRevision(opts RangeOptions) (RangeResult, error) {
	if opts.Rev == 0 {
		return s.Range(opts), nil
	}
	s.writeMu.RLock()
	defer s.writeMu.RUnlock()

	if opts.Rev < s.compactedRev {
		return RangeResult{}, ErrCompacted
	}

	nowMs := MonotonicNowMs()
	if s.lsmDB != nil {
		recs, more, nextCursor, err := s.lsmDB.RangeAt(
			opts.StartKey, opts.EndKey, opts.Cursor, opts.Rev, opts.Limit, opts.Filter, nowMs,
		)
		if err != nil {
			return RangeResult{}, err
		}
		entries := make([]RangeEntry, len(recs))
		for i, r := range recs {
			val := r.Value
			if opts.KeysOnly {
				val = ""
			}
			entries[i] = RangeEntry{
				Key: r.Key,
				Item: Item{
					Value:       val,
					Version:     r.Version,
					ModRevision: r.ModRevision,
					ExpiresAt:   r.ExpiresAt,
					LeaseID:     r.LeaseID,
				},
			}
		}
		return RangeResult{
			Entries:    entries,
			Revision:   opts.Rev,
			More:       more,
			NextCursor: nextCursor,
		}, nil
	}

	effectiveStart := opts.StartKey
	if opts.Cursor != "" && (effectiveStart == "" || opts.Cursor >= effectiveStart) {
		effectiveStart = opts.Cursor
	}
	if opts.EndKey != "" && effectiveStart >= opts.EndKey {
		return RangeResult{Revision: opts.Rev}, nil
	}

	type candidate struct {
		key string
		rec lsm.Record
	}
	var cands []candidate
	for k, hist := range s.mvccMem {
		if effectiveStart != "" && k < effectiveStart {
			continue
		}
		if opts.Cursor != "" && k <= opts.Cursor {
			continue
		}
		if opts.EndKey != "" && k >= opts.EndKey {
			continue
		}
		if opts.Filter != nil && !opts.Filter(k) {
			continue
		}
		for i := len(hist) - 1; i >= 0; i-- {
			r := hist[i]
			if r.ModRevision <= opts.Rev {
				if !r.Tombstone && (r.ExpiresAt == 0 || r.ExpiresAt > nowMs) {
					cands = append(cands, candidate{key: k, rec: r})
				}
				break
			}
		}
	}
	sort.Slice(cands, func(i, j int) bool { return cands[i].key < cands[j].key })

	more := false
	if opts.Limit > 0 && len(cands) > opts.Limit {
		more = true
		cands = cands[:opts.Limit]
	}
	entries := make([]RangeEntry, len(cands))
	for i, c := range cands {
		val := c.rec.Value
		if opts.KeysOnly {
			val = ""
		}
		entries[i] = RangeEntry{
			Key: c.key,
			Item: Item{
				Value:       val,
				Version:     c.rec.Version,
				ModRevision: c.rec.ModRevision,
				ExpiresAt:   c.rec.ExpiresAt,
				LeaseID:     c.rec.LeaseID,
			},
		}
	}
	var nextCursor string
	if more && len(entries) > 0 {
		nextCursor = entries[len(entries)-1].Key
	}
	return RangeResult{
		Entries:    entries,
		Revision:   opts.Rev,
		More:       more,
		NextCursor: nextCursor,
	}, nil
}

// CompactMVCC garbage-collects superseded historical MVCC revisions strictly less than beforeRev
// while always preserving the latest live version of every key.
func (s *KVStore) CompactMVCC(beforeRev uint64) (int, error) {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	if s.lsmDB != nil {
		dropped, err := s.lsmDB.Compact(beforeRev)
		if err != nil {
			return 0, err
		}
		if beforeRev > s.compactedRev {
			s.compactedRev = beforeRev
		}
		return dropped, nil
	}

	dropped := 0
	for k, hist := range s.mvccMem {
		if len(hist) == 0 {
			delete(s.mvccMem, k)
			continue
		}
		newest := hist[len(hist)-1]
		if newest.Tombstone && newest.ModRevision < beforeRev {
			dropped += len(hist)
			delete(s.mvccMem, k)
			continue
		}
		kept := make([]lsm.Record, 0, len(hist))
		for i := 0; i < len(hist)-1; i++ {
			if hist[i].ModRevision >= beforeRev {
				kept = append(kept, hist[i])
			} else {
				dropped++
			}
		}
		kept = append(kept, newest)
		s.mvccMem[k] = kept
	}
	if beforeRev > s.compactedRev {
		s.compactedRev = beforeRev
	}
	return dropped, nil
}
