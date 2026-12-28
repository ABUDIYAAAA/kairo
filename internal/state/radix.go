package state

// radixNode is a node in a compressed prefix trie (radix tree).
type radixNode[V any] struct {
	prefix   string
	hasVal   bool
	val      V
	children []*radixNode[V]
}

// radixTree is a zero-dependency compressed radix tree supporting O(len(prefix) + K)
// subtree scans (for KVStore.ScanPrefix) and O(len(key)) ancestor prefix matching
// (for WatcherHub prefix subscriptions).
type radixTree[V any] struct {
	root *radixNode[V]
	size int
}

func newRadixTree[V any]() *radixTree[V] {
	return &radixTree[V]{root: &radixNode[V]{}}
}

func longestCommonPrefix(a, b string) int {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	i := 0
	for i < n && a[i] == b[i] {
		i++
	}
	return i
}

// Clear resets the tree in O(1).
func (t *radixTree[V]) Clear() {
	t.root = &radixNode[V]{}
	t.size = 0
}

// Len returns the number of stored keys.
func (t *radixTree[V]) Len() int {
	return t.size
}

// Get returns the value for exact key, if present.
func (t *radixTree[V]) Get(key string) (V, bool) {
	var zero V
	node := t.root
	search := key
	for {
		if len(search) == 0 {
			if node.hasVal {
				return node.val, true
			}
			return zero, false
		}
		child := node.findChild(search[0])
		if child == nil {
			return zero, false
		}
		if len(search) < len(child.prefix) || search[:len(child.prefix)] != child.prefix {
			return zero, false
		}
		search = search[len(child.prefix):]
		node = child
	}
}

// Insert inserts or updates key -> val. Returns true if a new key was added.
func (t *radixTree[V]) Insert(key string, val V) bool {
	node := t.root
	search := key

	for {
		if len(search) == 0 {
			added := !node.hasVal
			node.hasVal = true
			node.val = val
			if added {
				t.size++
			}
			return added
		}

		childIdx := node.findChildIdx(search[0])
		if childIdx < 0 {
			node.insertChild(&radixNode[V]{
				prefix: search,
				hasVal: true,
				val:    val,
			})
			t.size++
			return true
		}

		child := node.children[childIdx]
		lcp := longestCommonPrefix(search, child.prefix)

		// Full match on child.prefix: descend.
		if lcp == len(child.prefix) {
			search = search[lcp:]
			node = child
			continue
		}

		// Split child at lcp.
		split := &radixNode[V]{
			prefix: child.prefix[:lcp],
		}
		child.prefix = child.prefix[lcp:]
		split.children = []*radixNode[V]{child}
		node.children[childIdx] = split

		rem := search[lcp:]
		if len(rem) == 0 {
			split.hasVal = true
			split.val = val
		} else {
			split.insertChild(&radixNode[V]{
				prefix: rem,
				hasVal: true,
				val:    val,
			})
		}
		t.size++
		return true
	}
}

// Delete removes key from the tree and compresses redundant internal nodes.
func (t *radixTree[V]) Delete(key string) bool {
	type step struct {
		parent   *radixNode[V]
		childIdx int
	}
	var path []step
	node := t.root
	search := key

	for len(search) > 0 {
		idx := node.findChildIdx(search[0])
		if idx < 0 {
			return false
		}
		child := node.children[idx]
		if len(search) < len(child.prefix) || search[:len(child.prefix)] != child.prefix {
			return false
		}
		path = append(path, step{parent: node, childIdx: idx})
		search = search[len(child.prefix):]
		node = child
	}

	if !node.hasVal {
		return false
	}
	var zero V
	node.hasVal = false
	node.val = zero
	t.size--

	// Prune empty leaves or merge single-child internal nodes bottom-up.
	for i := len(path) - 1; i >= 0; i-- {
		st := path[i]
		cur := st.parent.children[st.childIdx]
		if !cur.hasVal && len(cur.children) == 0 {
			// Remove dead leaf.
			copy(st.parent.children[st.childIdx:], st.parent.children[st.childIdx+1:])
			st.parent.children[len(st.parent.children)-1] = nil
			st.parent.children = st.parent.children[:len(st.parent.children)-1]
		} else if !cur.hasVal && len(cur.children) == 1 {
			// Compress single-child internal node.
			only := cur.children[0]
			only.prefix = cur.prefix + only.prefix
			st.parent.children[st.childIdx] = only
		} else {
			break
		}
	}
	return true
}

// WalkPrefix visits all keys starting with prefix in lexicographical order.
// Complexity: O(len(prefix) + K) where K is the number of matching keys.
func (t *radixTree[V]) WalkPrefix(prefix string, fn func(key string, val V) bool) {
	node := t.root
	search := prefix
	var matchedLen int

	for len(search) > 0 {
		child := node.findChild(search[0])
		if child == nil {
			return
		}
		lcp := longestCommonPrefix(search, child.prefix)
		if lcp == len(search) {
			// search is a prefix of child.prefix: entire child subtree matches!
			// Base key prefix up to child is prefix[:matchedLen] + child.prefix.
			buf := make([]byte, 0, matchedLen+len(child.prefix)+32)
			buf = append(buf, prefix[:matchedLen]...)
			buf = append(buf, child.prefix...)
			walkSubtree(child, buf, fn)
			return
		}
		if lcp < len(child.prefix) {
			return
		}
		matchedLen += lcp
		search = search[lcp:]
		node = child
	}

	buf := make([]byte, 0, len(prefix)+32)
	buf = append(buf, prefix...)
	walkSubtree(node, buf, fn)
}

func walkSubtree[V any](node *radixNode[V], keyBuf []byte, fn func(key string, val V) bool) bool {
	if node.hasVal {
		if !fn(string(keyBuf), node.val) {
			return false
		}
	}
	for _, child := range node.children {
		nextBuf := append(keyBuf, child.prefix...)
		if !walkSubtree(child, nextBuf, fn) {
			return false
		}
	}
	return true
}

// WalkRange visits all keys in the half-open interval [startKey, endKey) in strict
// lexicographical order. Empty startKey starts from the smallest key; empty endKey is unbounded.
func (t *radixTree[V]) WalkRange(startKey, endKey string, fn func(key string, val V) bool) {
	if endKey != "" && startKey >= endKey {
		return
	}
	buf := make([]byte, 0, 64)
	walkRangeNode(t.root, buf, startKey, endKey, fn)
}

func walkRangeNode[V any](node *radixNode[V], keyBuf []byte, startKey, endKey string, fn func(key string, val V) bool) bool {
	prefix := string(keyBuf)

	// Subtree pruning: every key in this subtree starts with prefix.
	if endKey != "" && prefix >= endKey {
		return true
	}
	if startKey != "" && len(prefix) > 0 {
		if len(prefix) >= len(startKey) {
			// If prefix < startKey and len(prefix) >= len(startKey), then every extension
			// of prefix is strictly < startKey (Wait: only if prefix[:len(startKey)] < startKey).
			if prefix[:len(startKey)] < startKey {
				return true
			}
		} else {
			if prefix < startKey[:len(prefix)] {
				return true
			}
		}
	}

	if node.hasVal {
		if (startKey == "" || prefix >= startKey) && (endKey == "" || prefix < endKey) {
			if !fn(prefix, node.val) {
				return false
			}
		}
	}

	for _, child := range node.children {
		nextBuf := append(keyBuf, child.prefix...)
		if !walkRangeNode(child, nextBuf, startKey, endKey, fn) {
			return false
		}
	}
	return true
}

// WalkMatchingPrefixes visits every stored key P in the tree such that strings.HasPrefix(key, P).
// Complexity: O(len(key)), independent of the total number of registered prefixes.
func (t *radixTree[V]) WalkMatchingPrefixes(key string, fn func(prefix string, val V) bool) {
	node := t.root
	if node.hasVal {
		if !fn("", node.val) {
			return
		}
	}

	pos := 0
	for pos < len(key) {
		child := node.findChild(key[pos])
		if child == nil {
			return
		}
		if len(key)-pos < len(child.prefix) || key[pos:pos+len(child.prefix)] != child.prefix {
			return
		}
		pos += len(child.prefix)
		node = child
		if node.hasVal {
			if !fn(key[:pos], node.val) {
				return
			}
		}
	}
}

func (n *radixNode[V]) findChildIdx(b byte) int {
	// Binary search over sorted children (by first byte of prefix).
	lo, hi := 0, len(n.children)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if n.children[mid].prefix[0] < b {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo < len(n.children) && n.children[lo].prefix[0] == b {
		return lo
	}
	return -1
}

func (n *radixNode[V]) findChild(b byte) *radixNode[V] {
	idx := n.findChildIdx(b)
	if idx < 0 {
		return nil
	}
	return n.children[idx]
}

func (n *radixNode[V]) insertChild(child *radixNode[V]) {
	b := child.prefix[0]
	lo, hi := 0, len(n.children)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if n.children[mid].prefix[0] < b {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	n.children = append(n.children, nil)
	copy(n.children[lo+1:], n.children[lo:])
	n.children[lo] = child
}
