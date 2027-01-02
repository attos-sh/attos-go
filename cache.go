package attos

import (
	"container/list"
	"fmt"
	"sync"
)

const (
	MaxSubscribeIDsPerFrame  = 256
	DefaultMaxCachedCustomers = 1_000
	ServedByCache            = "cache"
)

type StreamCacheOptions struct {
	MaxCustomers     *int
	MaxMinSeqEntries *int
}

type lruEntry[V any] struct {
	key   string
	value V
}

type lruMap[V any] struct {
	order   *list.List
	entries map[string]*list.Element
}

func newLruMap[V any]() lruMap[V] {
	return lruMap[V]{
		order:   list.New(),
		entries: make(map[string]*list.Element),
	}
}

func (m *lruMap[V]) len() int {
	return len(m.entries)
}

func (m *lruMap[V]) contains(key string) bool {
	_, ok := m.entries[key]
	return ok
}

func (m *lruMap[V]) get(key string) (V, bool) {
	el, ok := m.entries[key]
	if !ok {
		var zero V
		return zero, false
	}
	return el.Value.(*lruEntry[V]).value, true
}

func (m *lruMap[V]) putMRU(key string, val V) {
	if el, ok := m.entries[key]; ok {
		el.Value.(*lruEntry[V]).value = val
		m.order.MoveToBack(el)
		return
	}
	el := m.order.PushBack(&lruEntry[V]{key: key, value: val})
	m.entries[key] = el
}

func (m *lruMap[V]) setInPlace(key string, val V) {
	if el, ok := m.entries[key]; ok {
		el.Value.(*lruEntry[V]).value = val
	}
}

func (m *lruMap[V]) delete(key string) bool {
	el, ok := m.entries[key]
	if !ok {
		return false
	}
	m.order.Remove(el)
	delete(m.entries, key)
	return true
}

func (m *lruMap[V]) popOldest() (string, bool) {
	front := m.order.Front()
	if front == nil {
		return "", false
	}
	ent := front.Value.(*lruEntry[V])
	m.order.Remove(front)
	delete(m.entries, ent.key)
	return ent.key, true
}

func (m *lruMap[V]) keys() []string {
	out := make([]string, 0, len(m.entries))
	for el := m.order.Front(); el != nil; el = el.Next() {
		out = append(out, el.Value.(*lruEntry[V]).key)
	}
	return out
}

func (m *lruMap[V]) clearValues(zeroVal V) {
	for el := m.order.Front(); el != nil; el = el.Next() {
		el.Value.(*lruEntry[V]).value = zeroVal
	}
}

func (m *lruMap[V]) clear() {
	m.order.Init()
	clear(m.entries)
}

func int64PtrEqual(a, b *int64) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

func copyInt64Ptr(p *int64) *int64 {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

// CustomerStreamCache holds an LRU customer snapshot cache updated by WebSocket stream frames.
type CustomerStreamCache struct {
	MaxCustomers     int
	MaxMinSeqEntries int

	mu           sync.Mutex
	connected    bool
	hasCursor    bool
	recordingID  *int64
	lastEventSeq uint64
	watched      lruMap[*StreamCustomerSnapshot]
	minSeq       lruMap[uint64]
}

func NewCustomerStreamCache(opts *StreamCacheOptions) *CustomerStreamCache {
	maxCustomers := DefaultMaxCachedCustomers
	if opts != nil && opts.MaxCustomers != nil {
		maxCustomers = max(0, *opts.MaxCustomers)
	}
	maxMinSeq := max(maxCustomers*4, 1_024)
	if opts != nil && opts.MaxMinSeqEntries != nil {
		maxMinSeq = max(1, *opts.MaxMinSeqEntries)
	}
	return &CustomerStreamCache{
		MaxCustomers:     maxCustomers,
		MaxMinSeqEntries: maxMinSeq,
		watched:          newLruMap[*StreamCustomerSnapshot](),
		minSeq:           newLruMap[uint64](),
	}
}

func (c *CustomerStreamCache) IsConnected() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.connected
}

func (c *CustomerStreamCache) WatchedIDs() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.watched.keys()
}

func (c *CustomerStreamCache) Watch(customerIDs []string) (added []string, evicted []string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.MaxCustomers == 0 {
		return nil, nil
	}
	addedOrder := make([]string, 0)
	addedSet := make(map[string]struct{})
	for _, cid := range customerIDs {
		if existing, ok := c.watched.get(cid); ok {
			c.watched.putMRU(cid, existing)
		} else {
			c.watched.putMRU(cid, nil)
			addedOrder = append(addedOrder, cid)
			addedSet[cid] = struct{}{}
		}
	}
	for c.watched.len() > c.MaxCustomers {
		oldest, ok := c.watched.popOldest()
		if !ok {
			break
		}
		if _, wasAdded := addedSet[oldest]; wasAdded {
			delete(addedSet, oldest)
		} else {
			evicted = append(evicted, oldest)
		}
	}
	for _, cid := range addedOrder {
		if _, kept := addedSet[cid]; kept {
			added = append(added, cid)
		}
	}
	return added, evicted
}

func (c *CustomerStreamCache) Unwatch(customerIDs []string) []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	var removed []string
	for _, cid := range customerIDs {
		if c.watched.delete(cid) {
			removed = append(removed, cid)
		}
	}
	return removed
}

func (c *CustomerStreamCache) SubscribeChunks(ids []string) [][]string {
	list := ids
	if list == nil {
		list = c.WatchedIDs()
	}
	var out [][]string
	for i := 0; i < len(list); i += MaxSubscribeIDsPerFrame {
		end := min(i+MaxSubscribeIDsPerFrame, len(list))
		out = append(out, list[i:end])
	}
	return out
}

func (c *CustomerStreamCache) NoteMutationSeq(customerID string, eventSeq uint64) {
	if eventSeq == 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	prev, _ := c.minSeq.get(customerID)
	c.minSeq.putMRU(customerID, max(prev, eventSeq))
	for c.minSeq.len() > c.MaxMinSeqEntries {
		if _, ok := c.minSeq.popOldest(); !ok {
			break
		}
	}
}

func (c *CustomerStreamCache) RequiredMinSeq(customerID string, explicitMinSeq *uint64) uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.requiredMinSeqLocked(customerID, explicitMinSeq)
}

func (c *CustomerStreamCache) requiredMinSeqLocked(customerID string, explicitMinSeq *uint64) uint64 {
	tracked, _ := c.minSeq.get(customerID)
	var explicit uint64
	if explicitMinSeq != nil {
		explicit = *explicitMinSeq
	}
	return max(tracked, explicit)
}

func (c *CustomerStreamCache) GetCachedCustomer(customerID string, nowMs int64, explicitMinSeq *uint64) *StreamCustomerSnapshot {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.getCachedCustomerLocked(customerID, nowMs, explicitMinSeq)
}

func (c *CustomerStreamCache) getCachedCustomerLocked(customerID string, nowMs int64, explicitMinSeq *uint64) *StreamCustomerSnapshot {
	if !c.connected {
		return nil
	}
	snap, ok := c.watched.get(customerID)
	if !ok || snap == nil {
		return nil
	}
	if snap.ValidUntilMs != nil && nowMs >= *snap.ValidUntilMs {
		return nil
	}
	if snap.EventSeq < c.requiredMinSeqLocked(customerID, explicitMinSeq) {
		return nil
	}
	c.watched.putMRU(customerID, snap)
	return snap
}

func (c *CustomerStreamCache) EvaluateLocalCheck(
	req BalancesCheckReq,
	opts *RequestOptions,
	nowMs int64,
) *BalancesCheckResponse {
	if req.SendEvent != nil && *req.SendEvent {
		return nil
	}
	if req.Consistency != nil && *req.Consistency == "strong" {
		return nil
	}
	if opts != nil && opts.IdempotencyKey != nil {
		return nil
	}
	if req.OverageBehavior != nil && *req.OverageBehavior != "cap_or_reject" {
		return nil
	}
	if len(req.Properties) > 0 {
		return nil
	}
	if req.EntityID != nil && *req.EntityID == "" {
		return nil
	}

	requiredQ, ok := ParseQuanta(req.Required)
	if !ok || requiredQ.Sign() < 0 {
		return nil
	}

	c.mu.Lock()
	snap := c.getCachedCustomerLocked(req.CustomerID, nowMs, req.MinSeq)
	c.mu.Unlock()
	if snap == nil {
		return nil
	}

	var matches []StreamBalance
	for _, b := range snap.Balances {
		if b.FeatureID == nil || *b.FeatureID != req.FeatureID {
			continue
		}
		if req.EntityID != nil {
			if b.EntityID != nil && *b.EntityID == *req.EntityID {
				matches = append(matches, b)
			}
		} else if b.EntityIdx == 0 {
			matches = append(matches, b)
		}
	}

	if len(matches) != 1 {
		return nil
	}
	bal := matches[0]
	if !bal.LocalCheckEligible {
		return nil
	}
	remainingQ, ok := ParseQuanta(bal.Remaining)
	if !ok {
		return nil
	}

	served := ServedBy(ServedByCache)
	return &BalancesCheckResponse{
		Allowed:         remainingQ.Cmp(requiredQ) >= 0,
		Unlimited:       false,
		Granted:         bal.Granted,
		Usage:           bal.Usage,
		Remaining:       bal.Remaining,
		CreditSystemIdx: 0,
		Replayed:        false,
		EventSeq:        snap.EventSeq,
		ServedBy:        &served,
	}
}

func (c *CustomerStreamCache) ApplyServerFrame(frame StreamServerFrame) {
	c.mu.Lock()
	defer c.mu.Unlock()
	switch frame.Type {
	case "hello":
		h := frame.Hello
		if h == nil {
			return
		}
		recordingChanged := c.hasCursor && !int64PtrEqual(h.RecordingID, c.recordingID)
		seqRegressed := c.hasCursor && h.EventSeq < c.lastEventSeq
		if recordingChanged || seqRegressed {
			c.watched.clearValues(nil)
			c.minSeq.clear()
		}
		c.connected = true
		c.hasCursor = true
		c.recordingID = copyInt64Ptr(h.RecordingID)
		c.lastEventSeq = h.EventSeq

	case "snapshot":
		if frame.Snapshot == nil {
			return
		}
		cust := frame.Snapshot.Customer
		if c.hasCursor && !int64PtrEqual(cust.RecordingID, c.recordingID) {
			return
		}
		if !c.hasCursor {
			c.hasCursor = true
			c.recordingID = copyInt64Ptr(cust.RecordingID)
		}
		c.lastEventSeq = max(c.lastEventSeq, cust.EventSeq)
		existing, watched := c.watched.get(cust.ID)
		if !watched {
			return
		}
		if existing != nil && existing.EventSeq > cust.EventSeq {
			return
		}
		snapCopy := cust
		c.watched.putMRU(cust.ID, &snapCopy)

	case "invalidate":
		inv := frame.Invalidate
		if inv == nil {
			return
		}
		c.lastEventSeq = max(c.lastEventSeq, inv.EventSeq)
		if c.watched.contains(inv.CustomerID) {
			c.watched.setInPlace(inv.CustomerID, nil)
		}

	case "catalog_changed":
		cc := frame.CatalogChanged
		if cc == nil {
			return
		}
		c.lastEventSeq = max(c.lastEventSeq, cc.EventSeq)
		c.watched.clearValues(nil)

	case "resync_required":
		rs := frame.ResyncRequired
		if rs == nil {
			return
		}
		c.watched.clearValues(nil)
		recordingChanged := c.hasCursor && !int64PtrEqual(rs.RecordingID, c.recordingID)
		seqRegressed := c.hasCursor && rs.EventSeq < c.lastEventSeq
		if recordingChanged || (rs.Reason == "replica_reset" && seqRegressed) {
			c.minSeq.clear()
		}
		if rs.Reason == "replica_unavailable" {
			c.connected = false
			c.hasCursor = false
		} else {
			if rs.Reason != "lagged" {
				c.connected = true
			}
			c.hasCursor = c.connected
		}
		c.recordingID = copyInt64Ptr(rs.RecordingID)
		c.lastEventSeq = rs.EventSeq
	}
}

func (c *CustomerStreamCache) MarkDisconnected() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.connected = false
	c.watched.clearValues(nil)
}

func (c *CustomerStreamCache) ReconnectQuery() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.hasCursor {
		return ""
	}
	if c.recordingID != nil {
		return fmt.Sprintf("recording_id=%d&last_event_seq=%d", *c.recordingID, c.lastEventSeq)
	}
	return fmt.Sprintf("last_event_seq=%d", c.lastEventSeq)
}
