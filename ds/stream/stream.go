// Package stream implements a Redis-compatible ordered append-only log
// with consumer group support.
package stream

import (
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"
)

// StreamID is a millisecond-time + sequence number.
type StreamID struct {
	Ms       uint64
	Sequence uint64
}

// ZeroID is the special "0-0" ID used for minimum ranges.
var ZeroID = StreamID{}

// ParseStreamID parses "ms-seq" or "ms-*" or "*".
func ParseStreamID(s string) (StreamID, error) {
	if s == "*" {
		return StreamID{Ms: 0, Sequence: 0}, nil
	}
	parts := strings.SplitN(s, "-", 2)
	if len(parts) != 2 {
		return StreamID{}, fmt.Errorf("invalid stream id: %s", s)
	}
	ms, err := strconv.ParseUint(parts[0], 10, 64)
	if err != nil {
		return StreamID{}, fmt.Errorf("invalid stream id: %s", s)
	}
	if parts[1] == "*" {
		return StreamID{Ms: ms, Sequence: 0}, nil
	}
	seq, err := strconv.ParseUint(parts[1], 10, 64)
	if err != nil {
		return StreamID{}, fmt.Errorf("invalid stream id: %s", s)
	}
	return StreamID{Ms: ms, Sequence: seq}, nil
}

func (id StreamID) String() string {
	return fmt.Sprintf("%d-%d", id.Ms, id.Sequence)
}

// Compare returns -1, 0, or 1.
func (id StreamID) Compare(other StreamID) int {
	if id.Ms < other.Ms {
		return -1
	}
	if id.Ms > other.Ms {
		return 1
	}
	if id.Sequence < other.Sequence {
		return -1
	}
	if id.Sequence > other.Sequence {
		return 1
	}
	return 0
}

// Before reports whether id < other.
func (id StreamID) Before(other StreamID) bool { return id.Compare(other) < 0 }

// After reports whether id > other.
func (id StreamID) After(other StreamID) bool { return id.Compare(other) > 0 }

type StreamEntry struct {
	ID     StreamID
	Fields map[string]string
}

// pendingEntry tracks an unacknowledged message in a consumer group PEL.
type PendingEntry struct {
	ID          StreamID
	Consumer    string
	DeliveredAt time.Time
	Deliveries  int64
}

// Consumer represents a consumer within a group.
type Consumer struct {
	Name         string
	SeenTime     time.Time
	PendingCount int
}

// ConsumerGroup tracks state for a group of consumers.
type ConsumerGroup struct {
	LastDeliveredID StreamID
	Consumers       map[string]*Consumer
	PEL             []PendingEntry
}

// StreamInfo holds public stream metadata.
type StreamInfo struct {
	Length          int
	FirstEntry      StreamID
	LastEntry       StreamID
	LastGeneratedID StreamID
	Groups          int
}

// GroupInfo holds consumer group metadata.
type GroupInfo struct {
	Name            string
	Consumers       int
	Pending         int
	LastDeliveredID StreamID
}

// ConsumerInfo holds consumer state.
type ConsumerInfo struct {
	Name         string
	Pending      int
	IdleTimeMs   int64
}

// Stream is a thread-safe ordered append-only log with consumer group support.
type Stream struct {
	mu         sync.RWMutex
	entries    []StreamEntry
	cgroups    map[string]*ConsumerGroup
	lastID     StreamID
	notifyCh   chan struct{} // broadcast on new entries
}

// New creates an empty Stream.
func New() *Stream {
	return &Stream{
		cgroups:  make(map[string]*ConsumerGroup),
		notifyCh: make(chan struct{}, 1),
	}
}

// NotifyCh returns a channel that receives when new entries are added.
func (s *Stream) NotifyCh() <-chan struct{} { return s.notifyCh }

func (s *Stream) notify() {
	select {
	case s.notifyCh <- struct{}{}:
	default:
	}
}

// XAdd appends an entry. If id is ZeroID, auto-generates.
func (s *Stream) XAdd(id StreamID, nomkstream bool, maxlen int64, fields map[string]string) (StreamID, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if id.Ms == 0 && id.Sequence == 0 {
		id = s.nextID()
	} else if id.Sequence == 0 {
		id = s.resolvePartial(id)
	} else {
		if !id.After(s.lastID) {
			return StreamID{}, fmt.Errorf("ERR The ID specified in XADD is equal or smaller than the target stream top item")
		}
	}

	if id.Ms == 0 && id.Sequence == 0 {
		return StreamID{}, fmt.Errorf("ERR The ID specified in XADD must be greater than 0-0")
	}

	e := StreamEntry{ID: id, Fields: make(map[string]string, len(fields))}
	for k, v := range fields {
		e.Fields[k] = v
	}
	s.entries = append(s.entries, e)
	s.lastID = id

	if maxlen > 0 && int64(len(s.entries)) > maxlen {
		s.trim(maxlen)
	}

	s.notify()
	return id, nil
}

func (s *Stream) nextID() StreamID {
	now := uint64(time.Now().UnixMilli())
	if now > s.lastID.Ms {
		return StreamID{Ms: now, Sequence: 0}
	}
	if s.lastID.Ms == 0 {
		return StreamID{Ms: now, Sequence: 0}
	}
	if s.lastID.Sequence < ^uint64(0) {
		return StreamID{Ms: s.lastID.Ms, Sequence: s.lastID.Sequence + 1}
	}
	return StreamID{Ms: s.lastID.Ms + 1, Sequence: 0}
}

func (s *Stream) resolvePartial(id StreamID) StreamID {
	if id.Ms < s.lastID.Ms {
		return StreamID{Ms: s.lastID.Ms, Sequence: s.lastID.Sequence + 1}
	}
	if id.Ms == s.lastID.Ms {
		seq := id.Sequence
		if id.Sequence != 0 {
			seq = id.Sequence
		}
		_ = seq
		return StreamID{Ms: id.Ms, Sequence: s.lastID.Sequence + 1}
	}
	return StreamID{Ms: id.Ms, Sequence: 0}
}

func (s *Stream) trim(maxlen int64) {
	if int64(len(s.entries)) <= maxlen {
		return
	}
	remove := int64(len(s.entries)) - maxlen
	s.entries = s.entries[remove:]
}

// XRead reads entries after the given IDs, up to count.
func (s *Stream) XRead(id StreamID, count int64) []StreamEntry {
	s.mu.RLock()
	defer s.mu.RUnlock()

	idx := s.findAfter(id)
	if idx < 0 {
		return nil
	}
	end := len(s.entries)
	if count > 0 && idx+int(count) < end {
		end = idx + int(count)
	}
	out := make([]StreamEntry, end-idx)
	copy(out, s.entries[idx:end])
	return out
}

// XRange returns entries in [start, end], up to count.
func (s *Stream) XRange(start, end StreamID, count int64) []StreamEntry {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.rangeEntries(start, end, count, false)
}

// XRevRange returns entries in [end, start] reversed, up to count.
func (s *Stream) XRevRange(start, end StreamID, count int64) []StreamEntry {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.rangeEntries(end, start, count, true)
}

func (s *Stream) rangeEntries(start, end StreamID, count int64, reverse bool) []StreamEntry {
	if len(s.entries) == 0 {
		return nil
	}
	si := s.findGE(start)
	ei := s.findLE(end)
	if si < 0 || ei < 0 || si > ei {
		return nil
	}
	n := ei - si + 1
	if count > 0 && int64(n) > count {
		n = int(count)
	}
	out := make([]StreamEntry, n)
	if reverse {
		for i := 0; i < n; i++ {
			out[i] = s.entries[ei-i]
		}
	} else {
		copy(out, s.entries[si:si+n])
	}
	return out
}

// XReadGroup reads entries for a consumer group.
func (s *Stream) XReadGroup(group, consumer string, count int64, noack bool) ([]StreamEntry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	cg, ok := s.cgroups[group]
	if !ok {
		return nil, fmt.Errorf("NOGROUP No such consumer group '%s'", group)
	}
	if _, ok := cg.Consumers[consumer]; !ok {
		cg.Consumers[consumer] = &Consumer{Name: consumer}
	}

	// Deliver entries after LastDeliveredID, or all if it's zero
	var entries []StreamEntry
	if cg.LastDeliveredID == ZeroID {
		entries = make([]StreamEntry, len(s.entries))
		copy(entries, s.entries)
	} else {
		idx := s.findAfter(cg.LastDeliveredID)
		if idx >= 0 {
			n := len(s.entries) - idx
			if count > 0 && int(count) < n {
				n = int(count)
			}
			entries = make([]StreamEntry, n)
			copy(entries, s.entries[idx:idx+n])
		}
	}
	if len(entries) == 0 {
		return nil, nil
	}

	// Update last delivered
	cg.LastDeliveredID = entries[len(entries)-1].ID

	if !noack {
		now := time.Now()
		for _, e := range entries {
			cg.PEL = append(cg.PEL, PendingEntry{
				ID:          e.ID,
				Consumer:    consumer,
				DeliveredAt: now,
				Deliveries:  1,
			})
		}
	}
	cg.Consumers[consumer].PendingCount = s.countPending(cg, consumer)
	cg.Consumers[consumer].SeenTime = time.Now()
	return entries, nil
}

// XGroupCreate creates a consumer group.
func (s *Stream) XGroupCreate(group string, id StreamID) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.cgroups[group]; ok {
		return fmt.Errorf("BUSYGROUP Consumer Group name already exists")
	}
	cg := &ConsumerGroup{
		LastDeliveredID: id,
		Consumers:       make(map[string]*Consumer),
	}
	s.cgroups[group] = cg
	return nil
}

// XGroupDestroy removes a consumer group.
func (s *Stream) XGroupDestroy(group string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.cgroups[group]
	delete(s.cgroups, group)
	return ok
}

// XGroupCreateConsumer adds a consumer to a group.
func (s *Stream) XGroupCreateConsumer(group, consumer string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	cg, ok := s.cgroups[group]
	if !ok {
		return false
	}
	if _, ok := cg.Consumers[consumer]; ok {
		return false
	}
	cg.Consumers[consumer] = &Consumer{Name: consumer, SeenTime: time.Now()}
	return true
}

// XGroupDelConsumer removes a consumer from a group. Returns pending count.
func (s *Stream) XGroupDelConsumer(group, consumer string) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cg, ok := s.cgroups[group]
	if !ok {
		return 0, fmt.Errorf("NOGROUP No such consumer group '%s'", group)
	}
	_, ok = cg.Consumers[consumer]
	if !ok {
		return 0, nil
	}
	pending := 0
	newPEL := make([]PendingEntry, 0, len(cg.PEL))
	for _, pe := range cg.PEL {
		if pe.Consumer == consumer {
			pending++
		} else {
			newPEL = append(newPEL, pe)
		}
	}
	cg.PEL = newPEL
	delete(cg.Consumers, consumer)
	return pending, nil
}

// XGroupSetID updates the last delivered ID of a group.
func (s *Stream) XGroupSetID(group string, id StreamID) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	cg, ok := s.cgroups[group]
	if !ok {
		return fmt.Errorf("NOGROUP No such consumer group '%s'", group)
	}
	cg.LastDeliveredID = id
	return nil
}

// XAck acknowledges entries in a consumer group PEL.
func (s *Stream) XAck(group string, ids ...StreamID) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	cg, ok := s.cgroups[group]
	if !ok {
		return 0
	}
	acked := 0
	newPEL := make([]PendingEntry, 0, len(cg.PEL))
	for _, pe := range cg.PEL {
		found := false
		for _, id := range ids {
			if pe.ID == id {
				found = true
				acked++
				break
			}
		}
		if !found {
			newPEL = append(newPEL, pe)
		}
	}
	cg.PEL = newPEL
	return acked
}

// XClaim transfers ownership of pending entries to a consumer.
func (s *Stream) XClaim(group, consumer string, minIdle time.Duration, ids ...StreamID) ([]StreamEntry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cg, ok := s.cgroups[group]
	if !ok {
		return nil, fmt.Errorf("NOGROUP No such consumer group '%s'", group)
	}
	if _, ok := cg.Consumers[consumer]; !ok {
		cg.Consumers[consumer] = &Consumer{Name: consumer}
	}
	now := time.Now()
	var claimed []StreamEntry
	for _, id := range ids {
		for i, pe := range cg.PEL {
			if pe.ID == id && now.Sub(pe.DeliveredAt) >= minIdle {
				cg.PEL[i].Consumer = consumer
				cg.PEL[i].DeliveredAt = now
				cg.PEL[i].Deliveries++
				if e, ok := s.getEntry(id); ok {
					claimed = append(claimed, e)
				}
				break
			}
		}
	}
	cg.Consumers[consumer].PendingCount = s.countPending(cg, consumer)
	cg.Consumers[consumer].SeenTime = now
	return claimed, nil
}

// XPending returns pending entry info.
func (s *Stream) XPending(group string, start, end StreamID, count int64, consumer string) []PendingEntry {
	s.mu.RLock()
	defer s.mu.RUnlock()
	cg, ok := s.cgroups[group]
	if !ok {
		return nil
	}
	var out []PendingEntry
	for _, pe := range cg.PEL {
		if consumer != "" && pe.Consumer != consumer {
			continue
		}
		if start != ZeroID && pe.ID.Before(start) {
			continue
		}
		if end != ZeroID && pe.ID.After(end) {
			continue
		}
		out = append(out, pe)
		if count > 0 && int64(len(out)) >= count {
			break
		}
	}
	return out
}

// XDel removes entries by ID. Returns count removed.
func (s *Stream) XDel(ids ...StreamID) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	removed := 0
	for _, id := range ids {
		for i, e := range s.entries {
			if e.ID == id {
				s.entries = append(s.entries[:i], s.entries[i+1:]...)
				removed++
				break
			}
		}
	}
	return removed
}

// XLen returns the number of entries.
func (s *Stream) XLen() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.entries)
}

// XTrim trims the stream to maxlen entries.
func (s *Stream) XTrim(maxlen int64) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	old := len(s.entries)
	s.trim(maxlen)
	return old - len(s.entries)
}

// XInfoStream returns stream metadata.
func (s *Stream) XInfoStream() StreamInfo {
	s.mu.RLock()
	defer s.mu.RUnlock()
	info := StreamInfo{
		Length:          len(s.entries),
		LastGeneratedID: s.lastID,
		Groups:          len(s.cgroups),
	}
	if len(s.entries) > 0 {
		info.FirstEntry = s.entries[0].ID
		info.LastEntry = s.entries[len(s.entries)-1].ID
	}
	return info
}

// XInfoGroups returns consumer group metadata.
func (s *Stream) XInfoGroups() []GroupInfo {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]GroupInfo, 0, len(s.cgroups))
	for name, cg := range s.cgroups {
		out = append(out, GroupInfo{
			Name:            name,
			Consumers:       len(cg.Consumers),
			Pending:         len(cg.PEL),
			LastDeliveredID: cg.LastDeliveredID,
		})
	}
	return out
}

// XInfoConsumers returns consumer metadata for a group.
func (s *Stream) XInfoConsumers(group string) []ConsumerInfo {
	s.mu.RLock()
	defer s.mu.RUnlock()
	cg, ok := s.cgroups[group]
	if !ok {
		return nil
	}
	now := time.Now()
	out := make([]ConsumerInfo, 0, len(cg.Consumers))
	for name, c := range cg.Consumers {
		out = append(out, ConsumerInfo{
			Name:       name,
			Pending:    c.PendingCount,
			IdleTimeMs: now.Sub(c.SeenTime).Milliseconds(),
		})
	}
	return out
}

func (s *Stream) findAfter(id StreamID) int {
	for i, e := range s.entries {
		if e.ID.After(id) {
			return i
		}
	}
	return -1
}

func (s *Stream) findGE(id StreamID) int {
	if id == ZeroID {
		return 0
	}
	for i, e := range s.entries {
		if !e.ID.Before(id) {
			return i
		}
	}
	return -1
}

func (s *Stream) findLE(id StreamID) int {
	if id == ZeroID {
		if len(s.entries) > 0 {
			return len(s.entries) - 1
		}
		return -1
	}
	last := -1
	for i, e := range s.entries {
		if e.ID.After(id) {
			return last
		}
		last = i
	}
	return last
}

func (s *Stream) getEntry(id StreamID) (StreamEntry, bool) {
	for _, e := range s.entries {
		if e.ID == id {
			return e, true
		}
	}
	return StreamEntry{}, false
}

func (s *Stream) countPending(cg *ConsumerGroup, consumer string) int {
	n := 0
	for _, pe := range cg.PEL {
		if pe.Consumer == consumer {
			n++
		}
	}
	return n
}
