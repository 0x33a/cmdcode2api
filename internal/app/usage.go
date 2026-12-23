package app

import (
	"encoding/json"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// usageNow is a var so tests can inject deterministic timestamps.
var usageNow = time.Now

const maxAccountCycleHistory = 60

// usageRecorder is what the stream handlers consume so they can record usage
// globally, per upstream account, per client key, or both.
type usageRecorder interface {
	Record(prompt, completion, cacheRead, cacheWrite int)
}

type UsageTracker struct {
	TotalRequests    atomic.Int64 `json:"total_requests"`
	PromptTokens     atomic.Int64 `json:"prompt_tokens"`
	CompletionTokens atomic.Int64 `json:"completion_tokens"`
	CacheReadTokens  atomic.Int64 `json:"cache_read_tokens"`
	CacheWriteTokens atomic.Int64 `json:"cache_write_tokens"`
	saveMu           sync.Mutex

	// Both counter maps are guarded by accMu. Account and client-key
	// counters are independent dimensions: an account aggregates across all
	// client keys and vice versa.
	accMu         sync.Mutex
	accounts      map[string]*UsageCounters
	clientKeys    map[string]*UsageCounters
	accountCycles map[string]*accountCycleState
	// quotas caches the latest fetched quota snapshot per account ID; the
	// entries are replaced wholesale and never mutated in place.
	quotas map[string]*QuotaSnapshot
}

// BillingCycleSnapshot captures local usage (and archived upstream summary,
// when available) for one account billing period.
type BillingCycleSnapshot struct {
	PeriodStart     *time.Time `json:"period_start,omitempty"`
	PeriodEnd       *time.Time `json:"period_end,omitempty"`
	FirstRecordedAt *time.Time `json:"first_recorded_at,omitempty"`
	LastRecordedAt  *time.Time `json:"last_recorded_at,omitempty"`
	UsageSnapshotEntry
	Upstream *QuotaUsage `json:"upstream,omitempty"`
}

func (b BillingCycleSnapshot) hasAnyData() bool {
	return b.UsageSnapshotEntry.hasData() || quotaUsageHasData(b.Upstream)
}

func (b BillingCycleSnapshot) clone() BillingCycleSnapshot {
	return BillingCycleSnapshot{
		PeriodStart:        cloneTimePtr(b.PeriodStart),
		PeriodEnd:          cloneTimePtr(b.PeriodEnd),
		FirstRecordedAt:    cloneTimePtr(b.FirstRecordedAt),
		LastRecordedAt:     cloneTimePtr(b.LastRecordedAt),
		UsageSnapshotEntry: b.UsageSnapshotEntry,
		Upstream:           cloneQuotaUsage(b.Upstream),
	}
}

// AccountCyclesSnapshot holds an account's current billing-cycle bucket and
// archived past cycles (newest first).
type AccountCyclesSnapshot struct {
	Current *BillingCycleSnapshot  `json:"current,omitempty"`
	History []BillingCycleSnapshot `json:"history,omitempty"`
}

type accountCycleBucket struct {
	periodStart     *time.Time
	periodEnd       *time.Time
	firstRecordedAt *time.Time
	lastRecordedAt  *time.Time
	counters        UsageCounters
}

func (b *accountCycleBucket) isAnchored() bool {
	return b.periodStart != nil || b.periodEnd != nil
}

func (b *accountCycleBucket) snapshot() BillingCycleSnapshot {
	return BillingCycleSnapshot{
		PeriodStart:        cloneTimePtr(b.periodStart),
		PeriodEnd:          cloneTimePtr(b.periodEnd),
		FirstRecordedAt:    cloneTimePtr(b.firstRecordedAt),
		LastRecordedAt:     cloneTimePtr(b.lastRecordedAt),
		UsageSnapshotEntry: b.counters.snapshot(),
	}
}

type accountCycleState struct {
	current *accountCycleBucket
	history []BillingCycleSnapshot
}

func (s *accountCycleState) snapshot() *AccountCyclesSnapshot {
	if s == nil {
		return nil
	}
	var out AccountCyclesSnapshot
	if s.current != nil {
		cur := s.current.snapshot()
		out.Current = &cur
	}
	if len(s.history) > 0 {
		out.History = make([]BillingCycleSnapshot, len(s.history))
		for i, h := range s.history {
			out.History[i] = h.clone()
		}
	}
	if out.Current == nil && len(out.History) == 0 {
		return nil
	}
	return &out
}

func normalizePeriodTime(t *time.Time) *time.Time {
	if t == nil || t.IsZero() {
		return nil
	}
	v := t.UTC().Truncate(time.Second)
	return &v
}

func cloneTimePtr(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	v := *t
	return &v
}

func cloneQuotaUsage(u *QuotaUsage) *QuotaUsage {
	if u == nil {
		return nil
	}
	cp := *u
	if u.AverageCost != nil {
		avg := *u.AverageCost
		cp.AverageCost = &avg
	}
	return &cp
}

func quotaBillingPeriod(snap *QuotaSnapshot) (start, end *time.Time) {
	if snap == nil || snap.Plan == nil {
		return nil, nil
	}
	return normalizePeriodTime(snap.Plan.CurrentPeriodStart), normalizePeriodTime(snap.Plan.CurrentPeriodEnd)
}

func sameBillingPeriod(s1, e1, s2, e2 *time.Time) bool {
	if s1 != nil && s2 != nil {
		return s1.Equal(*s2)
	}
	if e1 != nil && e2 != nil {
		return e1.Equal(*e2)
	}
	return false
}

func quotaUsageHasData(u *QuotaUsage) bool {
	return u != nil && (u.TotalCount > 0 || u.TotalTokensIn > 0 || u.TotalTokensOut > 0 || u.TotalCredits > 0 || u.TotalCost > 0)
}

func cycleSortTime(c BillingCycleSnapshot) time.Time {
	for _, t := range []*time.Time{c.PeriodStart, c.PeriodEnd, c.LastRecordedAt, c.FirstRecordedAt} {
		if t != nil {
			return *t
		}
	}
	return time.Time{}
}

func addUsageEntry(dst *UsageSnapshotEntry, src UsageSnapshotEntry) {
	dst.Requests += src.Requests
	dst.PromptTokens += src.PromptTokens
	dst.CompletionTokens += src.CompletionTokens
	dst.CacheReadTokens += src.CacheReadTokens
	dst.CacheWriteTokens += src.CacheWriteTokens
}

func mergeCycleSnapshot(dst *BillingCycleSnapshot, src BillingCycleSnapshot) {
	addUsageEntry(&dst.UsageSnapshotEntry, src.UsageSnapshotEntry)
	if dst.PeriodStart == nil && src.PeriodStart != nil {
		dst.PeriodStart = cloneTimePtr(src.PeriodStart)
	}
	if dst.PeriodEnd == nil && src.PeriodEnd != nil {
		dst.PeriodEnd = cloneTimePtr(src.PeriodEnd)
	}
	if src.FirstRecordedAt != nil && (dst.FirstRecordedAt == nil || src.FirstRecordedAt.Before(*dst.FirstRecordedAt)) {
		dst.FirstRecordedAt = cloneTimePtr(src.FirstRecordedAt)
	}
	if src.LastRecordedAt != nil && (dst.LastRecordedAt == nil || src.LastRecordedAt.After(*dst.LastRecordedAt)) {
		dst.LastRecordedAt = cloneTimePtr(src.LastRecordedAt)
	}
	if dst.Upstream == nil && src.Upstream != nil {
		dst.Upstream = cloneQuotaUsage(src.Upstream)
	}
}

func appendCycleHistory(history *[]BillingCycleSnapshot, entry BillingCycleSnapshot) {
	if !entry.hasAnyData() {
		return
	}
	cloned := entry.clone()
	h := *history
	if cloned.PeriodStart != nil || cloned.PeriodEnd != nil {
		for i := range h {
			if sameBillingPeriod(h[i].PeriodStart, h[i].PeriodEnd, cloned.PeriodStart, cloned.PeriodEnd) {
				merged := h[i].clone()
				mergeCycleSnapshot(&merged, cloned)
				// Move merged entry to the front (newest first).
				copy(h[1:i+1], h[0:i])
				h[0] = merged
				if len(h) > maxAccountCycleHistory {
					h = h[:maxAccountCycleHistory]
				}
				*history = h
				return
			}
		}
	}
	h = append([]BillingCycleSnapshot{cloned}, h...)
	if len(h) > maxAccountCycleHistory {
		h = h[:maxAccountCycleHistory]
	}
	*history = h
}

func mergeCycleHistorySlice(history *[]BillingCycleSnapshot, items []BillingCycleSnapshot) {
	for _, item := range items {
		if !item.hasAnyData() {
			continue
		}
		cloned := item.clone()
		merged := false
		if cloned.PeriodStart != nil || cloned.PeriodEnd != nil {
			for i := range *history {
				if sameBillingPeriod((*history)[i].PeriodStart, (*history)[i].PeriodEnd, cloned.PeriodStart, cloned.PeriodEnd) {
					mergeCycleSnapshot(&(*history)[i], cloned)
					merged = true
					break
				}
			}
		}
		if !merged {
			*history = append(*history, cloned)
		}
	}
	sort.SliceStable(*history, func(i, j int) bool {
		return cycleSortTime((*history)[i]).After(cycleSortTime((*history)[j]))
	})
	if len(*history) > maxAccountCycleHistory {
		*history = (*history)[:maxAccountCycleHistory]
	}
}

type UsageCounters struct {
	Requests         atomic.Int64
	PromptTokens     atomic.Int64
	CompletionTokens atomic.Int64
	CacheReadTokens  atomic.Int64
	CacheWriteTokens atomic.Int64
}

func (c *UsageCounters) add(prompt, completion, cacheRead, cacheWrite int) {
	c.Requests.Add(1)
	c.PromptTokens.Add(int64(prompt))
	c.CompletionTokens.Add(int64(completion))
	if cacheRead > 0 {
		c.CacheReadTokens.Add(int64(cacheRead))
	}
	if cacheWrite > 0 {
		c.CacheWriteTokens.Add(int64(cacheWrite))
	}
}

func (c *UsageCounters) restore(entry UsageSnapshotEntry) {
	c.Requests.Store(entry.Requests)
	c.PromptTokens.Store(entry.PromptTokens)
	c.CompletionTokens.Store(entry.CompletionTokens)
	c.CacheReadTokens.Store(entry.CacheReadTokens)
	c.CacheWriteTokens.Store(entry.CacheWriteTokens)
}

func (c *UsageCounters) snapshot() UsageSnapshotEntry {
	return UsageSnapshotEntry{
		Requests:         c.Requests.Load(),
		PromptTokens:     c.PromptTokens.Load(),
		CompletionTokens: c.CompletionTokens.Load(),
		CacheReadTokens:  c.CacheReadTokens.Load(),
		CacheWriteTokens: c.CacheWriteTokens.Load(),
	}
}

func (u *UsageTracker) Record(prompt, completion, cacheRead, cacheWrite int) {
	u.TotalRequests.Add(1)
	u.PromptTokens.Add(int64(prompt))
	u.CompletionTokens.Add(int64(completion))
	if cacheRead > 0 {
		u.CacheReadTokens.Add(int64(cacheRead))
	}
	if cacheWrite > 0 {
		u.CacheWriteTokens.Add(int64(cacheWrite))
	}
}

// ForAccount returns a recorder that mirrors usage into the per-account
// counters. A nil account records globally only.
func (u *UsageTracker) ForAccount(a *Account) usageRecorder {
	if a == nil {
		return u
	}
	return u.Recorder(a.ID, "")
}

// RecorderFor is a nil-safe Recorder wrapper taking the served account.
func (u *UsageTracker) RecorderFor(a *Account, clientKeyID string) usageRecorder {
	if a == nil {
		return u.Recorder("", clientKeyID)
	}
	return u.Recorder(a.ID, clientKeyID)
}

// Recorder returns a recorder that mirrors usage into the per-account and
// per-client-key counters for every non-empty ID.
func (u *UsageTracker) Recorder(accountID, clientKeyID string) usageRecorder {
	if accountID == "" && clientKeyID == "" {
		return u
	}
	return &mirrorUsageRecorder{tracker: u, accountID: accountID, clientKeyID: clientKeyID}
}

type mirrorUsageRecorder struct {
	tracker     *UsageTracker
	accountID   string
	clientKeyID string
}

func (r *mirrorUsageRecorder) Record(prompt, completion, cacheRead, cacheWrite int) {
	r.tracker.Record(prompt, completion, cacheRead, cacheWrite)
	if c := r.tracker.accountCounter(r.accountID); c != nil {
		c.add(prompt, completion, cacheRead, cacheWrite)
	}
	if r.accountID != "" {
		r.tracker.recordAccountCycle(r.accountID, prompt, completion, cacheRead, cacheWrite)
	}
	if c := r.tracker.clientKeyCounter(r.clientKeyID); c != nil {
		c.add(prompt, completion, cacheRead, cacheWrite)
	}
}

func (u *UsageTracker) recordAccountCycle(id string, prompt, completion, cacheRead, cacheWrite int) {
	now := usageNow().UTC()
	u.accMu.Lock()
	defer u.accMu.Unlock()
	u.ensureMapsLocked()
	st := u.accountCycles[id]
	if st == nil {
		st = &accountCycleState{}
		u.accountCycles[id] = st
	}
	if st.current == nil {
		start, end := quotaBillingPeriod(u.quotas[id])
		st.current = &accountCycleBucket{
			periodStart: start,
			periodEnd:   end,
		}
	}
	if st.current.firstRecordedAt == nil {
		st.current.firstRecordedAt = cloneTimePtr(&now)
	}
	st.current.lastRecordedAt = cloneTimePtr(&now)
	st.current.counters.add(prompt, completion, cacheRead, cacheWrite)
}

func (u *UsageTracker) syncAccountCycleLocked(id string, prev, next *QuotaSnapshot) {
	newStart, newEnd := quotaBillingPeriod(next)
	if newStart == nil && newEnd == nil {
		return
	}
	st := u.accountCycles[id]
	if st == nil {
		st = &accountCycleState{}
		u.accountCycles[id] = st
	}
	if st.current == nil {
		st.current = &accountCycleBucket{
			periodStart: newStart,
			periodEnd:   newEnd,
		}
		return
	}

	if !st.current.isAnchored() {
		hasData := st.current.counters.snapshot().hasData()
		if !hasData || newStart == nil || st.current.firstRecordedAt == nil || !st.current.firstRecordedAt.Before(*newStart) {
			st.current.periodStart = newStart
			st.current.periodEnd = newEnd
			return
		}
		appendCycleHistory(&st.history, st.current.snapshot())
		st.current = &accountCycleBucket{
			periodStart: newStart,
			periodEnd:   newEnd,
		}
		return
	}

	if sameBillingPeriod(st.current.periodStart, st.current.periodEnd, newStart, newEnd) {
		if newStart != nil {
			st.current.periodStart = newStart
		}
		if newEnd != nil {
			st.current.periodEnd = newEnd
		}
		return
	}

	// Prevent out-of-order refreshes for the same credential from rolling back
	// to an older billing period. On API-key replacement DropQuota ran first so
	// prev is nil and switching to a different credential's earlier period is allowed.
	if prev != nil {
		if st.current.periodStart != nil && newStart != nil && newStart.Before(*st.current.periodStart) {
			return
		}
		if st.current.periodStart == nil && newStart == nil && st.current.periodEnd != nil && newEnd != nil && newEnd.Before(*st.current.periodEnd) {
			return
		}
	}

	archived := st.current.snapshot()
	if prev != nil && prev.Usage != nil {
		prevStart, prevEnd := quotaBillingPeriod(prev)
		if sameBillingPeriod(prevStart, prevEnd, st.current.periodStart, st.current.periodEnd) {
			archived.Upstream = cloneQuotaUsage(prev.Usage)
		}
	}
	appendCycleHistory(&st.history, archived)
	st.current = &accountCycleBucket{
		periodStart: newStart,
		periodEnd:   newEnd,
	}
}

// counter returns the counter for a non-empty id, creating it on first use.
func (u *UsageTracker) counter(m *map[string]*UsageCounters, id string) *UsageCounters {
	if id == "" {
		return nil
	}
	u.accMu.Lock()
	defer u.accMu.Unlock()
	u.ensureMapsLocked()
	target := *m
	if target == nil {
		target = make(map[string]*UsageCounters)
		*m = target
	}
	c, ok := target[id]
	if !ok {
		c = &UsageCounters{}
		target[id] = c
	}
	return c
}

func (u *UsageTracker) accountCounter(id string) *UsageCounters {
	return u.counter(&u.accounts, id)
}

func (u *UsageTracker) clientKeyCounter(id string) *UsageCounters {
	return u.counter(&u.clientKeys, id)
}

func (u *UsageTracker) ensureMapsLocked() {
	if u.accounts == nil {
		u.accounts = make(map[string]*UsageCounters)
	}
	if u.clientKeys == nil {
		u.clientKeys = make(map[string]*UsageCounters)
	}
	if u.accountCycles == nil {
		u.accountCycles = make(map[string]*accountCycleState)
	}
	if u.quotas == nil {
		u.quotas = make(map[string]*QuotaSnapshot)
	}
}

// countersFor returns the counters for id from the map selected by m. m is a
// pointer so the field is dereferenced only under accMu: reading u.accounts /
// u.clientKeys at the call site would race with ensureMapsLocked, which can
// initialize them from a background goroutine.
func (u *UsageTracker) countersFor(m *map[string]*UsageCounters, id string) UsageSnapshotEntry {
	u.accMu.Lock()
	c := (*m)[id]
	u.accMu.Unlock()
	if c == nil {
		return UsageSnapshotEntry{}
	}
	return c.snapshot()
}

// AccountUsage returns a snapshot of one account's durable counters.
func (u *UsageTracker) AccountUsage(id string) UsageSnapshotEntry {
	return u.countersFor(&u.accounts, id)
}

// ClientKeyUsage returns a snapshot of one client key's durable counters.
func (u *UsageTracker) ClientKeyUsage(id string) UsageSnapshotEntry {
	return u.countersFor(&u.clientKeys, id)
}

// AccountCycles returns a deep copy of an account's billing-cycle usage
// snapshot, or nil if no cycle state exists yet.
func (u *UsageTracker) AccountCycles(id string) *AccountCyclesSnapshot {
	u.accMu.Lock()
	defer u.accMu.Unlock()
	return u.accountCycles[id].snapshot()
}

// DropAccount forgets a removed account's counters, cycle history, and quota
// snapshot so they stop persisting.
func (u *UsageTracker) DropAccount(id string) {
	u.accMu.Lock()
	defer u.accMu.Unlock()
	delete(u.accounts, id)
	delete(u.accountCycles, id)
	delete(u.quotas, id)
}

// Quota returns the cached quota snapshot for an account, or nil. Stored
// snapshots are immutable; callers must not mutate the returned value.
func (u *UsageTracker) Quota(id string) *QuotaSnapshot {
	u.accMu.Lock()
	defer u.accMu.Unlock()
	return u.quotas[id]
}

// SetQuota stores an account's latest quota snapshot and synchronizes its
// billing-cycle bucket against the snapshot's plan period.
func (u *UsageTracker) SetQuota(id string, snap *QuotaSnapshot) {
	if id == "" || snap == nil {
		return
	}
	u.accMu.Lock()
	defer u.accMu.Unlock()
	u.ensureMapsLocked()
	prev := u.quotas[id]
	u.quotas[id] = snap
	u.syncAccountCycleLocked(id, prev, snap)
}

// DropQuota forgets an account's quota snapshot, used when its key changes
// because the snapshot belongs to the old credential.
func (u *UsageTracker) DropQuota(id string) {
	u.accMu.Lock()
	defer u.accMu.Unlock()
	delete(u.quotas, id)
}

// quotaSnapshot copies the quota map for persistence.
func (u *UsageTracker) quotaSnapshot() map[string]*QuotaSnapshot {
	u.accMu.Lock()
	defer u.accMu.Unlock()
	if len(u.quotas) == 0 {
		return nil
	}
	out := make(map[string]*QuotaSnapshot, len(u.quotas))
	for id, q := range u.quotas {
		out[id] = q
	}
	return out
}

func (u *UsageTracker) accountCyclesSnapshot() map[string]*AccountCyclesSnapshot {
	u.accMu.Lock()
	defer u.accMu.Unlock()
	if len(u.accountCycles) == 0 {
		return nil
	}
	out := make(map[string]*AccountCyclesSnapshot, len(u.accountCycles))
	for id, st := range u.accountCycles {
		if snap := st.snapshot(); snap != nil {
			out[id] = snap
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// MoveAccount migrates counters and billing-cycle history when an account's key
// (and therefore ID) changes. Counters are merged if the target already has any.
// Quotas are intentionally not migrated because they belong to the old credential.
func (u *UsageTracker) MoveAccount(oldID, newID string) {
	if oldID == "" || newID == "" || oldID == newID {
		return
	}
	u.accMu.Lock()
	defer u.accMu.Unlock()
	u.ensureMapsLocked()
	if old := u.accounts[oldID]; old != nil {
		delete(u.accounts, oldID)
		target := u.accounts[newID]
		if target == nil {
			u.accounts[newID] = old
		} else {
			target.Requests.Add(old.Requests.Load())
			target.PromptTokens.Add(old.PromptTokens.Load())
			target.CompletionTokens.Add(old.CompletionTokens.Load())
			target.CacheReadTokens.Add(old.CacheReadTokens.Load())
			target.CacheWriteTokens.Add(old.CacheWriteTokens.Load())
		}
	}
	if oldCycle := u.accountCycles[oldID]; oldCycle != nil {
		delete(u.accountCycles, oldID)
		targetCycle := u.accountCycles[newID]
		if targetCycle == nil {
			u.accountCycles[newID] = oldCycle
		} else {
			var toArchive []BillingCycleSnapshot
			toArchive = append(toArchive, oldCycle.history...)
			if oldCycle.current != nil {
				oldCur := oldCycle.current.snapshot()
				if targetCycle.current == nil {
					targetCycle.current = oldCycle.current
				} else if targetCycle.current.isAnchored() && oldCycle.current.isAnchored() &&
					sameBillingPeriod(targetCycle.current.periodStart, targetCycle.current.periodEnd, oldCycle.current.periodStart, oldCycle.current.periodEnd) {
					targetCur := targetCycle.current.snapshot()
					mergeCycleSnapshot(&targetCur, oldCur)
					targetCycle.current.periodStart = targetCur.PeriodStart
					targetCycle.current.periodEnd = targetCur.PeriodEnd
					targetCycle.current.firstRecordedAt = targetCur.FirstRecordedAt
					targetCycle.current.lastRecordedAt = targetCur.LastRecordedAt
					targetCycle.current.counters.restore(targetCur.UsageSnapshotEntry)
				} else if !targetCycle.current.isAnchored() && !oldCycle.current.isAnchored() {
					targetCur := targetCycle.current.snapshot()
					mergeCycleSnapshot(&targetCur, oldCur)
					targetCycle.current.firstRecordedAt = targetCur.FirstRecordedAt
					targetCycle.current.lastRecordedAt = targetCur.LastRecordedAt
					targetCycle.current.counters.restore(targetCur.UsageSnapshotEntry)
				} else if oldCur.hasAnyData() {
					toArchive = append(toArchive, oldCur)
				}
			}
			if len(toArchive) > 0 {
				mergeCycleHistorySlice(&targetCycle.history, toArchive)
			}
		}
	}
}

// DropClientKey forgets a removed client key's counters.
func (u *UsageTracker) DropClientKey(id string) {
	u.accMu.Lock()
	defer u.accMu.Unlock()
	delete(u.clientKeys, id)
}

func (u *UsageTracker) Snapshot() UsageSnapshot {
	snap := UsageSnapshot{
		TotalRequests:    u.TotalRequests.Load(),
		PromptTokens:     u.PromptTokens.Load(),
		CompletionTokens: u.CompletionTokens.Load(),
		CacheReadTokens:  u.CacheReadTokens.Load(),
		CacheWriteTokens: u.CacheWriteTokens.Load(),
	}
	u.accMu.Lock()
	defer u.accMu.Unlock()
	if len(u.accounts) > 0 {
		snap.Accounts = make(map[string]UsageSnapshotEntry, len(u.accounts))
		for id, c := range u.accounts {
			snap.Accounts[id] = c.snapshot()
		}
	}
	if len(u.clientKeys) > 0 {
		snap.ClientKeys = make(map[string]UsageSnapshotEntry, len(u.clientKeys))
		for id, c := range u.clientKeys {
			snap.ClientKeys[id] = c.snapshot()
		}
	}
	return snap
}

type UsageSnapshot struct {
	TotalRequests    int64 `json:"total_requests"`
	PromptTokens     int64 `json:"prompt_tokens"`
	CompletionTokens int64 `json:"completion_tokens"`
	CacheReadTokens  int64 `json:"cache_read_tokens"`
	CacheWriteTokens int64 `json:"cache_write_tokens"`

	Accounts   map[string]UsageSnapshotEntry `json:"accounts,omitempty"`
	ClientKeys map[string]UsageSnapshotEntry `json:"client_keys,omitempty"`
}

type UsageSnapshotEntry struct {
	Requests         int64 `json:"requests"`
	PromptTokens     int64 `json:"prompt_tokens"`
	CompletionTokens int64 `json:"completion_tokens"`
	CacheReadTokens  int64 `json:"cache_read_tokens"`
	CacheWriteTokens int64 `json:"cache_write_tokens"`
}

func (e UsageSnapshotEntry) hasData() bool {
	return e.Requests > 0 ||
		e.PromptTokens > 0 ||
		e.CompletionTokens > 0 ||
		e.CacheReadTokens > 0 ||
		e.CacheWriteTokens > 0
}

// persistedUsage is the on-disk shape of usage.json: the public usage
// snapshot plus per-account quota snapshots and billing-cycle history, which
// stay out of UsageSnapshot so they never reach the unauthenticated /usage endpoint.
type persistedUsage struct {
	UsageSnapshot
	Quotas        map[string]*QuotaSnapshot        `json:"quotas,omitempty"`
	AccountCycles map[string]*AccountCyclesSnapshot `json:"account_cycles,omitempty"`
}

// TotalTokens returns prompt + completion (not counting cache separately)
func (s UsageSnapshot) TotalTokens() int64 {
	return s.PromptTokens + s.CompletionTokens
}

// ====== persistence ======

// usageFile is a var so tests can redirect persistence to a temp dir.
var usageFile = "usage.json"

func loadUsage() *UsageTracker {
	u := &UsageTracker{}
	data, err := os.ReadFile(usageFile)
	if err != nil {
		return u
	}
	var snap persistedUsage
	if json.Unmarshal(data, &snap) != nil {
		return u
	}
	u.TotalRequests.Store(snap.TotalRequests)
	u.PromptTokens.Store(snap.PromptTokens)
	u.CompletionTokens.Store(snap.CompletionTokens)
	u.CacheReadTokens.Store(snap.CacheReadTokens)
	u.CacheWriteTokens.Store(snap.CacheWriteTokens)

	u.accMu.Lock()
	u.ensureMapsLocked()
	for id, entry := range snap.Accounts {
		c := &UsageCounters{}
		c.restore(entry)
		u.accounts[id] = c
	}
	for id, entry := range snap.ClientKeys {
		c := &UsageCounters{}
		c.restore(entry)
		u.clientKeys[id] = c
	}
	for id, q := range snap.Quotas {
		u.quotas[id] = q
	}
	for id, cyc := range snap.AccountCycles {
		if cyc == nil {
			continue
		}
		st := &accountCycleState{}
		if cyc.Current != nil {
			b := &accountCycleBucket{
				periodStart:     normalizePeriodTime(cyc.Current.PeriodStart),
				periodEnd:       normalizePeriodTime(cyc.Current.PeriodEnd),
				firstRecordedAt: cloneTimePtr(cyc.Current.FirstRecordedAt),
				lastRecordedAt:  cloneTimePtr(cyc.Current.LastRecordedAt),
			}
			b.counters.restore(cyc.Current.UsageSnapshotEntry)
			st.current = b
		}
		if len(cyc.History) > 0 {
			normalized := make([]BillingCycleSnapshot, 0, len(cyc.History))
			for _, h := range cyc.History {
				hc := h.clone()
				hc.PeriodStart = normalizePeriodTime(hc.PeriodStart)
				hc.PeriodEnd = normalizePeriodTime(hc.PeriodEnd)
				normalized = append(normalized, hc)
			}
			mergeCycleHistorySlice(&st.history, normalized)
		}
		if st.current != nil || len(st.history) > 0 {
			u.accountCycles[id] = st
		}
	}
	// Seed anchored current cycles for legacy usage.json files that already
	// have cached quota snapshots but no account_cycles section yet.
	for id, q := range u.quotas {
		if st := u.accountCycles[id]; st == nil || st.current == nil {
			u.syncAccountCycleLocked(id, nil, q)
		}
	}
	u.accMu.Unlock()
	return u
}

func (u *UsageTracker) save() error {
	u.saveMu.Lock()
	defer u.saveMu.Unlock()

	snap := persistedUsage{
		UsageSnapshot: u.Snapshot(),
		Quotas:        u.quotaSnapshot(),
		AccountCycles: u.accountCyclesSnapshot(),
	}
	data, err := json.MarshalIndent(snap, "", "  ")
	if err != nil {
		return err
	}
	tmp := usageFile + ".tmp"
	if err := os.WriteFile(tmp, data, 0644); err != nil {
		return err
	}
	return os.Rename(tmp, usageFile)
}
