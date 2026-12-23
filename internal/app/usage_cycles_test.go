package app

import (
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func setTestUsageNow(t *testing.T, ts time.Time) {
	t.Helper()
	prev := usageNow
	usageNow = func() time.Time { return ts }
	t.Cleanup(func() { usageNow = prev })
}

func makePeriodQuota(start, end time.Time, usage *QuotaUsage) *QuotaSnapshot {
	snap := &QuotaSnapshot{
		Plan: &QuotaPlan{
			PlanID: "individual-pro",
		},
		Usage: usage,
	}
	if !start.IsZero() {
		s := start.UTC()
		snap.Plan.CurrentPeriodStart = &s
	}
	if !end.IsZero() {
		e := end.UTC()
		snap.Plan.CurrentPeriodEnd = &e
	}
	return snap
}

func TestAccountCyclesRecordsAnchoredAndAllTime(t *testing.T) {
	t0 := time.Date(2026, 12, 5, 10, 0, 0, 0, time.UTC)
	t1 := t0.Add(2 * time.Hour)
	now := t0
	prevNow := usageNow
	usageNow = func() time.Time { return now }
	t.Cleanup(func() { usageNow = prevNow })

	pStart := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	pEnd := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)

	u := &UsageTracker{}
	u.SetQuota("a1", makePeriodQuota(pStart, pEnd, nil))
	u.Recorder("a1", "k1").Record(100, 200, 30, 40)

	now = t1
	u.Recorder("a1", "k1").Record(50, 60, 10, 0)

	allTime := u.AccountUsage("a1")
	if allTime.Requests != 2 || allTime.PromptTokens != 150 || allTime.CompletionTokens != 260 || allTime.CacheReadTokens != 40 || allTime.CacheWriteTokens != 40 {
		t.Fatalf("unexpected all-time usage: %+v", allTime)
	}

	cyc := u.AccountCycles("a1")
	if cyc == nil || cyc.Current == nil {
		t.Fatalf("expected current cycle, got %+v", cyc)
	}
	if cyc.Current.PeriodStart == nil || !cyc.Current.PeriodStart.Equal(pStart) {
		t.Fatalf("period start = %v, want %v", cyc.Current.PeriodStart, pStart)
	}
	if cyc.Current.PeriodEnd == nil || !cyc.Current.PeriodEnd.Equal(pEnd) {
		t.Fatalf("period end = %v, want %v", cyc.Current.PeriodEnd, pEnd)
	}
	if cyc.Current.Requests != 2 || cyc.Current.PromptTokens != 150 || cyc.Current.CompletionTokens != 260 || cyc.Current.CacheReadTokens != 40 || cyc.Current.CacheWriteTokens != 40 {
		t.Fatalf("unexpected current cycle counters: %+v", cyc.Current.UsageSnapshotEntry)
	}
	if cyc.Current.FirstRecordedAt == nil || !cyc.Current.FirstRecordedAt.Equal(t0) {
		t.Fatalf("first_recorded_at = %v, want %v", cyc.Current.FirstRecordedAt, t0)
	}
	if cyc.Current.LastRecordedAt == nil || !cyc.Current.LastRecordedAt.Equal(t1) {
		t.Fatalf("last_recorded_at = %v, want %v", cyc.Current.LastRecordedAt, t1)
	}
	if len(cyc.History) != 0 {
		t.Fatalf("expected empty history, got %d", len(cyc.History))
	}
}

func TestAccountCyclesAdoptsPendingRequestsAfterFirstQuotaSync(t *testing.T) {
	pStart := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	pEnd := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	setTestUsageNow(t, time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC))

	u := &UsageTracker{}
	u.Recorder("a1", "").Record(10, 20, 5, 1)

	cyc := u.AccountCycles("a1")
	if cyc == nil || cyc.Current == nil || cyc.Current.PeriodStart != nil || cyc.Current.PeriodEnd != nil {
		t.Fatalf("expected unanchored current cycle before sync, got %+v", cyc)
	}

	u.SetQuota("a1", makePeriodQuota(pStart, pEnd, nil))
	cyc = u.AccountCycles("a1")
	if cyc == nil || cyc.Current == nil {
		t.Fatalf("expected anchored current cycle after sync, got %+v", cyc)
	}
	if cyc.Current.PeriodStart == nil || !cyc.Current.PeriodStart.Equal(pStart) {
		t.Fatalf("period start = %v, want %v", cyc.Current.PeriodStart, pStart)
	}
	if cyc.Current.Requests != 1 || cyc.Current.PromptTokens != 10 || cyc.Current.CompletionTokens != 20 {
		t.Fatalf("expected pending usage to be adopted, got %+v", cyc.Current.UsageSnapshotEntry)
	}
	if len(cyc.History) != 0 {
		t.Fatalf("expected no history after adopting in-period pending usage, got %+v", cyc.History)
	}
}

func TestAccountCyclesArchivesStaleUnanchoredBeforeNewPeriod(t *testing.T) {
	oldTime := time.Date(2026, 11, 15, 8, 0, 0, 0, time.UTC)
	setTestUsageNow(t, oldTime)

	u := &UsageTracker{}
	u.Recorder("a1", "").Record(120, 240, 10, 0)

	pStart := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	pEnd := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	u.SetQuota("a1", makePeriodQuota(pStart, pEnd, nil))

	cyc := u.AccountCycles("a1")
	if cyc == nil || cyc.Current == nil {
		t.Fatalf("expected current cycle, got %+v", cyc)
	}
	if cyc.Current.Requests != 0 {
		t.Fatalf("expected fresh current cycle with 0 requests, got %d", cyc.Current.Requests)
	}
	if cyc.Current.PeriodStart == nil || !cyc.Current.PeriodStart.Equal(pStart) {
		t.Fatalf("current period start = %v, want %v", cyc.Current.PeriodStart, pStart)
	}
	if len(cyc.History) != 1 {
		t.Fatalf("expected 1 archived unanchored cycle, got %d", len(cyc.History))
	}
	if cyc.History[0].PeriodStart != nil || cyc.History[0].Requests != 1 || cyc.History[0].PromptTokens != 120 {
		t.Fatalf("unexpected archived unanchored cycle: %+v", cyc.History[0])
	}
}

func TestAccountCyclesRolloverArchivesWithUpstreamSnapshot(t *testing.T) {
	octStart := time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC)
	novStart := time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)
	decStart := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	janStart := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	setTestUsageNow(t, time.Date(2026, 10, 15, 0, 0, 0, 0, time.UTC))

	u := &UsageTracker{}
	// October cycle with local usage and upstream usage.
	avg := 0.25
	octUpstream := &QuotaUsage{
		TotalCount:     15,
		TotalCost:      3.75,
		AverageCost:    &avg,
		TotalTokensIn:  5000,
		TotalTokensOut: 2500,
		TotalCredits:   3.2,
	}
	u.SetQuota("a1", makePeriodQuota(octStart, novStart, octUpstream))
	u.Recorder("a1", "").Record(1000, 500, 200, 50)

	// November cycle stays completely empty (both local and upstream) -> must not enter history.
	u.SetQuota("a1", makePeriodQuota(novStart, decStart, nil))
	// Mutate caller's AverageCost pointer to verify deep clone happened on archive.
	avg = 999

	// December cycle starts.
	u.SetQuota("a1", makePeriodQuota(decStart, janStart, nil))
	u.Recorder("a1", "").Record(40, 60, 0, 0)

	// Roll into January to archive December (no upstream data).
	u.SetQuota("a1", makePeriodQuota(janStart, janStart.AddDate(0, 1, 0), nil))

	cyc := u.AccountCycles("a1")
	if cyc == nil || cyc.Current == nil {
		t.Fatalf("expected current cycle, got %+v", cyc)
	}
	if cyc.Current.Requests != 0 || !cyc.Current.PeriodStart.Equal(janStart) {
		t.Fatalf("unexpected current cycle: %+v", cyc.Current)
	}
	if len(cyc.History) != 2 {
		t.Fatalf("expected 2 non-empty history cycles (empty Nov skipped), got %d: %+v", len(cyc.History), cyc.History)
	}
	// Newest first: December, then October.
	if !cyc.History[0].PeriodStart.Equal(decStart) || cyc.History[0].Requests != 1 || cyc.History[0].Upstream != nil {
		t.Fatalf("unexpected history[0] (Dec): %+v", cyc.History[0])
	}
	if !cyc.History[1].PeriodStart.Equal(octStart) || cyc.History[1].PromptTokens != 1000 || cyc.History[1].Upstream == nil {
		t.Fatalf("unexpected history[1] (Oct): %+v", cyc.History[1])
	}
	if cyc.History[1].Upstream.TotalTokensIn != 5000 || cyc.History[1].Upstream.TotalTokensOut != 2500 || cyc.History[1].Upstream.TotalCredits != 3.2 {
		t.Fatalf("unexpected archived upstream usage: %+v", cyc.History[1].Upstream)
	}
	if cyc.History[1].Upstream.AverageCost == nil || *cyc.History[1].Upstream.AverageCost != 0.25 {
		t.Fatalf("expected deep-copied AverageCost 0.25, got %v", cyc.History[1].Upstream.AverageCost)
	}
}

func TestAccountCyclesPartialFailureAndStalePeriodDoNotClobber(t *testing.T) {
	novStart := time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)
	decStart := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	janStart := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	setTestUsageNow(t, time.Date(2026, 12, 10, 0, 0, 0, 0, time.UTC))

	u := &UsageTracker{}
	u.SetQuota("a1", makePeriodQuota(decStart, janStart, &QuotaUsage{TotalCount: 5, TotalTokensIn: 50}))
	u.Recorder("a1", "").Record(20, 30, 4, 2)

	// 1. Snapshot without Plan / period dates (e.g. billing/subscriptions failed).
	u.SetQuota("a1", &QuotaSnapshot{MonthlyCredits: floatPtr(12.5)})
	// 2. cloneForQuotaError snapshot.
	u.SetQuota("a1", cloneForQuotaError(u.Quota("a1"), "timeout", time.Now()))
	// 3. Out-of-order older period for the same credential (prev != nil).
	u.SetQuota("a1", makePeriodQuota(novStart, decStart, &QuotaUsage{TotalCount: 99}))

	cyc := u.AccountCycles("a1")
	if cyc == nil || cyc.Current == nil {
		t.Fatalf("expected current cycle to survive, got %+v", cyc)
	}
	if !cyc.Current.PeriodStart.Equal(decStart) || cyc.Current.Requests != 1 || cyc.Current.PromptTokens != 20 {
		t.Fatalf("current cycle was clobbered: %+v", cyc.Current)
	}
	if len(cyc.History) != 0 {
		t.Fatalf("expected no history created on partial failure / stale rollback, got %+v", cyc.History)
	}
}

func TestAccountCyclesMoveAccountKeyRotationAndReplacement(t *testing.T) {
	decStart := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	janStart := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	novStart := time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)
	setTestUsageNow(t, time.Date(2026, 12, 10, 0, 0, 0, 0, time.UTC))

	// Case 1: Key rotation for the same account (same billing period) continues seamlessly.
	u := &UsageTracker{}
	u.SetQuota("old", makePeriodQuota(decStart, janStart, &QuotaUsage{TotalTokensIn: 100, TotalTokensOut: 200}))
	u.Recorder("old", "").Record(10, 20, 3, 4)

	u.MoveAccount("old", "new")
	u.DropQuota("old")
	u.SetQuota("new", makePeriodQuota(decStart, janStart, nil))
	u.Recorder("new", "").Record(5, 6, 1, 0)

	cyc := u.AccountCycles("new")
	if cyc == nil || cyc.Current == nil {
		t.Fatalf("expected migrated cycle, got %+v", cyc)
	}
	if cyc.Current.Requests != 2 || cyc.Current.PromptTokens != 15 || cyc.Current.CompletionTokens != 26 {
		t.Fatalf("expected same-period continuation after key rotation, got %+v", cyc.Current)
	}
	if len(cyc.History) != 0 {
		t.Fatalf("expected no spurious archive on same period, got %+v", cyc.History)
	}

	// Case 2: Key replacement with a different account whose period starts earlier.
	// DropQuota makes prev == nil so switching to the earlier period is allowed.
	u.MoveAccount("new", "other")
	u.DropQuota("new")
	u.SetQuota("other", makePeriodQuota(novStart, decStart, nil))

	cyc = u.AccountCycles("other")
	if cyc == nil || cyc.Current == nil || !cyc.Current.PeriodStart.Equal(novStart) || cyc.Current.Requests != 0 {
		t.Fatalf("expected switch to new credential's earlier period, got %+v", cyc)
	}
	if len(cyc.History) != 1 || !cyc.History[0].PeriodStart.Equal(decStart) || cyc.History[0].Requests != 2 {
		t.Fatalf("expected old period archived on replacement, got %+v", cyc.History)
	}

	// DropAccount clears cycle state too.
	u.DropAccount("other")
	if got := u.AccountCycles("other"); got != nil {
		t.Fatalf("expected nil cycles after DropAccount, got %+v", got)
	}
}

func TestAccountCyclesPersistenceUpgradeAndPrivacy(t *testing.T) {
	srv, pool, _, _, usage, _ := newAdminTestEnv(t)

	decStart := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	janStart := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	febStart := time.Date(2027, 2, 1, 0, 0, 0, 0, time.UTC)
	setTestUsageNow(t, time.Date(2026, 12, 10, 0, 0, 0, 0, time.UTC))

	acct, err := pool.Add("main", "sk-test-cycle-1", true)
	if err != nil {
		t.Fatal(err)
	}
	usage.SetQuota(acct.ID, makePeriodQuota(decStart, janStart, &QuotaUsage{TotalCount: 9, TotalTokensIn: 500, TotalTokensOut: 300, TotalCredits: 2.5}))
	usage.Recorder(acct.ID, "").Record(100, 200, 50, 10)
	// Advance to January to create one history entry.
	usage.SetQuota(acct.ID, makePeriodQuota(janStart, febStart, &QuotaUsage{TotalCount: 2, TotalTokensIn: 40, TotalTokensOut: 60, TotalCredits: 0.4}))
	usage.Recorder(acct.ID, "").Record(11, 22, 3, 4)

	if err := usage.save(); err != nil {
		t.Fatalf("save usage: %v", err)
	}

	// Reload preserves current and history (with upstream snapshot).
	reloaded := loadUsage()
	cyc := reloaded.AccountCycles(acct.ID)
	if cyc == nil || cyc.Current == nil || cyc.Current.Requests != 1 || cyc.Current.PromptTokens != 11 {
		t.Fatalf("unexpected reloaded current cycle: %+v", cyc)
	}
	if len(cyc.History) != 1 || cyc.History[0].PromptTokens != 100 || cyc.History[0].Upstream == nil || cyc.History[0].Upstream.TotalTokensIn != 500 {
		t.Fatalf("unexpected reloaded history: %+v", cyc.History)
	}

	// Public UsageSnapshot must never include account_cycles or billing_cycles.
	pubJSON, err := json.Marshal(reloaded.Snapshot())
	if err != nil {
		t.Fatal(err)
	}
	var pubMap map[string]any
	if err := json.Unmarshal(pubJSON, &pubMap); err != nil {
		t.Fatal(err)
	}
	if _, exists := pubMap["account_cycles"]; exists {
		t.Fatalf("public UsageSnapshot leaked account_cycles: %s", pubJSON)
	}
	if _, exists := pubMap["billing_cycles"]; exists {
		t.Fatalf("public UsageSnapshot leaked billing_cycles: %s", pubJSON)
	}

	// Admin API exposes billing_cycles.
	resp, body := adminRequest(t, srv, http.MethodGet, "/admin/api/accounts", "admin-pass-123", nil)
	if resp.StatusCode != 200 {
		t.Fatalf("GET /admin/api/accounts status %d: %v", resp.StatusCode, body)
	}
	accounts, _ := body["accounts"].([]any)
	if len(accounts) != 1 {
		t.Fatalf("expected 1 account, got %d", len(accounts))
	}
	row := accounts[0].(map[string]any)
	bc, ok := row["billing_cycles"].(map[string]any)
	if !ok {
		t.Fatalf("expected billing_cycles in admin account response, got %+v", row)
	}
	cur, ok := bc["current"].(map[string]any)
	if !ok || cur["requests"].(float64) != 1 {
		t.Fatalf("unexpected billing_cycles.current: %+v", bc["current"])
	}
	hist, ok := bc["history"].([]any)
	if !ok || len(hist) != 1 {
		t.Fatalf("unexpected billing_cycles.history: %+v", bc["history"])
	}

	// Legacy usage.json without account_cycles seeds an anchored current cycle at 0 (does not copy all-time).
	legacyPath := filepath.Join(t.TempDir(), "legacy-usage.json")
	legacyData := `{
		"total_requests": 50,
		"prompt_tokens": 5000,
		"completion_tokens": 6000,
		"accounts": {"legacy-1": {"requests": 50, "prompt_tokens": 5000, "completion_tokens": 6000}},
		"quotas": {"legacy-1": {"plan": {"plan_id": "individual-pro", "current_period_start": "2026-12-01T00:00:00Z", "current_period_end": "2027-01-01T00:00:00Z"}}}
	}`
	if err := os.WriteFile(legacyPath, []byte(legacyData), 0644); err != nil {
		t.Fatal(err)
	}
	prevFile := usageFile
	usageFile = legacyPath
	t.Cleanup(func() { usageFile = prevFile })

	upgraded := loadUsage()
	if got := upgraded.AccountUsage("legacy-1"); got.Requests != 50 {
		t.Fatalf("expected all-time usage preserved, got %+v", got)
	}
	upCyc := upgraded.AccountCycles("legacy-1")
	if upCyc == nil || upCyc.Current == nil {
		t.Fatalf("expected seeded current cycle for legacy file, got %+v", upCyc)
	}
	if !upCyc.Current.PeriodStart.Equal(decStart) || !upCyc.Current.PeriodEnd.Equal(janStart) {
		t.Fatalf("unexpected seeded period: %+v", upCyc.Current)
	}
	if upCyc.Current.Requests != 0 || upCyc.Current.PromptTokens != 0 {
		t.Fatalf("legacy upgrade must not copy all-time totals into current cycle, got %+v", upCyc.Current)
	}
}

func TestAccountCyclesHistoryCapAndConcurrency(t *testing.T) {
	oldFile := usageFile
	usageFile = filepath.Join(t.TempDir(), "usage.json")
	t.Cleanup(func() { usageFile = oldFile })

	u := &UsageTracker{}
	base := time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)
	totalCycles := maxAccountCycleHistory + 5
	for i := 0; i < totalCycles; i++ {
		s := base.AddDate(0, i, 0)
		e := s.AddDate(0, 1, 0)
		u.SetQuota("cap", makePeriodQuota(s, e, nil))
		u.Recorder("cap", "").Record(i+1, 1, 0, 0)
	}
	// Roll once more to archive the last cycle.
	u.SetQuota("cap", makePeriodQuota(base.AddDate(0, totalCycles, 0), base.AddDate(0, totalCycles+1, 0), nil))

	cyc := u.AccountCycles("cap")
	if cyc == nil || len(cyc.History) != maxAccountCycleHistory {
		t.Fatalf("expected history capped at %d, got %+v", maxAccountCycleHistory, cyc)
	}
	wantNewestStart := base.AddDate(0, totalCycles-1, 0)
	if !cyc.History[0].PeriodStart.Equal(wantNewestStart) {
		t.Fatalf("newest history start = %v, want %v", cyc.History[0].PeriodStart, wantNewestStart)
	}
	wantOldestStart := base.AddDate(0, totalCycles-maxAccountCycleHistory, 0)
	if !cyc.History[len(cyc.History)-1].PeriodStart.Equal(wantOldestStart) {
		t.Fatalf("oldest kept history start = %v, want %v", cyc.History[len(cyc.History)-1].PeriodStart, wantOldestStart)
	}

	// Concurrent stress test under -race.
	var wg sync.WaitGroup
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			rec := u.Recorder("race", "k")
			for i := 0; i < 40; i++ {
				rec.Record(1, 2, 0, 0)
				if i%10 == 0 {
					s := start.AddDate(0, i/10, 0)
					u.SetQuota("race", makePeriodQuota(s, s.AddDate(0, 1, 0), &QuotaUsage{TotalCount: int64(i + id)}))
				}
				_ = u.AccountCycles("race")
				if i%20 == 0 {
					_ = u.save()
				}
			}
		}(g)
	}
	wg.Wait()
}
