package app

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func resetQuotaSnapshotsAndAccounts(t *testing.T) {
	t.Helper()
	_, _ = getDB().Exec(`DELETE FROM quota_snapshots`)
	t.Cleanup(func() {
		_, _ = getDB().Exec(`DELETE FROM quota_snapshots`)
	})
}

func saveTestRT(t *testing.T) {
	t.Helper()
	savedCfg := cfg
	oldRT := rtCfg()
	oldKV := kvGet(runtimeConfigKey)
	t.Cleanup(func() {
		cfg = savedCfg
		if oldKV == "" {
			_, _ = getDB().Exec(`DELETE FROM kv WHERE k=?`, runtimeConfigKey)
		} else {
			_ = kvSet(runtimeConfigKey, oldKV)
		}
		rtMu.Lock()
		rtVal = oldRT
		rtMu.Unlock()
	})
}

func floatPtr(v float64) *float64 { return &v }

func TestQuotaStatsRuntimeConfigValidationAndPersistence(t *testing.T) {
	saveTestRT(t)
	cfg = defaultConfig()
	cfg.DBPath = getDBPathForTest()
	_, _ = getDB().Exec(`DELETE FROM kv WHERE k=?`, runtimeConfigKey)
	initRuntimeConfig()

	rc := rtCfg()
	if rc.QuotaStatsEnabled || rc.QuotaStatsIntervalMin != 60 || rc.QuotaStatsJitterSec != 120 || rc.QuotaStatsRetentionDays != 90 {
		t.Fatalf("unexpected defaults: enabled=%v interval=%d jitter=%d retention=%d",
			rc.QuotaStatsEnabled, rc.QuotaStatsIntervalMin, rc.QuotaStatsJitterSec, rc.QuotaStatsRetentionDays)
	}

	// Legacy kv JSON without quota_stats_* keys should upgrade cleanly using defaults.
	legacy := `{"retry_attempts":3,"retry_delay_sec":2,"request_timeout_sec":180,"default_model":"gemini-3.6-flash","per_ip_concurrent":5,"per_ip_rpm":30,"per_ip_rph":80,"retention_days":30,"log_requests":true,"impersonate":"chrome_146","gemini_bl":"test","proxy_cooldown_min":120,"max_prompt_bytes":128000,"strict_model_cooldown_min":300,"report_cached_tokens":true,"cached_tokens_scale":1}`
	if err := kvSet(runtimeConfigKey, legacy); err != nil {
		t.Fatal(err)
	}
	initRuntimeConfig()
	rc = rtCfg()
	if rc.QuotaStatsIntervalMin != 60 || rc.QuotaStatsRetentionDays != 90 {
		t.Fatalf("legacy kv upgrade failed: %+v", rc)
	}

	// Bounds checks via PUT /admin/api/config.
	for _, tc := range []struct {
		name string
		mut  func(*RuntimeConfig)
		want int
	}{
		{"interval too low", func(c *RuntimeConfig) { c.QuotaStatsIntervalMin = 4 }, 400},
		{"interval too high", func(c *RuntimeConfig) { c.QuotaStatsIntervalMin = 1441 }, 400},
		{"jitter negative", func(c *RuntimeConfig) { c.QuotaStatsJitterSec = -1 }, 400},
		{"jitter too high", func(c *RuntimeConfig) { c.QuotaStatsJitterSec = 3601 }, 400},
		{"retention too low", func(c *RuntimeConfig) { c.QuotaStatsRetentionDays = 0 }, 400},
		{"retention too high", func(c *RuntimeConfig) { c.QuotaStatsRetentionDays = 3651 }, 400},
		{"valid update", func(c *RuntimeConfig) {
			c.QuotaStatsEnabled = true
			c.QuotaStatsIntervalMin = 15
			c.QuotaStatsJitterSec = 45
			c.QuotaStatsRetentionDays = 180
		}, 200},
	} {
		next := rtCfg()
		tc.mut(&next)
		b, _ := json.Marshal(next)
		w := httptest.NewRecorder()
		handleAdminConfig(w, httptest.NewRequest(http.MethodPut, "/admin/api/config", bytes.NewReader(b)))
		if w.Code != tc.want {
			t.Fatalf("%s: status=%d want=%d body=%s", tc.name, w.Code, tc.want, w.Body.String())
		}
	}

	// Reload from DB confirms persistence.
	initRuntimeConfig()
	rc = rtCfg()
	if !rc.QuotaStatsEnabled || rc.QuotaStatsIntervalMin != 15 || rc.QuotaStatsJitterSec != 45 || rc.QuotaStatsRetentionDays != 180 {
		t.Fatalf("persisted quota config mismatch: %+v", rc)
	}
}

func getDBPathForTest() string {
	return cfg.DBPath
}

func TestPlanStaggeredOffsetsAndJitterCaps(t *testing.T) {
	if got := effectiveScheduledJitter(5, 0); got != 0 {
		t.Fatalf("expected 0 jitter, got %v", got)
	}
	if got := effectiveScheduledJitter(5, 600); got != 270*time.Second {
		t.Fatalf("expected scheduled jitter capped at 270s, got %v", got)
	}
	if got := effectiveScheduledJitter(60, 120); got != 120*time.Second {
		t.Fatalf("expected 120s, got %v", got)
	}
	if got := effectiveManualJitter(1, 120); got != 0 {
		t.Fatalf("single account manual jitter should be 0, got %v", got)
	}
	if got := effectiveManualJitter(3, 120); got != 30*time.Second {
		t.Fatalf("manual jitter should cap at 30s, got %v", got)
	}

	rng := rand.New(rand.NewSource(42))
	ids := []int64{1, 2, 3, 4, 5}

	// Zero window -> all zero.
	tasks := planStaggeredOffsets(ids, 0, false, rng)
	for _, tk := range tasks {
		if tk.Delay != 0 {
			t.Fatalf("zero window expected 0 delay, got %+v", tk)
		}
	}

	// Single account: manual immediateFirst=true -> 0, scheduled -> in [0, window].
	oneManual := planStaggeredOffsets([]int64{9}, 10*time.Second, true, rng)
	if len(oneManual) != 1 || oneManual[0].Delay != 0 {
		t.Fatalf("single manual expected 0 delay, got %+v", oneManual)
	}
	oneSched := planStaggeredOffsets([]int64{9}, 10*time.Second, false, rng)
	if len(oneSched) != 1 || oneSched[0].Delay < 0 || oneSched[0].Delay > 10*time.Second {
		t.Fatalf("single scheduled delay out of range: %+v", oneSched)
	}

	// Multi-account stratified offsets stay in [0, window] and preserve all IDs without mutation.
	window := 100 * time.Second
	orig := append([]int64(nil), ids...)
	multi := planStaggeredOffsets(ids, window, false, rng)
	for i := range ids {
		if ids[i] != orig[i] {
			t.Fatalf("input slice mutated: %v vs %v", ids, orig)
		}
	}
	seen := map[int64]bool{}
	for i, tk := range multi {
		seen[tk.AccountID] = true
		lo := (window * time.Duration(i)) / time.Duration(len(ids))
		hi := (window * time.Duration(i+1)) / time.Duration(len(ids))
		if tk.Delay < lo || tk.Delay > hi {
			t.Fatalf("slot %d delay %v outside stratum [%v, %v]", i, tk.Delay, lo, hi)
		}
	}
	if len(seen) != len(ids) {
		t.Fatalf("missing account IDs in plan: %v", seen)
	}

	// Manual multi-account immediateFirst=true keeps first slot near 0 (<= 2s).
	manualMulti := planStaggeredOffsets(ids, 20*time.Second, true, rng)
	if manualMulti[0].Delay < 0 || manualMulti[0].Delay > 2*time.Second {
		t.Fatalf("expected immediateFirst delay <= 2s, got %v", manualMulti[0].Delay)
	}
}

func TestQuotaSchedulerHotReloadAndCancellation(t *testing.T) {
	saveTestRT(t)
	resetQuotaSnapshotsAndAccounts(t)

	sched := newQuotaScheduler()
	sched.bootGrace = 40 * time.Millisecond
	sched.enableGrace = 40 * time.Millisecond
	sched.sleepFn = func(ctx context.Context, d time.Duration) bool {
		t := time.NewTimer(d)
		defer t.Stop()
		select {
		case <-t.C:
			return true
		case <-ctx.Done():
			return false
		}
	}

	var calls atomic.Int32
	sched.listEnabledFn = func() []CookieAccount {
		return []CookieAccount{
			{ID: 1, Label: "a1", Status: "enabled", Cookie: "SAPISID=1"},
			{ID: 2, Label: "a2", Status: "enabled", Cookie: "SAPISID=2"},
		}
	}
	sched.collectAccountFn = func(a CookieAccount, now time.Time, batchID int64, source string) accountQuotaView {
		calls.Add(1)
		return accountQuotaView{ID: a.ID, Label: a.Label, Tier: 6}
	}

	// Start disabled -> should stay idle with nextRunAt == 0.
	rtMu.Lock()
	rtVal.QuotaStatsEnabled = false
	rtVal.QuotaStatsIntervalMin = 10
	rtVal.QuotaStatsJitterSec = 0
	rtMu.Unlock()

	sched.start()
	t.Cleanup(sched.stop)
	time.Sleep(80 * time.Millisecond)
	if st := sched.Status(); st.NextRunAt != 0 || calls.Load() != 0 {
		t.Fatalf("disabled scheduler should stay idle: status=%+v calls=%d", st, calls.Load())
	}

	// Enable via hot-reload -> should schedule and execute quickly.
	rtMu.Lock()
	rtVal.QuotaStatsEnabled = true
	rtVal.QuotaStatsIntervalMin = 10
	rtVal.QuotaStatsJitterSec = 0
	rtMu.Unlock()
	sched.Notify()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && calls.Load() < 2 {
		time.Sleep(15 * time.Millisecond)
	}
	if calls.Load() < 2 {
		t.Fatalf("expected enabled scheduler to collect 2 accounts, got %d", calls.Load())
	}
	firstNext := sched.Status().NextRunAt
	if firstNext == 0 {
		t.Fatalf("expected non-zero next_run_at after run")
	}

	// Update interval -> next_run_at updates immediately.
	rtMu.Lock()
	rtVal.QuotaStatsIntervalMin = 30
	rtMu.Unlock()
	sched.Notify()
	time.Sleep(50 * time.Millisecond)
	secondNext := sched.Status().NextRunAt
	if secondNext <= firstNext {
		t.Fatalf("expected interval increase to push next_run_at forward: %d -> %d", firstNext, secondNext)
	}

	// Cancel in-flight scheduled batch when disabled mid-stagger.
	sleepStarted := make(chan struct{}, 2)
	sleepCanceled := make(chan struct{}, 2)
	sched.sleepFn = func(ctx context.Context, d time.Duration) bool {
		sleepStarted <- struct{}{}
		select {
		case <-ctx.Done():
			sleepCanceled <- struct{}{}
			return false
		case <-time.After(10 * time.Second):
			return true
		}
	}
	doneCancel := make(chan struct{})
	go func() {
		defer close(doneCancel)
		sched.runScheduledSync(5 * time.Second)
	}()
	<-sleepStarted
	rtMu.Lock()
	rtVal.QuotaStatsEnabled = false
	rtMu.Unlock()
	sched.Notify()

	select {
	case <-doneCancel:
	case <-time.After(2 * time.Second):
		t.Fatal("disabling scheduler did not cancel in-flight scheduled batch")
	}
	if st := sched.Status(); st.Running || st.NextRunAt != 0 {
		t.Fatalf("expected idle state after disable: %+v", st)
	}

	// Concurrent manual trigger conflict returns errQuotaCollectRunning.
	sched.mu.Lock()
	sched.lastScheduledAt = 0
	sched.mu.Unlock()
	blockManual := make(chan struct{})
	sched.sleepFn = func(ctx context.Context, d time.Duration) bool { return true }
	sched.collectAccountFn = func(a CookieAccount, now time.Time, batchID int64, source string) accountQuotaView {
		<-blockManual
		return accountQuotaView{ID: a.ID, Label: a.Label, Tier: 6}
	}
	res, err := sched.TriggerManual()
	if err != nil || !res.Started {
		t.Fatalf("first manual trigger failed: res=%+v err=%v", res, err)
	}
	if _, err := sched.TriggerManual(); !errors.Is(err, errQuotaCollectRunning) {
		t.Fatalf("expected errQuotaCollectRunning, got %v", err)
	}
	close(blockManual)
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && sched.Status().Running {
		time.Sleep(10 * time.Millisecond)
	}

	// Completing a manual batch should advance lastScheduledAt to prevent an immediate duplicate scheduled run.
	sched.mu.Lock()
	beforeManualSched := sched.lastScheduledAt
	sched.mu.Unlock()
	if beforeManualSched == 0 {
		t.Fatalf("expected manual batch completion to advance lastScheduledAt")
	}
}

func TestQuotaArchivalSummaryEmptyAndHealthClassification(t *testing.T) {
	resetQuotaSnapshotsAndAccounts(t)

	// Empty pool summary makes zero upstream calls.
	oldQuotaFor := quotaForFn
	t.Cleanup(func() { quotaForFn = oldQuotaFor })
	quotaForFn = func(a CookieAccount, now time.Time) accountQuotaView {
		t.Fatal("summary must never call upstream")
		return accountQuotaView{}
	}
	empty := buildQuotaStatsSummary(time.Now())
	if empty.Pool.EnabledAccounts != 0 || empty.Pool.CoveredAccounts != 0 || len(empty.Accounts) != 0 {
		t.Fatalf("unexpected empty summary: %+v", empty)
	}

	// Create 5 enabled accounts covering healthy, warning, exhausted, workspace, error + 1 uncollected.
	var ids []int64
	for i := 1; i <= 6; i++ {
		id, err := accountAdd(fmt.Sprintf("acc-%d", i), fmt.Sprintf("SAPISID=qs-%d; SID=x", i), "")
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
		t.Cleanup(func() { _ = accountDelete(id) })
	}

	now := time.Unix(1797000000, 0)
	// Account 1: healthy Ultra (5h: 9000/12000 rem = 25% used; weekly: 200000/240000 rem = 16.67% used)
	insertQuotaSnapshot(snapshotFromAccountQuotaView(accountQuotaView{
		ID: ids[0], Label: "acc-1", Tier: 6,
		Buckets: []quotaBucket{
			{Window: "5h", Kind: 1, Remaining: 9000, Capacity: floatPtr(12000), UsedRatio: floatPtr(0.25), UsedPercent: floatPtr(25), ResetsAt: now.Unix() + 3600},
			{Window: "weekly", Kind: 2, Remaining: 200000, Capacity: floatPtr(240000), UsedRatio: floatPtr(40000.0 / 240000.0), UsedPercent: floatPtr(16.67), ResetsAt: now.Unix() + 86400},
		},
	}, now.Unix()-10, 1001, "scheduled"))

	// Account 2: warning Free (5h: 100/600 rem = 83.33% used; weekly: 6000/12000 rem = 50% used; credits: 15)
	insertQuotaSnapshot(snapshotFromAccountQuotaView(accountQuotaView{
		ID: ids[1], Label: "acc-2", Tier: 1,
		Buckets: []quotaBucket{
			{Window: "5h", Kind: 1, Remaining: 100, Capacity: floatPtr(600), UsedRatio: floatPtr(500.0 / 600.0), UsedPercent: floatPtr(83.33), ResetsAt: now.Unix() + 1800},
			{Window: "weekly", Kind: 2, Remaining: 6000, Capacity: floatPtr(12000), UsedRatio: floatPtr(0.5), UsedPercent: floatPtr(50), ResetsAt: now.Unix() + 40000},
			{Window: "overage_credits", Kind: 6, Remaining: 15},
		},
	}, now.Unix()-5, 1001, "scheduled"))

	// Account 3: exhausted Free (5h remaining 0/600)
	insertQuotaSnapshot(snapshotFromAccountQuotaView(accountQuotaView{
		ID: ids[2], Label: "acc-3", Tier: 1,
		Buckets: []quotaBucket{
			{Window: "5h", Kind: 1, Remaining: 0, Capacity: floatPtr(600), UsedRatio: floatPtr(1), UsedPercent: floatPtr(100), ResetsAt: now.Unix() + 900},
			{Window: "weekly", Kind: 2, Remaining: 4000, Capacity: floatPtr(12000), UsedRatio: floatPtr(8000.0 / 12000.0), UsedPercent: floatPtr(66.67), ResetsAt: now.Unix() + 20000},
		},
	}, now.Unix(), 1001, "scheduled"))

	// Account 4: workspace
	insertQuotaSnapshot(snapshotFromAccountQuotaView(accountQuotaView{
		ID: ids[3], Label: "acc-4", Tier: tierWorkspace, Error: "Workspace account: Gemini does not report usage limits for it (jSf9Qc 1007)",
	}, now.Unix(), 1001, "scheduled"))

	// Account 5: error
	insertQuotaSnapshot(snapshotFromAccountQuotaView(accountQuotaView{
		ID: ids[4], Label: "acc-5", Tier: 0, Error: "network timeout",
	}, now.Unix(), 1001, "scheduled"))
	// Account 6: uncollected (no snapshot)

	sum := buildQuotaStatsSummary(now)
	if sum.Pool.EnabledAccounts != 6 || sum.Pool.CoveredAccounts != 3 ||
		sum.Pool.HealthyAccounts != 1 || sum.Pool.WarningAccounts != 1 ||
		sum.Pool.ExhaustedAccounts != 1 || sum.Pool.WorkspaceAccounts != 1 ||
		sum.Pool.ErrorAccounts != 1 || sum.Pool.UncollectedAccounts != 1 {
		t.Fatalf("unexpected pool counts: %+v", sum.Pool)
	}
	// Capacity-weighted 5h: used = 3000 + 500 + 600 = 4100, cap = 12000 + 600 + 600 = 13200 -> 31.06%
	if sum.Pool.H5.Capacity != 13200 || sum.Pool.H5.Remaining != 9100 || sum.Pool.H5.Used != 4100 || sum.Pool.H5.UsedPercent != 31.06 {
		t.Fatalf("unexpected pool 5h aggregate: %+v", sum.Pool.H5)
	}
	if sum.Pool.H5.EarliestResetAt != now.Unix()+900 {
		t.Fatalf("unexpected earliest 5h reset: %d", sum.Pool.H5.EarliestResetAt)
	}
	// Weekly: used = 40000 + 6000 + 8000 = 54000, cap = 240000 + 12000 + 12000 = 264000 -> 20.45%
	if sum.Pool.Weekly.Capacity != 264000 || sum.Pool.Weekly.Remaining != 210000 || sum.Pool.Weekly.Used != 54000 || sum.Pool.Weekly.UsedPercent != 20.45 {
		t.Fatalf("unexpected pool weekly aggregate: %+v", sum.Pool.Weekly)
	}
	if sum.Pool.Credits.Accounts != 1 || sum.Pool.Credits.Remaining != 15 {
		t.Fatalf("unexpected pool credits: %+v", sum.Pool.Credits)
	}
}

func TestHandleAdminQuotaAndCollectArchive(t *testing.T) {
	resetQuotaSnapshotsAndAccounts(t)
	id, err := accountAdd("arch-test", "SAPISID=arch-1; SID=x", "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = accountDelete(id) })

	oldQuotaFor := quotaForFn
	t.Cleanup(func() { quotaForFn = oldQuotaFor })
	var mu sync.Mutex
	mu.Lock()
	quotaForFn = func(a CookieAccount, now time.Time) accountQuotaView {
		return accountQuotaView{
			ID: a.ID, Label: a.Label, Tier: 6,
			Buckets: []quotaBucket{
				{Window: "5h", Kind: 1, Remaining: 10000, Capacity: floatPtr(12000), UsedRatio: floatPtr(2000.0 / 12000.0), UsedPercent: floatPtr(16.67), ResetsAt: now.Unix() + 3600},
			},
		}
	}
	mu.Unlock()

	// GET /admin/api/quota should archive automatically.
	w := httptest.NewRecorder()
	handleAdminQuota(w, httptest.NewRequest(http.MethodGet, "/admin/api/quota", nil))
	if w.Code != 200 {
		t.Fatalf("GET /admin/api/quota status=%d body=%s", w.Code, w.Body.String())
	}
	var count int
	_ = getDB().QueryRow(`SELECT COUNT(*) FROM quota_snapshots WHERE account_id=? AND source='api_quota'`, id).Scan(&count)
	if count != 1 {
		t.Fatalf("expected 1 api_quota snapshot, got %d", count)
	}

	// POST /admin/api/quota-stats/collect single account should archive manual_single.
	body := fmt.Sprintf(`{"account_id":%d}`, id)
	w = httptest.NewRecorder()
	handleAdminQuotaStatsCollect(w, httptest.NewRequest(http.MethodPost, "/admin/api/quota-stats/collect", strings.NewReader(body)))
	if w.Code != 200 {
		t.Fatalf("POST collect single status=%d body=%s", w.Code, w.Body.String())
	}
	_ = getDB().QueryRow(`SELECT COUNT(*) FROM quota_snapshots WHERE account_id=? AND source='manual_single'`, id).Scan(&count)
	if count != 1 {
		t.Fatalf("expected 1 manual_single snapshot, got %d", count)
	}
}

func TestQuotaHistoryBatchGroupingCarryForwardDownsampleAndRetention(t *testing.T) {
	saveTestRT(t)
	resetQuotaSnapshotsAndAccounts(t)

	now := time.Unix(1797100000, 0)
	// Batch 1 (staggered across 60s, shared batch_id=500): acct 1 & acct 2 -> must collapse into ONE pool point!
	insertQuotaSnapshot(quotaSnapshot{
		TS: now.Unix() - 7200, BatchID: 500, Source: "scheduled", AccountID: 101, AccountLabel: "a1", Tier: 6, OK: true,
		Has5h: true, H5Remaining: 8000, H5Capacity: 10000, H5Used: 2000, H5UsedPercent: 20, H5ResetsAt: now.Unix() + 1000,
		HasWeekly: true, WkRemaining: 80000, WkCapacity: 100000, WkUsed: 20000, WkUsedPercent: 20,
	})
	insertQuotaSnapshot(quotaSnapshot{
		TS: now.Unix() - 7140, BatchID: 500, Source: "scheduled", AccountID: 102, AccountLabel: "a2", Tier: 6, OK: true,
		Has5h: true, H5Remaining: 6000, H5Capacity: 10000, H5Used: 4000, H5UsedPercent: 40, H5ResetsAt: now.Unix() + 1000,
		HasWeekly: true, WkRemaining: 70000, WkCapacity: 100000, WkUsed: 30000, WkUsedPercent: 30,
	})
	// Single refresh of acct 101 later: should carry forward acct 102 without dropping it!
	insertQuotaSnapshot(quotaSnapshot{
		TS: now.Unix() - 3600, BatchID: 501, Source: "manual_single", AccountID: 101, AccountLabel: "a1", Tier: 6, OK: true,
		Has5h: true, H5Remaining: 7000, H5Capacity: 10000, H5Used: 3000, H5UsedPercent: 30, H5ResetsAt: now.Unix() + 1000,
		HasWeekly: true, WkRemaining: 79000, WkCapacity: 100000, WkUsed: 21000, WkUsedPercent: 21,
	})
	// Old row beyond 90d retention & outside 24h range.
	insertQuotaSnapshot(quotaSnapshot{
		TS: now.Unix() - 100*86400, BatchID: 400, Source: "scheduled", AccountID: 101, AccountLabel: "a1", Tier: 6, OK: true,
		Has5h: true, H5Remaining: 9000, H5Capacity: 10000, H5Used: 1000, H5UsedPercent: 10,
	})

	poolHist := buildQuotaStatsHistory(now, "24h", 0, nil)
	if poolHist.Mode != "pool" || len(poolHist.Series) != 2 {
		t.Fatalf("expected 2 pool history points (1 batch + 1 single carry-forward), got %+v", poolHist.Series)
	}
	// First point at max ts of batch 500.
	if poolHist.Series[0].TS != now.Unix()-7140 || poolHist.Series[0].AccountCount != 2 || poolHist.Series[0].H5.Remaining != 14000 {
		t.Fatalf("unexpected batch point: %+v", poolHist.Series[0])
	}
	// Second point carries forward acct 102 (6000) + updated acct 101 (7000) = 13000.
	if poolHist.Series[1].AccountCount != 2 || poolHist.Series[1].H5.Remaining != 13000 || poolHist.Series[1].H5.UsedPercent != 35 {
		t.Fatalf("unexpected carry-forward point: %+v", poolHist.Series[1])
	}

	// Single account & compare modes.
	single := buildQuotaStatsHistory(now, "24h", 101, nil)
	if single.Mode != "single" || len(single.Series) != 2 {
		t.Fatalf("unexpected single history: %+v", single)
	}
	cmp := buildQuotaStatsHistory(now, "all", 0, []int64{101, 102})
	if cmp.Mode != "compare" || len(cmp.AccountSeries) != 2 || len(cmp.AccountSeries[0].Points) != 3 {
		t.Fatalf("unexpected compare history: %+v", cmp)
	}

	// Downsample >240 points preserves first and last.
	pts := make([]int, 500)
	for i := range pts {
		pts[i] = i
	}
	ds := downsamplePoints(pts, 240)
	if len(ds) != 240 || ds[0] != 0 || ds[239] != 499 {
		t.Fatalf("downsample mismatch: len=%d first=%d last=%d", len(ds), ds[0], ds[239])
	}

	// Retention sweep removes >90d rows only (relative to time.Now()).
	oldTS := time.Now().Unix() - 100*86400
	recentTS := time.Now().Unix() - 3600
	_, _ = getDB().Exec(`DELETE FROM quota_snapshots`)
	insertQuotaSnapshot(quotaSnapshot{TS: oldTS, Source: "scheduled", AccountID: 201, OK: true})
	insertQuotaSnapshot(quotaSnapshot{TS: recentTS, Source: "scheduled", AccountID: 201, OK: true})
	rtMu.Lock()
	rtVal.QuotaStatsRetentionDays = 90
	rtMu.Unlock()
	quotaSnapshotRetentionSweep()
	var left int
	_ = getDB().QueryRow(`SELECT COUNT(*) FROM quota_snapshots WHERE account_id=201`).Scan(&left)
	if left != 1 {
		t.Fatalf("expected 1 row left after retention sweep, got %d", left)
	}
}

func TestQuotaSnapshotsSchemaDialects(t *testing.T) {
	for _, d := range []dbDialect{dialectSQLite, dialectMySQL, dialectPostgres} {
		stmts := schemaStatements(d)
		var foundTable bool
		var idxCount int
		for _, stmt := range stmts {
			up := strings.ToUpper(stmt)
			if strings.Contains(up, "CREATE TABLE IF NOT EXISTS QUOTA_SNAPSHOTS") {
				foundTable = true
				if d == dialectMySQL && strings.Contains(up, "BUCKETS_JSON VARCHAR") {
					t.Fatalf("mysql dialect must not rewrite buckets_json TEXT to VARCHAR: %s", stmt)
				}
			}
			if strings.Contains(up, "IDX_QUOTA_SNAPSHOTS_") {
				idxCount++
			}
		}
		if !foundTable || idxCount != 3 {
			t.Fatalf("dialect %d: foundTable=%v idxCount=%d", d, foundTable, idxCount)
		}
	}
}
