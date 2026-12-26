package app

import (
	"context"
	"errors"
	"math/rand"
	"sync"
	"time"
)

const (
	quotaCollectMaxConcurrency = 2
	quotaManualMaxJitterSec    = 30
	quotaScheduledSafetyMargin = 30 * time.Second
	quotaBootGraceDelay        = 30 * time.Second
	quotaEnableGraceDelay      = 5 * time.Second
)

var errQuotaCollectRunning = errors.New("quota collection already running")

type staggeredTask struct {
	AccountID int64
	Delay     time.Duration
}

type quotaSchedulerState struct {
	Enabled          bool   `json:"enabled"`
	IntervalMin      int    `json:"interval_min"`
	JitterSec        int    `json:"jitter_sec"`
	RetentionDays    int    `json:"retention_days"`
	Running          bool   `json:"running"`
	RunningSource    string `json:"running_source,omitempty"`
	RunningBatchID   int64  `json:"running_batch_id,omitempty"`
	RunningDone      int    `json:"running_done"`
	RunningTotal     int    `json:"running_total"`
	RunningStartedAt int64  `json:"running_started_at,omitempty"`
	LastRunAt        int64  `json:"last_run_at,omitempty"`
	LastRunSource    string `json:"last_run_source,omitempty"`
	LastRunOK        int    `json:"last_run_ok"`
	LastRunErr       int    `json:"last_run_err"`
	NextRunAt        int64  `json:"next_run_at,omitempty"`
}

type manualCollectResult struct {
	Started          bool
	Reason           string
	BatchID          int64
	Total            int
	StaggerWindowSec int
}

// effectiveScheduledJitter caps random jitter so a collection cycle finishes before the next starts.
func effectiveScheduledJitter(intervalMin, jitterSec int) time.Duration {
	if jitterSec <= 0 {
		return 0
	}
	maxSec := intervalMin*60 - int(quotaScheduledSafetyMargin.Seconds())
	if maxSec <= 0 {
		return 0
	}
	if jitterSec > maxSec {
		return time.Duration(maxSec) * time.Second
	}
	return time.Duration(jitterSec) * time.Second
}

// effectiveManualJitter bounds manual batch stagger to keep interactive triggers responsive.
func effectiveManualJitter(accountCount, jitterSec int) time.Duration {
	if accountCount <= 1 || jitterSec <= 0 {
		return 0
	}
	if jitterSec > quotaManualMaxJitterSec {
		return time.Duration(quotaManualMaxJitterSec) * time.Second
	}
	return time.Duration(jitterSec) * time.Second
}

// planStaggeredOffsets shuffles accountIDs and spreads requests across [0, window] using
// stratified random offsets so accounts do not burst upstream simultaneously.
func planStaggeredOffsets(accountIDs []int64, window time.Duration, immediateFirst bool, rng *rand.Rand) []staggeredTask {
	n := len(accountIDs)
	if n == 0 {
		return nil
	}
	if rng == nil {
		rng = rand.New(rand.NewSource(time.Now().UnixNano()))
	}
	shuffled := make([]int64, n)
	copy(shuffled, accountIDs)
	rng.Shuffle(n, func(i, j int) { shuffled[i], shuffled[j] = shuffled[j], shuffled[i] })

	tasks := make([]staggeredTask, n)
	if window <= 0 {
		for i, id := range shuffled {
			tasks[i] = staggeredTask{AccountID: id, Delay: 0}
		}
		return tasks
	}

	if n == 1 {
		delay := time.Duration(0)
		if !immediateFirst {
			delay = time.Duration(rng.Int63n(int64(window) + 1))
		}
		tasks[0] = staggeredTask{AccountID: shuffled[0], Delay: delay}
		return tasks
	}

	step := window / time.Duration(n)
	if immediateFirst {
		firstCap := 2 * time.Second
		if step < firstCap {
			firstCap = step
		}
		firstDelay := time.Duration(0)
		if firstCap > 0 {
			firstDelay = time.Duration(rng.Int63n(int64(firstCap) + 1))
		}
		tasks[0] = staggeredTask{AccountID: shuffled[0], Delay: firstDelay}

		remStart := step
		remSpan := window - remStart
		remN := n - 1
		for i := 1; i < n; i++ {
			lo := remStart + (remSpan*time.Duration(i-1))/time.Duration(remN)
			hi := remStart + (remSpan*time.Duration(i))/time.Duration(remN)
			delay := lo
			if hi > lo {
				delay = lo + time.Duration(rng.Int63n(int64(hi-lo)+1))
			}
			tasks[i] = staggeredTask{AccountID: shuffled[i], Delay: delay}
		}
		return tasks
	}

	for i := 0; i < n; i++ {
		lo := (window * time.Duration(i)) / time.Duration(n)
		hi := (window * time.Duration(i+1)) / time.Duration(n)
		delay := lo
		if hi > lo {
			delay = lo + time.Duration(rng.Int63n(int64(hi-lo)+1))
		}
		tasks[i] = staggeredTask{AccountID: shuffled[i], Delay: delay}
	}
	return tasks
}

type quotaScheduler struct {
	mu sync.Mutex

	started bool
	notify  chan struct{}
	stopCh  chan struct{}

	running          bool
	runningSource    string
	runningBatchID   int64
	runningDone      int
	runningTotal     int
	runningStartedAt int64
	cancelActive     context.CancelFunc

	lastRunAt       int64
	lastRunSource   string
	lastRunOK       int
	lastRunErr      int
	lastScheduledAt int64
	nextRunAt       int64

	prevEnabled     bool
	prevIntervalMin int
	prevJitterSec   int

	nowFn            func() time.Time
	bootGrace        time.Duration
	enableGrace      time.Duration
	rng              *rand.Rand
	sleepFn          func(ctx context.Context, d time.Duration) bool
	listEnabledFn    func() []CookieAccount
	collectAccountFn func(a CookieAccount, now time.Time, batchID int64, source string) accountQuotaView
}

func defaultQuotaSleep(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}

func listEligibleQuotaAccounts() []CookieAccount {
	var out []CookieAccount
	for _, a := range accountList() {
		if a.Status == "enabled" && a.Cookie != "" {
			out = append(out, a)
		}
	}
	return out
}

func newQuotaScheduler() *quotaScheduler {
	return &quotaScheduler{
		notify:           make(chan struct{}, 1),
		stopCh:           make(chan struct{}),
		nowFn:            time.Now,
		bootGrace:        quotaBootGraceDelay,
		enableGrace:      quotaEnableGraceDelay,
		rng:              rand.New(rand.NewSource(time.Now().UnixNano())),
		sleepFn:          defaultQuotaSleep,
		listEnabledFn:    listEligibleQuotaAccounts,
		collectAccountFn: collectAccountQuota,
	}
}

var (
	globalQuotaSchedulerOnce sync.Once
	globalQuotaScheduler     = newQuotaScheduler()
)

func startQuotaScheduler() {
	globalQuotaSchedulerOnce.Do(func() {
		globalQuotaScheduler.start()
	})
}

func notifyQuotaScheduler() {
	globalQuotaScheduler.Notify()
}

func quotaSchedulerStatus() quotaSchedulerState {
	return globalQuotaScheduler.Status()
}

func triggerManualQuotaCollection() (manualCollectResult, error) {
	return globalQuotaScheduler.TriggerManual()
}

func (s *quotaScheduler) seedFromDB() {
	var ts int64
	var src string
	if err := getDB().QueryRow(`SELECT ts, source FROM quota_snapshots ORDER BY id DESC LIMIT 1`).Scan(&ts, &src); err == nil && ts > 0 {
		s.mu.Lock()
		if s.lastRunAt == 0 {
			s.lastRunAt = ts
			s.lastRunSource = src
		}
		s.mu.Unlock()
	}
	var schedTS int64
	if err := getDB().QueryRow(`SELECT COALESCE(MAX(ts), 0) FROM quota_snapshots WHERE source='scheduled'`).Scan(&schedTS); err == nil && schedTS > 0 {
		s.mu.Lock()
		if s.lastScheduledAt == 0 {
			s.lastScheduledAt = schedTS
		}
		s.mu.Unlock()
	}
}

func (s *quotaScheduler) start() {
	s.mu.Lock()
	if s.started {
		s.mu.Unlock()
		return
	}
	s.started = true
	rc := rtCfg()
	s.prevEnabled = rc.QuotaStatsEnabled
	s.prevIntervalMin = rc.QuotaStatsIntervalMin
	s.prevJitterSec = rc.QuotaStatsJitterSec
	s.mu.Unlock()

	s.seedFromDB()
	go s.loop()
}

func (s *quotaScheduler) stop() {
	s.mu.Lock()
	if s.cancelActive != nil {
		s.cancelActive()
		s.cancelActive = nil
	}
	select {
	case <-s.stopCh:
	default:
		close(s.stopCh)
	}
	s.mu.Unlock()
}

func (s *quotaScheduler) Notify() {
	rc := rtCfg()
	s.mu.Lock()
	enabledChanged := rc.QuotaStatsEnabled != s.prevEnabled
	intervalChanged := rc.QuotaStatsIntervalMin != s.prevIntervalMin
	jitterChanged := rc.QuotaStatsJitterSec != s.prevJitterSec
	if (!rc.QuotaStatsEnabled || intervalChanged || jitterChanged) && s.running && s.runningSource == "scheduled" && s.cancelActive != nil {
		logf("[quota_stats] 配置已变更，取消当前定时采集批次 #%d", s.runningBatchID)
		s.cancelActive()
		s.cancelActive = nil
	}
	if enabledChanged {
		if rc.QuotaStatsEnabled {
			logf("[quota_stats] 定时用量统计已开启：间隔 %d 分钟，随机偏移 %d 秒", rc.QuotaStatsIntervalMin, rc.QuotaStatsJitterSec)
		} else {
			logf("[quota_stats] 定时用量统计已关闭")
		}
	} else if intervalChanged || jitterChanged {
		logf("[quota_stats] 定时用量统计参数已热更新：开启=%v 间隔=%d分钟 随机偏移=%d秒",
			rc.QuotaStatsEnabled, rc.QuotaStatsIntervalMin, rc.QuotaStatsJitterSec)
	}
	s.prevEnabled = rc.QuotaStatsEnabled
	s.prevIntervalMin = rc.QuotaStatsIntervalMin
	s.prevJitterSec = rc.QuotaStatsJitterSec
	if !rc.QuotaStatsEnabled {
		s.nextRunAt = 0
	}
	s.mu.Unlock()

	select {
	case s.notify <- struct{}{}:
	default:
	}
}

func (s *quotaScheduler) Status() quotaSchedulerState {
	rc := rtCfg()
	s.mu.Lock()
	defer s.mu.Unlock()
	return quotaSchedulerState{
		Enabled:          rc.QuotaStatsEnabled,
		IntervalMin:      rc.QuotaStatsIntervalMin,
		JitterSec:        rc.QuotaStatsJitterSec,
		RetentionDays:    rc.QuotaStatsRetentionDays,
		Running:          s.running,
		RunningSource:    s.runningSource,
		RunningBatchID:   s.runningBatchID,
		RunningDone:      s.runningDone,
		RunningTotal:     s.runningTotal,
		RunningStartedAt: s.runningStartedAt,
		LastRunAt:        s.lastRunAt,
		LastRunSource:    s.lastRunSource,
		LastRunOK:        s.lastRunOK,
		LastRunErr:       s.lastRunErr,
		NextRunAt:        s.nextRunAt,
	}
}

func (s *quotaScheduler) computeNextDelay(rc RuntimeConfig, grace time.Duration) time.Duration {
	interval := time.Duration(rc.QuotaStatsIntervalMin) * time.Minute
	if interval <= 0 {
		interval = 60 * time.Minute
	}
	now := s.nowFn()
	s.mu.Lock()
	lastSched := s.lastScheduledAt
	s.mu.Unlock()

	if lastSched <= 0 {
		return grace
	}
	next := time.Unix(lastSched, 0).Add(interval)
	d := next.Sub(now)
	if d < grace {
		return grace
	}
	return d
}

func (s *quotaScheduler) loop() {
	var timer *time.Timer
	stopTimer := func() {
		if timer == nil {
			return
		}
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		timer = nil
	}
	defer stopTimer()

	grace := s.bootGrace
	for {
		rc := rtCfg()
		if !rc.QuotaStatsEnabled {
			stopTimer()
			s.mu.Lock()
			s.nextRunAt = 0
			s.mu.Unlock()
			select {
			case <-s.notify:
				grace = s.enableGrace
				continue
			case <-s.stopCh:
				return
			}
		}

		delay := s.computeNextDelay(rc, grace)
		nextAt := s.nowFn().Add(delay).Unix()
		s.mu.Lock()
		s.nextRunAt = nextAt
		s.mu.Unlock()

		stopTimer()
		timer = time.NewTimer(delay)
		select {
		case <-timer.C:
			timer = nil
			rcNow := rtCfg()
			if !rcNow.QuotaStatsEnabled {
				continue
			}
			window := effectiveScheduledJitter(rcNow.QuotaStatsIntervalMin, rcNow.QuotaStatsJitterSec)
			if s.runScheduledSync(window) {
				grace = s.enableGrace
			} else {
				// 已有采集批次在飞：拉长重试间隔，避免每 5 秒刷屏跳过日志。
				grace = 30 * time.Second
			}
		case <-s.notify:
			grace = s.enableGrace
			continue
		case <-s.stopCh:
			return
		}
	}
}

func (s *quotaScheduler) runScheduledSync(window time.Duration) bool {
	accts := s.listEnabledFn()
	if len(accts) == 0 {
		now := s.nowFn().Unix()
		s.mu.Lock()
		s.lastScheduledAt = now
		s.mu.Unlock()
		return true
	}
	ctx, cancel := context.WithCancel(context.Background())
	batchID := s.nowFn().UnixMilli()

	s.mu.Lock()
	if s.running {
		s.mu.Unlock()
		cancel()
		logf("[quota_stats] 跳过本轮定时采集：已有采集批次正在运行")
		return false
	}
	s.running = true
	s.runningSource = "scheduled"
	s.runningBatchID = batchID
	s.runningDone = 0
	s.runningTotal = len(accts)
	s.runningStartedAt = s.nowFn().Unix()
	s.cancelActive = cancel
	s.mu.Unlock()

	s.executeBatch(ctx, accts, batchID, "scheduled", window, false)
	cancel()
	return true
}

func (s *quotaScheduler) TriggerManual() (manualCollectResult, error) {
	accts := s.listEnabledFn()
	if len(accts) == 0 {
		return manualCollectResult{Started: false, Reason: "no enabled accounts"}, nil
	}
	rc := rtCfg()
	window := effectiveManualJitter(len(accts), rc.QuotaStatsJitterSec)
	batchID := s.nowFn().UnixMilli()
	ctx, cancel := context.WithCancel(context.Background())

	s.mu.Lock()
	if s.running {
		s.mu.Unlock()
		cancel()
		return manualCollectResult{}, errQuotaCollectRunning
	}
	s.running = true
	s.runningSource = "manual_batch"
	s.runningBatchID = batchID
	s.runningDone = 0
	s.runningTotal = len(accts)
	s.runningStartedAt = s.nowFn().Unix()
	s.cancelActive = cancel
	s.mu.Unlock()

	go func() {
		defer cancel()
		s.executeBatch(ctx, accts, batchID, "manual_batch", window, true)
	}()

	return manualCollectResult{
		Started:          true,
		BatchID:          batchID,
		Total:            len(accts),
		StaggerWindowSec: int(window.Seconds()),
	}, nil
}

func (s *quotaScheduler) executeBatch(ctx context.Context, accts []CookieAccount, batchID int64, source string, window time.Duration, immediateFirst bool) {
	byID := make(map[int64]CookieAccount, len(accts))
	ids := make([]int64, 0, len(accts))
	for _, a := range accts {
		byID[a.ID] = a
		ids = append(ids, a.ID)
	}

	s.mu.Lock()
	plan := planStaggeredOffsets(ids, window, immediateFirst, s.rng)
	s.mu.Unlock()

	logf("[quota_stats] 开始 %s 采集批次 #%d：%d 个账号，错峰窗口 %.0fs，最大并发 %d",
		source, batchID, len(plan), window.Seconds(), quotaCollectMaxConcurrency)

	sem := make(chan struct{}, quotaCollectMaxConcurrency)
	var (
		wg       sync.WaitGroup
		resMu    sync.Mutex
		okCount  int
		errCount int
	)

	for _, task := range plan {
		wg.Add(1)
		go func(tk staggeredTask) {
			defer wg.Done()
			if !s.sleepFn(ctx, tk.Delay) {
				return
			}
			select {
			case sem <- struct{}{}:
			case <-ctx.Done():
				return
			}
			defer func() { <-sem }()
			if ctx.Err() != nil {
				return
			}
			acct := byID[tk.AccountID]
			v := s.collectAccountFn(acct, s.nowFn(), batchID, source)
			resMu.Lock()
			if v.Error == "" {
				okCount++
			} else {
				errCount++
			}
			resMu.Unlock()

			s.mu.Lock()
			s.runningDone++
			s.mu.Unlock()
		}(task)
	}
	wg.Wait()

	finishedAt := s.nowFn().Unix()
	canceled := ctx.Err() != nil

	s.mu.Lock()
	s.running = false
	s.runningSource = ""
	s.runningBatchID = 0
	s.runningStartedAt = 0
	s.cancelActive = nil
	if !canceled || okCount > 0 || errCount > 0 {
		s.lastRunAt = finishedAt
		s.lastRunSource = source
		s.lastRunOK = okCount
		s.lastRunErr = errCount
	}
	if (source == "scheduled" && !canceled) || (source == "manual_batch" && !canceled && okCount > 0) {
		s.lastScheduledAt = finishedAt
	}
	s.mu.Unlock()

	if source == "manual_batch" && !canceled && okCount > 0 {
		select {
		case s.notify <- struct{}{}:
		default:
		}
	}

	if canceled {
		logf("[quota_stats] 批次 #%d (%s) 已取消：完成成功 %d / 失败 %d", batchID, source, okCount, errCount)
	} else {
		logf("[quota_stats] 完成采集批次 #%d (%s)：成功 %d / 失败 %d（共 %d）", batchID, source, okCount, errCount, len(plan))
	}
}
