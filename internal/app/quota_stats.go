package app

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"
)

// quotaForFn can be replaced in tests to avoid live upstream requests.
var quotaForFn = quotaFor

const (
	quotaHistoryMaxPoints = 240
	quotaCompareMaxAccts  = 12
	quotaCarryForwardSec  = 86400
)

type quotaSnapshot struct {
	ID               int64
	TS               int64
	BatchID          int64
	Source           string
	AccountID        int64
	AccountLabel     string
	Tier             int
	OK               bool
	Error            string
	Has5h            bool
	H5Remaining      float64
	H5Capacity       float64
	H5Used           float64
	H5UsedRatio      float64
	H5UsedPercent    float64
	H5ResetsAt       int64
	HasWeekly        bool
	WkRemaining      float64
	WkCapacity       float64
	WkUsed           float64
	WkUsedRatio      float64
	WkUsedPercent    float64
	WkResetsAt       int64
	HasCredits       bool
	CreditsRemaining float64
	BucketsJSON      string
}

type quotaWindowSummary struct {
	Remaining        float64 `json:"remaining"`
	Capacity         float64 `json:"capacity"`
	Used             float64 `json:"used"`
	UsedRatio        float64 `json:"used_ratio"`
	UsedPercent      float64 `json:"used_percent"`
	RemainingPercent float64 `json:"remaining_percent"`
	ResetsAt         int64   `json:"resets_at"`
	ResetsInSeconds  int64   `json:"resets_in_seconds"`
}

type quotaPoolWindowSummary struct {
	Accounts         int     `json:"accounts"`
	Remaining        float64 `json:"remaining"`
	Capacity         float64 `json:"capacity"`
	Used             float64 `json:"used"`
	UsedPercent      float64 `json:"used_percent"`
	RemainingPercent float64 `json:"remaining_percent"`
	EarliestResetAt  int64   `json:"earliest_reset_at"`
	LatestResetAt    int64   `json:"latest_reset_at"`
}

type quotaCreditsSummary struct {
	Remaining float64 `json:"remaining"`
}

type quotaPoolCreditsSummary struct {
	Accounts  int     `json:"accounts"`
	Remaining float64 `json:"remaining"`
}

type quotaPoolSummary struct {
	TotalAccounts       int                      `json:"total_accounts"`
	EnabledAccounts     int                      `json:"enabled_accounts"`
	CoveredAccounts     int                      `json:"covered_accounts"`
	HealthyAccounts     int                      `json:"healthy_accounts"`
	WarningAccounts     int                      `json:"warning_accounts"`
	ExhaustedAccounts   int                      `json:"exhausted_accounts"`
	ErrorAccounts       int                      `json:"error_accounts"`
	WorkspaceAccounts   int                      `json:"workspace_accounts"`
	UncollectedAccounts int                      `json:"uncollected_accounts"`
	LatestTS            int64                    `json:"latest_ts"`
	LatestSource        string                   `json:"latest_source"`
	H5                  quotaPoolWindowSummary   `json:"h5"`
	Weekly              quotaPoolWindowSummary   `json:"weekly"`
	Credits             quotaPoolCreditsSummary  `json:"credits"`
}

type quotaAccountSummary struct {
	AccountID   int64                `json:"account_id"`
	Label       string               `json:"label"`
	AuthUser    int                  `json:"authuser"`
	Status      string               `json:"status"`
	Tier        int                  `json:"tier"`
	TierName    string               `json:"tier_name"`
	Health      string               `json:"health"`
	HasSnapshot bool                 `json:"has_snapshot"`
	SnapshotTS  int64                `json:"snapshot_ts"`
	BatchID     int64                `json:"batch_id"`
	Source      string               `json:"source"`
	OK          bool                 `json:"ok"`
	Error       string               `json:"error,omitempty"`
	H5          *quotaWindowSummary  `json:"h5,omitempty"`
	Weekly      *quotaWindowSummary  `json:"weekly,omitempty"`
	Credits     *quotaCreditsSummary `json:"credits,omitempty"`
}

type quotaStatsSummaryResp struct {
	Now       int64                 `json:"now"`
	Pool      quotaPoolSummary      `json:"pool"`
	Accounts  []quotaAccountSummary `json:"accounts"`
	Scheduler quotaSchedulerState   `json:"scheduler"`
}

type quotaHistoryWindowPoint struct {
	Remaining        float64 `json:"remaining"`
	Capacity         float64 `json:"capacity"`
	Used             float64 `json:"used"`
	UsedPercent      float64 `json:"used_percent"`
	RemainingPercent float64 `json:"remaining_percent"`
	ResetsAt         int64   `json:"resets_at,omitempty"`
	Accounts         int     `json:"accounts,omitempty"`
}

type quotaHistoryPoint struct {
	TS           int64                    `json:"ts"`
	BatchID      int64                    `json:"batch_id,omitempty"`
	Source       string                   `json:"source,omitempty"`
	AccountCount int                      `json:"account_count"`
	ErrorCount   int                      `json:"error_count,omitempty"`
	H5           *quotaHistoryWindowPoint `json:"h5,omitempty"`
	Weekly       *quotaHistoryWindowPoint `json:"weekly,omitempty"`
	Credits      *float64                 `json:"credits,omitempty"`
}

type quotaHistoryAccountOption struct {
	AccountID     int64  `json:"account_id"`
	Label         string `json:"label"`
	Tier          int    `json:"tier"`
	TierName      string `json:"tier_name"`
	Status        string `json:"status"`
	SnapshotCount int    `json:"snapshot_count"`
}

type quotaHistoryAccountSeries struct {
	AccountID int64               `json:"account_id"`
	Label     string              `json:"label"`
	Tier      int                 `json:"tier"`
	TierName  string              `json:"tier_name"`
	Points    []quotaHistoryPoint `json:"points"`
}

type quotaStatsHistoryResp struct {
	Now               int64                       `json:"now"`
	Range             string                      `json:"range"`
	Mode              string                      `json:"mode"`
	AccountID         int64                       `json:"account_id,omitempty"`
	Series            []quotaHistoryPoint         `json:"series,omitempty"`
	AccountSeries     []quotaHistoryAccountSeries `json:"account_series,omitempty"`
	AvailableAccounts []quotaHistoryAccountOption `json:"available_accounts"`
}

func quotaTierName(tier int) string {
	switch {
	case tier == 6:
		return "Ultra"
	case tier == 1:
		return "Free"
	case tier == tierWorkspace:
		return "Workspace"
	case tier > 1:
		return fmt.Sprintf("Paid (T%d)", tier)
	default:
		return "Unknown"
	}
}

func round2(v float64) float64 {
	return math.Round(v*100) / 100
}

func clampPct(v float64) float64 {
	if v < 0 {
		return 0
	}
	if v > 100 {
		return 100
	}
	return round2(v)
}

func boolToInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

func isBatchQuotaSource(source string) bool {
	return source == "scheduled" || source == "manual_batch" || source == "api_quota"
}

func snapshotFromAccountQuotaView(v accountQuotaView, ts, batchID int64, source string) quotaSnapshot {
	if source == "" {
		source = "manual"
	}
	s := quotaSnapshot{
		TS:           ts,
		BatchID:      batchID,
		Source:       source,
		AccountID:    v.ID,
		AccountLabel: v.Label,
		Tier:         v.Tier,
		OK:           v.Error == "",
		Error:        truncate(v.Error, 400),
		BucketsJSON:  "[]",
	}
	if len(v.Buckets) > 0 {
		if b, err := json.Marshal(v.Buckets); err == nil {
			s.BucketsJSON = string(b)
		}
	}
	for _, b := range v.Buckets {
		switch b.Kind {
		case 1:
			s.Has5h = true
			s.H5Remaining = b.Remaining
			if b.Capacity != nil {
				s.H5Capacity = *b.Capacity
			}
			if s.H5Capacity > 0 {
				if u := s.H5Capacity - s.H5Remaining; u > 0 {
					s.H5Used = u
				}
			}
			if b.UsedRatio != nil {
				s.H5UsedRatio = *b.UsedRatio
			} else if s.H5Capacity > 0 {
				s.H5UsedRatio = s.H5Used / s.H5Capacity
			}
			if b.UsedPercent != nil {
				s.H5UsedPercent = round2(*b.UsedPercent)
			} else if s.H5Capacity > 0 {
				s.H5UsedPercent = round2((s.H5Used / s.H5Capacity) * 100)
			}
			s.H5ResetsAt = b.ResetsAt
		case 2:
			s.HasWeekly = true
			s.WkRemaining = b.Remaining
			if b.Capacity != nil {
				s.WkCapacity = *b.Capacity
			}
			if s.WkCapacity > 0 {
				if u := s.WkCapacity - s.WkRemaining; u > 0 {
					s.WkUsed = u
				}
			}
			if b.UsedRatio != nil {
				s.WkUsedRatio = *b.UsedRatio
			} else if s.WkCapacity > 0 {
				s.WkUsedRatio = s.WkUsed / s.WkCapacity
			}
			if b.UsedPercent != nil {
				s.WkUsedPercent = round2(*b.UsedPercent)
			} else if s.WkCapacity > 0 {
				s.WkUsedPercent = round2((s.WkUsed / s.WkCapacity) * 100)
			}
			s.WkResetsAt = b.ResetsAt
		case 6:
			s.HasCredits = true
			s.CreditsRemaining = b.Remaining
		}
	}
	return s
}

func insertQuotaSnapshot(s quotaSnapshot) error {
	if s.BucketsJSON == "" {
		s.BucketsJSON = "[]"
	}
	_, err := getDB().Exec(`INSERT INTO quota_snapshots (
		ts, batch_id, source, account_id, account_label, tier, ok, error,
		has_5h, h5_remaining, h5_capacity, h5_used, h5_used_ratio, h5_used_percent, h5_resets_at,
		has_weekly, wk_remaining, wk_capacity, wk_used, wk_used_ratio, wk_used_percent, wk_resets_at,
		has_credits, credits_remaining, buckets_json
	) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		s.TS, s.BatchID, s.Source, s.AccountID, s.AccountLabel, s.Tier, boolToInt(s.OK), s.Error,
		boolToInt(s.Has5h), s.H5Remaining, s.H5Capacity, s.H5Used, s.H5UsedRatio, s.H5UsedPercent, s.H5ResetsAt,
		boolToInt(s.HasWeekly), s.WkRemaining, s.WkCapacity, s.WkUsed, s.WkUsedRatio, s.WkUsedPercent, s.WkResetsAt,
		boolToInt(s.HasCredits), s.CreditsRemaining, s.BucketsJSON,
	)
	if err != nil {
		logf("[quota_stats] 写入用量快照失败 (account #%d): %v", s.AccountID, err)
	}
	return err
}

func quotaSnapshotRetentionSweep() {
	days := rtCfg().QuotaStatsRetentionDays
	if days <= 0 {
		return
	}
	cutoff := time.Now().Unix() - int64(days)*86400
	res, err := getDB().Exec(`DELETE FROM quota_snapshots WHERE ts < ?`, cutoff)
	if err != nil {
		logf("[quota_stats] 清理过期快照失败: %v", err)
		return
	}
	n, _ := res.RowsAffected()
	if n > 0 {
		logf("[quota_stats] 已清理 %d 条过期用量快照（保留 %d 天）", n, days)
	}
}

func collectAccountQuota(a CookieAccount, now time.Time, batchID int64, source string) accountQuotaView {
	v := quotaForFn(a, now)
	if v.ID == 0 {
		v.ID = a.ID
	}
	if v.Label == "" {
		v.Label = accountDisplayName(&a)
	}
	snap := snapshotFromAccountQuotaView(v, now.Unix(), batchID, source)
	_ = insertQuotaSnapshot(snap)
	return v
}

// archiveUsageBody archives a raw jSf9Qc response already fetched by another path (e.g. strict_model).
func archiveUsageBody(a CookieAccount, body string, now time.Time, batchID int64, source string) {
	v := accountQuotaView{ID: a.ID, Label: accountDisplayName(&a), Buckets: []quotaBucket{}}
	tier, err := parseTierPayload(body)
	if err != nil {
		v.Error = err.Error()
	} else if tier == tierWorkspace {
		v.Tier = tier
		v.Error = "Workspace account: Gemini does not report usage limits for it (jSf9Qc 1007)"
	} else {
		v.Tier, v.Buckets = parseQuotaBuckets(body, now)
		if v.Buckets == nil {
			v.Buckets = []quotaBucket{}
		}
	}
	snap := snapshotFromAccountQuotaView(v, now.Unix(), batchID, source)
	_ = insertQuotaSnapshot(snap)
}

func scanQuotaSnapshotRow(scan func(...any) error) (quotaSnapshot, error) {
	var s quotaSnapshot
	var okInt, has5h, hasWk, hasCred int
	err := scan(
		&s.ID, &s.TS, &s.BatchID, &s.Source, &s.AccountID, &s.AccountLabel, &s.Tier, &okInt, &s.Error,
		&has5h, &s.H5Remaining, &s.H5Capacity, &s.H5Used, &s.H5UsedRatio, &s.H5UsedPercent, &s.H5ResetsAt,
		&hasWk, &s.WkRemaining, &s.WkCapacity, &s.WkUsed, &s.WkUsedRatio, &s.WkUsedPercent, &s.WkResetsAt,
		&hasCred, &s.CreditsRemaining,
	)
	if err != nil {
		return s, err
	}
	s.OK = okInt == 1
	s.Has5h = has5h == 1
	s.HasWeekly = hasWk == 1
	s.HasCredits = hasCred == 1
	return s, nil
}

const quotaSnapshotSelectCols = `id, ts, batch_id, source, account_id, account_label, tier, ok, error,
	has_5h, h5_remaining, h5_capacity, h5_used, h5_used_ratio, h5_used_percent, h5_resets_at,
	has_weekly, wk_remaining, wk_capacity, wk_used, wk_used_ratio, wk_used_percent, wk_resets_at,
	has_credits, credits_remaining`

func buildQuotaWindowSummary(rem, capVal, used, ratio, pct float64, resetsAt, nowUnix int64) *quotaWindowSummary {
	remPct := 0.0
	if capVal > 0 {
		remPct = clampPct((rem / capVal) * 100)
	} else {
		remPct = clampPct(100 - pct)
	}
	resetsIn := int64(0)
	if resetsAt > nowUnix {
		resetsIn = resetsAt - nowUnix
	}
	return &quotaWindowSummary{
		Remaining:        round2(rem),
		Capacity:         round2(capVal),
		Used:             round2(used),
		UsedRatio:        ratio,
		UsedPercent:      round2(pct),
		RemainingPercent: remPct,
		ResetsAt:         resetsAt,
		ResetsInSeconds:  resetsIn,
	}
}

func classifySnapshotHealth(hasSnap bool, s quotaSnapshot) string {
	if !hasSnap {
		return "uncollected"
	}
	if !s.OK {
		if s.Tier == tierWorkspace {
			return "workspace"
		}
		return "error"
	}
	if (s.Has5h && (s.H5Remaining <= 0 || s.H5UsedPercent >= 99)) ||
		(s.HasWeekly && (s.WkRemaining <= 0 || s.WkUsedPercent >= 99)) {
		return "exhausted"
	}
	if (s.Has5h && s.H5UsedPercent >= 80) || (s.HasWeekly && s.WkUsedPercent >= 80) {
		return "warning"
	}
	return "healthy"
}

func latestQuotaSnapshotsByAccount() map[int64]quotaSnapshot {
	out := map[int64]quotaSnapshot{}
	rows, err := getDB().Query(`SELECT q.id, q.ts, q.batch_id, q.source, q.account_id, q.account_label, q.tier, q.ok, q.error,
		q.has_5h, q.h5_remaining, q.h5_capacity, q.h5_used, q.h5_used_ratio, q.h5_used_percent, q.h5_resets_at,
		q.has_weekly, q.wk_remaining, q.wk_capacity, q.wk_used, q.wk_used_ratio, q.wk_used_percent, q.wk_resets_at,
		q.has_credits, q.credits_remaining
		FROM quota_snapshots q
		INNER JOIN (SELECT account_id, MAX(id) AS max_id FROM quota_snapshots GROUP BY account_id) m
		ON q.id = m.max_id`)
	if err != nil {
		logf("[quota_stats] 读取最新快照失败: %v", err)
		return out
	}
	defer rows.Close()
	for rows.Next() {
		s, err := scanQuotaSnapshotRow(rows.Scan)
		if err != nil {
			continue
		}
		out[s.AccountID] = s
	}
	return out
}

func finalizePoolWindow(w *quotaPoolWindowSummary, pctSum float64) {
	w.Remaining = round2(w.Remaining)
	w.Capacity = round2(w.Capacity)
	w.Used = round2(w.Used)
	if w.Capacity > 0 {
		w.UsedPercent = round2((w.Used / w.Capacity) * 100)
		w.RemainingPercent = round2((w.Remaining / w.Capacity) * 100)
	} else if w.Accounts > 0 {
		w.UsedPercent = round2(pctSum / float64(w.Accounts))
		w.RemainingPercent = clampPct(100 - w.UsedPercent)
	}
}

func buildQuotaStatsSummary(now time.Time) quotaStatsSummaryResp {
	nowUnix := now.Unix()
	allAccounts := accountList()
	latest := latestQuotaSnapshotsByAccount()

	resp := quotaStatsSummaryResp{
		Now:       nowUnix,
		Accounts:  []quotaAccountSummary{},
		Scheduler: quotaSchedulerStatus(),
	}
	resp.Pool.TotalAccounts = len(allAccounts)

	var h5PctSum, wkPctSum float64
	for _, a := range allAccounts {
		if a.Status != "enabled" {
			continue
		}
		resp.Pool.EnabledAccounts++
		s, hasSnap := latest[a.ID]
		health := classifySnapshotHealth(hasSnap, s)
		item := quotaAccountSummary{
			AccountID:   a.ID,
			Label:       accountDisplayName(&a),
			AuthUser:    a.AuthUser,
			Status:      a.Status,
			TierName:    quotaTierName(0),
			Health:      health,
			HasSnapshot: hasSnap,
		}
		if hasSnap {
			item.Tier = s.Tier
			item.TierName = quotaTierName(s.Tier)
			item.SnapshotTS = s.TS
			item.BatchID = s.BatchID
			item.Source = s.Source
			item.OK = s.OK
			item.Error = s.Error
			if s.TS > resp.Pool.LatestTS {
				resp.Pool.LatestTS = s.TS
				resp.Pool.LatestSource = s.Source
			}
			if s.OK {
				resp.Pool.CoveredAccounts++
				if s.Has5h {
					item.H5 = buildQuotaWindowSummary(s.H5Remaining, s.H5Capacity, s.H5Used, s.H5UsedRatio, s.H5UsedPercent, s.H5ResetsAt, nowUnix)
					resp.Pool.H5.Accounts++
					resp.Pool.H5.Remaining += s.H5Remaining
					resp.Pool.H5.Capacity += s.H5Capacity
					resp.Pool.H5.Used += s.H5Used
					h5PctSum += s.H5UsedPercent
					if s.H5ResetsAt > 0 && (resp.Pool.H5.EarliestResetAt == 0 || s.H5ResetsAt < resp.Pool.H5.EarliestResetAt) {
						resp.Pool.H5.EarliestResetAt = s.H5ResetsAt
					}
					if s.H5ResetsAt > resp.Pool.H5.LatestResetAt {
						resp.Pool.H5.LatestResetAt = s.H5ResetsAt
					}
				}
				if s.HasWeekly {
					item.Weekly = buildQuotaWindowSummary(s.WkRemaining, s.WkCapacity, s.WkUsed, s.WkUsedRatio, s.WkUsedPercent, s.WkResetsAt, nowUnix)
					resp.Pool.Weekly.Accounts++
					resp.Pool.Weekly.Remaining += s.WkRemaining
					resp.Pool.Weekly.Capacity += s.WkCapacity
					resp.Pool.Weekly.Used += s.WkUsed
					wkPctSum += s.WkUsedPercent
					if s.WkResetsAt > 0 && (resp.Pool.Weekly.EarliestResetAt == 0 || s.WkResetsAt < resp.Pool.Weekly.EarliestResetAt) {
						resp.Pool.Weekly.EarliestResetAt = s.WkResetsAt
					}
					if s.WkResetsAt > resp.Pool.Weekly.LatestResetAt {
						resp.Pool.Weekly.LatestResetAt = s.WkResetsAt
					}
				}
				if s.HasCredits {
					item.Credits = &quotaCreditsSummary{Remaining: round2(s.CreditsRemaining)}
					resp.Pool.Credits.Accounts++
					resp.Pool.Credits.Remaining += s.CreditsRemaining
				}
			}
		}

		switch health {
		case "healthy":
			resp.Pool.HealthyAccounts++
		case "warning":
			resp.Pool.WarningAccounts++
		case "exhausted":
			resp.Pool.ExhaustedAccounts++
		case "error":
			resp.Pool.ErrorAccounts++
		case "workspace":
			resp.Pool.WorkspaceAccounts++
		default:
			resp.Pool.UncollectedAccounts++
		}
		resp.Accounts = append(resp.Accounts, item)
	}

	finalizePoolWindow(&resp.Pool.H5, h5PctSum)
	finalizePoolWindow(&resp.Pool.Weekly, wkPctSum)
	resp.Pool.Credits.Remaining = round2(resp.Pool.Credits.Remaining)
	return resp
}

func downsamplePoints[T any](pts []T, maxPoints int) []T {
	if maxPoints <= 2 || len(pts) <= maxPoints {
		return pts
	}
	out := make([]T, maxPoints)
	last := len(pts) - 1
	out[0] = pts[0]
	out[maxPoints-1] = pts[last]
	for i := 1; i < maxPoints-1; i++ {
		idx := (i * last) / (maxPoints - 1)
		out[i] = pts[idx]
	}
	return out
}

func snapshotToHistoryPoint(s quotaSnapshot) quotaHistoryPoint {
	pt := quotaHistoryPoint{
		TS:           s.TS,
		BatchID:      s.BatchID,
		Source:       s.Source,
		AccountCount: 1,
	}
	if s.Has5h {
		remPct := clampPct(100 - s.H5UsedPercent)
		if s.H5Capacity > 0 {
			remPct = clampPct((s.H5Remaining / s.H5Capacity) * 100)
		}
		pt.H5 = &quotaHistoryWindowPoint{
			Remaining:        round2(s.H5Remaining),
			Capacity:         round2(s.H5Capacity),
			Used:             round2(s.H5Used),
			UsedPercent:      round2(s.H5UsedPercent),
			RemainingPercent: remPct,
			ResetsAt:         s.H5ResetsAt,
			Accounts:         1,
		}
	}
	if s.HasWeekly {
		remPct := clampPct(100 - s.WkUsedPercent)
		if s.WkCapacity > 0 {
			remPct = clampPct((s.WkRemaining / s.WkCapacity) * 100)
		}
		pt.Weekly = &quotaHistoryWindowPoint{
			Remaining:        round2(s.WkRemaining),
			Capacity:         round2(s.WkCapacity),
			Used:             round2(s.WkUsed),
			UsedPercent:      round2(s.WkUsedPercent),
			RemainingPercent: remPct,
			ResetsAt:         s.WkResetsAt,
			Accounts:         1,
		}
	}
	if s.HasCredits {
		c := round2(s.CreditsRemaining)
		pt.Credits = &c
	}
	return pt
}

func aggregateHistoryPoint(ts, batchID int64, source string, snaps []quotaSnapshot, errCount int) (quotaHistoryPoint, bool) {
	pt := quotaHistoryPoint{
		TS:         ts,
		BatchID:    batchID,
		Source:     source,
		ErrorCount: errCount,
	}
	var (
		h5N, wkN, credN                 int
		h5Rem, h5Cap, h5Used, h5PctSum  float64
		wkRem, wkCap, wkUsed, wkPctSum  float64
		credRem                         float64
		h5Reset, wkReset                int64
	)
	for _, s := range snaps {
		if !s.OK {
			continue
		}
		pt.AccountCount++
		if s.Has5h {
			h5N++
			h5Rem += s.H5Remaining
			h5Cap += s.H5Capacity
			h5Used += s.H5Used
			h5PctSum += s.H5UsedPercent
			if s.H5ResetsAt > 0 && (h5Reset == 0 || s.H5ResetsAt < h5Reset) {
				h5Reset = s.H5ResetsAt
			}
		}
		if s.HasWeekly {
			wkN++
			wkRem += s.WkRemaining
			wkCap += s.WkCapacity
			wkUsed += s.WkUsed
			wkPctSum += s.WkUsedPercent
			if s.WkResetsAt > 0 && (wkReset == 0 || s.WkResetsAt < wkReset) {
				wkReset = s.WkResetsAt
			}
		}
		if s.HasCredits {
			credN++
			credRem += s.CreditsRemaining
		}
	}
	if pt.AccountCount == 0 {
		return pt, false
	}
	if h5N > 0 {
		usedPct, remPct := 0.0, 0.0
		if h5Cap > 0 {
			usedPct = round2((h5Used / h5Cap) * 100)
			remPct = round2((h5Rem / h5Cap) * 100)
		} else {
			usedPct = round2(h5PctSum / float64(h5N))
			remPct = clampPct(100 - usedPct)
		}
		pt.H5 = &quotaHistoryWindowPoint{
			Remaining:        round2(h5Rem),
			Capacity:         round2(h5Cap),
			Used:             round2(h5Used),
			UsedPercent:      usedPct,
			RemainingPercent: remPct,
			ResetsAt:         h5Reset,
			Accounts:         h5N,
		}
	}
	if wkN > 0 {
		usedPct, remPct := 0.0, 0.0
		if wkCap > 0 {
			usedPct = round2((wkUsed / wkCap) * 100)
			remPct = round2((wkRem / wkCap) * 100)
		} else {
			usedPct = round2(wkPctSum / float64(wkN))
			remPct = clampPct(100 - usedPct)
		}
		pt.Weekly = &quotaHistoryWindowPoint{
			Remaining:        round2(wkRem),
			Capacity:         round2(wkCap),
			Used:             round2(wkUsed),
			UsedPercent:      usedPct,
			RemainingPercent: remPct,
			ResetsAt:         wkReset,
			Accounts:         wkN,
		}
	}
	if credN > 0 {
		c := round2(credRem)
		pt.Credits = &c
	}
	return pt, true
}

func availableQuotaHistoryAccounts() []quotaHistoryAccountOption {
	byID := map[int64]*quotaHistoryAccountOption{}
	for _, a := range accountList() {
		if a.Status != "enabled" {
			continue
		}
		byID[a.ID] = &quotaHistoryAccountOption{
			AccountID: a.ID,
			Label:     accountDisplayName(&a),
			TierName:  quotaTierName(0),
			Status:    a.Status,
		}
	}
	rows, err := getDB().Query(`SELECT account_id, COUNT(*), MAX(id) FROM quota_snapshots GROUP BY account_id`)
	if err == nil {
		type histStat struct {
			id    int64
			count int
			maxID int64
		}
		var stats []histStat
		for rows.Next() {
			var st histStat
			if rows.Scan(&st.id, &st.count, &st.maxID) == nil {
				stats = append(stats, st)
			}
		}
		rows.Close()
		for _, st := range stats {
			var label string
			var tier int
			_ = getDB().QueryRow(`SELECT account_label, tier FROM quota_snapshots WHERE id=?`, st.maxID).Scan(&label, &tier)
			opt, exists := byID[st.id]
			if !exists {
				if label == "" {
					label = fmt.Sprintf("#%d", st.id)
				}
				opt = &quotaHistoryAccountOption{
					AccountID: st.id,
					Label:     label,
					Status:    "archived",
				}
				byID[st.id] = opt
			}
			opt.SnapshotCount = st.count
			if tier != 0 {
				opt.Tier = tier
				opt.TierName = quotaTierName(tier)
			}
		}
	}
	out := make([]quotaHistoryAccountOption, 0, len(byID))
	for _, opt := range byID {
		out = append(out, *opt)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].AccountID < out[j].AccountID })
	return out
}

func queryAccountHistoryPoints(accountID, since, nowUnix int64) []quotaHistoryPoint {
	q := `SELECT ` + quotaSnapshotSelectCols + ` FROM quota_snapshots WHERE account_id=? AND ok=1 AND ts <= ?`
	args := []any{accountID, nowUnix}
	if since > 0 {
		q += ` AND ts >= ?`
		args = append(args, since)
	}
	q += ` ORDER BY ts ASC, id ASC`
	rows, err := getDB().Query(q, args...)
	if err != nil {
		logf("[quota_stats] 读取账号 #%d 历史失败: %v", accountID, err)
		return []quotaHistoryPoint{}
	}
	defer rows.Close()
	pts := []quotaHistoryPoint{}
	for rows.Next() {
		s, err := scanQuotaSnapshotRow(rows.Scan)
		if err != nil {
			continue
		}
		pts = append(pts, snapshotToHistoryPoint(s))
	}
	return downsamplePoints(pts, quotaHistoryMaxPoints)
}

func parseQuotaRange(rng string, nowUnix int64) (string, int64) {
	switch strings.ToLower(strings.TrimSpace(rng)) {
	case "7d":
		return "7d", nowUnix - 7*86400
	case "30d":
		return "30d", nowUnix - 30*86400
	case "all":
		return "all", 0
	default:
		return "24h", nowUnix - 86400
	}
}

func buildPoolHistorySeries(since, nowUnix int64) []quotaHistoryPoint {
	lastOK := map[int64]quotaSnapshot{}
	if since > 0 {
		seedSince := since - quotaCarryForwardSec
		rows, err := getDB().Query(`SELECT q.id, q.ts, q.batch_id, q.source, q.account_id, q.account_label, q.tier, q.ok, q.error,
			q.has_5h, q.h5_remaining, q.h5_capacity, q.h5_used, q.h5_used_ratio, q.h5_used_percent, q.h5_resets_at,
			q.has_weekly, q.wk_remaining, q.wk_capacity, q.wk_used, q.wk_used_ratio, q.wk_used_percent, q.wk_resets_at,
			q.has_credits, q.credits_remaining
			FROM quota_snapshots q
			INNER JOIN (
				SELECT account_id, MAX(id) AS max_id
				FROM quota_snapshots
				WHERE ok=1 AND ts >= ? AND ts < ?
				GROUP BY account_id
			) m ON q.id = m.max_id`, seedSince, since)
		if err == nil {
			for rows.Next() {
				if s, err := scanQuotaSnapshotRow(rows.Scan); err == nil {
					lastOK[s.AccountID] = s
				}
			}
			rows.Close()
		}
	}

	q := `SELECT ` + quotaSnapshotSelectCols + ` FROM quota_snapshots WHERE ts <= ?`
	args := []any{nowUnix}
	if since > 0 {
		q += ` AND ts >= ?`
		args = append(args, since)
	}
	q += ` ORDER BY ts ASC, id ASC`

	rows, err := getDB().Query(q, args...)
	if err != nil {
		logf("[quota_stats] 读取号池历史失败: %v", err)
		return []quotaHistoryPoint{}
	}
	defer rows.Close()

	type historyEvent struct {
		ts      int64
		order   int
		batchID int64
		source  string
		isBatch bool
		rows    []quotaSnapshot
	}

	var events []*historyEvent
	batchMap := map[int64]*historyEvent{}
	order := 0

	for rows.Next() {
		s, err := scanQuotaSnapshotRow(rows.Scan)
		if err != nil {
			continue
		}
		if s.BatchID > 0 && isBatchQuotaSource(s.Source) {
			ev, exists := batchMap[s.BatchID]
			if !exists {
				ev = &historyEvent{
					ts:      s.TS,
					order:   order,
					batchID: s.BatchID,
					source:  s.Source,
					isBatch: true,
				}
				order++
				batchMap[s.BatchID] = ev
				events = append(events, ev)
			}
			if s.TS > ev.ts {
				ev.ts = s.TS
			}
			ev.rows = append(ev.rows, s)
		} else {
			events = append(events, &historyEvent{
				ts:      s.TS,
				order:   order,
				batchID: s.BatchID,
				source:  s.Source,
				isBatch: false,
				rows:    []quotaSnapshot{s},
			})
			order++
		}
	}

	sort.Slice(events, func(i, j int) bool {
		if events[i].ts != events[j].ts {
			return events[i].ts < events[j].ts
		}
		return events[i].order < events[j].order
	})

	pts := make([]quotaHistoryPoint, 0, len(events))
	for _, ev := range events {
		if ev.isBatch {
			var okRows []quotaSnapshot
			errCount := 0
			for _, s := range ev.rows {
				if s.OK {
					okRows = append(okRows, s)
					lastOK[s.AccountID] = s
				} else {
					errCount++
				}
			}
			if pt, ok := aggregateHistoryPoint(ev.ts, ev.batchID, ev.source, okRows, errCount); ok {
				pts = append(pts, pt)
			}
			continue
		}

		// Single-account refresh: update carry-forward state, then sum active recent accounts.
		s := ev.rows[0]
		errCount := 0
		if s.OK {
			lastOK[s.AccountID] = s
		} else {
			errCount = 1
		}
		cutoff := ev.ts - quotaCarryForwardSec
		var active []quotaSnapshot
		for _, snap := range lastOK {
			if snap.TS >= cutoff {
				active = append(active, snap)
			}
		}
		if pt, ok := aggregateHistoryPoint(ev.ts, ev.batchID, ev.source, active, errCount); ok {
			pts = append(pts, pt)
		}
	}

	return downsamplePoints(pts, quotaHistoryMaxPoints)
}

func buildQuotaStatsHistory(now time.Time, rangeStr string, accountID int64, accountIDs []int64) quotaStatsHistoryResp {
	nowUnix := now.Unix()
	rng, since := parseQuotaRange(rangeStr, nowUnix)
	avail := availableQuotaHistoryAccounts()
	availByID := map[int64]quotaHistoryAccountOption{}
	for _, a := range avail {
		availByID[a.AccountID] = a
	}

	resp := quotaStatsHistoryResp{
		Now:               nowUnix,
		Range:             rng,
		AvailableAccounts: avail,
	}

	if accountID > 0 {
		resp.Mode = "single"
		resp.AccountID = accountID
		resp.Series = queryAccountHistoryPoints(accountID, since, nowUnix)
		return resp
	}

	if len(accountIDs) > 0 {
		resp.Mode = "compare"
		seen := map[int64]bool{}
		var dedup []int64
		for _, id := range accountIDs {
			if id <= 0 || seen[id] {
				continue
			}
			seen[id] = true
			dedup = append(dedup, id)
			if len(dedup) >= quotaCompareMaxAccts {
				break
			}
		}
		resp.AccountSeries = make([]quotaHistoryAccountSeries, 0, len(dedup))
		for _, id := range dedup {
			label := fmt.Sprintf("#%d", id)
			tier := 0
			tierName := quotaTierName(0)
			if opt, ok := availByID[id]; ok {
				label = opt.Label
				tier = opt.Tier
				tierName = opt.TierName
			}
			resp.AccountSeries = append(resp.AccountSeries, quotaHistoryAccountSeries{
				AccountID: id,
				Label:     label,
				Tier:      tier,
				TierName:  tierName,
				Points:    queryAccountHistoryPoints(id, since, nowUnix),
			})
		}
		return resp
	}

	resp.Mode = "pool"
	resp.Series = buildPoolHistorySeries(since, nowUnix)
	return resp
}

// ─── Admin HTTP handlers ────────────────────────────────────────────────────

func handleAdminQuotaStatsSummary(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeJSON(w, 405, map[string]string{"error": "method not allowed"})
		return
	}
	writeJSON(w, 200, buildQuotaStatsSummary(time.Now()))
}

func handleAdminQuotaStatsHistory(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeJSON(w, 405, map[string]string{"error": "method not allowed"})
		return
	}
	q := r.URL.Query()
	rng := q.Get("range")
	var accountID int64
	if raw := strings.TrimSpace(q.Get("account_id")); raw != "" {
		id, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || id < 0 {
			writeJSON(w, 400, map[string]string{"error": "bad account_id"})
			return
		}
		accountID = id
	}
	var accountIDs []int64
	if raw := strings.TrimSpace(q.Get("account_ids")); raw != "" {
		for _, part := range strings.Split(raw, ",") {
			part = strings.TrimSpace(part)
			if part == "" {
				continue
			}
			id, err := strconv.ParseInt(part, 10, 64)
			if err != nil || id <= 0 {
				writeJSON(w, 400, map[string]string{"error": "bad account_ids"})
				return
			}
			accountIDs = append(accountIDs, id)
		}
	}
	writeJSON(w, 200, buildQuotaStatsHistory(time.Now(), rng, accountID, accountIDs))
}

func handleAdminQuotaStatsStatus(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeJSON(w, 405, map[string]string{"error": "method not allowed"})
		return
	}
	writeJSON(w, 200, map[string]any{
		"now":       time.Now().Unix(),
		"scheduler": quotaSchedulerStatus(),
	})
}

func handleAdminQuotaStatsCollect(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, 405, map[string]string{"error": "method not allowed"})
		return
	}
	var req struct {
		AccountID int64 `json:"account_id"`
	}
	if r.Body != nil {
		body, _ := io.ReadAll(io.LimitReader(r.Body, 1<<16))
		if strings.TrimSpace(string(body)) != "" {
			if err := json.Unmarshal(body, &req); err != nil {
				writeJSON(w, 400, map[string]string{"error": "bad json"})
				return
			}
		}
	}

	if req.AccountID > 0 {
		a := accountByID(req.AccountID)
		if a == nil {
			writeJSON(w, 404, map[string]string{"error": "account not found"})
			return
		}
		if strings.TrimSpace(a.Cookie) == "" {
			writeJSON(w, 400, map[string]string{"error": "account cookie is empty"})
			return
		}
		now := time.Now()
		v := collectAccountQuota(*a, now, now.UnixMilli(), "manual_single")
		writeJSON(w, 200, map[string]any{
			"ok":          v.Error == "",
			"account":     v,
			"snapshot_ts": now.Unix(),
		})
		return
	}

	res, err := triggerManualQuotaCollection()
	if errors.Is(err, errQuotaCollectRunning) {
		writeJSON(w, 409, map[string]any{
			"error":     "采集任务正在进行中，请稍后再试",
			"scheduler": quotaSchedulerStatus(),
		})
		return
	}
	if err != nil {
		writeJSON(w, 500, map[string]string{"error": err.Error()})
		return
	}
	if !res.Started {
		writeJSON(w, 200, map[string]any{
			"started":   false,
			"reason":    res.Reason,
			"scheduler": quotaSchedulerStatus(),
		})
		return
	}
	writeJSON(w, 200, map[string]any{
		"started":            true,
		"batch_id":           res.BatchID,
		"total":              res.Total,
		"stagger_window_sec": res.StaggerWindowSec,
		"scheduler":          quotaSchedulerStatus(),
	})
}
