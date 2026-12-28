package app

import (
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"
)

const (
	hdrGW2AAccount     = "X-GW2A-Account"
	hdrGW2AConvAction  = "X-GW2A-Conv-Action"
	hdrGW2AConvID      = "X-GW2A-Conv-ID"
	hdrGW2AConvTurns   = "X-GW2A-Conv-Turns"
	hdrGW2ACacheTokens = "X-GW2A-Cache-Tokens"
)

// gw2aTelemetry holds non-secret per-request routing & conversation metadata
// attached as internal HTTP response headers for gw2a-shield observability.
// Never store cookies, tokens, API keys, or prompt/response text here.
type gw2aTelemetry struct {
	Account     string // non-secret pool label (e.g. "05-10810", "#4", or "anonymous")
	ConvAction  string // "new" | "reuse" | "rollover" | "stateless"
	ConvID      string // short prefix (first 12 chars of cid), or "" when stateless
	ConvTurns   int    // 1-based turn count on multi_turn, 0 when stateless
	CacheTokens int    // non-streaming cached prompt tokens when known pre-write
}

// telemetrySink collects the latest gw2aTelemetry thread-safely before the HTTP
// response header is committed, avoiding any race between upstream callbacks
// and stream keepalive pings.
type telemetrySink struct {
	mu  sync.Mutex
	val gw2aTelemetry
	set bool
}

func newTelemetrySink() *telemetrySink {
	return &telemetrySink{}
}

func (s *telemetrySink) Update(t gw2aTelemetry) {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.val = t
	s.set = true
	s.mu.Unlock()
}

func (s *telemetrySink) Snapshot() (gw2aTelemetry, bool) {
	if s == nil {
		return gw2aTelemetry{}, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.val, s.set
}

func sanitizeHeaderValue(v string) string {
	v = strings.TrimSpace(v)
	if v == "" {
		return ""
	}
	return strings.Map(func(r rune) rune {
		if r == '\r' || r == '\n' || r < 0x20 || r == 0x7f {
			return -1
		}
		return r
	}, v)
}

func shortConvID(cid string) string {
	cid = sanitizeHeaderValue(cid)
	if len(cid) > 12 {
		return cid[:12]
	}
	return cid
}

func telemetryAccountName(accountID int64, accountLabel string) string {
	if lbl := sanitizeHeaderValue(accountLabel); lbl != "" {
		return lbl
	}
	if accountID > 0 {
		if a := accountByID(accountID); a != nil {
			return sanitizeHeaderValue(accountDisplayName(a))
		}
		return fmt.Sprintf("#%d", accountID)
	}
	return "anonymous"
}

func telemetryFromResult(res *StreamResult, prompt string, includeCache bool) gw2aTelemetry {
	t := gw2aTelemetry{
		Account:    "anonymous",
		ConvAction: "stateless",
	}
	if res == nil {
		return t
	}
	t.Account = telemetryAccountName(res.AccountID, res.AccountLabel)
	if res.ConvAction != "" {
		t.ConvAction = res.ConvAction
	}
	if t.ConvAction == "stateless" {
		t.ConvID = ""
		t.ConvTurns = 0
	} else {
		t.ConvID = shortConvID(res.ConvCID)
		t.ConvTurns = res.ConvTurns
	}
	if includeCache {
		t.CacheTokens = effectiveCachedTokens(res.CachedPromptTokens, countTokens(prompt))
	}
	return t
}

// writeTelemetryHeaders sets the internal X-GW2A-* headers on w before status
// is committed. includeCache must be false for streaming responses so SSE is
// never buffered waiting for final usage calculation.
func writeTelemetryHeaders(w http.ResponseWriter, t gw2aTelemetry, includeCache bool) {
	if w == nil {
		return
	}
	acct := sanitizeHeaderValue(t.Account)
	if acct == "" {
		acct = "anonymous"
	}
	action := sanitizeHeaderValue(t.ConvAction)
	if action == "" {
		action = "stateless"
	}
	cid := ""
	turns := 0
	if action != "stateless" {
		cid = shortConvID(t.ConvID)
		turns = t.ConvTurns
		if turns < 0 {
			turns = 0
		}
	}
	h := w.Header()
	h.Set(hdrGW2AAccount, acct)
	h.Set(hdrGW2AConvAction, action)
	h.Set(hdrGW2AConvID, cid)
	h.Set(hdrGW2AConvTurns, strconv.Itoa(turns))
	if includeCache {
		cacheTok := t.CacheTokens
		if cacheTok < 0 {
			cacheTok = 0
		}
		h.Set(hdrGW2ACacheTokens, strconv.Itoa(cacheTok))
	}
}
