package app

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

func setupTwoPortTestPool(t *testing.T, strictBinding bool) (p10806, p10807, a10806, a10807 int64, cookie1, cookie2 string) {
	t.Helper()
	resetStickyTestState(t)

	p10806, p10807 = 99920806, 99920807
	proxyMu.Lock()
	oldProxies := proxyCache
	proxyCache = []Proxy{
		{ID: p10806, Name: "10806", URL: "socks5h://127.0.0.1:10806", Enabled: true},
		{ID: p10807, Name: "10807", URL: "socks5h://127.0.0.1:10807", Enabled: true},
	}
	proxyMu.Unlock()

	rtMu.Lock()
	oldRT := rtVal
	rtVal = RuntimeConfig{
		RetryAttempts:         1,
		RetryDelaySec:         0,
		RequestTimeout:        5,
		DefaultModel:          "gemini-3.5-flash-lite",
		PerIPConcurrent:       2,
		PerIPRPM:              30,
		PerIPRPH:              80,
		ProxyCooldownMin:      120,
		StrictProxyBinding:    strictBinding,
		FallbackDirect:        false,
		MultiTurn:             true,
		MultiTurnToolMaxTurns: 10,
		StrictModel:           false,
		StrictModelCooldownMin: 300,
		ReportCachedTokens:    true,
		CachedTokensScale:     1.0,
		AnonFirst:             false,
	}
	rtMu.Unlock()

	cookie1 = "SAPISID=port-test-10806; __Secure-1PSID=psid-10806; OSID=osid-10806"
	cookie2 = "SAPISID=port-test-10807; __Secure-1PSID=psid-10807; OSID=osid-10807"
	var err error
	a10806, err = accountAdd("01-10806", cookie1, "test-10806")
	if err != nil {
		t.Fatalf("accountAdd 01-10806: %v", err)
	}
	a10807, err = accountAdd("02-10807", cookie2, "test-10807")
	if err != nil {
		t.Fatalf("accountAdd 02-10807: %v", err)
	}
	bindAccountProxy(a10806, p10806)
	bindAccountProxy(a10807, p10807)

	// Make 01-10806 more recently used than 02-10807 so normal LRU picks 02-10807.
	now := time.Now().Unix()
	_, _ = getDB().Exec(`UPDATE accounts SET last_used_at=? WHERE id=?`, now, a10806)
	_, _ = getDB().Exec(`UPDATE accounts SET last_used_at=? WHERE id=?`, now-300, a10807)

	t.Cleanup(func() {
		_ = accountDelete(a10806)
		_ = accountDelete(a10807)
		invalidateXSRF(cookie1)
		invalidateXSRF(cookie2)
		proxyMu.Lock()
		proxyCache = oldProxies
		proxyMu.Unlock()
		rtMu.Lock()
		rtVal = oldRT
		rtMu.Unlock()
		slotsMu.Lock()
		delete(slots, p10806)
		delete(slots, p10807)
		slotsMu.Unlock()
	})
	return p10806, p10807, a10806, a10807, cookie1, cookie2
}

func stubConvTurnForPortTest(t *testing.T, onCall func(*convState)) {
	t.Helper()
	seq := 0
	oldTurn := runConversationTurn
	runConversationTurn = func(prompt string, mc ModelConfig, st *convState, onDelta, _ func(string)) (*StreamResult, error) {
		if onCall != nil {
			onCall(st)
		}
		if st.turn == 0 {
			seq++
			st.cid = fmt.Sprintf("c_porttest%06d", seq)
		}
		port := proxyPortForSlot(st.proxyID, st.proxyURL)
		if mc.OnTelemetry != nil {
			mc.OnTelemetry(gw2aTelemetry{
				Account:    telemetryAccountName(st.accountID, st.accountLabel),
				ProxyPort:  port,
				ConvAction: st.action,
				ConvID:     st.cid,
				ConvTurns:  st.turn + 1,
			})
		}
		reply := fmt.Sprintf("ok-%d", seq)
		if onDelta != nil {
			onDelta(reply)
		}
		st.turn++
		return &StreamResult{
			Emitted:      reply,
			Raw:          conversationTestRaw(t, reply),
			ProxyID:      st.proxyID,
			ProxyName:    fmt.Sprintf("%d", port),
			ProxyPort:    port,
			AccountID:    st.accountID,
			AccountLabel: telemetryAccountName(st.accountID, st.accountLabel),
			ConvCID:      st.cid,
			ConvAction:   st.action,
			ConvTurns:    st.turn,
		}, nil
	}
	t.Cleanup(func() { runConversationTurn = oldTurn })
}

func TestParsePreferredProxyPortAndProxyPortFromURL(t *testing.T) {
	portCases := []struct {
		raw  string
		want int
	}{
		{"10806", 10806},
		{"  10806 \t", 10806},
		{"1", 1},
		{"65535", 65535},
		{"", 0},
		{"   ", 0},
		{"0", 0},
		{"-1", 0},
		{"+10806", 0},
		{"65536", 0},
		{"999999", 0},
		{"abc", 0},
		{"10806a", 0},
		{"10806:80", 0},
		{"010806", 0},
		{"10806\r\n", 10806}, // TrimSpace removes \r\n; header extraction also rejects via sanitize/strict checks if embedded
		{"108\n06", 0},
	}
	for _, tc := range portCases {
		if got := parsePreferredProxyPort(tc.raw); got != tc.want {
			t.Errorf("parsePreferredProxyPort(%q) = %d, want %d", tc.raw, got, tc.want)
		}
	}

	urlCases := []struct {
		raw  string
		want int
	}{
		{"socks5h://127.0.0.1:10806", 10806},
		{"socks5://user:pass@127.0.0.1:10807", 10807},
		{"http://[::1]:10808", 10808},
		{"HTTP://proxy.local:8080/", 8080},
		{"http://proxy.local", 0},
		{"", 0},
		{"://bad", 0},
	}
	for _, tc := range urlCases {
		if got := proxyPortFromURL(tc.raw); got != tc.want {
			t.Errorf("proxyPortFromURL(%q) = %d, want %d", tc.raw, got, tc.want)
		}
	}
}

func TestPreferredProxyPortNewSessionHitAllEndpoints(t *testing.T) {
	initTokenizer()
	for _, ep := range []string{"chat", "responses", "gemini"} {
		for _, stream := range []bool{false, true} {
			mode := "nonstream"
			if stream {
				mode = "stream"
			}
			t.Run(ep+"_"+mode, func(t *testing.T) {
				_, _, a10806, _, _, _ := setupTwoPortTestPool(t, true)
				var pickedID int64
				stubConvTurnForPortTest(t, func(st *convState) {
					pickedID = st.accountID
				})

				var path string
				var payload map[string]interface{}
				switch ep {
				case "chat":
					path = "/v1/chat/completions"
					payload = map[string]interface{}{
						"model":    "gemini-3.5-flash-lite",
						"messages": []map[string]interface{}{{"role": "user", "content": "hi"}},
						"stream":   stream,
					}
				case "responses":
					path = "/v1/responses"
					payload = map[string]interface{}{
						"model":  "gemini-3.5-flash-lite",
						"input":  []map[string]interface{}{{"role": "user", "content": "hi"}},
						"stream": stream,
					}
				case "gemini":
					action := "generateContent"
					if stream {
						action = "streamGenerateContent?alt=sse"
					}
					path = "/v1beta/models/gemini-3.5-flash-lite:" + action
					payload = map[string]interface{}{
						"contents": []interface{}{
							map[string]interface{}{
								"role":  "user",
								"parts": []interface{}{map[string]interface{}{"text": "hi"}},
							},
						},
					}
				}
				b, _ := json.Marshal(payload)
				req := httptest.NewRequest("POST", path, bytes.NewReader(b))
				req.Header.Set("Authorization", "Bearer sk-test-key")
				req.Header.Set(hdrGW2APreferredProxyPort, "  10806 ")
				w := newHeaderCaptureWriter()

				switch ep {
				case "chat":
					handleChatCompletions(w, req)
				case "responses":
					handleResponses(w, req)
				case "gemini":
					handleGeminiModelItem(w, req)
				}

				if w.Code != 200 {
					t.Fatalf("status=%d body=%s", w.Code, w.Body.String())
				}
				if pickedID != a10806 {
					t.Fatalf("picked account %d, want preferred %d", pickedID, a10806)
				}
				if got := req.Header.Get(hdrGW2APreferredProxyPort); got != "" {
					t.Fatalf("request header %s was not stripped: %q", hdrGW2APreferredProxyPort, got)
				}
				h := w.headersAtCommit
				if got := h.Get(hdrGW2APreferredProxyPort); got != "" {
					t.Fatalf("response leaked %s: %q", hdrGW2APreferredProxyPort, got)
				}
				if got := h.Get(hdrGW2AAccount); got != "01-10806" {
					t.Fatalf("%s=%q, want 01-10806", hdrGW2AAccount, got)
				}
				if got := h.Get(hdrGW2AProxyPort); got != "10806" {
					t.Fatalf("%s=%q, want 10806", hdrGW2AProxyPort, got)
				}
				if got := h.Get(hdrGW2AConvAction); got != "new" {
					t.Fatalf("%s=%q, want new", hdrGW2AConvAction, got)
				}
				assertNoSecretInTelemetryHeaders(t, h, "port-test-10806", "psid-10806", "sk-test-key")
			})
		}
	}
}

func TestPreferredProxyPortSilentFallback(t *testing.T) {
	initTokenizer()

	cases := []struct {
		name  string
		hint  string
		setup func(t *testing.T, p10806, p10807, a10806, a10807 int64)
	}{
		{
			name: "disabled_account",
			hint: "10806",
			setup: func(t *testing.T, _, _, a10806, _ int64) {
				if err := accountSetStatus(a10806, "disabled"); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "unhealthy_account",
			hint: "10806",
			setup: func(t *testing.T, _, _, a10806, _ int64) {
				markAccountResult(a10806, false, "HTTP 401")
			},
		},
		{
			name: "strict_model_cooldown",
			hint: "10806",
			setup: func(t *testing.T, _, _, a10806, _ int64) {
				rtMu.Lock()
				rtVal.StrictModel = true
				rtMu.Unlock()
				markDowngraded(a10806, Models["gemini-3.5-flash-lite"])
			},
		},
		{
			name: "disabled_proxy",
			hint: "10806",
			setup: func(t *testing.T, p10806, _, _, _ int64) {
				setProxyField(p10806, func(p *Proxy) { p.Enabled = false })
			},
		},
		{
			name: "proxy_circuit_cooldown",
			hint: "10806",
			setup: func(t *testing.T, p10806, _, _, _ int64) {
				setProxyField(p10806, func(p *Proxy) {
					p.FailCount = proxyFailThreshold
					p.LastUsed = time.Now().Unix()
				})
			},
		},
		{
			name: "proxy_rate_limited",
			hint: "10806",
			setup: func(t *testing.T, p10806, _, _, _ int64) {
				s := getSlot(p10806)
				s.mu.Lock()
				s.inflight = rtCfg().PerIPConcurrent
				s.mu.Unlock()
			},
		},
		{
			name: "missing_port",
			hint: "19999",
		},
		{
			name: "invalid_zero",
			hint: "0",
		},
		{
			name: "invalid_too_large",
			hint: "65536",
		},
		{
			name: "invalid_negative",
			hint: "-1",
		},
		{
			name: "invalid_plus_sign",
			hint: "+10806",
		},
		{
			name: "invalid_alpha",
			hint: "abc",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p10806, p10807, a10806, a10807, _, _ := setupTwoPortTestPool(t, true)
			if tc.setup != nil {
				tc.setup(t, p10806, p10807, a10806, a10807)
			}
			stubConvTurnForPortTest(t, nil)

			payload := `{"model":"gemini-3.5-flash-lite","messages":[{"role":"user","content":"fallback"}],"stream":false}`
			req := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(payload))
			req.Header.Set("Authorization", "Bearer sk-fallback")
			req.Header.Set(hdrGW2APreferredProxyPort, tc.hint)
			w := newHeaderCaptureWriter()
			handleChatCompletions(w, req)

			if w.Code != 200 {
				t.Fatalf("status=%d body=%s", w.Code, w.Body.String())
			}
			h := w.headersAtCommit
			if got := h.Get(hdrGW2AAccount); got != "02-10807" {
				t.Fatalf("%s=%q, want fallback 02-10807", hdrGW2AAccount, got)
			}
			if got := h.Get(hdrGW2AProxyPort); got != "10807" {
				t.Fatalf("%s=%q, want fallback 10807", hdrGW2AProxyPort, got)
			}
			if got := h.Get(hdrGW2APreferredProxyPort); got != "" {
				t.Fatalf("response leaked %s: %q", hdrGW2APreferredProxyPort, got)
			}
		})
	}

	t.Run("shared_port_skips_disabled_picks_enabled", func(t *testing.T) {
		resetStickyTestState(t)
		p10804, p10807 := int64(99920804), int64(99920897)
		proxyMu.Lock()
		oldProxies := proxyCache
		proxyCache = []Proxy{
			{ID: p10804, Name: "10804", URL: "socks5h://127.0.0.1:10804", Enabled: true},
			{ID: p10807, Name: "10807", URL: "socks5h://127.0.0.1:10807", Enabled: true},
		}
		proxyMu.Unlock()
		rtMu.Lock()
		oldRT := rtVal
		rtVal = RuntimeConfig{
			RetryAttempts:      1,
			RequestTimeout:     5,
			DefaultModel:       "gemini-3.5-flash-lite",
			PerIPConcurrent:    2,
			PerIPRPM:           30,
			PerIPRPH:           80,
			ProxyCooldownMin:   120,
			StrictProxyBinding: true,
			MultiTurn:          true,
		}
		rtMu.Unlock()

		cDis := "SAPISID=dis-10804; OSID=dis"
		cEn := "SAPISID=en-10804; OSID=en"
		cOther := "SAPISID=other-10807; OSID=other"
		aDis, _ := accountAdd("old-10804", cDis, "")
		aEn, _ := accountAdd("28-10804", cEn, "")
		aOther, _ := accountAdd("02-10807", cOther, "")
		bindAccountProxy(aDis, p10804)
		bindAccountProxy(aEn, p10804)
		bindAccountProxy(aOther, p10807)
		_ = accountSetStatus(aDis, "disabled")
		now := time.Now().Unix()
		_, _ = getDB().Exec(`UPDATE accounts SET last_used_at=? WHERE id=?`, now, aEn)
		_, _ = getDB().Exec(`UPDATE accounts SET last_used_at=? WHERE id=?`, now-500, aOther)

		t.Cleanup(func() {
			_ = accountDelete(aDis)
			_ = accountDelete(aEn)
			_ = accountDelete(aOther)
			proxyMu.Lock()
			proxyCache = oldProxies
			proxyMu.Unlock()
			rtMu.Lock()
			rtVal = oldRT
			rtMu.Unlock()
			slotsMu.Lock()
			delete(slots, p10804)
			delete(slots, p10807)
			slotsMu.Unlock()
		})

		stubConvTurnForPortTest(t, nil)
		payload := `{"model":"gemini-3.5-flash-lite","messages":[{"role":"user","content":"shared-port"}],"stream":false}`
		req := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(payload))
		req.Header.Set("Authorization", "Bearer sk-shared")
		req.Header.Set(hdrGW2APreferredProxyPort, "10804")
		w := newHeaderCaptureWriter()
		handleChatCompletions(w, req)

		if w.Code != 200 {
			t.Fatalf("status=%d body=%s", w.Code, w.Body.String())
		}
		if got := w.headersAtCommit.Get(hdrGW2AAccount); got != "28-10804" {
			t.Fatalf("%s=%q, want 28-10804", hdrGW2AAccount, got)
		}
		if got := w.headersAtCommit.Get(hdrGW2AProxyPort); got != "10804" {
			t.Fatalf("%s=%q, want 10804", hdrGW2AProxyPort, got)
		}
	})
}

func TestPreferredProxyPortIgnoredByStickyMultiTurnSession(t *testing.T) {
	initTokenizer()

	t.Run("cid_continuation", func(t *testing.T) {
		setupTwoPortTestPool(t, true)
		stubConvTurnForPortTest(t, nil)

		call := func(msgs []map[string]interface{}, hint string) http.Header {
			b, _ := json.Marshal(map[string]interface{}{
				"model":    "gemini-3.5-flash-lite",
				"messages": msgs,
				"stream":   false,
			})
			req := httptest.NewRequest("POST", "/v1/chat/completions", bytes.NewReader(b))
			req.Header.Set("Authorization", "Bearer sk-cid-sticky")
			req.Header.Set(hdrGW2APreferredProxyPort, hint)
			w := newHeaderCaptureWriter()
			handleChatCompletions(w, req)
			if w.Code != 200 {
				t.Fatalf("status=%d body=%s", w.Code, w.Body.String())
			}
			return w.headersAtCommit
		}

		m1 := []map[string]interface{}{{"role": "user", "content": "turn-one"}}
		h1 := call(m1, "10806")
		if h1.Get(hdrGW2AAccount) != "01-10806" || h1.Get(hdrGW2AProxyPort) != "10806" || h1.Get(hdrGW2AConvAction) != "new" {
			t.Fatalf("turn 1 unexpected headers: %+v", h1)
		}

		// Turn 2 continues the bound cid while passing a conflicting preferred port.
		m2 := append(m1,
			map[string]interface{}{"role": "assistant", "content": "ok-1"},
			map[string]interface{}{"role": "user", "content": "turn-two"},
		)
		h2 := call(m2, "10807")
		if h2.Get(hdrGW2AConvAction) != "reuse" {
			t.Fatalf("turn 2 action=%q, want reuse", h2.Get(hdrGW2AConvAction))
		}
		if h2.Get(hdrGW2AAccount) != "01-10806" || h2.Get(hdrGW2AProxyPort) != "10806" {
			t.Fatalf("turn 2 must keep bound account/port 01-10806/10806, got %s/%s",
				h2.Get(hdrGW2AAccount), h2.Get(hdrGW2AProxyPort))
		}
	})

	t.Run("session_fp_and_tool_rollover", func(t *testing.T) {
		p10806, _, a10806, _, _, _ := setupTwoPortTestPool(t, true)
		rtMu.Lock()
		rtVal.MultiTurnToolMaxTurns = 1
		rtMu.Unlock()
		stubConvTurnForPortTest(t, nil)

		oldGen := generateWithFiles
		generateWithFiles = func(prompt, latest string, mc ModelConfig, _ []pendingUpload, onDelta, _ func(string)) (*StreamResult, error) {
			a, _, err := pickAccountForModel(mc, nil)
			if err != nil {
				return &StreamResult{}, err
			}
			port := proxyPortByID(a.ProxyID)
			if mc.OnTelemetry != nil {
				mc.OnTelemetry(gw2aTelemetry{
					Account:    accountDisplayName(a),
					ProxyPort:  port,
					ConvAction: "stateless",
				})
			}
			return &StreamResult{
				Raw:          conversationTestRaw(t, "stateless-sticky"),
				ProxyID:      a.ProxyID,
				ProxyName:    fmt.Sprintf("%d", port),
				ProxyPort:    port,
				AccountID:    a.ID,
				AccountLabel: accountDisplayName(a),
				ConvAction:   "stateless",
			}, nil
		}
		t.Cleanup(func() { generateWithFiles = oldGen })

		call := func(msgs []map[string]interface{}, tools []map[string]interface{}, hint string) http.Header {
			body := map[string]interface{}{
				"model":    "gemini-3.5-flash-lite",
				"messages": msgs,
				"stream":   false,
			}
			if len(tools) > 0 {
				body["tools"] = tools
			}
			b, _ := json.Marshal(body)
			req := httptest.NewRequest("POST", "/v1/chat/completions", bytes.NewReader(b))
			req.Header.Set("Authorization", "Bearer sk-fp-sticky")
			req.Header.Set("X-Session-Fingerprint", "t2:sticky-egress")
			req.Header.Set(hdrGW2APreferredProxyPort, hint)
			w := newHeaderCaptureWriter()
			handleChatCompletions(w, req)
			if w.Code != 200 {
				t.Fatalf("status=%d body=%s", w.Code, w.Body.String())
			}
			return w.headersAtCommit
		}

		tools := conversationTestTools()
		m1 := []map[string]interface{}{{"role": "user", "content": "start"}}
		h1 := call(m1, tools, "10806")
		if h1.Get(hdrGW2AAccount) != "01-10806" || h1.Get(hdrGW2AProxyPort) != "10806" {
			t.Fatalf("turn 1 unexpected headers: %+v", h1)
		}
		if gotID, ok := sessionAccountStore.Get("t2:sticky-egress"); !ok || gotID != a10806 {
			t.Fatalf("expected session fingerprint bound to %d, got (%d, %v)", a10806, gotID, ok)
		}
		if p10806 <= 0 {
			t.Fatal("invalid p10806")
		}

		// Turn 2 triggers tool rollover (turn >= MultiTurnToolMaxTurns=1).
		// Must stay on sticky account 01-10806 despite conflicting hint 10807.
		m2 := append(m1,
			map[string]interface{}{"role": "assistant", "content": "ok-1"},
			map[string]interface{}{"role": "user", "content": "second"},
		)
		h2 := call(m2, tools, "10807")
		if h2.Get(hdrGW2AConvAction) != "rollover" {
			t.Fatalf("turn 2 action=%q, want rollover", h2.Get(hdrGW2AConvAction))
		}
		if h2.Get(hdrGW2AAccount) != "01-10806" || h2.Get(hdrGW2AProxyPort) != "10806" {
			t.Fatalf("rollover must stay on 01-10806/10806, got %s/%s",
				h2.Get(hdrGW2AAccount), h2.Get(hdrGW2AProxyPort))
		}

		// Stateless call with same X-Session-Fingerprint also ignores conflicting hint 10807.
		rtMu.Lock()
		rtVal.MultiTurn = false
		rtMu.Unlock()
		h3 := call([]map[string]interface{}{{"role": "user", "content": "stateless"}}, nil, "10807")
		if h3.Get(hdrGW2AConvAction) != "stateless" {
			t.Fatalf("turn 3 action=%q, want stateless", h3.Get(hdrGW2AConvAction))
		}
		if h3.Get(hdrGW2AAccount) != "01-10806" || h3.Get(hdrGW2AProxyPort) != "10806" {
			t.Fatalf("stateless sticky turn must stay on 01-10806/10806, got %s/%s",
				h3.Get(hdrGW2AAccount), h3.Get(hdrGW2AProxyPort))
		}
	})
}

func TestProxyPortHeaderOmittedWhenDirectOrNoPort(t *testing.T) {
	t.Run("direct_zero_proxy_id", func(t *testing.T) {
		res := &StreamResult{
			AccountID:    0,
			AccountLabel: "anonymous",
			ProxyID:      0,
			ProxyPort:    0,
			ConvAction:   "stateless",
		}
		w := httptest.NewRecorder()
		w.Header().Set(hdrGW2AProxyPort, "99999")
		writeTelemetryHeaders(w, telemetryFromResult(res, "", false), false)
		if _, exists := w.Header()[hdrGW2AProxyPort]; exists {
			t.Fatalf("expected %s to be omitted for direct slot, got %q", hdrGW2AProxyPort, w.Header().Get(hdrGW2AProxyPort))
		}
	})

	t.Run("proxy_url_without_explicit_port", func(t *testing.T) {
		const pid = int64(99920999)
		proxyMu.Lock()
		oldProxies := proxyCache
		proxyCache = []Proxy{{ID: pid, Name: "noport", URL: "http://proxy.invalid", Enabled: true}}
		proxyMu.Unlock()
		t.Cleanup(func() {
			proxyMu.Lock()
			proxyCache = oldProxies
			proxyMu.Unlock()
		})

		res := &StreamResult{
			AccountID:    1,
			AccountLabel: "acct-noport",
			ProxyID:      pid,
			ProxyName:    "noport",
			ConvAction:   "stateless",
		}
		w := httptest.NewRecorder()
		writeTelemetryHeaders(w, telemetryFromResult(res, "", false), false)
		if _, exists := w.Header()[hdrGW2AProxyPort]; exists {
			t.Fatalf("expected %s to be omitted for portless proxy URL, got %q", hdrGW2AProxyPort, w.Header().Get(hdrGW2AProxyPort))
		}
	})
}

func TestPreferredProxyPortNotLeakedUpstreamEndToEnd(t *testing.T) {
	initTokenizer()
	_, _, _, _, cookie1, cookie2 := setupTwoPortTestPool(t, true)
	rtMu.Lock()
	rtVal.RequestTimeout = 5
	rtVal.AutoDeleteConversation = false
	rtVal.WebChannel = false
	rtMu.Unlock()

	type capturedReq struct {
		proxyURL string
		path     string
		headers  http.Header
	}
	var mu sync.Mutex
	var captured []capturedReq

	registerTransport := func(proxyURL string, replySeq *int) {
		key := fmt.Sprintf("%s|5", proxyURL)
		old, loaded := stdlibClientCache.Load(key)
		stdlibClientCache.Store(key, &http.Client{
			Transport: generationPageTransport(func(r *http.Request) (*http.Response, error) {
				mu.Lock()
				captured = append(captured, capturedReq{
					proxyURL: proxyURL,
					path:     r.URL.Path,
					headers:  r.Header.Clone(),
				})
				mu.Unlock()
				switch {
				case r.URL.Path == "/app":
					return generationPage(200, "", `{"Lz8rbb":true,"SNlM0e":"tok-e2e:1234567890"}`)(r)
				case r.URL.Query().Get("rpcids") == "jSf9Qc":
					return generationPage(200, "", testFrame(t, `[1,[],false]`))(r)
				case strings.HasSuffix(r.URL.Path, "/StreamGenerate"):
					*replySeq++
					raw := strings.ReplaceAll(conversationTestRaw(t, fmt.Sprintf("e2e-reply-%d", *replySeq)), "c_test", "c_e2e1234567890")
					return generationPage(200, "", raw)(r)
				default:
					return nil, fmt.Errorf("unexpected upstream request: %s", r.URL.String())
				}
			}),
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		})
		t.Cleanup(func() {
			if loaded {
				stdlibClientCache.Store(key, old)
			} else {
				stdlibClientCache.Delete(key)
			}
			invalidateXSRF(cookie1)
			invalidateXSRF(cookie2)
		})
	}

	seq1, seq2 := 0, 0
	const url10806 = "socks5h://127.0.0.1:10806"
	const url10807 = "socks5h://127.0.0.1:10807"
	registerTransport(url10806, &seq1)
	registerTransport(url10807, &seq2)

	send := func(msgs []map[string]interface{}, hint string) http.Header {
		b, _ := json.Marshal(map[string]interface{}{
			"model":    "gemini-3.5-flash-lite",
			"messages": msgs,
			"stream":   false,
		})
		req := httptest.NewRequest("POST", "/v1/chat/completions", bytes.NewReader(b))
		req.Header.Set("Authorization", "Bearer sk-e2e")
		req.Header.Set(hdrGW2APreferredProxyPort, hint)
		w := newHeaderCaptureWriter()
		handleChatCompletions(w, req)
		if w.Code != 200 {
			t.Fatalf("status=%d body=%s", w.Code, w.Body.String())
		}
		if got := req.Header.Get(hdrGW2APreferredProxyPort); got != "" {
			t.Fatalf("request header %s not stripped: %q", hdrGW2APreferredProxyPort, got)
		}
		return w.headersAtCommit
	}

	// 1. Multi-turn Turn 1 prefers 10806.
	m1 := []map[string]interface{}{{"role": "user", "content": "e2e-turn-1"}}
	h1 := send(m1, "10806")
	if h1.Get(hdrGW2AProxyPort) != "10806" || h1.Get(hdrGW2AAccount) != "01-10806" || h1.Get(hdrGW2AConvAction) != "new" {
		t.Fatalf("multi-turn 1 headers=%+v", h1)
	}
	if h1.Get(hdrGW2APreferredProxyPort) != "" {
		t.Fatalf("multi-turn 1 leaked %s downstream", hdrGW2APreferredProxyPort)
	}

	// 2. Multi-turn Turn 2 continues bound cid, ignoring conflicting hint 10807.
	m2 := append(m1,
		map[string]interface{}{"role": "assistant", "content": "e2e-reply-1"},
		map[string]interface{}{"role": "user", "content": "e2e-turn-2"},
	)
	h2 := send(m2, "10807")
	if h2.Get(hdrGW2AProxyPort) != "10806" || h2.Get(hdrGW2AAccount) != "01-10806" || h2.Get(hdrGW2AConvAction) != "reuse" {
		t.Fatalf("multi-turn 2 headers=%+v", h2)
	}

	// 3. Stateless request with preferred 10806 uses real streamGenerateOnce.
	rtMu.Lock()
	rtVal.MultiTurn = false
	rtMu.Unlock()
	h3 := send([]map[string]interface{}{{"role": "user", "content": "e2e-stateless"}}, "10806")
	if h3.Get(hdrGW2AProxyPort) != "10806" || h3.Get(hdrGW2AAccount) != "01-10806" || h3.Get(hdrGW2AConvAction) != "stateless" {
		t.Fatalf("stateless headers=%+v", h3)
	}
	if h3.Get(hdrGW2APreferredProxyPort) != "" {
		t.Fatalf("stateless leaked %s downstream", hdrGW2APreferredProxyPort)
	}

	mu.Lock()
	reqs := append([]capturedReq(nil), captured...)
	mu.Unlock()
	if len(reqs) == 0 {
		t.Fatal("expected upstream requests to be captured")
	}
	for _, r := range reqs {
		if r.proxyURL != url10806 {
			t.Errorf("upstream request hit unexpected proxy %s (path=%s), want %s", r.proxyURL, r.path, url10806)
		}
		for k := range r.headers {
			if strings.HasPrefix(strings.ToUpper(k), "X-GW2A-") {
				t.Errorf("upstream request leaked internal header %s on %s", k, r.path)
			}
		}
	}
}
