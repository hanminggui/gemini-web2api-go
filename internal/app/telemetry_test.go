package app

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
)

// headerCaptureWriter wraps httptest.ResponseRecorder and snapshots the exact
// HTTP headers present at the instant WriteHeader is called, proving telemetry
// headers are attached BEFORE status/SSE flush with zero buffering.
type headerCaptureWriter struct {
	*httptest.ResponseRecorder
	headersAtCommit http.Header
	committed       bool
}

func newHeaderCaptureWriter() *headerCaptureWriter {
	return &headerCaptureWriter{ResponseRecorder: httptest.NewRecorder()}
}

func (w *headerCaptureWriter) WriteHeader(code int) {
	if !w.committed {
		w.committed = true
		w.headersAtCommit = w.Header().Clone()
	}
	w.ResponseRecorder.WriteHeader(code)
}

func (w *headerCaptureWriter) Write(p []byte) (int, error) {
	if !w.committed {
		w.committed = true
		w.headersAtCommit = w.Header().Clone()
	}
	return w.ResponseRecorder.Write(p)
}

func (w *headerCaptureWriter) Flush() {
	w.ResponseRecorder.Flush()
}

func assertNoSecretInTelemetryHeaders(t *testing.T, h http.Header, secrets ...string) {
	t.Helper()
	for k, vals := range h {
		if !strings.HasPrefix(strings.ToUpper(k), "X-GW2A-") {
			continue
		}
		for _, v := range vals {
			if strings.ContainsAny(v, "\r\n") {
				t.Errorf("telemetry header %s contains newline: %q", k, v)
			}
			for _, sec := range secrets {
				if sec != "" && strings.Contains(v, sec) {
					t.Errorf("telemetry header %s leaked secret %q: %q", k, sec, v)
				}
			}
		}
	}
}

func TestTelemetryHeadersAllEndpointsStreamAndNonStream(t *testing.T) {
	initTokenizer()

	const (
		secretCookie = "SAPISID=SECRET_SAPISID_VAL; __Secure-1PSID=SECRET_1PSID_VAL; OSID=SECRET_OSID_VAL"
		secretAPIKey = "sk-secret-upstream-token-99999"
		accountLabel = "05-10810"
	)

	for _, ep := range []string{"chat", "responses", "gemini"} {
		for _, stream := range []bool{false, true} {
			mode := "nonstream"
			if stream {
				mode = "stream"
			}
			t.Run(ep+"_"+mode, func(t *testing.T) {
				resetStickyTestState(t)
				rtMu.Lock()
				rtVal.AnonFirst = false
				rtVal.MultiTurn = true
				rtVal.MultiTurnToolMaxTurns = 2
				rtVal.ReportCachedTokens = true
				rtVal.CachedTokensScale = 1.0
				rtVal.StrictModel = false
				rtMu.Unlock()

				acctID, err := accountAdd(accountLabel, secretCookie, "telemetry-test")
				if err != nil {
					t.Fatalf("accountAdd: %v", err)
				}
				t.Cleanup(func() { _ = accountDelete(acctID) })

				cidSeq := 0
				oldTurn := runConversationTurn
				runConversationTurn = func(prompt string, mc ModelConfig, st *convState, onDelta, _ func(string)) (*StreamResult, error) {
					if st.turn == 0 {
						cidSeq++
						st.cid = fmt.Sprintf("c_abcdef1234567890_%d", cidSeq)
						if mc.OnTelemetry != nil {
							mc.OnTelemetry(gw2aTelemetry{
								Account:    telemetryAccountName(st.accountID, st.accountLabel),
								ConvAction: st.action,
								ConvID:     st.cid,
								ConvTurns:  st.turn + 1,
							})
						}
					}
					reply := fmt.Sprintf("reply-%d", cidSeq*10+st.turn)
					if onDelta != nil {
						onDelta(reply)
					}
					st.turn++
					return &StreamResult{
						Emitted:      reply,
						Raw:          conversationTestRaw(t, reply),
						AccountID:    st.accountID,
						AccountLabel: telemetryAccountName(st.accountID, st.accountLabel),
						ConvCID:      st.cid,
						ConvAction:   st.action,
						ConvTurns:    st.turn,
					}, nil
				}
				t.Cleanup(func() { runConversationTurn = oldTurn })

				// Also stub stateless generateWithFiles for the stateless turn check.
				oldGen := generateWithFiles
				generateWithFiles = func(prompt, latest string, mc ModelConfig, _ []pendingUpload, onDelta, _ func(string)) (*StreamResult, error) {
					if mc.OnTelemetry != nil {
						mc.OnTelemetry(gw2aTelemetry{
							Account:    accountLabel,
							ConvAction: "stateless",
							ConvID:     "",
							ConvTurns:  0,
						})
					}
					if onDelta != nil {
						onDelta("stateless-ok")
					}
					return &StreamResult{
						Emitted:      "stateless-ok",
						Raw:          conversationTestRaw(t, "stateless-ok"),
						AccountID:    acctID,
						AccountLabel: accountLabel,
						ConvAction:   "stateless",
						ConvTurns:    0,
					}, nil
				}
				t.Cleanup(func() { generateWithFiles = oldGen })

				longSys := strings.Repeat("Stable telemetry system instruction context for cache accounting. ", 15)
				doCall := func(history []map[string]interface{}, withTools bool) http.Header {
					t.Helper()
					var path string
					var payload map[string]interface{}
					switch ep {
					case "chat":
						path = "/v1/chat/completions"
						payload = map[string]interface{}{
							"model":    "gemini-3.5-flash-lite",
							"messages": history,
							"stream":   stream,
						}
						if withTools {
							payload["tools"] = conversationTestTools()
						}
					case "responses":
						path = "/v1/responses"
						payload = map[string]interface{}{
							"model":  "gemini-3.5-flash-lite",
							"input":  history,
							"stream": stream,
						}
						if withTools {
							payload["tools"] = []interface{}{map[string]interface{}{
								"type": "function", "name": "read_file",
								"parameters": map[string]interface{}{"type": "object"},
							}}
						}
					case "gemini":
						action := "generateContent"
						if stream {
							action = "streamGenerateContent?alt=sse"
						}
						path = "/v1beta/models/gemini-3.5-flash-lite:" + action
						var contents []interface{}
						for _, m := range history {
							if m["role"] == "system" {
								continue
							}
							role := m["role"].(string)
							if role == "assistant" {
								role = "model"
							}
							contents = append(contents, map[string]interface{}{
								"role":  role,
								"parts": []interface{}{map[string]interface{}{"text": m["content"]}},
							})
						}
						payload = map[string]interface{}{
							"systemInstruction": map[string]interface{}{"parts": []interface{}{map[string]interface{}{"text": longSys}}},
							"contents":          contents,
						}
						if withTools {
							payload["tools"] = []interface{}{map[string]interface{}{"functionDeclarations": []interface{}{
								map[string]interface{}{"name": "read_file", "parameters": map[string]interface{}{"type": "object"}},
							}}}
						}
					}
					b, _ := json.Marshal(payload)
					req := httptest.NewRequest("POST", path, bytes.NewReader(b))
					req.Header.Set("Authorization", "Bearer "+secretAPIKey)
					req.Header.Set("X-Session-Fingerprint", "t1:telemetry-"+ep+"-"+mode)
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
						t.Fatalf("%s/%s status=%d body=%s", ep, mode, w.Code, w.Body.String())
					}
					if !w.committed || w.headersAtCommit == nil {
						t.Fatalf("%s/%s did not commit headers", ep, mode)
					}
					assertNoSecretInTelemetryHeaders(t, w.headersAtCommit,
						"SECRET_SAPISID_VAL", "SECRET_1PSID_VAL", "SECRET_OSID_VAL", secretAPIKey, "SAPISID")
					return w.headersAtCommit
				}

				// Turn 1: new
				h1 := doCall([]map[string]interface{}{
					{"role": "system", "content": longSys},
					{"role": "user", "content": "turn-1"},
				}, true)
				if got := h1.Get(hdrGW2AAccount); got != accountLabel {
					t.Errorf("turn1 %s=%q want %q", hdrGW2AAccount, got, accountLabel)
				}
				if got := h1.Get(hdrGW2AConvAction); got != "new" {
					t.Errorf("turn1 %s=%q want new", hdrGW2AConvAction, got)
				}
				if got := h1.Get(hdrGW2AConvID); got != "c_abcdef1234" || len(got) != 12 {
					t.Errorf("turn1 %s=%q want 12-char prefix c_abcdef1234", hdrGW2AConvID, got)
				}
				if got := h1.Get(hdrGW2AConvTurns); got != "1" {
					t.Errorf("turn1 %s=%q want 1", hdrGW2AConvTurns, got)
				}
				if stream {
					if got := h1.Get(hdrGW2ACacheTokens); got != "" {
						t.Errorf("streaming turn1 must not set %s, got %q", hdrGW2ACacheTokens, got)
					}
				} else if got := h1.Get(hdrGW2ACacheTokens); got != "0" {
					t.Errorf("non-streaming turn1 %s=%q want 0", hdrGW2ACacheTokens, got)
				}

				// Turn 2: reuse
				h2 := doCall([]map[string]interface{}{
					{"role": "system", "content": longSys},
					{"role": "user", "content": "turn-1"},
					{"role": "assistant", "content": "reply-10"},
					{"role": "user", "content": "turn-2"},
				}, true)
				if got := h2.Get(hdrGW2AAccount); got != accountLabel {
					t.Errorf("turn2 %s=%q want %q", hdrGW2AAccount, got, accountLabel)
				}
				if got := h2.Get(hdrGW2AConvAction); got != "reuse" {
					t.Errorf("turn2 %s=%q want reuse", hdrGW2AConvAction, got)
				}
				if got := h2.Get(hdrGW2AConvID); got != "c_abcdef1234" {
					t.Errorf("turn2 %s=%q want c_abcdef1234", hdrGW2AConvID, got)
				}
				if got := h2.Get(hdrGW2AConvTurns); got != "2" {
					t.Errorf("turn2 %s=%q want 2", hdrGW2AConvTurns, got)
				}
				if stream {
					if got := h2.Get(hdrGW2ACacheTokens); got != "" {
						t.Errorf("streaming turn2 must not set %s, got %q", hdrGW2ACacheTokens, got)
					}
				} else {
					cacheN, err := strconv.Atoi(h2.Get(hdrGW2ACacheTokens))
					if err != nil || cacheN <= 0 {
						t.Errorf("non-streaming reuse %s=%q want >0", hdrGW2ACacheTokens, h2.Get(hdrGW2ACacheTokens))
					}
				}

				// Turn 3: rollover (since MultiTurnToolMaxTurns == 2 and conv.turn == 2)
				h3 := doCall([]map[string]interface{}{
					{"role": "system", "content": longSys},
					{"role": "user", "content": "turn-1"},
					{"role": "assistant", "content": "reply-10"},
					{"role": "user", "content": "turn-2"},
					{"role": "assistant", "content": "reply-11"},
					{"role": "user", "content": "turn-3"},
				}, true)
				if got := h3.Get(hdrGW2AAccount); got != accountLabel {
					t.Errorf("turn3 %s=%q want %q", hdrGW2AAccount, got, accountLabel)
				}
				if got := h3.Get(hdrGW2AConvAction); got != "rollover" {
					t.Errorf("turn3 %s=%q want rollover", hdrGW2AConvAction, got)
				}
				if got := h3.Get(hdrGW2AConvID); got != "c_abcdef1234" || len(got) != 12 {
					t.Errorf("turn3 %s=%q want 12-char prefix", hdrGW2AConvID, got)
				}
				if got := h3.Get(hdrGW2AConvTurns); got != "1" {
					t.Errorf("turn3 rollover %s=%q want 1", hdrGW2AConvTurns, got)
				}
				if !stream && h3.Get(hdrGW2ACacheTokens) != "0" {
					t.Errorf("non-streaming rollover %s=%q want 0", hdrGW2ACacheTokens, h3.Get(hdrGW2ACacheTokens))
				}

				// Stateless turn (MultiTurn = false)
				rtMu.Lock()
				rtVal.MultiTurn = false
				rtMu.Unlock()
				hs := doCall([]map[string]interface{}{
					{"role": "system", "content": longSys},
					{"role": "user", "content": "stateless-q"},
				}, false)
				if got := hs.Get(hdrGW2AAccount); got != accountLabel {
					t.Errorf("stateless %s=%q want %q", hdrGW2AAccount, got, accountLabel)
				}
				if got := hs.Get(hdrGW2AConvAction); got != "stateless" {
					t.Errorf("stateless %s=%q want stateless", hdrGW2AConvAction, got)
				}
				if got := hs.Get(hdrGW2AConvID); got != "" {
					t.Errorf("stateless %s=%q want empty", hdrGW2AConvID, got)
				}
				if got := hs.Get(hdrGW2AConvTurns); got != "0" {
					t.Errorf("stateless %s=%q want 0", hdrGW2AConvTurns, got)
				}
				if stream {
					if got := hs.Get(hdrGW2ACacheTokens); got != "" {
						t.Errorf("streaming stateless must not set %s, got %q", hdrGW2ACacheTokens, got)
					}
				} else if got := hs.Get(hdrGW2ACacheTokens); got != "0" {
					t.Errorf("non-streaming stateless %s=%q want 0", hdrGW2ACacheTokens, got)
				}
			})
		}
	}
}

func TestTelemetrySanitizationAndShortConvID(t *testing.T) {
	if got := shortConvID("c_5885ca71ebfefafc"); got != "c_5885ca71eb" {
		t.Fatalf("shortConvID=%q want c_5885ca71eb", got)
	}
	if got := shortConvID("short_cid"); got != "short_cid" {
		t.Fatalf("shortConvID=%q want short_cid", got)
	}
	if got := sanitizeHeaderValue("05-10810\r\nX-Injected: bad"); strings.ContainsAny(got, "\r\n") {
		t.Fatalf("sanitizeHeaderValue failed to strip CRLF: %q", got)
	}
	w := httptest.NewRecorder()
	writeTelemetryHeaders(w, gw2aTelemetry{
		Account:    "",
		ConvAction: "stateless",
		ConvID:     "c_must_be_ignored",
		ConvTurns:  9,
	}, false)
	if w.Header().Get(hdrGW2AAccount) != "anonymous" ||
		w.Header().Get(hdrGW2AConvAction) != "stateless" ||
		w.Header().Get(hdrGW2AConvID) != "" ||
		w.Header().Get(hdrGW2AConvTurns) != "0" ||
		w.Header().Get(hdrGW2ACacheTokens) != "" {
		t.Fatalf("unexpected stateless headers: %#v", w.Header())
	}
}
