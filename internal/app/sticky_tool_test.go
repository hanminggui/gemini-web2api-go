package app

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"
)

func resetStickyTestState(t *testing.T) {
	t.Helper()
	resetConversationTestState(t)
	sessionAccountStore.Reset()
	downgradeMu.Lock()
	oldDowngrades := downgradeUntil
	downgradeUntil = map[downgradeKey]time.Time{}
	downgradeMu.Unlock()
	t.Cleanup(func() {
		sessionAccountStore.Reset()
		downgradeMu.Lock()
		downgradeUntil = oldDowngrades
		downgradeMu.Unlock()
	})
}

func TestConversationRequestScopeSessionHeaders(t *testing.T) {
	baseReq := httptest.NewRequest("POST", "/v1/chat/completions", nil)
	baseReq.Header.Set("Authorization", "Bearer shared-upstream-key")
	baseReq.Header.Set("X-Session-Fingerprint", "t1:aaaa1111")

	otherFP := baseReq.Clone(baseReq.Context())
	otherFP.Header.Set("X-Session-Fingerprint", "t1:bbbb2222")

	sameFP := baseReq.Clone(baseReq.Context())
	sameFP.Header.Set("X-Session-ID", "ignored-when-fp-present")

	sidOnlyA := httptest.NewRequest("POST", "/v1/chat/completions", nil)
	sidOnlyA.Header.Set("Authorization", "Bearer shared-upstream-key")
	sidOnlyA.Header.Set("X-Session-ID", "sess-a")

	sidOnlyB := httptest.NewRequest("POST", "/v1/chat/completions", nil)
	sidOnlyB.Header.Set("Authorization", "Bearer shared-upstream-key")
	sidOnlyB.Header.Set("X-Session-ID", "sess-b")

	base := conversationRequestScope(baseReq, "same-cache-key", "same-user")
	if got := conversationRequestScope(sameFP, "same-cache-key", "same-user"); got != base {
		t.Fatal("X-Session-Fingerprint must take precedence over X-Session-ID")
	}
	if got := conversationRequestScope(otherFP, "same-cache-key", "same-user"); got == base {
		t.Fatal("different X-Session-Fingerprint values must produce distinct scopes")
	}
	scopeA := conversationRequestScope(sidOnlyA, "same-cache-key", "same-user")
	scopeB := conversationRequestScope(sidOnlyB, "same-cache-key", "same-user")
	if scopeA == scopeB || scopeA == base {
		t.Fatal("X-Session-ID fallback must isolate distinct sessions")
	}
}

func TestCrossTenantSessionIsolationAllEndpoints(t *testing.T) {
	for _, ep := range []string{"chat", "responses", "gemini"} {
		t.Run(ep, func(t *testing.T) {
			resetStickyTestState(t)
			rtMu.Lock()
			rtVal.MultiTurn = true
			rtVal.MultiTurnToolMaxTurns = 10
			rtMu.Unlock()

			seq := 0
			var seen []struct {
				cid  string
				turn int
			}
			stubConversationTestTurn(t, func(prompt string, _ ModelConfig, st *convState) (*StreamResult, error) {
				if st.turn == 0 {
					seq++
					st.cid = fmt.Sprintf("cid-%s-%d", ep, seq)
				}
				seen = append(seen, struct {
					cid  string
					turn int
				}{cid: st.cid, turn: st.turn})
				st.turn++
				return &StreamResult{Raw: conversationTestRaw(t, "shared-reply")}, nil
			})

			doReq := func(fpHeader, fpVal string, turn2 bool) {
				t.Helper()
				var path string
				var payload map[string]interface{}
				switch ep {
				case "chat":
					path = "/v1/chat/completions"
					msgs := []interface{}{map[string]interface{}{"role": "user", "content": "identical-hello"}}
					if turn2 {
						msgs = append(msgs,
							map[string]interface{}{"role": "assistant", "content": "shared-reply"},
							map[string]interface{}{"role": "user", "content": "identical-followup"},
						)
					}
					payload = map[string]interface{}{
						"model":    "gemini-3.5-flash-lite",
						"messages": msgs,
						"tools": []interface{}{map[string]interface{}{
							"type": "function",
							"function": map[string]interface{}{
								"name": "read_file", "parameters": map[string]interface{}{"type": "object"},
							},
						}},
					}
				case "responses":
					path = "/v1/responses"
					input := []interface{}{map[string]interface{}{"role": "user", "content": "identical-hello"}}
					if turn2 {
						input = append(input,
							map[string]interface{}{"role": "assistant", "content": "shared-reply"},
							map[string]interface{}{"role": "user", "content": "identical-followup"},
						)
					}
					payload = map[string]interface{}{
						"model": "gemini-3.5-flash-lite",
						"input": input,
						"tools": []interface{}{map[string]interface{}{
							"type": "function", "name": "read_file", "parameters": map[string]interface{}{"type": "object"},
						}},
					}
				case "gemini":
					path = "/v1beta/models/gemini-3.5-flash-lite:generateContent"
					contents := []interface{}{map[string]interface{}{"role": "user", "parts": []interface{}{map[string]interface{}{"text": "identical-hello"}}}}
					if turn2 {
						contents = append(contents,
							map[string]interface{}{"role": "model", "parts": []interface{}{map[string]interface{}{"text": "shared-reply"}}},
							map[string]interface{}{"role": "user", "parts": []interface{}{map[string]interface{}{"text": "identical-followup"}}},
						)
					}
					payload = map[string]interface{}{
						"contents": contents,
						"tools": []interface{}{map[string]interface{}{"functionDeclarations": []interface{}{
							map[string]interface{}{"name": "read_file", "parameters": map[string]interface{}{"type": "object"}},
						}}},
					}
				}
				b, _ := json.Marshal(payload)
				req := httptest.NewRequest("POST", path, bytes.NewReader(b))
				// Identical upstream API key across both tenants.
				req.Header.Set("Authorization", "Bearer same-shared-api-key")
				req.Header.Set(fpHeader, fpVal)
				w := httptest.NewRecorder()
				switch ep {
				case "chat":
					handleChatCompletions(w, req)
				case "responses":
					handleResponses(w, req)
				case "gemini":
					handleGeminiModelItem(w, req)
				}
				if w.Code != 200 {
					t.Fatalf("%s status=%d body=%s", ep, w.Code, w.Body.String())
				}
			}

			// Tenant A turn 1, Tenant B turn 1 (identical history!), Tenant A turn 2, Tenant B turn 2.
			doReq("X-Session-Fingerprint", "t1:tenant-alpha", false)
			doReq("X-Session-Fingerprint", "t1:tenant-beta", false)
			doReq("X-Session-Fingerprint", "t1:tenant-alpha", true)
			doReq("X-Session-Fingerprint", "t1:tenant-beta", true)

			if len(seen) != 4 {
				t.Fatalf("expected 4 turns, got %d: %+v", len(seen), seen)
			}
			if seen[0].turn != 0 || seen[1].turn != 0 {
				t.Fatalf("both tenants turn 1 must start fresh: %+v", seen)
			}
			if seen[0].cid == seen[1].cid {
				t.Fatalf("distinct tenants collided on cid: %+v", seen)
			}
			if seen[2].cid != seen[0].cid || seen[2].turn != 1 {
				t.Fatalf("tenant alpha turn 2 must continue its own cid: %+v", seen)
			}
			if seen[3].cid != seen[1].cid || seen[3].turn != 1 {
				t.Fatalf("tenant beta turn 2 must continue its own cid without hijacking alpha: %+v", seen)
			}

			// Fallback header X-Session-ID must also isolate.
			doReq("X-Session-ID", "fallback-sess-1", false)
			doReq("X-Session-ID", "fallback-sess-2", false)
			doReq("X-Session-ID", "fallback-sess-1", true)
			if len(seen) != 7 || seen[4].turn != 0 || seen[5].turn != 0 || seen[4].cid == seen[5].cid || seen[6].cid != seen[4].cid || seen[6].turn != 1 {
				t.Fatalf("X-Session-ID fallback isolation failed: %+v", seen)
			}
		})
	}
}

func TestSessionAccountStoreTTLAndLRU(t *testing.T) {
	c := newSessionAccountCache(50*time.Millisecond, 2)
	c.Set("fp-a", 101)
	c.Set("fp-b", 102)
	// Touch fp-a so fp-b becomes LRU.
	if id, ok := c.Get("fp-a"); !ok || id != 101 {
		t.Fatalf("expected fp-a=101, got %d %v", id, ok)
	}
	c.Set("fp-c", 103)
	if _, ok := c.Get("fp-b"); ok {
		t.Fatal("expected LRU entry fp-b to be evicted")
	}
	if id, ok := c.Get("fp-a"); !ok || id != 101 {
		t.Fatalf("expected fp-a retained, got %d %v", id, ok)
	}
	if id, ok := c.Get("fp-c"); !ok || id != 103 {
		t.Fatalf("expected fp-c retained, got %d %v", id, ok)
	}

	// TTL expiration + Sweep.
	time.Sleep(70 * time.Millisecond)
	c.Sweep()
	if c.Len() != 0 {
		t.Fatalf("expected Sweep to clear expired entries, got len=%d", c.Len())
	}

	// Race test under concurrent Get/Set/Delete/Sweep.
	raceCache := newSessionAccountCache(time.Minute, 32)
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for j := 0; j < 50; j++ {
				fp := fmt.Sprintf("t1:w%d-k%d", worker, j%10)
				raceCache.Set(fp, int64(worker+1))
				raceCache.Get(fp)
				if j%7 == 0 {
					raceCache.Sweep()
				}
				if j%13 == 0 {
					raceCache.Delete(fp)
				}
			}
		}(i)
	}
	wg.Wait()
	if raceCache.Len() > 32 {
		t.Fatalf("bounded cache exceeded maxSize=32: %d", raceCache.Len())
	}
}

func TestStickyAccountAffinityMultiTurnAndStateless(t *testing.T) {
	resetStickyTestState(t)
	rtMu.Lock()
	rtVal.AnonFirst = false
	rtVal.StrictModel = true
	rtVal.StrictModelCooldownMin = 60
	rtVal.MultiTurn = true
	rtVal.MultiTurnToolMaxTurns = 10
	rtMu.Unlock()

	a1 := addTestAccount(t, "sticky-a1")
	a2 := addTestAccount(t, "sticky-a2")
	a3 := addTestAccount(t, "sticky-a3")

	// 1. Multi-turn fresh calls with same X-Session-Fingerprint stay on same account.
	mc := Models["gemini-3.5-flash-lite"]
	mc.SessionFP = "t1:sticky-multi"
	var pickedMulti []int64
	stubConversationTestTurn(t, func(_ string, _ ModelConfig, st *convState) (*StreamResult, error) {
		pickedMulti = append(pickedMulti, st.accountID)
		st.cid = fmt.Sprintf("cid-%d", len(pickedMulti))
		st.turn++
		return &StreamResult{Raw: conversationTestRaw(t, "ok"), AccountID: st.accountID}, nil
	})
	for i := 0; i < 4; i++ {
		msgs := []map[string]interface{}{{"role": "user", "content": fmt.Sprintf("fresh-prompt-%d", i)}}
		if _, _, _, err := callGeminiConv(msgs, mc, nil, nil, nil, nil, conversationOptions{sessionFP: mc.SessionFP}); err != nil {
			t.Fatalf("turn %d err: %v", i, err)
		}
	}
	if len(pickedMulti) != 4 || pickedMulti[0] == 0 {
		t.Fatalf("expected 4 login account picks, got %v", pickedMulti)
	}
	bound := pickedMulti[0]
	for i, id := range pickedMulti {
		if id != bound {
			t.Fatalf("session drifted on fresh call %d: got #%d want #%d (all=%v)", i, id, bound, pickedMulti)
		}
	}

	// 2. Stateless pickAccountForModel honors sticky binding when PinAccountID == 0.
	statelessMC := Models["gemini-3.5-flash-lite"]
	statelessMC.SessionFP = "t1:sticky-multi"
	for i := 0; i < 3; i++ {
		got, _, err := pickAccountForModel(statelessMC, nil)
		if err != nil || got == nil || got.ID != bound {
			t.Fatalf("stateless pick %d expected sticky #%d, got %+v err=%v", i, bound, got, err)
		}
	}

	// 3. Different session fingerprint distributes to another account via normal pool logic.
	otherMC := Models["gemini-3.5-flash-lite"]
	otherMC.SessionFP = "t1:other-session"
	otherAcct, _, err := pickAccountForModel(otherMC, nil)
	if err != nil || otherAcct == nil {
		t.Fatalf("other session pick failed: %v", err)
	}
	if otherAcct.ID == bound && (a1 != a2 && a2 != a3) {
		t.Fatalf("expected unbound session to round-robin away from recently used #%d, got #%d", bound, otherAcct.ID)
	}

	// 4. Graceful drift when sticky account is disabled.
	if err := accountSetStatus(bound, "disabled"); err != nil {
		t.Fatal(err)
	}
	msgs := []map[string]interface{}{{"role": "user", "content": "after-disable"}}
	if _, _, _, err := callGeminiConv(msgs, mc, nil, nil, nil, nil, conversationOptions{sessionFP: mc.SessionFP}); err != nil {
		t.Fatalf("expected graceful drift after disable, got %v", err)
	}
	drifted := pickedMulti[len(pickedMulti)-1]
	if drifted == 0 || drifted == bound {
		t.Fatalf("expected drift away from disabled #%d, got #%d", bound, drifted)
	}
	if gotID, ok := sessionAccountStore.Get(mc.SessionFP); !ok || gotID != drifted {
		t.Fatalf("expected sticky binding updated to #%d, got #%d ok=%v", drifted, gotID, ok)
	}

	// 5. Graceful drift when sticky account is downgraded for the model.
	markDowngraded(drifted, mc)
	msgs2 := []map[string]interface{}{{"role": "user", "content": "after-downgrade"}}
	if _, _, _, err := callGeminiConv(msgs2, mc, nil, nil, nil, nil, conversationOptions{sessionFP: mc.SessionFP}); err != nil {
		t.Fatalf("expected graceful drift after downgrade, got %v", err)
	}
	drifted2 := pickedMulti[len(pickedMulti)-1]
	if drifted2 == 0 || drifted2 == bound || drifted2 == drifted {
		t.Fatalf("expected drift away from disabled #%d & downgraded #%d, got #%d", bound, drifted, drifted2)
	}
	if gotID, ok := sessionAccountStore.Get(mc.SessionFP); !ok || gotID != drifted2 {
		t.Fatalf("expected sticky binding updated to #%d, got #%d ok=%v", drifted2, gotID, ok)
	}
}

func TestStickyAccountGracefulDriftWhenBusyUnderStrictProxyBinding(t *testing.T) {
	resetStickyTestState(t)
	rtMu.Lock()
	rtVal.AnonFirst = false
	rtVal.StrictProxyBinding = true
	rtVal.PerIPConcurrent = 1
	rtVal.PerIPRPM = 0
	rtVal.PerIPRPH = 0
	rtMu.Unlock()

	p1, err := proxyCreate("sticky-p1", "http://127.0.0.1:19101", 1)
	if err != nil {
		t.Fatal(err)
	}
	p2, err := proxyCreate("sticky-p2", "http://127.0.0.1:19102", 1)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = proxyDelete(p1)
		_ = proxyDelete(p2)
	})

	a1 := addTestAccount(t, "busy-a1")
	a2 := addTestAccount(t, "busy-a2")
	bindAccountProxy(a1, p1)
	bindAccountProxy(a2, p2)

	sessionAccountStore.Set("t1:busy-sess", a1)
	mc := Models["gemini-3.5-flash-lite"]
	mc.SessionFP = "t1:busy-sess"

	// Occupy p1's single concurrent slot so a1 is busy.
	ok, reason := trySlotAcquire(p1)
	if !ok {
		t.Fatalf("failed to occupy p1 slot: %s", reason)
	}
	defer slotRelease(p1)

	got, _, err := pickAccountForModel(mc, nil)
	if err != nil || got == nil {
		t.Fatalf("expected fallback account when sticky account proxy is busy, got %+v err=%v", got, err)
	}
	if got.ID == a1 {
		t.Fatalf("sticky account #%d with busy strict proxy must be skipped", a1)
	}
}

func TestBuildContinuationPromptToolAnchorAndChoice(t *testing.T) {
	tools := []map[string]interface{}{
		{"type": "function", "function": map[string]interface{}{
			"name":        "read_file",
			"description": "Reads a local file from disk",
			"parameters":  map[string]interface{}{"type": "object", "properties": map[string]interface{}{"path": map[string]interface{}{"type": "string"}}},
		}},
		{"type": "function", "function": map[string]interface{}{
			"name":        "write_file",
			"description": "Writes a file to disk",
			"parameters":  map[string]interface{}{"type": "object"},
		}},
	}
	msgs := []map[string]interface{}{{"role": "user", "content": "follow-up-question"}}
	plain := buildPrompt(msgs, nil, nil)
	forced := map[string]interface{}{"type": "function", "function": map[string]interface{}{"name": "read_file"}}
	unmatched := map[string]interface{}{"type": "function", "function": map[string]interface{}{"name": "missing_tool"}}

	for _, tc := range []struct {
		name   string
		choice interface{}
	}{
		{"auto", "auto"},
		{"nil", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := buildContinuationPrompt(msgs, tools, tc.choice)
			for _, want := range []string{"follow-up-question", "```tool_call", "read_file, write_file", "ONLY execution channel", "never claim you lack tools"} {
				if !strings.Contains(got, want) {
					t.Errorf("continuation prompt missing %q: %s", want, got)
				}
			}
			for _, forbid := range []string{"Available tools", "Reads a local file", "parameters", "MUST call"} {
				if strings.Contains(got, forbid) {
					t.Errorf("continuation prompt must omit full schema/mandatory text %q: %s", forbid, got)
				}
			}
			if !strings.HasPrefix(got, plain+"\n\n") {
				t.Errorf("anchor must be appended after delta message: %q", got)
			}
		})
	}

	t.Run("required", func(t *testing.T) {
		got := buildContinuationPrompt(msgs, tools, "required")
		for _, want := range []string{"```tool_call", "read_file, write_file", "You MUST call one of the active tools"} {
			if !strings.Contains(got, want) {
				t.Errorf("required continuation prompt missing %q: %s", want, got)
			}
		}
		if strings.Contains(got, "Available tools") {
			t.Errorf("required continuation prompt must not resend full schema: %s", got)
		}
	})

	t.Run("forced_function", func(t *testing.T) {
		got := buildContinuationPrompt(msgs, tools, forced)
		for _, want := range []string{"```tool_call", "(read_file)", `You MUST call the tool "read_file"`} {
			if !strings.Contains(got, want) {
				t.Errorf("forced continuation prompt missing %q: %s", want, got)
			}
		}
		if strings.Contains(got, "write_file") || strings.Contains(got, "Available tools") {
			t.Errorf("forced continuation prompt must restrict to forced tool and omit full schema: %s", got)
		}
	})

	for _, tc := range []struct {
		name   string
		tools  []map[string]interface{}
		choice interface{}
	}{
		{"none", tools, "none"},
		{"no_tools", nil, "required"},
		{"unmatched_forced", tools, unmatched},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := buildContinuationPrompt(msgs, tc.tools, tc.choice); got != plain {
				t.Fatalf("expected zero extra bytes for %s, got %q", tc.name, got)
			}
		})
	}
}

func TestMultiTurnToolSoftRolloverAtMaxTurnsAndStickyAccount(t *testing.T) {
	initTokenizer()
	drain := takeRetired(t, true)
	sessionAccountStore.Reset()
	downgradeMu.Lock()
	oldDowngrades := downgradeUntil
	downgradeUntil = map[downgradeKey]time.Time{}
	downgradeMu.Unlock()
	t.Cleanup(func() {
		sessionAccountStore.Reset()
		downgradeMu.Lock()
		downgradeUntil = oldDowngrades
		downgradeMu.Unlock()
	})

	rtMu.Lock()
	rtVal.AnonFirst = false
	rtVal.StrictModel = true
	rtVal.StrictModelCooldownMin = 60
	rtVal.MultiTurn = true
	rtVal.MultiTurnToolMaxTurns = 4
	rtMu.Unlock()

	_ = addTestAccount(t, "roll-a1")
	_ = addTestAccount(t, "roll-a2")
	_ = addTestAccount(t, "roll-a3")

	mc := Models["gemini-3.5-flash-lite"]
	mc.SessionFP = "t1:rollover-session"
	tools := []map[string]interface{}{
		{"type": "function", "function": map[string]interface{}{
			"name":        "read_file",
			"description": "Read a file",
			"parameters":  map[string]interface{}{"type": "object", "properties": map[string]interface{}{"path": map[string]interface{}{"type": "string"}}},
		}},
	}

	type turnLog struct {
		cid       string
		turn      int
		accountID int64
		prompt    string
	}
	var logs []turnLog
	cidSeq := 0
	stubConversationTestTurn(t, func(prompt string, _ ModelConfig, st *convState) (*StreamResult, error) {
		if st.turn == 0 {
			cidSeq++
			st.cid = fmt.Sprintf("c_roll_%d", cidSeq)
		}
		logs = append(logs, turnLog{cid: st.cid, turn: st.turn, accountID: st.accountID, prompt: prompt})
		turnIdx := len(logs)
		st.turn++
		reply := fmt.Sprintf("```tool_call\n{\"name\":\"read_file\",\"arguments\":{\"path\":\"f%d.txt\"}}\n```", turnIdx)
		return &StreamResult{Raw: conversationTestRaw(t, reply), AccountID: st.accountID}, nil
	})

	msgs := []map[string]interface{}{
		{"role": "system", "content": strings.Repeat("Long stable system prompt. ", 25)},
		{"role": "user", "content": "start task"},
	}

	var stickyAcct int64
	// Run 15 turns (rollovers fire before turn 5, 9, 13 -> 4 distinct cids).
	for step := 1; step <= 15; step++ {
		text, calls, res, err := callGeminiConv(msgs, mc, tools, "auto", nil, nil, conversationOptions{
			requestScope: "rollover-scope",
			sessionFP:    mc.SessionFP,
		})
		if err != nil {
			t.Fatalf("step %d failed: %v", step, err)
		}
		if len(calls) != 1 || calls[0].Function.Name != "read_file" {
			t.Fatalf("step %d expected 1 read_file call, got text=%q calls=%+v", step, text, calls)
		}
		cur := logs[len(logs)-1]
		if step == 1 {
			stickyAcct = cur.accountID
			if stickyAcct == 0 {
				t.Fatal("expected real login account on step 1")
			}
		} else if cur.accountID != stickyAcct {
			t.Fatalf("step %d drifted from sticky account #%d to #%d", step, stickyAcct, cur.accountID)
		}
		isFreshStep := (step-1)%4 == 0
		if isFreshStep {
			if cur.turn != 0 {
				t.Fatalf("step %d should be fresh/rollover (turn=0), got turn=%d", step, cur.turn)
			}
			if !strings.Contains(cur.prompt, "Available tools") {
				t.Fatalf("step %d fresh/rollover must re-anchor full tools schema", step)
			}
			if res.CachedPromptTokens != 0 {
				t.Fatalf("step %d fresh/rollover must report CachedPromptTokens=0, got %d", step, res.CachedPromptTokens)
			}
		} else {
			if cur.turn != (step-1)%4 {
				t.Fatalf("step %d expected continuation turn=%d, got %d", step, (step-1)%4, cur.turn)
			}
			if strings.Contains(cur.prompt, "Available tools") {
				t.Fatalf("step %d continuation must not resend full tools schema", step)
			}
			if !strings.Contains(cur.prompt, "```tool_call") || !strings.Contains(cur.prompt, "(read_file)") {
				t.Fatalf("step %d continuation missing compact tool reminder: %s", step, cur.prompt)
			}
			if res.CachedPromptTokens <= 0 {
				t.Fatalf("step %d continuation should report positive CachedPromptTokens", step)
			}
		}

		// Append assistant tool_call + tool result for next step.
		callItems := []interface{}{conversationTestCall(calls[0].ID, calls[0].Function.Name, calls[0].Function.Arguments)}
		msgs = append(msgs,
			map[string]interface{}{"role": "assistant", "content": text, "tool_calls": callItems},
			map[string]interface{}{"role": "tool", "tool_call_id": calls[0].ID, "name": "read_file", "content": fmt.Sprintf("contents-%d", step)},
		)
	}

	// Verify old cids (c_roll_1, c_roll_2, c_roll_3) were cleanly retired via convRetire.
	retired := retiredCIDs(drain())
	if strings.Join(retired, ",") != "c_roll_1,c_roll_2,c_roll_3" {
		t.Fatalf("expected retired cids c_roll_1,c_roll_2,c_roll_3, got %v", retired)
	}

	// Now disable stickyAcct before step 16 (continuation on c_roll_4) and step 17 (rollover to c_roll_5).
	// On step 17 rollover, it must gracefully drift to another healthy account and update sticky binding!
	// Step 16 continues c_roll_4 (turn 3), then step 17 hits maxTurns=4 and rolls over.
	_, calls16, _, err := callGeminiConv(msgs, mc, tools, "auto", nil, nil, conversationOptions{
		requestScope: "rollover-scope",
		sessionFP:    mc.SessionFP,
	})
	if err != nil {
		t.Fatalf("step 16 failed: %v", err)
	}
	msgs = append(msgs,
		map[string]interface{}{"role": "assistant", "content": "", "tool_calls": []interface{}{conversationTestCall(calls16[0].ID, calls16[0].Function.Name, calls16[0].Function.Arguments)}},
		map[string]interface{}{"role": "tool", "tool_call_id": calls16[0].ID, "name": "read_file", "content": "contents-16"},
	)

	if err := accountSetStatus(stickyAcct, "disabled"); err != nil {
		t.Fatal(err)
	}
	_, _, _, err = callGeminiConv(msgs, mc, tools, "auto", nil, nil, conversationOptions{
		requestScope: "rollover-scope",
		sessionFP:    mc.SessionFP,
	})
	if err != nil {
		t.Fatalf("step 17 rollover after disabling sticky account failed: %v", err)
	}
	lastLog := logs[len(logs)-1]
	if lastLog.turn != 0 || lastLog.cid != "c_roll_5" {
		t.Fatalf("step 17 must roll over to fresh c_roll_5, got %+v", lastLog)
	}
	if lastLog.accountID == 0 || lastLog.accountID == stickyAcct {
		t.Fatalf("step 17 must drift away from disabled #%d, got #%d", stickyAcct, lastLog.accountID)
	}
	if gotID, ok := sessionAccountStore.Get(mc.SessionFP); !ok || gotID != lastLog.accountID {
		t.Fatalf("sticky store must update to drifted account #%d, got #%d ok=%v", lastLog.accountID, gotID, ok)
	}
}

func TestMultiTurnToolSoftRolloverOnUnparseableToolCall(t *testing.T) {
	drain := takeRetired(t, true)
	sessionAccountStore.Reset()
	t.Cleanup(func() { sessionAccountStore.Reset() })

	rtMu.Lock()
	rtVal.AnonFirst = false
	rtVal.MultiTurn = true
	rtVal.MultiTurnToolMaxTurns = 10
	rtMu.Unlock()

	_ = addTestAccount(t, "unparse-a1")
	_ = addTestAccount(t, "unparse-a2")

	mc := Models["gemini-3.5-flash-lite"]
	mc.SessionFP = "t1:unparse-rollover"
	tools := conversationTestTools()

	var seen []struct {
		cid       string
		turn      int
		accountID int64
		prompt    string
	}
	cidSeq := 0
	callIdx := 0
	stubConversationTestTurn(t, func(prompt string, _ ModelConfig, st *convState) (*StreamResult, error) {
		callIdx++
		if st.turn == 0 {
			cidSeq++
			st.cid = fmt.Sprintf("c_unparse_%d", cidSeq)
		}
		seen = append(seen, struct {
			cid       string
			turn      int
			accountID int64
			prompt    string
		}{cid: st.cid, turn: st.turn, accountID: st.accountID, prompt: prompt})
		st.turn++
		switch callIdx {
		case 1:
			return &StreamResult{Raw: conversationTestRaw(t, "turn-1-ok"), AccountID: st.accountID}, nil
		case 2, 3:
			// Continuation turn + same-conversation repair both emit unparseable tool_call.
			return &StreamResult{Raw: conversationTestRaw(t, "```tool_call\n{\"name\":\"read_file\",\"arguments\":{\"path\":\"a\"%\"b\"}}\n```"), AccountID: st.accountID}, nil
		case 4:
			// Soft rollover fresh turn with full tools schema succeeds!
			return &StreamResult{Raw: conversationTestRaw(t, "```tool_call\n{\"name\":\"read_file\",\"arguments\":{\"path\":\"fixed.txt\"}}\n```"), AccountID: st.accountID}, nil
		default:
			return &StreamResult{Raw: conversationTestRaw(t, "continued-after-rollover"), AccountID: st.accountID}, nil
		}
	})

	msgs1 := []map[string]interface{}{{"role": "user", "content": "start"}}
	if _, _, _, err := callGeminiConv(msgs1, mc, tools, "auto", nil, nil, conversationOptions{requestScope: "u-scope", sessionFP: mc.SessionFP}); err != nil {
		t.Fatalf("turn 1 failed: %v", err)
	}
	msgs2 := append(append([]map[string]interface{}{}, msgs1...),
		map[string]interface{}{"role": "assistant", "content": "turn-1-ok"},
		map[string]interface{}{"role": "user", "content": "now call read_file"},
	)
	_, calls, res2, err := callGeminiConv(msgs2, mc, tools, "auto", nil, nil, conversationOptions{requestScope: "u-scope", sessionFP: mc.SessionFP})
	if err != nil {
		t.Fatalf("expected transparent soft rollover recovery, got err=%v", err)
	}
	if len(calls) != 1 || calls[0].Function.Name != "read_file" {
		t.Fatalf("expected valid read_file tool call after rollover, got %+v", calls)
	}
	if res2.CachedPromptTokens != 0 {
		t.Fatalf("rollover turn must report CachedPromptTokens=0, got %d", res2.CachedPromptTokens)
	}
	if len(seen) != 4 {
		t.Fatalf("expected 4 upstream turns (fresh, cont, repair, rollover), got %d", len(seen))
	}
	if seen[3].cid != "c_unparse_2" || seen[3].turn != 0 {
		t.Fatalf("expected rollover onto fresh cid c_unparse_2 turn=0, got %+v", seen[3])
	}
	if seen[3].accountID != seen[0].accountID {
		t.Fatalf("rollover must stay on same sticky account #%d, got #%d", seen[0].accountID, seen[3].accountID)
	}
	if !strings.Contains(seen[3].prompt, "Available tools") {
		t.Fatalf("rollover prompt must re-anchor full tools schema: %s", seen[3].prompt)
	}
	retired := retiredCIDs(drain())
	if len(retired) != 1 || retired[0] != "c_unparse_1" {
		t.Fatalf("expected old cid c_unparse_1 retired via convRetire, got %v", retired)
	}

	// Next turn continues on the rolled-over cid c_unparse_2.
	msgs3 := append(append([]map[string]interface{}{}, msgs2...),
		map[string]interface{}{"role": "assistant", "content": "", "tool_calls": []interface{}{conversationTestCall(calls[0].ID, calls[0].Function.Name, calls[0].Function.Arguments)}},
		map[string]interface{}{"role": "tool", "tool_call_id": calls[0].ID, "name": "read_file", "content": "ok"},
	)
	if text3, _, _, err := callGeminiConv(msgs3, mc, tools, "auto", nil, nil, conversationOptions{requestScope: "u-scope", sessionFP: mc.SessionFP}); err != nil || text3 != "continued-after-rollover" {
		t.Fatalf("turn 3 continuation after rollover failed: text=%q err=%v", text3, err)
	}
	if len(seen) != 5 || seen[4].cid != "c_unparse_2" || seen[4].turn != 1 {
		t.Fatalf("expected turn 3 to continue c_unparse_2 turn=1, got %+v", seen[4])
	}
}

func TestMultiTurnToolSoftRolloverDisabledWhenZero(t *testing.T) {
	resetStickyTestState(t)
	rtMu.Lock()
	rtVal.MultiTurn = true
	rtVal.MultiTurnToolMaxTurns = 0
	rtMu.Unlock()

	mc := Models["gemini-3.5-flash-lite"]
	tools := conversationTestTools()
	cidSeq := 0
	stubConversationTestTurn(t, func(_ string, _ ModelConfig, st *convState) (*StreamResult, error) {
		if st.turn == 0 {
			cidSeq++
			st.cid = fmt.Sprintf("c_zero_%d", cidSeq)
		}
		st.turn++
		return &StreamResult{Raw: conversationTestRaw(t, "ok")}, nil
	})

	msgs := []map[string]interface{}{{"role": "user", "content": "q0"}}
	for i := 1; i <= 12; i++ {
		if _, _, _, err := callGeminiConv(msgs, mc, tools, "auto", nil, nil, conversationOptions{requestScope: "zero-scope"}); err != nil {
			t.Fatalf("turn %d err: %v", i, err)
		}
		msgs = append(msgs,
			map[string]interface{}{"role": "assistant", "content": "ok"},
			map[string]interface{}{"role": "user", "content": fmt.Sprintf("q%d", i)},
		)
	}
	if cidSeq != 1 {
		t.Fatalf("expected zero rollovers when multi_turn_tool_max_turns=0, got %d cids", cidSeq)
	}
}

func TestRuntimeConfigAdminUIRTGroupsParity(t *testing.T) {
	htmlBytes, err := adminUIFS.ReadFile("admin_ui/index.html")
	if err != nil {
		t.Fatalf("read admin_ui/index.html: %v", err)
	}
	html := string(htmlBytes)
	start := strings.Index(html, "const RT_GROUPS = [")
	if start < 0 {
		t.Fatal("RT_GROUPS definition not found in admin_ui/index.html")
	}
	end := strings.Index(html[start:], "\n];")
	if end < 0 {
		t.Fatal("RT_GROUPS closing bracket not found in admin_ui/index.html")
	}
	block := html[start : start+end+3]

	keyRe := regexp.MustCompile(`\{\s*k:\s*'([a-z0-9_]+)'`)
	uiKeys := map[string]bool{}
	for _, m := range keyRe.FindAllStringSubmatch(block, -1) {
		uiKeys[m[1]] = true
	}

	rtType := reflect.TypeOf(RuntimeConfig{})
	structKeys := map[string]bool{}
	for i := 0; i < rtType.NumField(); i++ {
		tag := rtType.Field(i).Tag.Get("json")
		name := strings.Split(tag, ",")[0]
		if name == "" || name == "-" {
			continue
		}
		structKeys[name] = true
		if !uiKeys[name] {
			t.Errorf("RuntimeConfig field %q missing from admin_ui RT_GROUPS (would be zeroed on Admin UI save!)", name)
		}
	}
	for k := range uiKeys {
		if !structKeys[k] {
			t.Errorf("admin_ui RT_GROUPS key %q does not exist on RuntimeConfig", k)
		}
	}
	if !uiKeys["multi_turn_tool_max_turns"] {
		t.Fatal("multi_turn_tool_max_turns must be wired in RT_GROUPS")
	}

	// Simulate an Admin UI PUT /admin/api/config built strictly from RT_GROUPS keys.
	savedCfg := cfg
	oldRT := rtCfg()
	oldKV := kvGet(runtimeConfigKey)
	t.Cleanup(func() {
		cfg = savedCfg
		if oldKV == "" {
			_, _ = getDB().Exec(`DELETE FROM kv WHERE key=?`, runtimeConfigKey)
		} else {
			_ = kvSet(runtimeConfigKey, oldKV)
		}
		rtMu.Lock()
		rtVal = oldRT
		rtMu.Unlock()
	})

	cfg = defaultConfig()
	cfg.DBPath = savedCfg.DBPath
	_, _ = getDB().Exec(`DELETE FROM kv WHERE key=?`, runtimeConfigKey)
	initRuntimeConfig()
	if rtCfg().MultiTurnToolMaxTurns != 10 {
		t.Fatalf("expected default multi_turn_tool_max_turns=10, got %d", rtCfg().MultiTurnToolMaxTurns)
	}

	// Build JSON object containing ONLY RT_GROUPS keys (exact behavior of saveRtCfg).
	curBytes, _ := json.Marshal(rtCfg())
	var curMap map[string]interface{}
	if err := json.Unmarshal(curBytes, &curMap); err != nil {
		t.Fatal(err)
	}
	putBody := map[string]interface{}{}
	for k := range uiKeys {
		putBody[k] = curMap[k]
	}
	putBody["multi_turn_tool_max_turns"] = 14
	rawPut, _ := json.Marshal(putBody)

	w := httptest.NewRecorder()
	handleAdminConfig(w, httptest.NewRequest("PUT", "/admin/api/config", bytes.NewReader(rawPut)))
	if w.Code != 200 {
		t.Fatalf("PUT /admin/api/config status=%d body=%s", w.Code, w.Body.String())
	}
	if rtCfg().MultiTurnToolMaxTurns != 14 {
		t.Fatalf("expected multi_turn_tool_max_turns=14 after PUT, got %d", rtCfg().MultiTurnToolMaxTurns)
	}
	// Reload from DB to verify persistence.
	initRuntimeConfig()
	if rtCfg().MultiTurnToolMaxTurns != 14 {
		t.Fatalf("expected multi_turn_tool_max_turns=14 after DB reload, got %d", rtCfg().MultiTurnToolMaxTurns)
	}

	// Invalid bounds must return 400.
	for _, bad := range []int{-1, 1001} {
		putBody["multi_turn_tool_max_turns"] = bad
		rawBad, _ := json.Marshal(putBody)
		wBad := httptest.NewRecorder()
		handleAdminConfig(wBad, httptest.NewRequest("PUT", "/admin/api/config", bytes.NewReader(rawBad)))
		if wBad.Code != 400 {
			t.Fatalf("expected 400 for multi_turn_tool_max_turns=%d, got %d body=%s", bad, wBad.Code, wBad.Body.String())
		}
	}
	if rtCfg().MultiTurnToolMaxTurns != 14 {
		t.Fatalf("invalid PUT must not mutate active config, got %d", rtCfg().MultiTurnToolMaxTurns)
	}
}

// Sanity test that a simulated XSRF failure on sticky account during fresh conv
// rolls over cleanly to the next healthy account and updates sticky binding.
func TestStickyAccountXSRFFailureRebindsHealthyAccount(t *testing.T) {
	resetStickyTestState(t)
	rtMu.Lock()
	rtVal.AnonFirst = false
	rtVal.MultiTurn = true
	rtMu.Unlock()

	dead := addTestAccount(t, "xsrf-dead")
	alive := addTestAccount(t, "xsrf-alive")
	sessionAccountStore.Set("t1:xsrf-sess", dead)

	mc := Models["gemini-3.5-flash-lite"]
	mc.SessionFP = "t1:xsrf-sess"
	var tried []int64
	stubConversationTestTurn(t, func(_ string, _ ModelConfig, st *convState) (*StreamResult, error) {
		tried = append(tried, st.accountID)
		if st.accountID == dead {
			return &StreamResult{AccountID: dead}, &convAccountUnusableError{AccountID: dead, Err: errors.New("no SNlM0e in page")}
		}
		st.cid = "c_xsrf_ok"
		st.turn++
		return &StreamResult{Raw: conversationTestRaw(t, "ok"), AccountID: st.accountID}, nil
	})

	text, _, _, err := callGeminiConv([]map[string]interface{}{{"role": "user", "content": "hi"}}, mc, nil, nil, nil, nil, conversationOptions{sessionFP: mc.SessionFP})
	if err != nil || text != "ok" {
		t.Fatalf("expected recovery onto alive account, got text=%q err=%v tried=%v", text, err, tried)
	}
	if len(tried) < 2 || tried[0] != dead || tried[1] == dead {
		t.Fatalf("expected sticky dead #%d first then healthy switch (alive=#%d), tried=%v", dead, alive, tried)
	}
	if gotID, ok := sessionAccountStore.Get(mc.SessionFP); !ok || gotID != tried[len(tried)-1] {
		t.Fatalf("expected sticky binding updated to #%d, got #%d ok=%v", tried[len(tried)-1], gotID, ok)
	}
}

// End-to-end test of stateless streamGenerateWithFiles sticky account binding & reuse.
func TestStatelessStreamGenerateStickyAffinity(t *testing.T) {
	resetStickyTestState(t)
	rawResp := conversationTestRaw(t, "stateless-ok")
	withGenerationPage(t, false, func(r *http.Request) (*http.Response, error) {
		switch {
		case r.URL.Path == "/app":
			return generationPage(200, "", `{"SNlM0e":"tok:stateless123456"}`)(r)
		case strings.Contains(r.URL.Path, "StreamGenerate"):
			return generationPage(200, "", ")]}'\n"+rawResp)(r)
		case strings.Contains(r.URL.Path, "batchexecute"):
			return generationPage(200, "", "[]")(r)
		}
		return generationPage(200, "", "[]")(r)
	})
	rtMu.Lock()
	rtVal.AnonFirst = false
	rtVal.MultiTurn = false
	rtVal.RetryAttempts = 1
	rtVal.StrictModel = false
	rtVal.TemporaryChat = false
	rtVal.AutoDeleteConversation = false
	rtVal.WebChannel = false
	rtMu.Unlock()

	a1 := addTestAccount(t, "stateless-a1")
	a2 := addTestAccount(t, "stateless-a2")
	_ = a1
	_ = a2

	mc := Models["gemini-3.5-flash-lite"]
	mc.SessionFP = "t1:stateless-sticky-fp"

	res1, err := streamGenerateWithFiles("hello 1", "hello 1", mc, nil, nil, nil)
	if err != nil {
		t.Fatalf("stateless turn 1 failed: %v", err)
	}
	if res1.AccountID == 0 {
		t.Fatal("expected non-zero login account on stateless turn 1")
	}
	boundID, ok := sessionAccountStore.Get(mc.SessionFP)
	if !ok || boundID != res1.AccountID {
		t.Fatalf("expected sessionAccountStore bound to #%d, got #%d ok=%v", res1.AccountID, boundID, ok)
	}

	// Subsequent stateless turns with the same SessionFP must stay on the same sticky account.
	for i := 2; i <= 4; i++ {
		res, err := streamGenerateWithFiles(fmt.Sprintf("hello %d", i), fmt.Sprintf("hello %d", i), mc, nil, nil, nil)
		if err != nil {
			t.Fatalf("stateless turn %d failed: %v", i, err)
		}
		if res.AccountID != boundID {
			t.Fatalf("stateless turn %d drifted from sticky account #%d to #%d", i, boundID, res.AccountID)
		}
	}
}
