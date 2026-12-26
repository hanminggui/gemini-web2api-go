package app

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func parseOpenAISSEUsage(t *testing.T, body string) map[string]interface{} {
	t.Helper()
	var lastUsage map[string]interface{}
	for _, line := range strings.Split(body, "\n") {
		line = strings.TrimSpace(line)
		if !strings.HasPrefix(line, "data: ") {
			continue
		}
		payload := strings.TrimPrefix(line, "data: ")
		if payload == "[DONE]" {
			continue
		}
		var chunk map[string]interface{}
		if err := json.Unmarshal([]byte(payload), &chunk); err != nil {
			t.Fatalf("bad SSE chunk %q: %v", payload, err)
		}
		if u, ok := chunk["usage"].(map[string]interface{}); ok && u != nil {
			lastUsage = u
		}
	}
	if lastUsage == nil {
		t.Fatalf("missing usage chunk in SSE body: %s", body)
	}
	return lastUsage
}

func parseResponsesCompletedUsage(t *testing.T, body string) map[string]interface{} {
	t.Helper()
	for _, line := range strings.Split(body, "\n") {
		line = strings.TrimSpace(line)
		if !strings.HasPrefix(line, "data: ") {
			continue
		}
		var event map[string]interface{}
		if err := json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &event); err != nil {
			t.Fatalf("bad responses SSE event %q: %v", line, err)
		}
		if getStr(event, "type") == "response.completed" {
			resp, _ := event["response"].(map[string]interface{})
			u, _ := resp["usage"].(map[string]interface{})
			if u == nil {
				t.Fatalf("missing usage in response.completed: %#v", resp)
			}
			return u
		}
	}
	t.Fatalf("missing response.completed event in SSE body: %s", body)
	return nil
}

func jsonInt(t *testing.T, m map[string]interface{}, key string) int {
	t.Helper()
	v, ok := m[key]
	if !ok {
		t.Fatalf("missing key %q in %#v", key, m)
	}
	f, ok := v.(float64)
	if !ok {
		t.Fatalf("key %q is %T, want float64 in %#v", key, v, m)
	}
	return int(f)
}

func TestUsageToolCallOnlyCountsAcrossAllProtocols(t *testing.T) {
	initTokenizer()
	resetConversationTestState(t)
	rtMu.Lock()
	rtVal.MultiTurn = false
	rtMu.Unlock()

	rawCall := "```tool_call\n{\"name\":\"get_weather\",\"arguments\":{\"city\":\"San Francisco\",\"unit\":\"celsius\"}}\n```"
	expectedCalls := []ToolCall{{
		ID:   "call_expected",
		Type: "function",
		Function: ToolCallFunction{
			Name:      "get_weather",
			Arguments: `{"city":"San Francisco","unit":"celsius"}`,
		},
	}}
	wantToolTokens := countTokens(toolCallsTokenText(expectedCalls))
	if wantToolTokens <= 0 {
		t.Fatalf("expected positive tool call token count, got %d", wantToolTokens)
	}

	// Gemini generateContent
	stubGeminiCall(t, "", expectedCalls, &StreamResult{}, nil)
	geminiBody := `{"contents":[{"parts":[{"text":"weather?"}]}],"tools":[{"functionDeclarations":[{"name":"get_weather"}]}]}`
	w := httptest.NewRecorder()
	handleGeminiModelItem(w, httptest.NewRequest("POST", "/v1beta/models/gemini-3.5-flash-lite:generateContent", strings.NewReader(geminiBody)))
	if w.Code != 200 {
		t.Fatalf("gemini generateContent status=%d body=%s", w.Code, w.Body.String())
	}
	var gResp struct {
		UsageMetadata map[string]int `json:"usageMetadata"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &gResp); err != nil {
		t.Fatal(err)
	}
	if gResp.UsageMetadata["candidatesTokenCount"] != wantToolTokens {
		t.Fatalf("gemini candidatesTokenCount=%d want %d (usage=%v)", gResp.UsageMetadata["candidatesTokenCount"], wantToolTokens, gResp.UsageMetadata)
	}
	if gResp.UsageMetadata["totalTokenCount"] != gResp.UsageMetadata["promptTokenCount"]+wantToolTokens {
		t.Fatalf("gemini totalTokenCount mismatch: %v", gResp.UsageMetadata)
	}

	// Gemini streamGenerateContent?alt=sse
	stubGeminiStream(t, "", []string{rawCall}, nil)
	w = httptest.NewRecorder()
	handleGeminiModelItem(w, httptest.NewRequest("POST", "/v1beta/models/gemini-3.5-flash-lite:streamGenerateContent?alt=sse", strings.NewReader(geminiBody)))
	if w.Code != 200 {
		t.Fatalf("gemini stream status=%d body=%s", w.Code, w.Body.String())
	}
	gChunks := sseChunks(t, w.Body.String())
	gLastUsage := gChunks[len(gChunks)-1]["usageMetadata"].(map[string]interface{})
	if got := jsonInt(t, gLastUsage, "candidatesTokenCount"); got != wantToolTokens {
		t.Fatalf("gemini stream candidatesTokenCount=%d want %d (usage=%v)", got, wantToolTokens, gLastUsage)
	}
	if jsonInt(t, gLastUsage, "totalTokenCount") != jsonInt(t, gLastUsage, "promptTokenCount")+wantToolTokens {
		t.Fatalf("gemini stream totalTokenCount mismatch: %v", gLastUsage)
	}

	// OpenAI Chat Completions (non-stream & stream) and Responses (non-stream & stream)
	// exercise the real handler -> callGeminiConv/stream path.
	rtMu.Lock()
	rtVal.MultiTurn = true
	rtMu.Unlock()
	stubConversationTestTurn(t, func(_ string, _ ModelConfig, st *convState) (*StreamResult, error) {
		st.cid = "conv-tool-only"
		st.turn++
		return &StreamResult{Raw: conversationTestRaw(t, rawCall)}, nil
	})

	chatBase := map[string]interface{}{
		"model":    "gemini-3.5-flash-lite",
		"messages": []interface{}{map[string]interface{}{"role": "user", "content": "weather in SF?"}},
		"tools":    []interface{}{map[string]interface{}{"type": "function", "function": map[string]interface{}{"name": "get_weather"}}},
	}

	// Chat non-stream
	b, _ := json.Marshal(chatBase)
	w = httptest.NewRecorder()
	handleChatCompletions(w, httptest.NewRequest("POST", "/v1/chat/completions", bytes.NewReader(b)))
	if w.Code != 200 {
		t.Fatalf("chat non-stream status=%d body=%s", w.Code, w.Body.String())
	}
	var chatResp map[string]interface{}
	if err := json.Unmarshal(w.Body.Bytes(), &chatResp); err != nil {
		t.Fatal(err)
	}
	chatUsage := chatResp["usage"].(map[string]interface{})
	if got := jsonInt(t, chatUsage, "completion_tokens"); got != wantToolTokens {
		t.Fatalf("chat non-stream completion_tokens=%d want %d (usage=%v)", got, wantToolTokens, chatUsage)
	}
	if jsonInt(t, chatUsage, "total_tokens") != jsonInt(t, chatUsage, "prompt_tokens")+wantToolTokens {
		t.Fatalf("chat non-stream total_tokens mismatch: %v", chatUsage)
	}
	if _, hasCached := chatUsage["prompt_tokens_details"]; hasCached {
		t.Fatalf("fresh chat turn must omit prompt_tokens_details: %v", chatUsage)
	}

	// Chat stream with include_usage=true
	resetConversationTestState(t)
	rtMu.Lock()
	rtVal.MultiTurn = true
	rtMu.Unlock()
	chatStreamReq := map[string]interface{}{
		"model":          chatBase["model"],
		"messages":       chatBase["messages"],
		"tools":          chatBase["tools"],
		"stream":         true,
		"stream_options": map[string]interface{}{"include_usage": true},
	}
	b, _ = json.Marshal(chatStreamReq)
	w = httptest.NewRecorder()
	handleChatCompletions(w, httptest.NewRequest("POST", "/v1/chat/completions", bytes.NewReader(b)))
	if w.Code != 200 {
		t.Fatalf("chat stream status=%d body=%s", w.Code, w.Body.String())
	}
	chatStreamUsage := parseOpenAISSEUsage(t, w.Body.String())
	if got := jsonInt(t, chatStreamUsage, "completion_tokens"); got != wantToolTokens {
		t.Fatalf("chat stream completion_tokens=%d want %d (usage=%v)", got, wantToolTokens, chatStreamUsage)
	}
	if jsonInt(t, chatStreamUsage, "total_tokens") != jsonInt(t, chatStreamUsage, "prompt_tokens")+wantToolTokens {
		t.Fatalf("chat stream total_tokens mismatch: %v", chatStreamUsage)
	}

	// Responses non-stream
	resetConversationTestState(t)
	rtMu.Lock()
	rtVal.MultiTurn = true
	rtMu.Unlock()
	respBase := map[string]interface{}{
		"model": "gemini-3.5-flash-lite",
		"input": []interface{}{map[string]interface{}{"role": "user", "content": "weather in SF?"}},
		"tools": []interface{}{map[string]interface{}{"type": "function", "name": "get_weather", "parameters": map[string]interface{}{"type": "object"}}},
	}
	b, _ = json.Marshal(respBase)
	w = httptest.NewRecorder()
	handleResponses(w, httptest.NewRequest("POST", "/v1/responses", bytes.NewReader(b)))
	if w.Code != 200 {
		t.Fatalf("responses non-stream status=%d body=%s", w.Code, w.Body.String())
	}
	var respObj map[string]interface{}
	if err := json.Unmarshal(w.Body.Bytes(), &respObj); err != nil {
		t.Fatal(err)
	}
	respUsage := respObj["usage"].(map[string]interface{})
	if got := jsonInt(t, respUsage, "output_tokens"); got != wantToolTokens {
		t.Fatalf("responses non-stream output_tokens=%d want %d (usage=%v)", got, wantToolTokens, respUsage)
	}
	if jsonInt(t, respUsage, "total_tokens") != jsonInt(t, respUsage, "input_tokens")+wantToolTokens {
		t.Fatalf("responses non-stream total_tokens mismatch: %v", respUsage)
	}

	// Responses stream
	resetConversationTestState(t)
	rtMu.Lock()
	rtVal.MultiTurn = true
	rtMu.Unlock()
	respBase["stream"] = true
	b, _ = json.Marshal(respBase)
	w = httptest.NewRecorder()
	handleResponses(w, httptest.NewRequest("POST", "/v1/responses", bytes.NewReader(b)))
	if w.Code != 200 {
		t.Fatalf("responses stream status=%d body=%s", w.Code, w.Body.String())
	}
	respStreamUsage := parseResponsesCompletedUsage(t, w.Body.String())
	if got := jsonInt(t, respStreamUsage, "output_tokens"); got != wantToolTokens {
		t.Fatalf("responses stream output_tokens=%d want %d (usage=%v)", got, wantToolTokens, respStreamUsage)
	}
	if jsonInt(t, respStreamUsage, "total_tokens") != jsonInt(t, respStreamUsage, "input_tokens")+wantToolTokens {
		t.Fatalf("responses stream total_tokens mismatch: %v", respStreamUsage)
	}

	// Verify recordRequest persists tool-call-only output_tokens & response_chars.
	markerModel := "usage-test-tool-only"
	recordRequest("chat.completions", markerModel, "prompt text", "", expectedCalls, &StreamResult{TotalMs: 12}, 200, "", false)
	var dbRespChars, dbOutTokens int
	deadline := time.Now().Add(2 * time.Second)
	for {
		err := getDB().QueryRow(`SELECT response_chars, output_tokens FROM requests WHERE model=? ORDER BY id DESC LIMIT 1`, markerModel).Scan(&dbRespChars, &dbOutTokens)
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for recorded request row: %v", err)
		}
		time.Sleep(15 * time.Millisecond)
	}
	wantChars := len(toolCallsTokenText(expectedCalls))
	if dbRespChars != wantChars || dbOutTokens != wantToolTokens {
		t.Fatalf("requests row got chars=%d tokens=%d, want chars=%d tokens=%d", dbRespChars, dbOutTokens, wantChars, wantToolTokens)
	}
}

func TestUsageTextToolCallAndReasoningSeparation(t *testing.T) {
	initTokenizer()
	oldRT := rtVal
	t.Cleanup(func() { rtMu.Lock(); rtVal = oldRT; rtMu.Unlock() })
	rtMu.Lock()
	rtVal.ReportCachedTokens = true
	rtVal.CachedTokensScale = 1.0
	rtMu.Unlock()

	prompt := "Check Paris weather and explain briefly."
	text := "Checking Paris weather now."
	reasoning := "The user asked about Paris weather, so I should invoke get_weather."
	calls := []ToolCall{{
		ID:       "call_1",
		Type:     "function",
		Function: ToolCallFunction{Name: "get_weather", Arguments: `{"city":"Paris"}`},
	}}

	wantPrompt := countTokens(prompt)
	wantText := countTokens(text)
	wantCalls := countTokens(toolCallsTokenText(calls))
	wantOut := wantText + wantCalls
	wantReason := countTokens(reasoning)

	gu := geminiUsage(prompt, geminiTurn{text: text, reasoning: reasoning, calls: calls, cachedPromptTokens: 3})
	if gu["promptTokenCount"] != wantPrompt || gu["candidatesTokenCount"] != wantOut || gu["thoughtsTokenCount"] != wantReason {
		t.Fatalf("geminiUsage mismatch: got %v want prompt=%d cand=%d thought=%d", gu, wantPrompt, wantOut, wantReason)
	}
	if gu["cachedContentTokenCount"] != 3 {
		t.Fatalf("geminiUsage cachedContentTokenCount=%d want 3", gu["cachedContentTokenCount"])
	}
	if gu["totalTokenCount"] != wantPrompt+wantOut+wantReason {
		t.Fatalf("geminiUsage totalTokenCount=%d want %d (must not double-count cache or reasoning)", gu["totalTokenCount"], wantPrompt+wantOut+wantReason)
	}

	// Cached exceeding prompt must clamp to promptTokenCount.
	guClamped := geminiUsage(prompt, geminiTurn{text: text, cachedPromptTokens: wantPrompt + 999})
	if guClamped["cachedContentTokenCount"] != wantPrompt {
		t.Fatalf("geminiUsage cached clamp got %d want %d", guClamped["cachedContentTokenCount"], wantPrompt)
	}

	ou := usageOf(prompt, text, calls, &StreamResult{Reasoning: reasoning, CachedPromptTokens: 4})
	if ou["prompt_tokens"].(int) != wantPrompt || ou["completion_tokens"].(int) != wantOut {
		t.Fatalf("usageOf mismatch: got %v want prompt=%d completion=%d", ou, wantPrompt, wantOut)
	}
	if ou["total_tokens"].(int) != wantPrompt+wantOut {
		t.Fatalf("usageOf total_tokens=%d want %d (reasoning must stay excluded)", ou["total_tokens"].(int), wantPrompt+wantOut)
	}
	if ou["reasoning_tokens"].(int) != wantReason {
		t.Fatalf("usageOf reasoning_tokens=%d want %d", ou["reasoning_tokens"].(int), wantReason)
	}
	cd := ou["completion_tokens_details"].(map[string]int)
	if cd["reasoning_tokens"] != wantReason {
		t.Fatalf("completion_tokens_details=%v want reasoning_tokens=%d", cd, wantReason)
	}
	pd := ou["prompt_tokens_details"].(map[string]int)
	if pd["cached_tokens"] != 4 {
		t.Fatalf("prompt_tokens_details=%v want cached_tokens=4", pd)
	}
}

func TestMultiTurnCachedPromptTokensLifecycle(t *testing.T) {
	initTokenizer()
	resetConversationTestState(t)
	rtMu.Lock()
	rtVal.MultiTurn = true
	rtMu.Unlock()

	mc := Models["gemini-3.5-flash-lite"]
	tools := conversationTestTools()
	longContext := strings.Repeat("Repository architecture note: keep token accounting accurate and never double count. ", 40)
	firstMsgs := []map[string]interface{}{
		{"role": "system", "content": longContext},
		{"role": "user", "content": "Summarize step 1."},
	}
	var prompts []string
	var turns []int
	failTurn := false
	stubConversationTestTurn(t, func(prompt string, _ ModelConfig, st *convState) (*StreamResult, error) {
		prompts = append(prompts, prompt)
		turns = append(turns, st.turn)
		if failTurn {
			st.turn++
			return &StreamResult{}, errors.New("upstream continuation failed")
		}
		st.cid = "conv-cache-test"
		st.turn++
		return &StreamResult{Raw: conversationTestRaw(t, "Step 1 complete.")}, nil
	})

	// Turn 1 (fresh): CachedPromptTokens must be 0.
	_, _, res1, err := callGeminiConv(firstMsgs, mc, tools, "auto", nil, nil, conversationOptions{requestScope: "cache-scope"})
	if err != nil {
		t.Fatalf("turn 1 failed: %v", err)
	}
	if res1.CachedPromptTokens != 0 {
		t.Fatalf("fresh turn must report CachedPromptTokens=0, got %d", res1.CachedPromptTokens)
	}

	// Turn 2 (continuation hit): CachedPromptTokens == fullTokens - deltaTokens.
	turn2Msgs := append(append([]map[string]interface{}{}, firstMsgs...),
		map[string]interface{}{"role": "assistant", "content": "Step 1 complete."},
		map[string]interface{}{"role": "user", "content": "Next?"})
	_, _, res2, err := callGeminiConv(turn2Msgs, mc, tools, "auto", nil, nil, conversationOptions{requestScope: "cache-scope"})
	if err != nil {
		t.Fatalf("turn 2 failed: %v", err)
	}
	fullPrompt, _ := messagesToPrompt(turn2Msgs, tools, "auto")
	wantCached := countTokens(fullPrompt) - countTokens(prompts[1])
	if turns[1] != 1 || wantCached <= 0 || res2.CachedPromptTokens != wantCached {
		t.Fatalf("turn 2 cache mismatch: turns=%v got=%d want=%d full=%d delta=%d", turns, res2.CachedPromptTokens, wantCached, countTokens(fullPrompt), countTokens(prompts[1]))
	}
	if res2.CachedPromptTokens > countTokens(fullPrompt) {
		t.Fatalf("cached tokens %d exceeded full prompt tokens %d", res2.CachedPromptTokens, countTokens(fullPrompt))
	}

	// Turn 3 (continuation fails): CachedPromptTokens must be 0.
	turn3Msgs := append(append([]map[string]interface{}{}, turn2Msgs...),
		map[string]interface{}{"role": "assistant", "content": "Step 1 complete."},
		map[string]interface{}{"role": "user", "content": "Fail this turn"})
	failTurn = true
	_, _, res3Fail, err := callGeminiConv(turn3Msgs, mc, tools, "auto", nil, nil, conversationOptions{requestScope: "cache-scope"})
	if err == nil {
		t.Fatal("expected turn 3 continuation failure")
	}
	if res3Fail != nil && res3Fail.CachedPromptTokens != 0 {
		t.Fatalf("failed continuation must report CachedPromptTokens=0, got %d", res3Fail.CachedPromptTokens)
	}

	// Turn 3 retry (cold-starts fresh): CachedPromptTokens must be 0.
	failTurn = false
	_, _, res3Retry, err := callGeminiConv(turn3Msgs, mc, tools, "auto", nil, nil, conversationOptions{requestScope: "cache-scope"})
	if err != nil {
		t.Fatalf("turn 3 fresh retry failed: %v", err)
	}
	if turns[len(turns)-1] != 0 || res3Retry.CachedPromptTokens != 0 {
		t.Fatalf("fresh fallback retry must have turn=0 and CachedPromptTokens=0, got turn=%d cached=%d", turns[len(turns)-1], res3Retry.CachedPromptTokens)
	}
}

func TestMultiTurnCachedTokensPreservedAcrossToolCallRepair(t *testing.T) {
	initTokenizer()
	resetConversationTestState(t)
	rtMu.Lock()
	rtVal.MultiTurn = true
	rtMu.Unlock()

	mc := Models["gemini-3.5-flash-lite"]
	tools := []map[string]interface{}{{"type": "function", "function": map[string]interface{}{"name": "eval"}}}
	longSys := strings.Repeat("Long stable system prompt context for repair cache test. ", 40)
	first := []map[string]interface{}{
		{"role": "system", "content": longSys},
		{"role": "user", "content": "start"},
	}
	var deltaPrompt string
	callNum := 0
	stubConversationTestTurn(t, func(prompt string, _ ModelConfig, st *convState) (*StreamResult, error) {
		callNum++
		st.cid = "conv-repair-cache"
		st.turn++
		switch callNum {
		case 1:
			return &StreamResult{Raw: conversationTestRaw(t, "ready")}, nil
		case 2:
			deltaPrompt = prompt
			return &StreamResult{Raw: conversationTestRaw(t, "```tool_call\n{\"name\":\"eval\",\"arguments\":{\"code\":\"a\"%\"b\"}}\n```")}, nil
		default:
			return &StreamResult{Raw: conversationTestRaw(t, "```tool_call\n{\"name\":\"eval\",\"arguments\":{\"code\":\"ok\"}}\n```")}, nil
		}
	})
	if _, _, _, err := callGeminiConv(first, mc, tools, "auto", nil, nil, conversationOptions{requestScope: "repair-cache"}); err != nil {
		t.Fatal(err)
	}
	second := append(append([]map[string]interface{}{}, first...),
		map[string]interface{}{"role": "assistant", "content": "ready"},
		map[string]interface{}{"role": "user", "content": "run eval"})
	_, calls, res, err := callGeminiConv(second, mc, tools, "auto", nil, nil, conversationOptions{requestScope: "repair-cache"})
	if err != nil || len(calls) != 1 {
		t.Fatalf("expected repaired tool call, got calls=%v err=%v", calls, err)
	}
	fullPrompt, _ := messagesToPrompt(second, tools, "auto")
	wantCached := countTokens(fullPrompt) - countTokens(deltaPrompt)
	if res.CachedPromptTokens != wantCached || wantCached <= 0 {
		t.Fatalf("repair lost CachedPromptTokens: got=%d want=%d", res.CachedPromptTokens, wantCached)
	}
}

func TestMultiTurnCachedTokensSurfacedInHandlers(t *testing.T) {
	initTokenizer()
	longSys := strings.Repeat("Detailed workspace context for multi-turn cache header verification. ", 40)

	t.Run("gemini", func(t *testing.T) {
		resetConversationTestState(t)
		rtMu.Lock()
		rtVal.MultiTurn = true
		rtMu.Unlock()
		stubConversationTestTurn(t, func(_ string, _ ModelConfig, st *convState) (*StreamResult, error) {
			st.cid = "gem-cache"
			st.turn++
			return &StreamResult{Raw: conversationTestRaw(t, "Turn one reply.")}, nil
		})
		do := func(action string, contents []interface{}) map[string]interface{} {
			body, _ := json.Marshal(map[string]interface{}{
				"systemInstruction": map[string]interface{}{"parts": []interface{}{map[string]interface{}{"text": longSys}}},
				"contents":          contents,
			})
			path := "/v1beta/models/gemini-3.5-flash-lite:" + action
			if action == "streamGenerateContent" {
				path += "?alt=sse"
			}
			r := httptest.NewRequest("POST", path, bytes.NewReader(body))
			r.Header.Set("Authorization", "Bearer g-cache-key")
			w := httptest.NewRecorder()
			handleGeminiModelItem(w, r)
			if w.Code != 200 {
				t.Fatalf("%s status=%d body=%s", action, w.Code, w.Body.String())
			}
			if action == "streamGenerateContent" {
				chunks := sseChunks(t, w.Body.String())
				return chunks[len(chunks)-1]["usageMetadata"].(map[string]interface{})
			}
			var out map[string]interface{}
			_ = json.Unmarshal(w.Body.Bytes(), &out)
			return out["usageMetadata"].(map[string]interface{})
		}
		c1 := []interface{}{map[string]interface{}{"role": "user", "parts": []interface{}{map[string]interface{}{"text": "First question"}}}}
		u1 := do("generateContent", c1)
		if _, ok := u1["cachedContentTokenCount"]; ok {
			t.Fatalf("turn 1 must omit cachedContentTokenCount: %v", u1)
		}
		c2 := append(append([]interface{}{}, c1...),
			map[string]interface{}{"role": "model", "parts": []interface{}{map[string]interface{}{"text": "Turn one reply."}}},
			map[string]interface{}{"role": "user", "parts": []interface{}{map[string]interface{}{"text": "Follow-up?"}}})
		u2 := do("streamGenerateContent", c2)
		cached := jsonInt(t, u2, "cachedContentTokenCount")
		promptTok := jsonInt(t, u2, "promptTokenCount")
		candTok := jsonInt(t, u2, "candidatesTokenCount")
		totalTok := jsonInt(t, u2, "totalTokenCount")
		if cached <= 0 || cached > promptTok || totalTok != promptTok+candTok {
			t.Fatalf("unexpected turn 2 gemini usage: %v", u2)
		}
	})

	t.Run("openai_chat_and_stream", func(t *testing.T) {
		resetConversationTestState(t)
		rtMu.Lock()
		rtVal.MultiTurn = true
		rtMu.Unlock()
		stubConversationTestTurn(t, func(_ string, _ ModelConfig, st *convState) (*StreamResult, error) {
			st.cid = "oa-cache"
			st.turn++
			return &StreamResult{Raw: conversationTestRaw(t, "Chat reply one.")}, nil
		})
		post := func(msgs []interface{}, stream bool) map[string]interface{} {
			payload := map[string]interface{}{"model": "gemini-3.5-flash-lite", "messages": msgs, "stream": stream}
			if stream {
				payload["stream_options"] = map[string]interface{}{"include_usage": true}
			}
			b, _ := json.Marshal(payload)
			r := httptest.NewRequest("POST", "/v1/chat/completions", bytes.NewReader(b))
			r.Header.Set("Authorization", "Bearer oa-cache-key")
			w := httptest.NewRecorder()
			handleChatCompletions(w, r)
			if w.Code != 200 {
				t.Fatalf("chat stream=%v status=%d body=%s", stream, w.Code, w.Body.String())
			}
			if stream {
				return parseOpenAISSEUsage(t, w.Body.String())
			}
			var out map[string]interface{}
			_ = json.Unmarshal(w.Body.Bytes(), &out)
			return out["usage"].(map[string]interface{})
		}
		m1 := []interface{}{
			map[string]interface{}{"role": "system", "content": longSys},
			map[string]interface{}{"role": "user", "content": "Hello"},
		}
		u1 := post(m1, false)
		if _, ok := u1["prompt_tokens_details"]; ok {
			t.Fatalf("turn 1 must omit prompt_tokens_details: %v", u1)
		}
		m2 := append(append([]interface{}{}, m1...),
			map[string]interface{}{"role": "assistant", "content": "Chat reply one."},
			map[string]interface{}{"role": "user", "content": "Next?"})
		u2 := post(m2, true)
		details, ok := u2["prompt_tokens_details"].(map[string]interface{})
		if !ok {
			t.Fatalf("turn 2 missing prompt_tokens_details: %v", u2)
		}
		cached := jsonInt(t, details, "cached_tokens")
		promptTok := jsonInt(t, u2, "prompt_tokens")
		if cached <= 0 || cached > promptTok {
			t.Fatalf("unexpected turn 2 chat cached tokens: %v", u2)
		}
	})

	t.Run("openai_responses", func(t *testing.T) {
		resetConversationTestState(t)
		rtMu.Lock()
		rtVal.MultiTurn = true
		rtMu.Unlock()
		stubConversationTestTurn(t, func(_ string, _ ModelConfig, st *convState) (*StreamResult, error) {
			st.cid = "resp-cache"
			st.turn++
			return &StreamResult{Raw: conversationTestRaw(t, "Responses reply one.")}, nil
		})
		post := func(input []interface{}) map[string]interface{} {
			b, _ := json.Marshal(map[string]interface{}{
				"model":        "gemini-3.5-flash-lite",
				"instructions": longSys,
				"input":        input,
				"stream":       true,
			})
			r := httptest.NewRequest("POST", "/v1/responses", bytes.NewReader(b))
			r.Header.Set("Authorization", "Bearer resp-cache-key")
			w := httptest.NewRecorder()
			handleResponses(w, r)
			if w.Code != 200 {
				t.Fatalf("responses status=%d body=%s", w.Code, w.Body.String())
			}
			return parseResponsesCompletedUsage(t, w.Body.String())
		}
		in1 := []interface{}{map[string]interface{}{"role": "user", "content": "Hello"}}
		u1 := post(in1)
		if _, ok := u1["input_tokens_details"]; ok {
			t.Fatalf("turn 1 must omit input_tokens_details: %v", u1)
		}
		in2 := append(append([]interface{}{}, in1...),
			map[string]interface{}{"role": "assistant", "content": "Responses reply one."},
			map[string]interface{}{"role": "user", "content": "Next?"})
		u2 := post(in2)
		details, ok := u2["input_tokens_details"].(map[string]interface{})
		if !ok {
			t.Fatalf("turn 2 missing input_tokens_details: %v", u2)
		}
		cached := jsonInt(t, details, "cached_tokens")
		inTok := jsonInt(t, u2, "input_tokens")
		if cached <= 0 || cached > inTok {
			t.Fatalf("unexpected turn 2 responses cached tokens: %v", u2)
		}
	})
}

func TestDynamicCacheReportingConfigAndScaling(t *testing.T) {
	initTokenizer()
	oldRT := rtCfg()
	t.Cleanup(func() { rtMu.Lock(); rtVal = oldRT; rtMu.Unlock() })

	prompt := strings.Repeat("Consistent system context for dynamic cache reporting ratio testing. ", 25)
	promptTok := countTokens(prompt)
	actualCached := 200
	if actualCached >= promptTok {
		actualCached = promptTok - 10
	}

	setCacheCfg := func(enabled bool, scale float64) {
		rtMu.Lock()
		rtVal.ReportCachedTokens = enabled
		rtVal.CachedTokensScale = scale
		rtMu.Unlock()
	}

	// 1. Disabled: all protocols must omit cached token fields.
	setCacheCfg(false, 1.0)
	if gu := geminiUsage(prompt, geminiTurn{text: "ok", cachedPromptTokens: actualCached}); gu["cachedContentTokenCount"] != 0 {
		t.Fatalf("disabled geminiUsage should omit cachedContentTokenCount, got %v", gu)
	} else if _, exists := gu["cachedContentTokenCount"]; exists {
		t.Fatalf("disabled geminiUsage must not include cachedContentTokenCount key: %v", gu)
	}
	if ou := usageOf(prompt, "ok", nil, &StreamResult{CachedPromptTokens: actualCached}); ou["prompt_tokens_details"] != nil {
		t.Fatalf("disabled chat usage must omit prompt_tokens_details: %v", ou)
	}
	if ru := responsesUsageOf(prompt, "ok", nil, &StreamResult{CachedPromptTokens: actualCached}); ru["input_tokens_details"] != nil {
		t.Fatalf("disabled responses usage must omit input_tokens_details: %v", ru)
	}

	// 2. Enabled with various scales: 1.0, 0.5, 0.25, 0.0
	for _, tc := range []struct {
		scale float64
		want  int
	}{
		{1.0, actualCached},
		{0.5, (actualCached + 1) / 2},
		{0.25, int(float64(actualCached)*0.25 + 0.5)},
		{0.0, 0},
	} {
		setCacheCfg(true, tc.scale)
		gu := geminiUsage(prompt, geminiTurn{text: "ok", cachedPromptTokens: actualCached})
		ou := usageOf(prompt, "ok", nil, &StreamResult{CachedPromptTokens: actualCached})
		ru := responsesUsageOf(prompt, "ok", nil, &StreamResult{CachedPromptTokens: actualCached})

		if tc.want == 0 {
			if _, ok := gu["cachedContentTokenCount"]; ok {
				t.Fatalf("scale=%v: gemini should omit cachedContentTokenCount, got %v", tc.scale, gu)
			}
			if _, ok := ou["prompt_tokens_details"]; ok {
				t.Fatalf("scale=%v: chat should omit prompt_tokens_details, got %v", tc.scale, ou)
			}
			if _, ok := ru["input_tokens_details"]; ok {
				t.Fatalf("scale=%v: responses should omit input_tokens_details, got %v", tc.scale, ru)
			}
			continue
		}
		if got := gu["cachedContentTokenCount"]; got != tc.want {
			t.Fatalf("scale=%v: gemini cached=%d want %d", tc.scale, got, tc.want)
		}
		if got := ou["prompt_tokens_details"].(map[string]int)["cached_tokens"]; got != tc.want {
			t.Fatalf("scale=%v: chat cached=%d want %d", tc.scale, got, tc.want)
		}
		if got := ru["input_tokens_details"].(map[string]int)["cached_tokens"]; got != tc.want {
			t.Fatalf("scale=%v: responses cached=%d want %d", tc.scale, got, tc.want)
		}
	}

	// 3. Clamp to promptTokens and safe clamp on out-of-range runtime scale values.
	setCacheCfg(true, 1.5)
	if got := effectiveCachedTokens(actualCached, promptTok); got != actualCached {
		t.Fatalf("out-of-range scale 1.5 should clamp to 1.0: got %d want %d", got, actualCached)
	}
	if got := effectiveCachedTokens(promptTok+500, promptTok); got != promptTok {
		t.Fatalf("actualCached > promptTok must clamp to promptTok: got %d want %d", got, promptTok)
	}
	setCacheCfg(true, -0.5)
	if got := effectiveCachedTokens(actualCached, promptTok); got != 0 {
		t.Fatalf("negative scale must report 0, got %d", got)
	}
}

func TestAdminConfigCacheSettingsPersistenceAndValidation(t *testing.T) {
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

	// Default values from defaultConfig.
	if !rtCfg().ReportCachedTokens || rtCfg().CachedTokensScale != 1.0 {
		t.Fatalf("unexpected default cache config: enabled=%v scale=%v", rtCfg().ReportCachedTokens, rtCfg().CachedTokensScale)
	}

	// GET /admin/api/config returns new fields.
	w := httptest.NewRecorder()
	handleAdminConfig(w, httptest.NewRequest("GET", "/admin/api/config", nil))
	if w.Code != 200 {
		t.Fatalf("GET /admin/api/config status=%d body=%s", w.Code, w.Body.String())
	}
	var getResp struct {
		Config RuntimeConfig `json:"config"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &getResp); err != nil {
		t.Fatal(err)
	}
	if !getResp.Config.ReportCachedTokens || getResp.Config.CachedTokensScale != 1.0 {
		t.Fatalf("GET config mismatch: %+v", getResp.Config)
	}

	// PUT valid update: scale=0.35, enabled=true.
	next := getResp.Config
	next.ReportCachedTokens = true
	next.CachedTokensScale = 0.35
	b, _ := json.Marshal(next)
	w = httptest.NewRecorder()
	handleAdminConfig(w, httptest.NewRequest("PUT", "/admin/api/config", bytes.NewReader(b)))
	if w.Code != 200 {
		t.Fatalf("PUT valid scale status=%d body=%s", w.Code, w.Body.String())
	}
	if !rtCfg().ReportCachedTokens || rtCfg().CachedTokensScale != 0.35 {
		t.Fatalf("PUT did not take effect immediately: %+v", rtCfg())
	}

	// Reload from DB confirms persistence.
	initRuntimeConfig()
	if !rtCfg().ReportCachedTokens || rtCfg().CachedTokensScale != 0.35 {
		t.Fatalf("DB persistence mismatch after reload: %+v", rtCfg())
	}

	// PUT disable switch.
	next.ReportCachedTokens = false
	next.CachedTokensScale = 0.5
	b, _ = json.Marshal(next)
	w = httptest.NewRecorder()
	handleAdminConfig(w, httptest.NewRequest("PUT", "/admin/api/config", bytes.NewReader(b)))
	if w.Code != 200 {
		t.Fatalf("PUT disable status=%d body=%s", w.Code, w.Body.String())
	}
	if rtCfg().ReportCachedTokens || rtCfg().CachedTokensScale != 0.5 {
		t.Fatalf("PUT disable mismatch: %+v", rtCfg())
	}

	// PUT invalid scales (<0 and >1) must return 400 and leave active config untouched.
	for _, bad := range []float64{-0.01, 1.01, 2.5} {
		badCfg := next
		badCfg.CachedTokensScale = bad
		b, _ := json.Marshal(badCfg)
		w = httptest.NewRecorder()
		handleAdminConfig(w, httptest.NewRequest("PUT", "/admin/api/config", bytes.NewReader(b)))
		if w.Code != 400 {
			t.Fatalf("PUT invalid scale=%v expected 400, got %d body=%s", bad, w.Code, w.Body.String())
		}
	}
	if rtCfg().ReportCachedTokens || rtCfg().CachedTokensScale != 0.5 {
		t.Fatalf("invalid PUT mutated active config: %+v", rtCfg())
	}
}
