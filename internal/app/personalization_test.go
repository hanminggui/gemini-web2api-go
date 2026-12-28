package app

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestBuildMemoryPayloadEncoding(t *testing.T) {
	// 关闭记忆：field mask [78]，数组总长 78，下标 77 为 0。
	innerOff := buildMemoryInnerPayload(memoryFieldMask, 0)
	var decodedOff []any
	if err := json.Unmarshal([]byte(innerOff), &decodedOff); err != nil {
		t.Fatalf("unmarshal off inner: %v", err)
	}
	if len(decodedOff) != 3 || decodedOff[1] != nil {
		t.Fatalf("unexpected off outer structure: %s", innerOff)
	}
	arrOff, ok := decodedOff[0].([]any)
	if !ok || len(arrOff) != 78 {
		t.Fatalf("off field array len=%d, want 78", len(arrOff))
	}
	for i := range 77 {
		if arrOff[i] != nil {
			t.Fatalf("off index %d = %v, want nil", i, arrOff[i])
		}
	}
	if arrOff[77] != float64(0) {
		t.Fatalf("off index 77 = %v, want 0", arrOff[77])
	}
	maskOff, ok := decodedOff[2].([]any)
	if !ok || len(maskOff) != 1 || maskOff[0] != float64(78) {
		t.Fatalf("off mask = %v, want [78]", decodedOff[2])
	}

	// 开启记忆第 1 步：field mask [77]，数组总长 77，下标 76 为 1。
	innerAux := buildMemoryInnerPayload(memoryFieldAuxMask, 1)
	var decodedAux []any
	if err := json.Unmarshal([]byte(innerAux), &decodedAux); err != nil {
		t.Fatalf("unmarshal aux inner: %v", err)
	}
	arrAux, ok := decodedAux[0].([]any)
	if !ok || len(arrAux) != 77 {
		t.Fatalf("aux field array len=%d, want 77", len(arrAux))
	}
	for i := range 76 {
		if arrAux[i] != nil {
			t.Fatalf("aux index %d = %v, want nil", i, arrAux[i])
		}
	}
	if arrAux[76] != float64(1) {
		t.Fatalf("aux index 76 = %v, want 1", arrAux[76])
	}
	maskAux, ok := decodedAux[2].([]any)
	if !ok || len(maskAux) != 1 || maskAux[0] != float64(77) {
		t.Fatalf("aux mask = %v, want [77]", decodedAux[2])
	}

	// f.req 外层包裹格式。
	freq := buildMemoryFReq(memoryFieldMask, 0)
	var outer [][][]any
	if err := json.Unmarshal([]byte(freq), &outer); err != nil {
		t.Fatalf("unmarshal f.req: %v", err)
	}
	if len(outer) != 1 || len(outer[0]) != 1 || len(outer[0][0]) != 4 {
		t.Fatalf("unexpected f.req shape: %s", freq)
	}
	if outer[0][0][0] != "L5adhe" || outer[0][0][1] != innerOff || outer[0][0][2] != nil || outer[0][0][3] != "generic" {
		t.Fatalf("unexpected f.req rpc tuple: %#v", outer[0][0])
	}
}

func TestSetAccountChatMemoryRequestsAndHeaders(t *testing.T) {
	oldPost := memoryPostFn
	t.Cleanup(func() { memoryPostFn = oldPost })

	type captured struct {
		endpoint string
		headers  map[string]string
		form     url.Values
	}
	var calls []captured
	memoryPostFn = func(endpoint string, headers map[string]string, body []byte, proxyURL string) (memoryPostResult, error) {
		form, err := url.ParseQuery(string(body))
		if err != nil {
			t.Fatalf("parse form: %v", err)
		}
		hc := make(map[string]string, len(headers))
		for k, v := range headers {
			hc[k] = v
		}
		calls = append(calls, captured{endpoint: endpoint, headers: hc, form: form})
		return memoryPostResult{
			status: 200,
			body:   []byte(")]}'\n\n50\n[[\"wrb.fr\",\"L5adhe\",\"[]\",null,null,null,\"generic\"]]\n"),
		}, nil
	}

	// 关闭：authuser=2 -> /u/2/ 路径、source-path、at、X-Goog-AuthUser。
	if err := setAccountChatMemory("SAPISID=test-sapisid; SID=test-sid", "test-sapisid", "xsrf-tok", "", 2, false); err != nil {
		t.Fatalf("disable failed: %v", err)
	}
	if len(calls) != 1 {
		t.Fatalf("disable calls=%d, want 1", len(calls))
	}
	c := calls[0]
	if !strings.HasPrefix(c.endpoint, "https://gemini.google.com/u/2/_/BardChatUi/data/batchexecute?") {
		t.Fatalf("unexpected authuser endpoint: %s", c.endpoint)
	}
	if !strings.Contains(c.endpoint, "rpcids=L5adhe") || !strings.Contains(c.endpoint, "source-path=%2Fpersonalization-settings") {
		t.Fatalf("endpoint missing rpcids or source-path: %s", c.endpoint)
	}
	if c.form.Get("at") != "xsrf-tok" {
		t.Fatalf("at=%q, want xsrf-tok", c.form.Get("at"))
	}
	if c.form.Get("f.req") != buildMemoryFReq(78, 0) {
		t.Fatalf("unexpected disable f.req: %s", c.form.Get("f.req"))
	}
	if c.headers["X-Goog-AuthUser"] != "2" || c.headers["Referer"] != "https://gemini.google.com/u/2/app" {
		t.Fatalf("unexpected authuser headers: %#v", c.headers)
	}
	if !strings.HasPrefix(c.headers["Authorization"], "SAPISIDHASH ") {
		t.Fatalf("missing SAPISIDHASH Authorization header")
	}
	if _, exists := c.headers["x-goog-ext-525001261-jspb"]; exists {
		t.Fatalf("model header must be removed for personalization rpc")
	}

	// 开启：依次发 field 77=1 与 field 78=1。
	calls = nil
	if err := setAccountChatMemory("SAPISID=test-sapisid; SID=test-sid", "test-sapisid", "xsrf-tok", "", 0, true); err != nil {
		t.Fatalf("enable failed: %v", err)
	}
	if len(calls) != 2 {
		t.Fatalf("enable calls=%d, want 2", len(calls))
	}
	if calls[0].form.Get("f.req") != buildMemoryFReq(77, 1) || calls[1].form.Get("f.req") != buildMemoryFReq(78, 1) {
		t.Fatalf("unexpected enable call sequence:\n0=%s\n1=%s", calls[0].form.Get("f.req"), calls[1].form.Get("f.req"))
	}
	if !strings.HasPrefix(calls[0].endpoint, "https://gemini.google.com/_/BardChatUi/data/batchexecute?") {
		t.Fatalf("unexpected default endpoint: %s", calls[0].endpoint)
	}
}

func TestParseMemoryRPCResponseErrors(t *testing.T) {
	okBody := ")]}'\n\n50\n[[\"wrb.fr\",\"L5adhe\",\"[]\",null,null,null,\"generic\"]]\n"
	if err := parseMemoryRPCResponse(okBody); err != nil {
		t.Fatalf("valid wrb.fr should succeed: %v", err)
	}

	erBody := ")]}'\n\n40\n[[\"er\",null,null,null,null,400,null,null,null,3]]\n"
	if err := parseMemoryRPCResponse(erBody); err == nil || !strings.Contains(err.Error(), "er 错误帧") {
		t.Fatalf("er frame should fail, got: %v", err)
	}

	bardErr := ")]}'\n\n120\n[[\"wrb.fr\",\"L5adhe\",null,null,null,[7,null,[[\"type.googleapis.com/assistant.boq.bard.application.BardErrorInfo\",[1007,null,\"denied\"]]]],\"generic\"]]\n"
	if err := parseMemoryRPCResponse(bardErr); err == nil || !strings.Contains(err.Error(), "1007") {
		t.Fatalf("BardErrorInfo should fail, got: %v", err)
	}

	xsrfBody := `[["er",null,null,null,null,400,null,null,null,[{"48448350":["xsrf","fresh-tok"]}]]]`
	var xsrfErr *errBatchexecuteXSRF
	if err := parseMemoryRPCResponse(xsrfBody); !errors.As(err, &xsrfErr) {
		t.Fatalf("xsrf body should return errBatchexecuteXSRF, got: %v", err)
	}

	emptyBody := ")]}'\n\n2\n[]\n"
	if err := parseMemoryRPCResponse(emptyBody); err == nil || !strings.Contains(err.Error(), "wrb.fr") {
		t.Fatalf("missing wrb.fr should fail, got: %v", err)
	}
}

func TestSetAccountMemoryXSRFRetryAndHTTPStatus(t *testing.T) {
	withTestProxySlot(t, Proxy{ID: 99902101, Name: "mem-proxy", URL: "http://mem.invalid", Enabled: true}, nil)
	oldTokens := fetchAppTokensFn
	oldPost := memoryPostFn
	t.Cleanup(func() {
		fetchAppTokensFn = oldTokens
		memoryPostFn = oldPost
	})

	cookie := "SAPISID=mem-retry-sapisid; SID=mem-retry-sid"
	id, err := accountAdd("mem-retry", cookie, "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = accountDelete(id); invalidateXSRF(cookie) })

	tokenFetch := 0
	fetchAppTokensFn = func(c string, _ int, _ string) (xsrfEntry, error) {
		tokenFetch++
		return xsrfEntry{token: fmt.Sprintf("tok-%d", tokenFetch), fetched: time.Now()}, nil
	}

	postCalls := 0
	var seenTokens []string
	memoryPostFn = func(endpoint string, headers map[string]string, body []byte, proxyURL string) (memoryPostResult, error) {
		postCalls++
		form, _ := url.ParseQuery(string(body))
		seenTokens = append(seenTokens, form.Get("at"))
		if postCalls == 1 {
			return memoryPostResult{
				status: 400,
				body:   []byte(`[["er",null,null,null,null,400,null,null,null,[{"48448350":["xsrf","new"]}]]]`),
			}, nil
		}
		return memoryPostResult{
			status:    200,
			setCookie: []string{"SIDCC=refreshed-val; Path=/"},
			body:      []byte(")]}'\n\n50\n[[\"wrb.fr\",\"L5adhe\",\"[]\",null,null,null,\"generic\"]]\n"),
		}, nil
	}

	res := setAccountMemory(*accountByID(id), false)
	if !res.OK || res.Memory != chatMemoryDisabled {
		t.Fatalf("expected retry success, got: %+v", res)
	}
	if !reflect.DeepEqual(seenTokens, []string{"tok-1", "tok-2"}) || tokenFetch != 2 {
		t.Fatalf("expected XSRF invalidate + refetch, tokens=%v fetch=%d", seenTokens, tokenFetch)
	}
	after := accountByID(id)
	if after.ChatMemory != chatMemoryDisabled {
		t.Fatalf("chat_memory=%d, want 0", after.ChatMemory)
	}
	if after.FailCount != 0 {
		t.Fatalf("fail_count=%d, want 0", after.FailCount)
	}
	if cookieValue(after.Cookie, "SIDCC") != "refreshed-val" {
		t.Fatalf("expected Set-Cookie merge, got cookie=%q", after.Cookie)
	}

	// HTTP 500 失败不污染 fail_count，不改写已记录的 chat_memory。
	memoryPostFn = func(string, map[string]string, []byte, string) (memoryPostResult, error) {
		return memoryPostResult{status: 500, body: []byte("server error")}, nil
	}
	failRes := setAccountMemory(*after, true)
	if failRes.OK || !strings.Contains(failRes.Detail, "HTTP 500") {
		t.Fatalf("expected HTTP 500 failure, got: %+v", failRes)
	}
	afterFail := accountByID(id)
	if afterFail.FailCount != 0 || afterFail.ChatMemory != chatMemoryDisabled {
		t.Fatalf("failure must not mutate fail_count or chat_memory: %+v", afterFail)
	}
}

func TestAdminMemoryEndpointsAndBatchIsolation(t *testing.T) {
	withTestProxySlot(t, Proxy{ID: 99902102, Name: "mem-batch", URL: "http://mem-batch.invalid", Enabled: true}, nil)
	oldTokens := fetchAppTokensFn
	oldPost := memoryPostFn
	oldGap := memoryBatchGap
	memoryBatchGap = 0
	t.Cleanup(func() {
		fetchAppTokensFn = oldTokens
		memoryPostFn = oldPost
		memoryBatchGap = oldGap
	})

	c1 := "SAPISID=mem-b1; SID=s1"
	c2 := "SAPISID=mem-b2; SID=s2"
	c3 := "SAPISID=mem-b3; SID=s3"
	id1, _ := accountAdd("b1", c1, "")
	id2, _ := accountAdd("b2", c2, "")
	id3, _ := accountAdd("b3", c3, "")
	_ = accountSetStatus(id3, "disabled")
	t.Cleanup(func() {
		for _, id := range []int64{id1, id2, id3} {
			_ = accountDelete(id)
		}
		invalidateXSRF(c1)
		invalidateXSRF(c2)
		invalidateXSRF(c3)
	})

	fetchAppTokensFn = func(c string, _ int, _ string) (xsrfEntry, error) {
		return xsrfEntry{token: "t-" + cookieValue(c, "SAPISID"), fetched: time.Now()}, nil
	}
	memoryPostFn = func(endpoint string, headers map[string]string, body []byte, proxyURL string) (memoryPostResult, error) {
		if strings.Contains(headers["Cookie"], "mem-b2") {
			return memoryPostResult{status: 500, body: []byte("boom")}, nil
		}
		return memoryPostResult{
			status: 200,
			body:   []byte(")]}'\n\n50\n[[\"wrb.fr\",\"L5adhe\",\"[]\",null,null,null,\"generic\"]]\n"),
		}, nil
	}

	// 单号 API：开启 b1，确认状态回写并在 GET /admin/api/cookies 可见。
	req := httptest.NewRequest(http.MethodPost, fmt.Sprintf("/admin/api/cookies/%d/memory", id1), bytes.NewBufferString(`{"enabled":true}`))
	rec := httptest.NewRecorder()
	handleAdminCookieItem(rec, req)
	if rec.Code != 200 {
		t.Fatalf("single memory HTTP %d: %s", rec.Code, rec.Body.String())
	}
	var single MemoryToggleResult
	if err := json.Unmarshal(rec.Body.Bytes(), &single); err != nil || !single.OK || single.Memory != chatMemoryEnabled {
		t.Fatalf("unexpected single response: %s", rec.Body.String())
	}

	// 批量逐个关闭 API：指定 [id1, id2, id3]，only_enabled=true 跳过 id3，id2 失败不中断。
	payload, _ := json.Marshal(map[string]any{"ids": []int64{id1, id2, id3}, "only_enabled": true})
	breq := httptest.NewRequest(http.MethodPost, "/admin/api/cookies/disable-memory-all", bytes.NewReader(payload))
	brec := httptest.NewRecorder()
	handleAdminCookieDisableMemoryAll(brec, breq)
	if brec.Code != 200 {
		t.Fatalf("batch memory HTTP %d: %s", brec.Code, brec.Body.String())
	}
	var batch struct {
		Total   int                  `json:"total"`
		OK      int                  `json:"ok"`
		Failed  int                  `json:"failed"`
		Results []MemoryToggleResult `json:"results"`
	}
	if err := json.Unmarshal(brec.Body.Bytes(), &batch); err != nil {
		t.Fatalf("unmarshal batch: %v", err)
	}
	if batch.Total != 2 || batch.OK != 1 || batch.Failed != 1 {
		t.Fatalf("unexpected batch summary: %+v", batch)
	}
	if accountByID(id1).ChatMemory != chatMemoryDisabled {
		t.Fatalf("id1 chat_memory=%d, want 0", accountByID(id1).ChatMemory)
	}
	if accountByID(id2).ChatMemory != chatMemoryUnknown || accountByID(id2).FailCount != 0 {
		t.Fatalf("id2 should stay unknown with fail_count=0: %+v", accountByID(id2))
	}
	if accountByID(id3).ChatMemory != chatMemoryUnknown {
		t.Fatalf("disabled id3 should be skipped, got %d", accountByID(id3).ChatMemory)
	}

	// 检查脱敏视图暴露 chat_memory。
	view := cookieAcctView(*accountByID(id1))
	if view["chat_memory"] != chatMemoryDisabled {
		t.Fatalf("cookieAcctView chat_memory=%v, want 0", view["chat_memory"])
	}
}

func TestSQLiteLegacyAccountsChatMemoryMigration(t *testing.T) {
	conn, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	// 模拟没有 authuser / chat_memory 列的老表。
	if _, err := conn.Exec(`
		CREATE TABLE accounts (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			label TEXT NOT NULL DEFAULT '',
			cookie TEXT NOT NULL,
			status TEXT NOT NULL DEFAULT 'enabled',
			note TEXT NOT NULL DEFAULT '',
			created_at INTEGER NOT NULL,
			last_used_at INTEGER NOT NULL DEFAULT 0,
			last_ok_at INTEGER NOT NULL DEFAULT 0,
			last_error TEXT NOT NULL DEFAULT '',
			fail_count INTEGER NOT NULL DEFAULT 0,
			proxy_id INTEGER NOT NULL DEFAULT 0
		);
		INSERT INTO accounts(label, cookie, status, note, created_at) VALUES ('old', 'SAPISID=x; SID=y', 'enabled', '', 1);
	`); err != nil {
		t.Fatal(err)
	}

	// 重复执行迁移语句应保持幂等。
	for range 2 {
		_, _ = conn.Exec(`ALTER TABLE accounts ADD COLUMN authuser INTEGER NOT NULL DEFAULT 0`)
		_, _ = conn.Exec(`ALTER TABLE accounts ADD COLUMN chat_memory INTEGER NOT NULL DEFAULT -1`)
	}

	var au, cm int
	if err := conn.QueryRow(`SELECT authuser, chat_memory FROM accounts WHERE label='old'`).Scan(&au, &cm); err != nil {
		t.Fatalf("query migrated row: %v", err)
	}
	if au != 0 || cm != -1 {
		t.Fatalf("migrated defaults authuser=%d chat_memory=%d, want 0 and -1", au, cm)
	}
}
