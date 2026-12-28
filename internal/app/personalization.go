package app

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	fhttp "github.com/bogdanfinn/fhttp"
)

// Gemini Web 个性化「使用会话记忆记住你」（Personalization / Past Chats memory）开关：
// 来源：/personalization-settings 页面抓包（脱敏）。
//
// 路径：POST {geminiBase(authuser)}/_/BardChatUi/data/batchexecute?rpcids=L5adhe&source-path=%2Fpersonalization-settings&bl=<bl>&hl=zh-CN&_reqid=<reqid>&rt=c
// 表单：f.req=[[["L5adhe","<inner>",null,"generic"]]]&at=<xsrf>
//
// field mask 与 0-based 数组下标对应关系（1-based mask N -> 数组长度 N、下标 N-1 填值）：
//   - 关闭记忆：field mask [78]，inner = [[77 个 null, 0], null, [78]]（数组长度 78，index 77 = 0）
//   - 开启记忆：按页面抓包顺序依次发两次 L5adhe：
//       1) field mask [77]，inner = [[76 个 null, 1], null, [77]]（数组长度 77，index 76 = 1）
//       2) field mask [78]，inner = [[77 个 null, 1], null, [78]]（数组长度 78，index 77 = 1）
//
// 注意：仅操作个性化记忆开关，绝不触碰聊天历史记录（Gemini Apps Activity / Past Chats）。
// 抓包中的 ESY5D（payload "[null,[5]]"）在无线上实测响应结构前不做猜测性解析；
// 若后续需要读取云端当前开关状态，待确认 ESY5D 响应字段后再补齐。
const (
	personalizationSourcePath = "/personalization-settings"
	personalizationRPCID      = "L5adhe"
	personalizationLang       = "zh-CN"

	// 1-based field mask 编号。
	memoryFieldAuxMask = 77 // index 76，仅开启记忆时先置 1
	memoryFieldMask    = 78 // index 77，会话记忆开关（1=开启，0=关闭）

	// chat_memory 持久化三态。
	chatMemoryUnknown  = -1
	chatMemoryDisabled = 0
	chatMemoryEnabled  = 1

	// 批量逐个关闭时的温和节流间隔，避免突发打爆出口或触发 /sorry。
	disableMemoryBatchGap = 300 * time.Millisecond
)

// memoryPostResult 是 batchexecute POST 的返回摘要。
type memoryPostResult struct {
	status    int
	setCookie []string
	body      []byte
}

// memoryPostFn 便于单元测试替换 HTTP 发送逻辑。
var memoryPostFn = postPersonalizationRPC

// memoryBatchGap 便于单元测试把节流间隔置零。
var memoryBatchGap = disableMemoryBatchGap

// MemoryToggleResult 是单号或批量操作「使用会话记忆记住你」的结果。
type MemoryToggleResult struct {
	ID        int64  `json:"id"`
	Label     string `json:"label"`
	OK        bool   `json:"ok"`
	Enabled   bool   `json:"enabled"`
	Memory    int    `json:"chat_memory"` // -1=未知 0=已关闭 1=已开启
	Detail    string `json:"detail"`
	ProxyName string `json:"proxy_name,omitempty"`
	TookMs    int64  `json:"took_ms"`
}

// buildMemoryInnerPayload 构造 L5adhe 的 inner JSON 字符串：
// fieldMask 为 1-based 字段号（如 77 / 78），数组长度等于 fieldMask，
// 前 fieldMask-1 位为 null，末位（index fieldMask-1）为 value（0 或 1）。
func buildMemoryInnerPayload(fieldMask int, value int) string {
	fields := make([]any, fieldMask)
	fields[fieldMask-1] = value
	b, _ := json.Marshal([]any{fields, nil, []int{fieldMask}})
	return string(b)
}

// buildMemoryFReq 构造 batchexecute 的 f.req 表单参数。
func buildMemoryFReq(fieldMask int, value int) string {
	inner := buildMemoryInnerPayload(fieldMask, value)
	freq, _ := json.Marshal([]any{[]any{[]any{personalizationRPCID, inner, nil, "generic"}}})
	return string(freq)
}

// personalizationEndpoint 构造带 source-path=%2Fpersonalization-settings 的 batchexecute URL。
func personalizationEndpoint(authuser int, proxyURL string) string {
	return fmt.Sprintf(
		"%s/_/BardChatUi/data/batchexecute?rpcids=%s&source-path=%s&bl=%s&hl=%s&_reqid=%d&rt=c",
		geminiBase(authuser),
		personalizationRPCID,
		url.QueryEscape(personalizationSourcePath),
		url.QueryEscape(currentBL(proxyURL)),
		personalizationLang,
		time.Now().UnixNano()%1000000,
	)
}

// postPersonalizationRPC 走账号绑定出口发送 POST，并收集完整 Set-Cookie（含多条 Set-Cookie 头）。
func postPersonalizationRPC(endpoint string, headers map[string]string, body []byte, proxyURL string) (memoryPostResult, error) {
	if proxyURL != "" {
		req, err := http.NewRequest(http.MethodPost, endpoint, bytes.NewReader(body))
		if err != nil {
			return memoryPostResult{}, err
		}
		applyChromeHeaders(req)
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		resp, err := getStdlibClient(proxyURL).Do(req)
		if err != nil {
			return memoryPostResult{}, err
		}
		defer resp.Body.Close()
		b, err := io.ReadAll(resp.Body)
		return memoryPostResult{
			status:    resp.StatusCode,
			setCookie: resp.Header.Values("Set-Cookie"),
			body:      b,
		}, err
	}
	req, err := fhttp.NewRequest(http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return memoryPostResult{}, err
	}
	applyBrowserFHeaders(req)
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := getTLSClient().Do(req)
	if err != nil {
		return memoryPostResult{}, err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	return memoryPostResult{
		status:    resp.StatusCode,
		setCookie: resp.Header.Values("Set-Cookie"),
		body:      b,
	}, err
}

// errBatchexecuteXSRF 标识 batchexecute 返回了 xsrf 错误，便于上层精准触发 invalidate + 重试。
type errBatchexecuteXSRF struct{ detail string }

func (e *errBatchexecuteXSRF) Error() string { return "xsrf error: " + e.detail }

// parseMemoryRPCResponse 校验 L5adhe batchexecute 响应体：
// 不能只看 HTTP 200，必须确认没有 xsrf、["er",...] 错误帧或 BardErrorInfo，且存在 wrb.fr 响应帧。
func parseMemoryRPCResponse(raw string) error {
	if isXSRFError(raw) {
		return &errBatchexecuteXSRF{detail: truncate(strings.TrimSpace(raw), 160)}
	}
	if m := bardErrorCodeRe.FindStringSubmatch(raw); len(m) >= 2 {
		return fmt.Errorf("L5adhe 返回 BardErrorInfo %s: %s", m[1], truncate(strings.TrimSpace(raw), 160))
	}
	hasWRB := false
	for _, line := range strings.Split(raw, "\n") {
		line = strings.TrimSpace(line)
		if !strings.HasPrefix(line, "[[") {
			continue
		}
		var arr []any
		if json.Unmarshal([]byte(line), &arr) != nil {
			continue
		}
		for _, it := range arr {
			row, ok := it.([]any)
			if !ok || len(row) == 0 {
				continue
			}
			kind, _ := row[0].(string)
			if kind == "er" {
				return fmt.Errorf("L5adhe 返回 er 错误帧: %s", truncate(line, 160))
			}
			if kind == "wrb.fr" {
				if len(row) >= 2 {
					if rpc, _ := row[1].(string); rpc == "" || rpc == personalizationRPCID {
						hasWRB = true
					}
				} else {
					hasWRB = true
				}
			}
		}
	}
	if !hasWRB {
		return fmt.Errorf("L5adhe 响应缺少 wrb.fr 成功帧: %s", truncate(strings.TrimSpace(raw), 160))
	}
	return nil
}

// sendMemoryField 发一次 L5adhe 写入，并返回响应携带的 Set-Cookie。
func sendMemoryField(cookie, sapisid, xsrf, proxyURL string, authuser, fieldMask, value int) ([]string, error) {
	if cookie == "" {
		return nil, errors.New("cookie 不能为空")
	}
	if xsrf == "" {
		return nil, errors.New("xsrf token 不能为空")
	}
	form := url.Values{
		"f.req": {buildMemoryFReq(fieldMask, value)},
		"at":    {xsrf},
	}
	ep := personalizationEndpoint(authuser, proxyURL)
	h := buildGeminiHeaders(cookie, sapisid, "")
	setAuthUserHeaders(h, authuser)
	delete(h, "x-goog-ext-525001261-jspb")

	res, err := memoryPostFn(ep, h, []byte(form.Encode()), proxyURL)
	if err != nil {
		return nil, err
	}
	bodyStr := string(res.body)
	if res.status != http.StatusOK {
		if isXSRFError(bodyStr) {
			return res.setCookie, &errBatchexecuteXSRF{detail: fmt.Sprintf("HTTP %d", res.status)}
		}
		return res.setCookie, fmt.Errorf("L5adhe HTTP %d: %s", res.status, truncate(strings.TrimSpace(bodyStr), 160))
	}
	if err := parseMemoryRPCResponse(bodyStr); err != nil {
		return res.setCookie, err
	}
	return res.setCookie, nil
}

// setAccountChatMemory 调用 Gemini Web 个性化接口设置「使用会话记忆记住你」开关。
//   - enabled=false：发送 field mask [78]=0（数组长度 78，下标 77 为 0）。
//   - enabled=true：按抓包顺序依次发送 field mask [77]=1 与 [78]=1。
func setAccountChatMemory(cookie, sapisid, xsrf, proxyURL string, authuser int, enabled bool) error {
	_, err := setAccountChatMemoryWithCookies(cookie, sapisid, xsrf, proxyURL, authuser, enabled)
	return err
}

func setAccountChatMemoryWithCookies(cookie, sapisid, xsrf, proxyURL string, authuser int, enabled bool) ([]string, error) {
	var allSetCookies []string
	curCookie := cookie
	run := func(mask, val int) error {
		sc, err := sendMemoryField(curCookie, sapisid, xsrf, proxyURL, authuser, mask, val)
		if len(sc) > 0 {
			allSetCookies = append(allSetCookies, sc...)
			curCookie = mergeSetCookie(curCookie, sc)
		}
		return err
	}
	if enabled {
		if err := run(memoryFieldAuxMask, 1); err != nil {
			return allSetCookies, err
		}
		if err := run(memoryFieldMask, 1); err != nil {
			return allSetCookies, err
		}
		return allSetCookies, nil
	}
	if err := run(memoryFieldMask, 0); err != nil {
		return allSetCookies, err
	}
	return allSetCookies, nil
}

// accountSetChatMemory 把账号的 chat_memory 状态持久化回库。
func accountSetChatMemory(id int64, state int) error {
	if id <= 0 {
		return nil
	}
	if state != chatMemoryUnknown && state != chatMemoryDisabled && state != chatMemoryEnabled {
		return fmt.Errorf("非法 chat_memory 状态 %d", state)
	}
	_, err := getDB().Exec(`UPDATE accounts SET chat_memory=? WHERE id=?`, state, id)
	return err
}

// setAccountMemory 是账号级封装：
//   - 走账号绑定代理与 acquireCheckSlot 并发控制；
//   - 取 XSRF 并在遇 xsrf 错误时 invalidate 后自动重试 1 次；
//   - 响应带 Set-Cookie 时安全合并回账号 cookie；
//   - 成功时持久化 chat_memory 状态，失败绝不污染 cookie 的 fail_count。
func setAccountMemory(a CookieAccount, enabled bool) MemoryToggleResult {
	t0 := time.Now()
	targetState := chatMemoryDisabled
	if enabled {
		targetState = chatMemoryEnabled
	}
	res := MemoryToggleResult{
		ID:      a.ID,
		Label:   accountDisplayName(&a),
		Enabled: enabled,
		Memory:  a.ChatMemory,
	}
	if strings.TrimSpace(a.Cookie) == "" {
		res.Detail = "cookie 为空"
		res.TookMs = time.Since(t0).Milliseconds()
		return res
	}
	picked, ok, err := acquireCheckSlot(a.ProxyID, checkSlotWait)
	if !ok {
		res.Detail = "拿不到出口：" + err.Error()
		res.TookMs = time.Since(t0).Milliseconds()
		return res
	}
	defer releaseSlot(picked.ID)

	proxyURL := picked.URL
	if picked.Name != "" {
		res.ProxyName = picked.Name
	} else {
		res.ProxyName = "直连"
	}

	curCookie := a.Cookie
	sapisid := extractSAPISID(curCookie)

	var lastErr error
	for attempt := range 2 {
		xsrf, xerr := getXSRF(curCookie, a.AuthUser, proxyURL)
		if xerr != nil {
			lastErr = fmt.Errorf("获取 XSRF 失败: %w", xerr)
			break
		}
		setCookies, serr := setAccountChatMemoryWithCookies(curCookie, sapisid, xsrf, proxyURL, a.AuthUser, enabled)
		if len(setCookies) > 0 && a.ID > 0 {
			if merged := mergeSetCookie(curCookie, setCookies); merged != curCookie {
				curCookie = merged
				updateAccountCookie(a.ID, merged)
				sapisid = extractSAPISID(curCookie)
			}
		}
		if serr == nil {
			_ = accountSetChatMemory(a.ID, targetState)
			res.OK = true
			res.Memory = targetState
			if enabled {
				res.Detail = "已开启会话记忆"
			} else {
				res.Detail = "已关闭会话记忆"
			}
			res.TookMs = time.Since(t0).Milliseconds()
			return res
		}
		lastErr = serr
		var xsrfErr *errBatchexecuteXSRF
		if attempt == 0 && errors.As(serr, &xsrfErr) {
			invalidateXSRF(curCookie)
			continue
		}
		break
	}
	res.Detail = lastErr.Error()
	res.TookMs = time.Since(t0).Milliseconds()
	return res
}

// disableAllAccountsMemory 按账号顺序逐个关闭「使用会话记忆记住你」。
// ids 非空时仅处理指定账号（保持去重后的传入顺序）；为空时处理池内全部有 cookie 的账号。
// onlyEnabled=true 时跳过 status != "enabled" 的账号。
// 单个失败不中断后续账号。
func disableAllAccountsMemory(ids []int64, onlyEnabled bool) []MemoryToggleResult {
	all := accountList()
	var targets []CookieAccount
	if len(ids) > 0 {
		byID := make(map[int64]CookieAccount, len(all))
		for _, a := range all {
			byID[a.ID] = a
		}
		seen := make(map[int64]bool, len(ids))
		for _, id := range ids {
			if seen[id] {
				continue
			}
			seen[id] = true
			a, ok := byID[id]
			if !ok {
				targets = append(targets, CookieAccount{ID: id})
				continue
			}
			if onlyEnabled && a.Status != "enabled" {
				continue
			}
			if strings.TrimSpace(a.Cookie) == "" {
				continue
			}
			targets = append(targets, a)
		}
	} else {
		for _, a := range all {
			if onlyEnabled && a.Status != "enabled" {
				continue
			}
			if strings.TrimSpace(a.Cookie) == "" {
				continue
			}
			targets = append(targets, a)
		}
	}

	results := make([]MemoryToggleResult, 0, len(targets))
	for i, a := range targets {
		if i > 0 && memoryBatchGap > 0 {
			time.Sleep(memoryBatchGap)
		}
		if a.Cookie == "" {
			results = append(results, MemoryToggleResult{
				ID:     a.ID,
				Label:  accountDisplayName(&a),
				OK:     false,
				Memory: chatMemoryUnknown,
				Detail: "account not found",
			})
			continue
		}
		results = append(results, setAccountMemory(a, false))
	}
	return results
}
