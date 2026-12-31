package app

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"
)

func videoTestMP4() []byte {
	return append([]byte{0, 0, 0, 0x20, 'f', 't', 'y', 'p', 'm', 'p', '4', '2'}, bytes.Repeat([]byte{1}, 64)...)
}

func videoResponseDataURL(tag string) string {
	c := base64.RawURLEncoding.EncodeToString([]byte("bard_storage:" + tag))
	return "https://contribution.usercontent.google.com/download?c=" + c + "&filename=clip.mp4&opi=" + downloadOPI
}

func videoTurnHistory(cid, rid, rcid, reply string, extra ...any) string {
	cand := []any{rcid, []any{reply}}
	cand = append(cand, extra...)
	turn := []any{[]any{cid, rid}, nil, []any{[]any{"prompt"}}, []any{[]any{cand}}}
	payload, _ := json.Marshal([]any{[]any{turn}})
	env, _ := json.Marshal([]any{[]any{"wrb.fr", "hNvQHb", string(payload)}})
	return ")]}'\n\n" + string(env) + "\n"
}

func withVideoMediaStubs(t *testing.T, poll func(string, string, string, string, string, int) (string, error), dl func(string, string, string, string, int) (string, []byte, error)) {
	t.Helper()
	oldPoll, oldDL, oldRefresh := pollHistoryFn, downloadBytesFn, refreshPollXSRFFn
	t.Cleanup(func() {
		pollHistoryFn = oldPoll
		downloadBytesFn = oldDL
		refreshPollXSRFFn = oldRefresh
	})
	pollHistoryFn = poll
	downloadBytesFn = dl
}

func TestFetchDownloadArtifactsPrefersResponseDataBeforeRefusalCheck(t *testing.T) {
	wantMP4 := videoTestMP4()
	dlURL := videoResponseDataURL("response_data:ok")
	// Completed turn has reply text and response_data URL, intentionally omitting "video_generation".
	hist := videoTurnHistory("c_vid1", "r_vid1", "rc_11111111", "Your video is ready!", dlURL)
	withVideoMediaStubs(t,
		func(string, string, string, string, string, int) (string, error) {
			return hist, nil
		},
		func(u, _, _, _ string, _ int) (string, []byte, error) {
			if u != dlURL {
				t.Fatalf("unexpected download url: %s", u)
			}
			return "video/mp4", wantMP4, nil
		},
	)
	arts, rcid, err := fetchDownloadArtifacts("c_vid1", "r_vid1", "SAPISID=x", "x", "xsrf", "", "video/mp4", toolVideo, 3, 0, 0)
	if err != nil {
		t.Fatalf("expected success when response_data is present, got %v", err)
	}
	if rcid != "rc_11111111" || len(arts) != 1 || !bytes.Equal(arts[0].Data, wantMP4) {
		t.Fatalf("unexpected result: rcid=%q arts=%d", rcid, len(arts))
	}
}

func TestFetchDownloadArtifactsBenignAckDoesNotPrematurelyRefuse(t *testing.T) {
	wantMP4 := videoTestMP4()
	dlURL := videoResponseDataURL("response_data:ready")
	polls := []string{
		videoTurnHistory("c_vid2", "r_vid2", "rc_22222222", "I'm generating your video. This could take a few minutes."),
		videoTurnHistory("c_vid2", "r_vid2", "rc_22222222", "Your video is ready!", dlURL),
	}
	idx := 0
	withVideoMediaStubs(t,
		func(string, string, string, string, string, int) (string, error) {
			b := polls[min(idx, len(polls)-1)]
			idx++
			return b, nil
		},
		func(string, string, string, string, int) (string, []byte, error) {
			return "video/mp4", wantMP4, nil
		},
	)
	arts, _, err := fetchDownloadArtifacts("c_vid2", "r_vid2", "SAPISID=x", "x", "xsrf", "", "video/mp4", toolVideo, 4, 0, 0)
	if err != nil {
		t.Fatalf("benign ack prematurely refused video: %v", err)
	}
	if idx != 2 || len(arts) != 1 || !bytes.Equal(arts[0].Data, wantMP4) {
		t.Fatalf("idx=%d arts=%d", idx, len(arts))
	}
}

func TestFetchDownloadArtifactsRealRefusalFailsFast(t *testing.T) {
	calls := 0
	hist := videoTurnHistory("c_vid3", "r_vid3", "rc_33333333", "I'm having a hard time fulfilling your request.")
	withVideoMediaStubs(t,
		func(string, string, string, string, string, int) (string, error) {
			calls++
			return hist, nil
		},
		func(string, string, string, string, int) (string, []byte, error) {
			t.Fatal("download must not run on refusal")
			return "", nil, nil
		},
	)
	_, _, err := fetchDownloadArtifacts("c_vid3", "r_vid3", "SAPISID=x", "x", "xsrf", "", "video/mp4", toolVideo, 5, 0, 0)
	if err == nil || !strings.Contains(err.Error(), errVideoRefused) {
		t.Fatalf("expected %s, got %v", errVideoRefused, err)
	}
	if calls != 1 {
		t.Fatalf("expected fail fast on poll 0, got %d polls", calls)
	}
}

func TestFetchDownloadArtifactsRefreshesXSRFOnPollError(t *testing.T) {
	wantMP4 := videoTestMP4()
	dlURL := videoResponseDataURL("response_data:after_xsrf")
	hist := videoTurnHistory("c_vid4", "r_vid4", "rc_44444444", "Your video is ready!", dlURL)
	var seenTokens []string
	refreshed := 0
	withVideoMediaStubs(t,
		func(_, _, _, xsrf, _ string, _ int) (string, error) {
			seenTokens = append(seenTokens, xsrf)
			if len(seenTokens) == 1 {
				return "", &errPollHistoryXSRF{status: 400}
			}
			return hist, nil
		},
		func(string, string, string, string, int) (string, []byte, error) {
			return "video/mp4", wantMP4, nil
		},
	)
	refreshPollXSRFFn = func(string, int, string) (string, error) {
		refreshed++
		return "new-xsrf", nil
	}
	arts, _, err := fetchDownloadArtifacts("c_vid4", "r_vid4", "SAPISID=x", "x", "old-xsrf", "", "video/mp4", toolVideo, 2, 0, 0)
	if err != nil {
		t.Fatalf("expected recovery after XSRF refresh, got %v", err)
	}
	if refreshed != 1 || len(seenTokens) != 2 || seenTokens[0] != "old-xsrf" || seenTokens[1] != "new-xsrf" {
		t.Fatalf("refreshed=%d seenTokens=%v", refreshed, seenTokens)
	}
	if len(arts) != 1 || !bytes.Equal(arts[0].Data, wantMP4) {
		t.Fatalf("unexpected artifacts: %d", len(arts))
	}
}

func TestVideoAutoDeleteRunsAfterArtifactRetrieval(t *testing.T) {
	const cookie = "SAPISID=vid-autodel; OSID=test"
	wantMP4 := videoTestMP4()
	dlURL := videoResponseDataURL("response_data:seq")
	ackRaw := ")]}'\n\n" + testFrame(t, `[null,["c_vidseq1","r_vidseq1"],{"7":["I'm generating your video.",["video_generation"]],"44":true}]`)
	hist := videoTurnHistory("c_vidseq1", "r_vidseq1", "rc_55555555", "Your video is ready!", dlURL)

	var mu sync.Mutex
	var events []string
	record := func(ev string) {
		mu.Lock()
		events = append(events, ev)
		mu.Unlock()
	}
	deleted := make(chan struct{}, 1)

	withGenerationPage(t, false, func(r *http.Request) (*http.Response, error) {
		switch {
		case r.URL.Query().Get("rpcids") == "jSf9Qc":
			return generationPage(200, "", testFrame(t, `[3,[],false]`))(r)
		case strings.HasSuffix(r.URL.Path, "/StreamGenerate"):
			record("StreamGenerate")
			return generationPage(200, "", ackRaw)(r)
		case r.URL.Query().Get("rpcids") == "hNvQHb":
			record("hNvQHb")
			return generationPage(200, "", hist)(r)
		case r.URL.Host == "contribution.usercontent.google.com":
			record("download")
			return &http.Response{
				StatusCode: 200,
				Header:     http.Header{"Content-Type": []string{"video/mp4"}},
				Body:       http.NoBody,
				Request:    r,
			}, nil
		case r.URL.Query().Get("rpcids") == "GzXR5e":
			record("GzXR5e")
			select {
			case deleted <- struct{}{}:
			default:
			}
			return generationPage(200, "", "[]")(r)
		default:
			return nil, errors.New("unexpected request: " + r.URL.String())
		}
	})
	oldDL := downloadBytesFn
	downloadBytesFn = func(string, string, string, string, int) (string, []byte, error) {
		record("download")
		return "video/mp4", wantMP4, nil
	}
	t.Cleanup(func() { downloadBytesFn = oldDL })

	oldRT := rtCfg()
	t.Cleanup(func() { rtMu.Lock(); rtVal = oldRT; rtMu.Unlock() })
	rtMu.Lock()
	rtVal.RetryAttempts = 1
	rtVal.RetryDelaySec = 0
	rtVal.AutoDeleteConversation = true
	rtMu.Unlock()

	id, err := accountAdd("vid-autodel", cookie, "")
	if err != nil {
		t.Fatal(err)
	}
	bindAccountProxy(id, 99901201)
	t.Cleanup(func() { _ = accountDelete(id); invalidateXSRF(cookie) })
	xsrfMu.Lock()
	xsrfCache[xsrfKey(cookie, 0)] = xsrfEntry{token: "vid-xsrf", fetched: time.Now()}
	xsrfMu.Unlock()

	res, err := streamGenerateOnce("ocean wave", "ocean wave", ModelConfig{HexID: hexFlash36, Mode: 1, Tool: toolVideo, PinAccountID: id}, nil, nil, nil, nil)
	if err != nil {
		t.Fatalf("streamGenerateOnce failed: %v", err)
	}
	if res.MediaErr != nil || len(res.Artifacts) != 1 || !bytes.Equal(res.Artifacts[0].Data, wantMP4) {
		t.Fatalf("bad video result: err=%v arts=%d", res.MediaErr, len(res.Artifacts))
	}
	select {
	case <-deleted:
	case <-time.After(time.Second):
		t.Fatal("GzXR5e auto-delete did not run after video retrieval")
	}
	mu.Lock()
	got := strings.Join(events, "->")
	mu.Unlock()
	if got != "StreamGenerate->hNvQHb->download->GzXR5e" {
		t.Fatalf("wrong event order: %s", got)
	}
}

func TestVideoInner31TransientFailureRetriesOnce(t *testing.T) {
	const cookie = "SAPISID=vid-inner31; OSID=test"
	wantMP4 := videoTestMP4()
	dlURL := videoResponseDataURL("response_data:retry")
	// Build a >=200-byte wrb.fr line with inner[31]=true so failureReplyInLine triggers.
	inner := make([]any, 35)
	inner[0] = nil
	inner[1] = []any{"c_vidretry", "r_vidretry"}
	inner[4] = []any{[]any{"rc_00000001", []any{"Sorry, something went wrong. Please try again later while we sort out this temporary error."}}}
	inner[31] = true
	innerJSON, _ := json.Marshal(inner)
	failRaw := ")]}'\n\n" + testFrame(t, string(innerJSON))
	ackRaw := ")]}'\n\n" + testFrame(t, `[null,["c_vidretry","r_vidretry"],{"7":["I'm generating your video.",["video_generation"]],"44":true}]`)
	hist := videoTurnHistory("c_vidretry", "r_vidretry", "rc_66666666", "Your video is ready!", dlURL)

	sgCalls := 0
	withGenerationPage(t, false, func(r *http.Request) (*http.Response, error) {
		switch {
		case r.URL.Query().Get("rpcids") == "jSf9Qc":
			return generationPage(200, "", testFrame(t, `[3,[],false]`))(r)
		case strings.HasSuffix(r.URL.Path, "/StreamGenerate"):
			sgCalls++
			if sgCalls == 1 {
				return generationPage(200, "", failRaw)(r)
			}
			return generationPage(200, "", ackRaw)(r)
		case r.URL.Query().Get("rpcids") == "hNvQHb":
			return generationPage(200, "", hist)(r)
		default:
			return nil, errors.New("unexpected request: " + r.URL.String())
		}
	})
	oldDL := downloadBytesFn
	downloadBytesFn = func(string, string, string, string, int) (string, []byte, error) {
		return "video/mp4", wantMP4, nil
	}
	t.Cleanup(func() { downloadBytesFn = oldDL })

	oldRT := rtCfg()
	t.Cleanup(func() { rtMu.Lock(); rtVal = oldRT; rtMu.Unlock() })
	rtMu.Lock()
	rtVal.RetryAttempts = 1
	rtVal.RetryDelaySec = 0
	rtVal.AutoDeleteConversation = false
	rtMu.Unlock()

	id, err := accountAdd("vid-inner31", cookie, "")
	if err != nil {
		t.Fatal(err)
	}
	bindAccountProxy(id, 99901201)
	t.Cleanup(func() { _ = accountDelete(id); invalidateXSRF(cookie) })
	xsrfMu.Lock()
	xsrfCache[xsrfKey(cookie, 0)] = xsrfEntry{token: "vid-xsrf", fetched: time.Now()}
	xsrfMu.Unlock()

	res, err := streamGenerateOnce("sunset", "sunset", ModelConfig{HexID: hexFlash36, Mode: 1, Tool: toolVideo, PinAccountID: id}, nil, nil, nil, nil)
	if err != nil {
		t.Fatalf("expected retry recovery on inner[31], got %v", err)
	}
	if sgCalls != 2 {
		t.Fatalf("StreamGenerate calls = %d, want 2", sgCalls)
	}
	if res.MediaErr != nil || len(res.Artifacts) != 1 || !bytes.Equal(res.Artifacts[0].Data, wantMP4) {
		t.Fatalf("bad video result: err=%v arts=%d", res.MediaErr, len(res.Artifacts))
	}
}
