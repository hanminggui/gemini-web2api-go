package app

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"
)

// 图片信息块，结构取自 hNvQHb 历史抓包（令牌、链接截短）。
// 图片信息块，结构取自 2026-11 实测的生成响应（[3] 生成参数截短、令牌截短）。
const testImageBlock = `[[null,null,null,[null,1,"watermarked_img_1.jpg","https://lh3.googleusercontent.com/gg-dl/AAA",null,"$TOKEN",null,null,null,[1786696709,587113269],null,"image/jpeg",null,null,null,[1376,768,832695]]],["http://googleusercontent.com/image_generation_content/0_480"],null,[20,null,"imagen_default.complaintflow"],null,null,null,null,"im_4c4a32ef65b677b1",null,null,[true]]`

func testFrame(t *testing.T, payload string) string {
	t.Helper()
	b, err := json.Marshal([]interface{}{[]interface{}{"wrb.fr", nil, payload}})
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func TestFindImageGenBlocks(t *testing.T) {
	// 同一张图在两帧里重发，取后一帧；另有一张不同的图。
	early := `[null,[[` + testImageBlock + `]]]`
	other := `[[null,null,null,[null,1,"b.png","u",null,"$T2"]],["http://googleusercontent.com/image_generation_content/0_481"],null,[1]]`
	late := `[null,[[` + testImageBlock + `,` + other + `]]]`
	raw := ")]}'\n" + testFrame(t, early) + "\n" + testFrame(t, late)
	got := findImageGenBlocks(raw)
	if len(got) != 2 {
		t.Fatalf("got %d blocks, want 2", len(got))
	}
	if imageGenBlockKey(got[0]) != imageGenPlaceholderPrefix+"0_480" || imageGenBlockKey(got[1]) != imageGenPlaceholderPrefix+"0_481" {
		t.Fatalf("wrong order: %v / %v", imageGenBlockKey(got[0]), imageGenBlockKey(got[1]))
	}
	// 没有令牌的不算信息块。
	noTok := testFrame(t, `[[null,["http://googleusercontent.com/image_generation_content/0_1"],null,[1]]]`)
	if n := len(findImageGenBlocks(noTok)); n != 0 {
		t.Fatalf("block without token should be ignored, got %d", n)
	}
}

func TestBuildUpscaleParams(t *testing.T) {
	var block []interface{}
	if err := json.Unmarshal([]byte(testImageBlock), &block); err != nil {
		t.Fatal(err)
	}
	got, err := buildUpscaleParams(block, "r_1", "rc_2", "c_3")
	if err != nil {
		t.Fatal(err)
	}
	// 形状照浏览器抓包：令牌放在 [0][0][3][5]、占位链后面跟 0、前 9 项其余原样（含 im_ 编号）。
	want := `[[[null,null,null,[null,null,null,null,null,"$TOKEN"]],["http://googleusercontent.com/image_generation_content/0_480",0],null,` +
		`[20,null,"imagen_default.complaintflow"],null,null,null,null,"im_4c4a32ef65b677b1"],` +
		`["r_1","rc_2","c_3"],1,0,1]`
	if got != want {
		t.Fatalf("got\n%s\nwant\n%s", got, want)
	}
}

func TestUpscaleDownloadURL(t *testing.T) {
	cases := map[string]string{
		"https://lh3.googleusercontent.com/gg-dl/AHiVA1lk":    "https://lh3.googleusercontent.com/gg-dl/AHiVA1lk=d-I?alr=yes",
		"https://lh3.googleusercontent.com/gg-dl/AHiVA1lk=s0": "https://lh3.googleusercontent.com/gg-dl/AHiVA1lk=d-I?alr=yes",
	}
	for in, want := range cases {
		if got := upscaleDownloadURL(in); got != want {
			t.Errorf("%s: got %s want %s", in, got, want)
		}
	}
}

func TestNanoBanana3ImageBlockAndUpscaleParams(t *testing.T) {
	// Redacted Nano Banana 3 (meta3[0]=24, imagen_default.ultra.complaintflow) 12-element block.
	const nb3Block = `[[null,null,null,[null,1,"file_data_test.jpg","https://lh3.googleusercontent.com/gg-dl/NB3",null,"$TOKEN_NB3",null,null,null,[1798744375,764289383],null,"image/jpeg",null,null,null,[864,1152,598158]]],["http://googleusercontent.com/image_generation_content/0_1174"],null,[24,null,null,null,null,null,null,null,null,null,null,null,null,null,null,null,false,null,"imagen_default.ultra.complaintflow",null,null,null,[null,3,"thought_signature_test.pb",null,null,"$SIG_REDACTED",null,["https://contribution.usercontent.google.com/download?c=REDACTED&filename=thought_signature_test.pb&opi=103135050"],null,[1798744375,764289383],null,"application/protobuf"],null,null,null,null,null,"file_data_test.jpg"],null,null,null,null,"im_0a1f3c03e1c4fb90",null,null,[true]]`
	raw := ")]}'\n" + testFrame(t, `[null,[[`+nb3Block+`]]]`)
	blocks := findImageGenBlocks(raw)
	if len(blocks) != 1 {
		t.Fatalf("got %d blocks, want 1", len(blocks))
	}
	params, err := buildUpscaleParams(blocks[0], "r_nb3", "rc_nb3", "c_nb3")
	if err != nil {
		t.Fatal(err)
	}
	var parsed []interface{}
	if err := json.Unmarshal([]byte(params), &parsed); err != nil {
		t.Fatalf("invalid json params: %v", err)
	}
	img, ok := parsed[0].([]interface{})
	if !ok || len(img) != 9 {
		t.Fatalf("img len = %d, want 9", len(img))
	}
	meta3, ok := img[3].([]interface{})
	if !ok || meta3[0] != float64(24) || meta3[18] != "imagen_default.ultra.complaintflow" {
		t.Fatalf("unexpected meta3: %v", img[3])
	}
	if img[8] != "im_0a1f3c03e1c4fb90" {
		t.Fatalf("img[8] = %v, want im_0a1f3c03e1c4fb90", img[8])
	}
}

func TestRequestUpscaleErrorIncludesBardCode(t *testing.T) {
	proxyURL := withGenerationPage(t, false, func(r *http.Request) (*http.Response, error) {
		body := ")]}'\n\n80\n[[\"wrb.fr\",\"c8o8Fe\",null,null,null,[3],\"generic\",[\"BardErrorInfo\",[1003]]]]\n"
		return generationPage(200, "", body)(r)
	})
	_, err := requestUpscale("[]", "c_test123", "SAPISID=test", "test", "xsrf-tok", proxyURL, 0)
	if err == nil {
		t.Fatal("expected error when c8o8Fe returns BardErrorInfo 1003")
	}
	msg := err.Error()
	if !strings.Contains(msg, "c8o8Fe 响应里没有下载链") || !strings.Contains(msg, "BardErrorInfo 1003") {
		t.Fatalf("unexpected error message: %q", msg)
	}
}
