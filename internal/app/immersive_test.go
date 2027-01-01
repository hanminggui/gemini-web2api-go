package app

import (
	"encoding/json"
	"strings"
	"testing"
)

// makeImmersiveFrame builds a realistic wrb.fr line with candidate text,
// optional chip map (placed in inner[4][0][12][0]["57"] or inner[26]),
// and optional inner[4][0][30] artifact entries.
func makeImmersiveFrame(t *testing.T, text string, chips [][]interface{}, artifacts []interface{}, chipsIn26Only bool) string {
	t.Helper()
	cand := make([]interface{}, 31)
	cand[0] = "rc_test_001"
	cand[1] = []interface{}{text}
	if len(chips) > 0 && !chipsIn26Only {
		cand[12] = []interface{}{
			map[string]interface{}{
				"8":  []interface{}{},
				"57": chips,
			},
		}
	}
	if len(artifacts) > 0 {
		cand[30] = artifacts
	}

	inner := make([]interface{}, 27)
	inner[1] = []interface{}{"c_test123", "r_test456"}
	inner[4] = []interface{}{cand}
	if len(chips) > 0 && chipsIn26Only {
		c26Entry := make([]interface{}, 25)
		c26Entry[24] = chips
		inner[26] = []interface{}{[]interface{}{[]interface{}{c26Entry}}}
	}

	innerJSON, err := json.Marshal(inner)
	if err != nil {
		t.Fatalf("marshal inner: %v", err)
	}
	outer := []interface{}{
		[]interface{}{"wrb.fr", nil, string(innerJSON)},
	}
	line, err := json.Marshal(outer)
	if err != nil {
		t.Fatalf("marshal outer: %v", err)
	}
	return string(line)
}

func makeArtifactEntry(docID, title, filename string, kind int, content, lang string, done bool) []interface{} {
	art := make([]interface{}, 17)
	art[0] = docID
	art[2] = title
	art[9] = filename
	art[10] = kind
	art[14] = []interface{}{content, lang, nil, false, done}
	art[16] = done
	return art
}

func makeChipEntry(chipURL, docID, title string) []interface{} {
	return []interface{}{
		[]interface{}{chipURL},
		docID,
		nil,
		title,
		nil,
		nil,
		true,
		2,
	}
}

func TestImmersiveSingleCanvasHTMLWithSVG(t *testing.T) {
	svgHTML := "```html\n<!DOCTYPE html>\n<html><body><svg viewBox=\"0 0 100 100\"><circle r=\"10\"><animate attributeName=\"r\" values=\"5;15;5\" dur=\"2s\" repeatCount=\"indefinite\"/></circle></svg></body></html>\n```"
	chips := [][]interface{}{
		makeChipEntry("http://googleusercontent.com/immersive_entry_chip/0", "doc_otter.html", "水獭飞舟"),
	}
	arts := []interface{}{
		makeArtifactEntry("doc_otter.html", "水獭飞舟", "otter.html", 2, svgHTML, "html", true),
	}
	line := makeImmersiveFrame(t, "\n\nhttp://googleusercontent.com/immersive_entry_chip/0\n\n已为你绘制动态 SVG 插画。", chips, arts, false)

	got := extractResponseText(line)
	if strings.Contains(got, "immersive_entry_chip") {
		t.Fatalf("placeholder leaked: %q", got)
	}
	if !strings.Contains(got, "```html\n<!DOCTYPE html>") {
		t.Fatalf("expected fenced html block, got: %q", got)
	}
	if strings.Contains(got, "```html\n```html") {
		t.Fatalf("double-fenced artifact: %q", got)
	}
	if !strings.Contains(got, "<svg") || !strings.Contains(got, "<animate") {
		t.Fatalf("missing SVG/animation content: %q", got)
	}
	if !strings.HasSuffix(got, "已为你绘制动态 SVG 插画。") {
		t.Fatalf("missing trailing summary: %q", got)
	}
}

func TestImmersiveRawUnfencedSVGLangInference(t *testing.T) {
	rawSVG := `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 200 200"><circle cx="100" cy="100" r="40"><animate attributeName="r" values="30;50;30" dur="3s" repeatCount="indefinite"/></circle></svg>`

	cases := []struct {
		name     string
		lang     string
		filename string
		wantOpen string
	}{
		{"explicit_lang", "svg", "art.txt", "```svg\n"},
		{"filename_ext", "", "otter_airship.svg", "```svg\n"},
		{"content_sniff", "", "", "```svg\n"},
		{"mime_lang", "image/svg+xml", "", "```svg\n"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			chips := [][]interface{}{makeChipEntry("http://googleusercontent.com/immersive_entry_chip/0", "doc_svg", "SVG")}
			arts := []interface{}{makeArtifactEntry("doc_svg", "SVG", tc.filename, 2, rawSVG, tc.lang, true)}
			line := makeImmersiveFrame(t, "http://googleusercontent.com/immersive_entry_chip/0\n\n完成。", chips, arts, false)

			got := extractResponseText(line)
			if strings.Contains(got, "immersive_entry_chip") {
				t.Fatalf("placeholder leaked: %q", got)
			}
			wantBlock := tc.wantOpen + rawSVG + "\n```"
			if !strings.Contains(got, wantBlock) {
				t.Fatalf("expected %q in %q", wantBlock, got)
			}
		})
	}
}

func TestImmersiveMultipleArtifactsMappedOutOfOrder(t *testing.T) {
	svg0 := `<svg id="first"><rect width="10" height="10"/></svg>`
	py1 := "print('hello otter')\n"
	chips := [][]interface{}{
		makeChipEntry("http://googleusercontent.com/immersive_entry_chip/0", "doc_svg", "First SVG"),
		makeChipEntry("http://googleusercontent.com/immersive_entry_chip/1", "doc_py", "Helper Script"),
	}
	// Deliberately place doc_py before doc_svg in inner[4][0][30] to verify ID-based resolution.
	arts := []interface{}{
		makeArtifactEntry("doc_py", "Helper Script", "helper.py", 2, py1, "python", true),
		makeArtifactEntry("doc_svg", "First SVG", "scene.svg", 2, svg0, "svg", true),
	}
	text := "图一：\nhttp://googleusercontent.com/immersive_entry_chip/0\n\n脚本：\nhttp://googleusercontent.com/immersive_entry_chip/1\n\n完毕。"
	line := makeImmersiveFrame(t, text, chips, arts, true) // chips in inner[26] only

	got := extractResponseText(line)
	if strings.Contains(got, "immersive_entry_chip") {
		t.Fatalf("placeholder leaked: %q", got)
	}
	idxSVG := strings.Index(got, "```svg\n"+svg0+"\n```")
	idxPy := strings.Index(got, "```python\n"+py1+"```")
	if idxSVG < 0 || idxPy < 0 {
		t.Fatalf("missing expected blocks in:\n%s", got)
	}
	if idxSVG >= idxPy {
		t.Fatalf("expected svg block before python block, got idxSVG=%d idxPy=%d", idxSVG, idxPy)
	}
}

func TestImmersivePositionalFallbackWithoutChipMap(t *testing.T) {
	arts := []interface{}{
		makeArtifactEntry("doc_a", "A", "a.svg", 2, "<svg id=\"a\"/>", "svg", true),
		makeArtifactEntry("doc_b", "B", "b.html", 2, "<!DOCTYPE html><html></html>", "", true),
	}
	text := "http://googleusercontent.com/immersive_entry_chip/0\n\nhttp://googleusercontent.com/immersive_entry_chip/1"
	line := makeImmersiveFrame(t, text, nil, arts, false)

	got := extractResponseText(line)
	if strings.Contains(got, "immersive_entry_chip") {
		t.Fatalf("placeholder leaked: %q", got)
	}
	if !strings.Contains(got, "```svg\n<svg id=\"a\"/>\n```") {
		t.Fatalf("missing svg block: %q", got)
	}
	if !strings.Contains(got, "```html\n<!DOCTYPE html><html></html>\n```") {
		t.Fatalf("missing html block: %q", got)
	}
}

func TestImmersiveStreamingDelayedArtifactArrivalNoDivergence(t *testing.T) {
	// Simulates exact live Frame #44 -> #45 -> #47 -> #62 pattern:
	// Frame 1: chip URL arrives in text, inner[4][0][30] is nil.
	// Frame 2: inner[4][0][30] arrives with complete pre-fenced HTML/SVG.
	// Frame 3-4: summary text streams after the chip.
	// Frame 5: final frame omits inner[4][0][30] (tests cross-frame retention).
	doc := "```html\n<!DOCTYPE html>\n<html><body><svg><circle/></svg></body></html>\n```"
	chips := [][]interface{}{
		makeChipEntry("http://googleusercontent.com/immersive_entry_chip/0", "doc_1", "Otter"),
	}
	arts := []interface{}{
		makeArtifactEntry("doc_1", "Otter", "otter.html", 2, doc, "html", true),
	}

	frames := []string{
		makeImmersiveFrame(t, "\n\nhttp://googleusercontent.com/immersive_e", nil, nil, false),
		makeImmersiveFrame(t, "\n\nhttp://googleusercontent.com/immersive_entry_chip/", nil, nil, false),
		makeImmersiveFrame(t, "\n\nhttp://googleusercontent.com/immersive_entry_chip/0\n\n", chips, nil, false),
		makeImmersiveFrame(t, "\n\nhttp://googleusercontent.com/immersive_entry_chip/0\n\n", chips, arts, false),
		makeImmersiveFrame(t, "\n\nhttp://googleusercontent.com/immersive_entry_chip/0\n\n已为你绘制", chips, arts, false),
		makeImmersiveFrame(t, "\n\nhttp://googleusercontent.com/immersive_entry_chip/0\n\n已为你绘制了一幅动态图。", chips, nil, false),
	}

	tracker := &deltaTracker{}
	imm := newImmersiveState()
	var emitted strings.Builder
	for i, line := range frames {
		imm.IngestLine(line)
		for _, txt := range renderedTextsInLineWithState(line, false, imm) {
			if d := tracker.Push(txt); d != "" {
				emitted.WriteString(d)
			}
		}
		// Frames 0..2 must not emit the raw placeholder URL.
		if i <= 2 && emitted.Len() != 0 {
			t.Fatalf("frame %d leaked premature output: %q", i, emitted.String())
		}
	}

	raw := strings.Join(frames, "\n")
	finalText := extractResponseText(raw)
	tail := remainingOf(finalText, emitted.String())
	streamedFull := emitted.String() + tail

	if tracker.diverged {
		t.Fatalf("deltaTracker diverged during streaming")
	}
	if streamedFull != finalText {
		t.Fatalf("streamed != final:\nstreamed=%q\nfinal=%q", streamedFull, finalText)
	}
	if strings.Contains(finalText, "immersive_entry_chip") {
		t.Fatalf("placeholder leaked in final: %q", finalText)
	}
	want := doc + "\n\n已为你绘制了一幅动态图。"
	if finalText != want {
		t.Fatalf("got:\n%s\nwant:\n%s", finalText, want)
	}
}

func TestImmersiveStreamingIncrementalArtifactDeltas(t *testing.T) {
	// Simulates an artifact whose content streams incrementally across frames (Done=false -> Done=true).
	chips := [][]interface{}{
		makeChipEntry("http://googleusercontent.com/immersive_entry_chip/0", "doc_svg", "Anim"),
	}
	part1 := "<svg viewBox=\"0 0 100 100\">\n  <circle"
	part2 := part1 + " cx=\"50\" cy=\"50\" r=\"20\"/>\n</svg>"

	frames := []string{
		makeImmersiveFrame(t, "生成中：\n\nhttp://googleusercontent.com/immersive_entry_chip/0\n\n", chips,
			[]interface{}{makeArtifactEntry("doc_svg", "Anim", "anim.svg", 2, part1, "svg", false)}, false),
		makeImmersiveFrame(t, "生成中：\n\nhttp://googleusercontent.com/immersive_entry_chip/0\n\n", chips,
			[]interface{}{makeArtifactEntry("doc_svg", "Anim", "anim.svg", 2, part2, "svg", false)}, false),
		makeImmersiveFrame(t, "生成中：\n\nhttp://googleusercontent.com/immersive_entry_chip/0\n\n", chips,
			[]interface{}{makeArtifactEntry("doc_svg", "Anim", "anim.svg", 2, part2, "svg", true)}, false),
		makeImmersiveFrame(t, "生成中：\n\nhttp://googleusercontent.com/immersive_entry_chip/0\n\n动画已完成。", chips,
			[]interface{}{makeArtifactEntry("doc_svg", "Anim", "anim.svg", 2, part2, "svg", true)}, false),
	}

	tracker := &deltaTracker{}
	imm := newImmersiveState()
	var deltas []string
	for _, line := range frames {
		imm.IngestLine(line)
		for _, txt := range renderedTextsInLineWithState(line, false, imm) {
			if d := tracker.Push(txt); d != "" {
				deltas = append(deltas, d)
			}
		}
	}

	if len(deltas) < 4 {
		t.Fatalf("expected incremental streaming deltas (>=4), got %d: %q", len(deltas), deltas)
	}
	if tracker.diverged {
		t.Fatalf("deltaTracker diverged during incremental artifact streaming")
	}
	finalText := extractResponseText(strings.Join(frames, "\n"))
	combined := strings.Join(deltas, "") + remainingOf(finalText, strings.Join(deltas, ""))
	if combined != finalText {
		t.Fatalf("combined != final:\ncombined=%q\nfinal=%q", combined, finalText)
	}
	want := "生成中：\n\n```svg\n" + part2 + "\n```\n\n动画已完成。"
	if finalText != want {
		t.Fatalf("got:\n%q\nwant:\n%q", finalText, want)
	}
}

func TestImmersiveUnresolvedPlaceholderStrippedAtFinal(t *testing.T) {
	line := makeImmersiveFrame(t, "\n\nhttp://googleusercontent.com/immersive_entry_chip/0\n\n仅剩摘要。", nil, nil, false)
	got := extractResponseText(line)
	if strings.Contains(got, "immersive_entry_chip") {
		t.Fatalf("unresolved placeholder leaked: %q", got)
	}
	if got != "仅剩摘要。" {
		t.Fatalf("got %q, want %q", got, "仅剩摘要。")
	}
}

func TestImmersiveUnreferencedArtifactAppended(t *testing.T) {
	rawSVG := `<svg><rect width="10" height="10"/></svg>`
	arts := []interface{}{
		makeArtifactEntry("doc_orphan", "Orphan", "orphan.svg", 2, rawSVG, "svg", true),
	}
	line := makeImmersiveFrame(t, "已为你生成图形。", nil, arts, false)
	got := extractResponseText(line)
	want := "已为你生成图形。\n\n```svg\n" + rawSVG + "\n```"
	if got != want {
		t.Fatalf("got:\n%q\nwant:\n%q", got, want)
	}
}

func TestImmersiveArtifactOnlyHasContentFrame(t *testing.T) {
	arts := []interface{}{
		makeArtifactEntry("doc_only", "Only", "only.svg", 2, "<svg/>", "svg", true),
	}
	line := makeImmersiveFrame(t, "", nil, arts, false)
	if !hasContentFrame(line) {
		t.Fatalf("expected hasContentFrame=true for artifact-only frame")
	}
	got := extractResponseText(line)
	if got != "```svg\n<svg/>\n```" {
		t.Fatalf("got %q", got)
	}
}

func TestImmersiveChipInsideCodeFenceUntouched(t *testing.T) {
	txt := "Example URL:\n```text\nhttp://googleusercontent.com/immersive_entry_chip/0\n```"
	line := makeImmersiveFrame(t, txt, nil, nil, false)
	got := extractResponseText(line)
	if got != txt {
		t.Fatalf("code-fenced chip URL was modified:\ngot:  %q\nwant: %q", got, txt)
	}
}

func TestImmersiveNonCanvasRegression(t *testing.T) {
	plain := "Hello world! Here is normal code:\n\n```go\nfmt.Println(\"ok\")\n```"
	line := makeImmersiveFrame(t, plain, nil, nil, false)
	got := extractResponseText(line)
	if got != plain {
		t.Fatalf("non-canvas text altered:\ngot:  %q\nwant: %q", got, plain)
	}
}

func TestExtractCanvasDocSupportsSVGAndHTML(t *testing.T) {
	svg := `<svg viewBox="0 0 10 10"><circle r="3"/></svg>`
	arts := []interface{}{
		makeArtifactEntry("doc_svg", "S", "s.svg", 2, svg, "svg", true),
	}
	line := makeImmersiveFrame(t, "http://googleusercontent.com/immersive_entry_chip/0", nil, arts, false)
	doc := extractCanvasDoc(line)
	want := "```svg\n" + svg + "\n```"
	if doc != want {
		t.Fatalf("extractCanvasDoc got %q, want %q", doc, want)
	}
}
