package app

import (
	"fmt"
	"path"
	"regexp"
	"strconv"
	"strings"
)

// immersiveChipPrefix is the placeholder URL Gemini Web embeds in candidate text
// (inner[4][0][1][0]) whenever Canvas / Immersive Artifact UI triggers
// (e.g. under FEATURE_MODE_REMY / inner[49]=40 or explicit toolCanvas).
//
// Upstream payload layout verified from live StreamGenerate frames:
//   - Chip-to-docID map:
//       inner[4][0][12][0]["57"] (or positional [57]) and inner[26][0][0][0][24]:
//       [ [ ["http://googleusercontent.com/immersive_entry_chip/0"], "<docID>", null, "<title>", ... ], ... ]
//   - Artifact payload list:
//       inner[4][0][30]:
//       [ [ "<docID>", null, "<title>", ..., [9]="<filename>", [10]=<kind>, ..., [14]=["<content>", "<lang>", null, false, <done>], ..., [16]=<done> ], ... ]
//
// During streaming, the chip placeholder can appear in inner[4][0][1][0] one frame
// before inner[4][0][30] is populated (or while the artifact is still streaming).
// Holding back unresolved placeholders while final=false keeps emitted output a
// strict prefix of the final text and prevents placeholder URLs from leaking.
const immersiveChipPrefix = "http://googleusercontent.com/immersive_entry_chip/"

var immersiveChipRe = regexp.MustCompile(regexp.QuoteMeta(immersiveChipPrefix) + `(\d+)`)

// immersiveArtifact represents a single Canvas / Immersive document extracted from
// inner[4][0][30].
type immersiveArtifact struct {
	DocID    string
	Title    string
	Filename string
	Kind     int
	Content  string
	Lang     string
	Done     bool
}

// immersiveState accumulates chip-to-document mappings and the longest/most-complete
// artifact payloads across all frames of a single Gemini response.
type immersiveState struct {
	chipToDocID map[string]string
	byDocID     map[string]immersiveArtifact
	order       []string
}

func newImmersiveState() *immersiveState {
	return &immersiveState{
		chipToDocID: map[string]string{},
		byDocID:     map[string]immersiveArtifact{},
	}
}

func (s *immersiveState) Reset() {
	if s == nil {
		return
	}
	clear(s.chipToDocID)
	clear(s.byDocID)
	s.order = s.order[:0]
}

func (s *immersiveState) HasArtifacts() bool {
	if s == nil {
		return false
	}
	for _, id := range s.order {
		if s.byDocID[id].Content != "" {
			return true
		}
	}
	return false
}

// IngestLine extracts chip mappings and immersive artifacts from a single wrb.fr line.
func (s *immersiveState) IngestLine(line string) {
	if s == nil || !strings.Contains(line, `"wrb.fr"`) {
		return
	}
	// Fast path: skip lines that cannot possibly contain immersive data.
	if !strings.Contains(line, "immersive_entry_chip") && !strings.Contains(line, "```") &&
		!strings.Contains(line, "<svg") && !strings.Contains(line, "DOCTYPE") &&
		len(line) < 250 {
		return
	}
	inner := innerOfLine(line)
	if inner == nil {
		return
	}
	s.ingestInner(inner)
}

func (s *immersiveState) ingestInner(inner []interface{}) {
	cand := jsonIndex(jsonIndex(inner, 4), 0)

	// 1. Chip-to-docID mapping from inner[4][0][12] (keyed "57" or positional [57]).
	if c12 := jsonIndex(cand, 12); c12 != nil {
		switch v := c12.(type) {
		case []interface{}:
			if m, ok := jsonIndex(v, 0).(map[string]interface{}); ok {
				s.ingestChipList(m["57"])
			}
			if len(v) > 57 {
				s.ingestChipList(v[57])
			}
		case map[string]interface{}:
			s.ingestChipList(v["57"])
		}
	}

	// 2. Fallback chip-to-docID mapping from inner[26][0][0][0][24].
	if c26 := jsonIndex(jsonIndex(jsonIndex(jsonIndex(inner, 26), 0), 0), 0); c26 != nil {
		switch v := c26.(type) {
		case []interface{}:
			if len(v) > 24 {
				s.ingestChipList(v[24])
			}
		case map[string]interface{}:
			s.ingestChipList(v["24"])
		}
	}

	// 3. Artifact payloads in inner[4][0][30].
	items, ok := jsonIndex(cand, 30).([]interface{})
	if !ok {
		return
	}
	for i, it := range items {
		art, ok := parseImmersiveArtifact(it)
		if !ok {
			continue
		}
		key := art.DocID
		if key == "" {
			key = fmt.Sprintf("#%d", i)
		}
		prev, exists := s.byDocID[key]
		if !exists {
			s.order = append(s.order, key)
			s.byDocID[key] = art
			continue
		}
		merged := prev
		if len(art.Content) > len(prev.Content) {
			merged.Content = art.Content
		}
		if art.Lang != "" {
			merged.Lang = art.Lang
		}
		if art.Title != "" {
			merged.Title = art.Title
		}
		if art.Filename != "" {
			merged.Filename = art.Filename
		}
		if art.Kind != 0 {
			merged.Kind = art.Kind
		}
		if art.Done {
			merged.Done = true
		}
		s.byDocID[key] = merged
	}
}

func (s *immersiveState) ingestChipList(v interface{}) {
	entries, ok := v.([]interface{})
	if !ok {
		return
	}
	for _, e := range entries {
		row, ok := e.([]interface{})
		if !ok || len(row) < 2 {
			continue
		}
		var chipURL string
		switch u := row[0].(type) {
		case []interface{}:
			chipURL, _ = jsonIndex(u, 0).(string)
		case string:
			chipURL = u
		}
		docID, _ := row[1].(string)
		if strings.HasPrefix(chipURL, immersiveChipPrefix) && docID != "" {
			s.chipToDocID[chipURL] = docID
		}
	}
}

func parseImmersiveArtifact(v interface{}) (immersiveArtifact, bool) {
	arr, ok := v.([]interface{})
	if !ok || len(arr) <= 14 {
		return immersiveArtifact{}, false
	}
	var art immersiveArtifact
	art.DocID, _ = jsonIndex(arr, 0).(string)
	art.Title, _ = jsonIndex(arr, 2).(string)
	art.Filename, _ = jsonIndex(arr, 9).(string)
	if k, ok := jsonIndex(arr, 10).(float64); ok {
		art.Kind = int(k)
	}
	switch p := jsonIndex(arr, 14).(type) {
	case []interface{}:
		art.Content, _ = jsonIndex(p, 0).(string)
		art.Lang, _ = jsonIndex(p, 1).(string)
		if d, ok := jsonIndex(p, 4).(bool); ok && d {
			art.Done = true
		}
	case map[string]interface{}:
		art.Content, _ = p["0"].(string)
		art.Lang, _ = p["1"].(string)
		if d, ok := p["4"].(bool); ok && d {
			art.Done = true
		}
	case string:
		art.Content = p
	}
	if d, ok := jsonIndex(arr, 16).(bool); ok && d && art.Content != "" {
		art.Done = true
	}
	if !art.Done && contentLooksClosedFence(art.Content) {
		art.Done = true
	}
	if art.DocID == "" && art.Content == "" {
		return immersiveArtifact{}, false
	}
	return art, true
}

func (s *immersiveState) resolve(chipURL string, idx int) (immersiveArtifact, bool) {
	if s == nil {
		return immersiveArtifact{}, false
	}
	if docID := s.chipToDocID[chipURL]; docID != "" {
		if art, ok := s.byDocID[docID]; ok && art.Content != "" {
			return art, true
		}
	}
	if idx >= 0 && idx < len(s.order) {
		if art, ok := s.byDocID[s.order[idx]]; ok && art.Content != "" {
			return art, true
		}
	}
	return immersiveArtifact{}, false
}

// lineHasImmersiveArtifact reports whether a single wrb.fr line contains at least
// one non-empty Canvas / Immersive artifact payload in inner[4][0][30].
func lineHasImmersiveArtifact(line string) bool {
	if !strings.Contains(line, `"wrb.fr"`) || len(line) < 200 {
		return false
	}
	s := newImmersiveState()
	s.IngestLine(line)
	return s.HasArtifacts()
}

// contentLooksClosedFence reports whether s starts with a markdown code fence
// (```...) and ends with a matching closing fence line.
func contentLooksClosedFence(s string) bool {
	trimmed := strings.TrimSpace(s)
	if !strings.HasPrefix(trimmed, "```") {
		return false
	}
	nl := strings.IndexByte(trimmed, '\n')
	if nl < 0 {
		return false
	}
	rest := strings.TrimRight(trimmed[nl+1:], " \t\r\n")
	lastNL := strings.LastIndexByte(rest, '\n')
	lastLine := rest
	if lastNL >= 0 {
		lastLine = strings.TrimSpace(rest[lastNL+1:])
	} else {
		lastLine = strings.TrimSpace(rest)
	}
	return len(lastLine) >= 3 && strings.Trim(lastLine, "`") == ""
}

// inferImmersiveLang determines the best Markdown code fence language tag from
// explicit artifact metadata, filename extension, or content sniffing.
func inferImmersiveLang(art immersiveArtifact) string {
	lang := strings.ToLower(strings.TrimSpace(art.Lang))
	if lang != "" {
		switch lang {
		case "svg+xml", "image/svg+xml":
			return "svg"
		case "text/html":
			return "html"
		case "javascript", "js":
			return "javascript"
		case "typescript", "ts":
			return "typescript"
		case "python", "py":
			return "python"
		default:
			return lang
		}
	}
	if ext := strings.ToLower(path.Ext(strings.TrimSpace(art.Filename))); ext != "" {
		switch ext {
		case ".svg":
			return "svg"
		case ".html", ".htm":
			return "html"
		case ".jsx":
			return "jsx"
		case ".tsx":
			return "tsx"
		case ".js", ".mjs", ".cjs":
			return "javascript"
		case ".ts":
			return "typescript"
		case ".py":
			return "python"
		case ".css":
			return "css"
		case ".json":
			return "json"
		case ".xml":
			return "xml"
		case ".sh", ".bash":
			return "bash"
		case ".go":
			return "go"
		case ".rs":
			return "rust"
		case ".sql":
			return "sql"
		case ".md", ".markdown":
			return "markdown"
		}
	}
	head := strings.TrimSpace(art.Content)
	lower := strings.ToLower(head)
	if strings.HasPrefix(lower, "<svg") || (strings.HasPrefix(lower, "<?xml") && strings.Contains(lower, "<svg")) {
		return "svg"
	}
	if strings.HasPrefix(lower, "<!doctype html") || strings.HasPrefix(lower, "<html") {
		return "html"
	}
	return ""
}

// formatImmersiveArtifact formats an extracted Canvas artifact into Markdown.
// When streamingOpen is true, no closing fence is appended so subsequent chunks
// extend the emitted output as a strict prefix.
func formatImmersiveArtifact(art immersiveArtifact, streamingOpen bool) string {
	raw := strings.TrimLeft(art.Content, "\r\n")
	if raw == "" {
		return ""
	}
	// Case 1: upstream already fenced the artifact (e.g. "```html\n<!DOCTYPE html>...\n```").
	if strings.HasPrefix(raw, "```") {
		if nl := strings.IndexByte(raw, '\n'); nl > 0 {
			openLine := strings.TrimSpace(raw[:nl])
			if openLine == "```" {
				if lang := inferImmersiveLang(art); lang != "" && lang != "markdown" && lang != "md" {
					raw = "```" + lang + raw[nl:]
				}
			}
		}
		if streamingOpen {
			return raw
		}
		closed := strings.TrimRight(raw, "\r\n")
		if !contentLooksClosedFence(closed) {
			closed += "\n```"
		}
		return closed
	}

	// Case 2: raw unfenced content.
	lang := inferImmersiveLang(art)
	if lang == "markdown" || lang == "md" {
		if streamingOpen {
			return raw
		}
		return strings.TrimRight(raw, "\r\n")
	}
	fence := "```"
	if !streamingOpen && strings.Contains(raw, "```") {
		fence = "````"
		for strings.Contains(raw, fence) {
			fence += "`"
		}
	}
	if streamingOpen {
		return fence + lang + "\n" + raw
	}
	body := raw
	if !strings.HasSuffix(body, "\n") {
		body += "\n"
	}
	return fence + lang + "\n" + body + fence
}

// replaceImmersiveChips replaces http://googleusercontent.com/immersive_entry_chip/<idx>
// placeholders in text with their corresponding formatted artifacts from state.
//
// When final=false:
//   - Trailing partial chip URL prefixes are truncated so half-URLs never stream out.
//   - Any placeholder whose artifact is not yet present in state truncates the text
//     right before the placeholder so later frames stay strict prefix extensions.
//   - An in-progress artifact at the end of text streams progressively with an open fence.
//
// When final=true:
//   - Resolved placeholders are replaced with closed fenced Markdown blocks.
//   - Unresolved placeholders are stripped so raw broken URLs never leak to clients.
func replaceImmersiveChips(text string, state *immersiveState, final bool) string {
	if !strings.Contains(text, googleUserContentPrefix) {
		if !final {
			text = trimPartialImmersivePrefix(text)
		}
		return text
	}

	if !final {
		// Hold back incomplete trailing "http://googleusercontent.com/immersive_entry_chip/"
		// (without digits yet) or partial prefix at the very end of the chunk.
		if strings.HasSuffix(text, immersiveChipPrefix) {
			text = text[:len(text)-len(immersiveChipPrefix)]
		} else {
			text = trimPartialImmersivePrefix(text)
		}
	}

	locs := immersiveChipRe.FindAllStringSubmatchIndex(text, -1)
	if len(locs) == 0 {
		return text
	}

	var b strings.Builder
	pos := 0
	for _, loc := range locs {
		start, end := loc[0], loc[1]
		if start < pos {
			continue
		}
		// Never replace chip URLs quoted inside an existing fenced code block.
		if insideCodeFence(text[:start]) {
			continue
		}
		chipURL := text[start:end]
		idx, _ := strconv.Atoi(text[loc[2]:loc[3]])
		art, ok := state.resolve(chipURL, idx)

		if !ok {
			if !final {
				// Artifact not populated yet (e.g. Frame #44 arrives ~100ms before Frame #45).
				// Stop right before the placeholder so nothing leaks and prefix diff holds.
				b.WriteString(text[pos:start])
				return b.String()
			}
			// Final frame with genuinely missing artifact: strip placeholder cleanly.
			b.WriteString(text[pos:start])
			pos = skipTrailingChipNewline(text, end)
			continue
		}

		// If text is already appearing after the chip, upstream has finished generating
		// the artifact even if the done flag wasn't set.
		hasTrailing := strings.TrimSpace(text[end:]) != ""
		b.WriteString(text[pos:start])
		if !final && !art.Done && !hasTrailing {
			b.WriteString(formatImmersiveArtifact(art, true))
			return b.String()
		}
		b.WriteString(formatImmersiveArtifact(art, false))
		pos = end
	}
	b.WriteString(text[pos:])
	return b.String()
}

func trimPartialImmersivePrefix(text string) string {
	tail := text[strings.LastIndexAny(text, " \t\n")+1:]
	if tail != "" && strings.HasPrefix(immersiveChipPrefix, tail) {
		return text[:len(text)-len(tail)]
	}
	return text
}

func skipTrailingChipNewline(text string, end int) int {
	for end < len(text) && (text[end] == ' ' || text[end] == '\t') {
		end++
	}
	if end < len(text) && text[end] == '\n' {
		end++
	}
	return end
}

func insideCodeFence(prefix string) bool {
	inFence := false
	for _, l := range strings.Split(prefix, "\n") {
		if strings.HasPrefix(strings.TrimSpace(l), "```") {
			inFence = !inFence
		}
	}
	return inFence
}

// appendUnreferencedImmersive appends any Canvas artifacts accumulated in state
// that were not already embedded into text (e.g., if upstream omitted the
// immersive_entry_chip placeholder in inner[4][0][1][0]).
func appendUnreferencedImmersive(text string, state *immersiveState) string {
	if state == nil || !state.HasArtifacts() {
		return text
	}
	var extra []string
	for _, id := range state.order {
		art := state.byDocID[id]
		if art.Content == "" {
			continue
		}
		formatted := formatImmersiveArtifact(art, false)
		if formatted == "" {
			continue
		}
		// Check whether this artifact is already present in text.
		probe := strings.TrimSpace(art.Content)
		if strings.Contains(text, formatted) || (len(probe) > 0 && strings.Contains(text, probe)) {
			continue
		}
		extra = append(extra, formatted)
	}
	if len(extra) == 0 {
		return text
	}
	if strings.TrimSpace(text) == "" {
		return strings.Join(extra, "\n\n")
	}
	return strings.TrimRight(text, "\r\n") + "\n\n" + strings.Join(extra, "\n\n")
}

// extractBestImmersiveDoc returns the longest formatted artifact from inner[4][0][30]
// across all frames in raw, or "" if none were present.
func extractBestImmersiveDoc(raw string) string {
	imm := newImmersiveState()
	for _, line := range strings.Split(raw, "\n") {
		imm.IngestLine(line)
	}
	var best immersiveArtifact
	for _, id := range imm.order {
		art := imm.byDocID[id]
		if len(art.Content) > len(best.Content) {
			best = art
		}
	}
	if best.Content == "" {
		return ""
	}
	return formatImmersiveArtifact(best, false)
}
