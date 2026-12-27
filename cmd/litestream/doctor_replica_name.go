package main

import (
	"bytes"
	"fmt"
	"strings"

	"go.yaml.in/yaml/v3"
	yamlv2 "gopkg.in/yaml.v2"
)

type replicaNameFix struct {
	findingIndex int
	dbIndex      int
}

func unmarshalRawYAMLDocV2(raw []byte, expandEnv bool) (any, error) {
	parseBytes := raw
	if expandEnv {
		parseBytes = []byte(expandConfigEnv(string(raw)))
	}
	var doc any
	if err := yamlv2.Unmarshal(parseBytes, &doc); err != nil {
		return nil, err
	}
	return doc, nil
}

// hasDeprecatedReplicaName reports whether the decoded YAML replica mapping
// explicitly sets the deprecated `name` key (including empty or null values,
// aliases, and merged keys).
func hasDeprecatedReplicaName(doc any, dbIndex, legacyIndex int) bool {
	repMap, err := findDecodedReplicaMap(doc, dbIndex, legacyIndex)
	if err != nil {
		return false
	}
	_, exists := repMap["name"]
	return exists
}

// diagnoseDeprecatedReplicaName produces a warning finding and a rewrite plan
// for a replica using the deprecated `name:` field. It intentionally never
// echoes the field's value so expanded env vars or aliased secrets cannot leak.
func diagnoseDeprecatedReplicaName(dbPath, replicaType, configPath string, isStdin bool, findingIndex, dbIndex int) (DoctorFinding, replicaNameFix) {
	suggestion := fmt.Sprintf("run 'litestream doctor -config %s -fix' or remove 'name:' from the replica", configPath)
	if isStdin {
		suggestion = "remove 'name:' from the replica"
	}
	finding := DoctorFinding{
		DBPath:      dbPath,
		ReplicaType: replicaType,
		Status:      "warn",
		Message:     "deprecated replica 'name' field is ignored",
		Suggestion:  suggestion,
	}
	return finding, replicaNameFix{
		findingIndex: findingIndex,
		dbIndex:      dbIndex,
	}
}

// planReplicaNameDeleteEdits plans byte-span edits to delete the deprecated
// `name:` key-value entry from a singular replica mapping while preserving
// comments, key order, formatting, and unrelated bytes.
func planReplicaNameDeleteEdits(raw []byte, lineStarts []int, dbsNode *yaml.Node, fix replicaNameFix) ([]byteSpanEdit, error) {
	repNode, err := findEditableSingularReplicaNode(dbsNode, fix.dbIndex)
	if err != nil {
		return nil, err
	}

	pairIdx, keyNode, valNode, err := findUniqueMappingEntry(repNode, "name")
	if err != nil {
		return nil, fmt.Errorf("db entry %d: %w", fix.dbIndex, err)
	}
	if pairIdx < 0 {
		return nil, fmt.Errorf("deprecated 'name' key not found in db entry %d", fix.dbIndex)
	}
	if len(repNode.Content) <= 2 {
		return nil, fmt.Errorf("db entry %d: refusing to remove 'name' when it is the only key in replica mapping", fix.dbIndex)
	}

	if keyNode.Kind != yaml.ScalarNode || keyNode.Anchor != "" || keyNode.Style&(yaml.LiteralStyle|yaml.FoldedStyle) != 0 {
		return nil, fmt.Errorf("db entry %d: refusing to remove non-scalar or anchored 'name' key", fix.dbIndex)
	}
	if err := rejectYAMLAnchorsAliasesAndMerges(valNode, fmt.Sprintf("db entry %d replica 'name' value", fix.dbIndex)); err != nil {
		return nil, err
	}
	if valNode.Kind != yaml.ScalarNode {
		return nil, fmt.Errorf("db entry %d: refusing to remove non-scalar 'name' value", fix.dbIndex)
	}

	if repNode.Style&yaml.FlowStyle != 0 {
		edits, err := planFlowReplicaNameDeleteEdits(raw, lineStarts, repNode, pairIdx)
		if err != nil {
			return nil, fmt.Errorf("db entry %d: %w", fix.dbIndex, err)
		}
		return edits, nil
	}

	var nextKey *yaml.Node
	if pairIdx+2 < len(repNode.Content) {
		nextKey = repNode.Content[pairIdx+2]
	}
	edits, err := planBlockReplicaNameDeleteEdits(raw, lineStarts, keyNode, valNode, nextKey)
	if err != nil {
		return nil, fmt.Errorf("db entry %d: %w", fix.dbIndex, err)
	}
	return edits, nil
}

func isEmptyPlainOrTaggedScalar(valNode *yaml.Node) bool {
	return valNode.Value == "" && valNode.Style&^yaml.TaggedStyle == 0
}

func planBlockReplicaNameDeleteEdits(raw []byte, lineStarts []int, keyNode, valNode, nextKey *yaml.Node) ([]byteSpanEdit, error) {
	keyStart, err := lineColOffset(raw, lineStarts, keyNode.Line, keyNode.Column)
	if err != nil {
		return nil, err
	}
	lineStart, keyLineEnd := lineBounds(raw, lineStarts, keyNode.Line)
	for i := lineStart; i < keyStart; i++ {
		if raw[i] != ' ' && raw[i] != '\t' {
			return nil, fmt.Errorf("refusing to remove 'name' key sharing line with prefix token %q", raw[i])
		}
	}
	keyEnd, err := findKeyTokenEnd(raw, keyStart, keyNode, keyLineEnd)
	if err != nil {
		return nil, err
	}

	// Empty plain or explicitly tagged empty scalar: "name:", "name: # comment",
	// "name: !!null", "name: !!str", or "name: !!str # comment".
	if isEmptyPlainOrTaggedScalar(valNode) {
		endLine := keyNode.Line
		scanFrom := keyEnd
		if valNode.Style&yaml.TaggedStyle != 0 {
			valStart, err := lineColOffset(raw, lineStarts, valNode.Line, valNode.Column)
			if err != nil {
				return nil, err
			}
			if hasCommentInRange(raw, keyEnd, valStart) {
				return nil, fmt.Errorf("refusing to remove multiline 'name' entry with embedded comments")
			}
			tagEnd := findTagTokenEnd(raw, valStart, len(raw))
			if tagEnd <= valStart {
				return nil, fmt.Errorf("cannot locate tag bounds for empty 'name' scalar")
			}
			endLine = offsetToLine(lineStarts, tagEnd-1)
			scanFrom = tagEnd
		} else if colonOff := findBoundedColon(raw, keyEnd, keyLineEnd); colonOff >= 0 {
			scanFrom = colonOff + 1
		}
		_, endLineEnd := lineBounds(raw, lineStarts, endLine)
		if commentOff := findInlineComment(raw, scanFrom, endLineEnd); commentOff >= 0 {
			return []byteSpanEdit{{start: keyStart, end: commentOff, replacement: ""}}, nil
		}
		return []byteSpanEdit{{start: lineStart, end: endLineEnd, replacement: ""}}, nil
	}

	valStart, err := lineColOffset(raw, lineStarts, valNode.Line, valNode.Column)
	if err != nil {
		return nil, err
	}
	scalarStart := skipYAMLTag(raw, valStart)
	if hasCommentInRange(raw, keyEnd, scalarStart) || (scalarStart < len(raw) && raw[scalarStart] == '#') {
		return nil, fmt.Errorf("refusing to remove multiline 'name' entry with embedded comments")
	}

	switch {
	case valNode.Style&yaml.SingleQuotedStyle != 0:
		return planBlockQuotedDeleteEdits(raw, lineStarts, lineStart, keyStart, scalarStart, '\'')

	case valNode.Style&yaml.DoubleQuotedStyle != 0:
		return planBlockQuotedDeleteEdits(raw, lineStarts, lineStart, keyStart, scalarStart, '"')

	case valNode.Style&(yaml.LiteralStyle|yaml.FoldedStyle) != 0:
		return planBlockScalarDeleteEdits(raw, lineStarts, lineStart, keyStart, scalarStart, keyNode, valNode, nextKey)

	default:
		keyIndent := keyNode.Column - 1
		lastContentLine := max(keyNode.Line, offsetToLine(lineStarts, scalarStart))
		maxLine := len(lineStarts)
		if nextKey != nil && nextKey.Line-1 < maxLine {
			maxLine = nextKey.Line - 1
		}
		for line := lastContentLine + 1; line <= maxLine; line++ {
			lStart, lEnd := lineBounds(raw, lineStarts, line)
			indent, firstByte, blank := scanLineIndent(raw[lStart:lEnd])
			if blank {
				continue
			}
			if firstByte == '#' || indent <= keyIndent {
				break
			}
			lastContentLine = line
		}

		// Preserve inline comment on the final line of the plain scalar.
		endLineStart, endLineEnd := lineBounds(raw, lineStarts, lastContentLine)
		commentScanFrom := endLineStart
		if lastContentLine == offsetToLine(lineStarts, scalarStart) {
			commentScanFrom = scalarStart
		}
		if commentOff := findInlineComment(raw, commentScanFrom, endLineEnd); commentOff >= 0 {
			return []byteSpanEdit{{start: keyStart, end: commentOff, replacement: ""}}, nil
		}
		return []byteSpanEdit{{start: lineStart, end: endLineEnd, replacement: ""}}, nil
	}
}

func planBlockQuotedDeleteEdits(raw []byte, lineStarts []int, lineStart, keyStart, quoteStart int, quote byte) ([]byteSpanEdit, error) {
	valEnd, err := findQuotedScalarEnd(raw, quoteStart, quote)
	if err != nil {
		return nil, err
	}
	endLine := offsetToLine(lineStarts, valEnd-1)
	_, endLineEnd := lineBounds(raw, lineStarts, endLine)
	if commentOff := findInlineCommentAfterToken(raw, valEnd, endLineEnd); commentOff >= 0 {
		return []byteSpanEdit{{start: keyStart, end: commentOff, replacement: ""}}, nil
	}
	return []byteSpanEdit{{start: lineStart, end: endLineEnd, replacement: ""}}, nil
}

func planBlockScalarDeleteEdits(raw []byte, lineStarts []int, lineStart, keyStart, headerStart int, keyNode, valNode, nextKey *yaml.Node) ([]byteSpanEdit, error) {
	if headerStart >= len(raw) || (raw[headerStart] != '|' && raw[headerStart] != '>') {
		return nil, fmt.Errorf("cannot locate block scalar header for 'name' key")
	}

	headerLine := offsetToLine(lineStarts, headerStart)
	_, headerLineEnd := lineBounds(raw, lineStarts, headerLine)

	// Parse block scalar header on headerLine: '|' or '>', optional chomping
	// ('-'/'+') and explicit indentation indicator ('1'-'9').
	headerPos := headerStart + 1
	explicitIndent := 0
	for headerPos < headerLineEnd {
		b := raw[headerPos]
		if b == '-' || b == '+' {
			headerPos++
			continue
		}
		if b >= '1' && b <= '9' {
			explicitIndent = int(b - '0')
			headerPos++
			continue
		}
		break
	}
	headerCommentOff := findInlineComment(raw, headerPos, headerLineEnd)

	keyIndent := keyNode.Column - 1
	scalarIndent := 0
	if explicitIndent > 0 {
		scalarIndent = keyIndent + explicitIndent
	}

	lastContentLine := headerLine
	maxLine := len(lineStarts)
	if nextKey != nil && nextKey.Line-1 < maxLine {
		maxLine = nextKey.Line - 1
	}
	if strings.Trim(valNode.Value, "\n") == "" {
		// Empty or newline-only block scalar (e.g. `|+` / `>+` followed only by
		// blank lines): never consume any non-blank line (such as a standalone
		// comment), and consume at most the kept blank lines belonging to it.
		remainingBlankLines := strings.Count(valNode.Value, "\n")
		for line := headerLine + 1; line <= maxLine && remainingBlankLines > 0; line++ {
			lStart, lEnd := lineBounds(raw, lineStarts, line)
			_, _, blank := scanLineIndent(raw[lStart:lEnd])
			if !blank {
				break
			}
			lastContentLine = line
			remainingBlankLines--
		}
	} else {
		maxLeadingBlankIndent := 0
		for line := headerLine + 1; line <= maxLine; line++ {
			lStart, lEnd := lineBounds(raw, lineStarts, line)
			indent, _, blank := scanLineIndent(raw[lStart:lEnd])
			if blank {
				if scalarIndent == 0 && indent > maxLeadingBlankIndent {
					maxLeadingBlankIndent = indent
				}
				continue
			}
			if scalarIndent == 0 {
				if indent <= keyIndent || indent < maxLeadingBlankIndent {
					break
				}
				scalarIndent = indent
			} else if indent < scalarIndent {
				break
			}
			lastContentLine = line
		}
	}

	_, endLineEnd := lineBounds(raw, lineStarts, lastContentLine)
	if headerCommentOff >= 0 {
		edits := []byteSpanEdit{{start: keyStart, end: headerCommentOff, replacement: ""}}
		if lastContentLine > headerLine {
			edits = append(edits, byteSpanEdit{start: headerLineEnd, end: endLineEnd, replacement: ""})
		}
		return edits, nil
	}
	return []byteSpanEdit{{start: lineStart, end: endLineEnd, replacement: ""}}, nil
}

func planFlowReplicaNameDeleteEdits(raw []byte, lineStarts []int, mapping *yaml.Node, pairIdx int) ([]byteSpanEdit, error) {
	keyNode := mapping.Content[pairIdx]
	valNode := mapping.Content[pairIdx+1]
	keyStart, err := lineColOffset(raw, lineStarts, keyNode.Line, keyNode.Column)
	if err != nil {
		return nil, err
	}
	keyEnd, err := findKeyTokenEnd(raw, keyStart, keyNode, len(raw))
	if err != nil {
		return nil, err
	}
	if !isEmptyPlainOrTaggedScalar(valNode) {
		valStart, err := lineColOffset(raw, lineStarts, valNode.Line, valNode.Column)
		if err != nil {
			return nil, err
		}
		scalarStart := skipYAMLTag(raw, valStart)
		if hasCommentInRange(raw, keyEnd, scalarStart) || (scalarStart < len(raw) && raw[scalarStart] == '#') {
			return nil, fmt.Errorf("refusing to remove flow 'name' entry with embedded comments between key and value")
		}
	} else if valNode.Style&yaml.TaggedStyle != 0 {
		valStart, err := lineColOffset(raw, lineStarts, valNode.Line, valNode.Column)
		if err != nil {
			return nil, err
		}
		if hasCommentInRange(raw, keyEnd, valStart) {
			return nil, fmt.Errorf("refusing to remove flow 'name' entry with embedded comments between key and value")
		}
	}
	valEnd, err := findFlowValueEnd(raw, lineStarts, keyStart, keyNode, valNode)
	if err != nil {
		return nil, err
	}

	// Look for a trailing comma after valEnd, tracking whether any comment
	// appears between valEnd and the comma so comments are never deleted.
	commaOff := -1
	hasCommentBeforeComma := false
	for i := valEnd; i < len(raw); {
		b := raw[i]
		switch b {
		case ' ', '\t', '\r', '\n':
			i++
		case '#':
			hasCommentBeforeComma = true
			for i < len(raw) && raw[i] != '\n' {
				i++
			}
		case ',':
			commaOff = i
			i = len(raw)
		default:
			i = len(raw)
		}
	}

	if commaOff >= 0 {
		if hasCommentBeforeComma {
			// Preserve all comments between valEnd and the trailing comma by
			// deleting the key-value span and the comma separately.
			commaEnd := commaOff + 1
			commaRepl := ""
			if commaEnd < len(raw) && raw[commaEnd] == '#' && (commaOff == 0 || !isYAMLWhitespace(raw[commaOff-1])) {
				commaRepl = " "
			} else {
				j := commaEnd
				for j < len(raw) && (raw[j] == ' ' || raw[j] == '\t') {
					j++
				}
				if j < len(raw) && raw[j] != '#' && raw[j] != '\r' && raw[j] != '\n' {
					commaEnd = j
				}
			}
			return []byteSpanEdit{
				{start: keyStart, end: valEnd, replacement: ""},
				{start: commaOff, end: commaEnd, replacement: commaRepl},
			}, nil
		}

		// Entry has a comma after it with no intervening comments.
		delStart := keyStart
		delEnd := commaOff + 1

		// If the key is alone on its line and the comma is followed only by
		// horizontal whitespace to the end of its line, delete the whole line(s)
		// cleanly so multiline flow mappings don't leave blank lines.
		commaLine := offsetToLine(lineStarts, commaOff)
		if isOnlyHorizontalWhitespaceBefore(raw, lineStarts, keyNode.Line, keyStart) &&
			isOnlyHorizontalWhitespaceAfter(raw, lineStarts, commaLine, commaOff+1) &&
			commaLine < len(lineStarts) {
			delStart = lineStarts[keyNode.Line-1]
			delEnd = lineStarts[commaLine]
		} else {
			// Consume horizontal spaces after ',' when not immediately followed by '#'.
			j := delEnd
			for j < len(raw) && (raw[j] == ' ' || raw[j] == '\t') {
				j++
			}
			if j < len(raw) && raw[j] != '#' && raw[j] != '\r' && raw[j] != '\n' {
				delEnd = j
			}
		}
		return []byteSpanEdit{{start: delStart, end: delEnd, replacement: ""}}, nil
	}

	// Last entry without trailing comma: locate the comma separating it from the
	// preceding entry.
	if pairIdx < 2 {
		return nil, fmt.Errorf("cannot locate preceding comma for flow 'name' entry")
	}
	prevKey := mapping.Content[pairIdx-2]
	prevVal := mapping.Content[pairIdx-1]
	prevValEnd, err := findFlowNodeEnd(raw, lineStarts, prevKey, prevVal)
	if err != nil {
		return nil, err
	}
	prevComma := -1
	hasCommentAfterComma := false
	for i := prevValEnd; i < keyStart; {
		b := raw[i]
		switch b {
		case ' ', '\t', '\r', '\n':
			i++
		case '#':
			if prevComma >= 0 {
				hasCommentAfterComma = true
			}
			for i < len(raw) && raw[i] != '\n' {
				i++
			}
		case ',':
			if prevComma >= 0 {
				return nil, fmt.Errorf("unexpected duplicate comma before flow 'name' entry")
			}
			prevComma = i
			i++
		default:
			return nil, fmt.Errorf("unexpected token %q before flow 'name' entry", b)
		}
	}
	if prevComma < 0 {
		return nil, fmt.Errorf("cannot locate comma before flow 'name' entry")
	}

	if !hasCommentAfterComma {
		return []byteSpanEdit{{start: prevComma, end: valEnd, replacement: ""}}, nil
	}

	// Preserve comments between the preceding comma and the `name:` entry by
	// removing the comma and the `name:` entry as two separate edits.
	commaRepl := ""
	if prevComma+1 < len(raw) && raw[prevComma+1] == '#' && (prevComma == 0 || !isYAMLWhitespace(raw[prevComma-1])) {
		commaRepl = " "
	}
	entryStart := keyStart
	entryEnd := valEnd
	valEndLine := offsetToLine(lineStarts, valEnd-1)
	if isOnlyHorizontalWhitespaceBefore(raw, lineStarts, keyNode.Line, keyStart) &&
		isOnlyHorizontalWhitespaceAfter(raw, lineStarts, valEndLine, valEnd) &&
		valEndLine < len(lineStarts) {
		entryStart = lineStarts[keyNode.Line-1]
		entryEnd = lineStarts[valEndLine]
	}
	return []byteSpanEdit{
		{start: prevComma, end: prevComma + 1, replacement: commaRepl},
		{start: entryStart, end: entryEnd, replacement: ""},
	}, nil
}

func findFlowNodeEnd(raw []byte, lineStarts []int, keyNode, valNode *yaml.Node) (int, error) {
	if valNode.Kind == yaml.MappingNode && valNode.Style&yaml.FlowStyle != 0 {
		start, err := lineColOffset(raw, lineStarts, valNode.Line, valNode.Column)
		if err != nil {
			return 0, err
		}
		start = skipYAMLTag(raw, start)
		closeOff, err := findMatchingFlowClose(raw, start, '{', '}')
		if err != nil {
			return 0, err
		}
		return closeOff + 1, nil
	}
	if valNode.Kind == yaml.SequenceNode && valNode.Style&yaml.FlowStyle != 0 {
		start, err := lineColOffset(raw, lineStarts, valNode.Line, valNode.Column)
		if err != nil {
			return 0, err
		}
		start = skipYAMLTag(raw, start)
		closeOff, err := findMatchingFlowClose(raw, start, '[', ']')
		if err != nil {
			return 0, err
		}
		return closeOff + 1, nil
	}
	if valNode.Kind != yaml.ScalarNode {
		return 0, fmt.Errorf("unsupported non-flow value before 'name' in flow replica mapping")
	}
	keyStart, err := lineColOffset(raw, lineStarts, keyNode.Line, keyNode.Column)
	if err != nil {
		return 0, err
	}
	return findFlowValueEnd(raw, lineStarts, keyStart, keyNode, valNode)
}

func findFlowValueEnd(raw []byte, lineStarts []int, keyStart int, keyNode, valNode *yaml.Node) (int, error) {
	// Empty plain or explicitly tagged empty scalar: "{name: , ...}",
	// "{name: !!null , ...}", "{name: !!str , ...}", or bare implicit-null flow
	// key "{url: ..., name}".
	if isEmptyPlainOrTaggedScalar(valNode) {
		keyEnd, err := findKeyTokenEnd(raw, keyStart, keyNode, len(raw))
		if err != nil {
			return 0, err
		}
		// Look only across whitespace immediately after the key for ':'.
		i := keyEnd
		for i < len(raw) && isYAMLWhitespace(raw[i]) {
			i++
		}
		if i >= len(raw) || raw[i] != ':' {
			// Bare implicit-null flow entry without a colon (e.g. `{url: ..., name}`).
			return keyEnd, nil
		}
		afterColon := i + 1
		tagStart := afterColon
		for tagStart < len(raw) && isYAMLWhitespace(raw[tagStart]) {
			tagStart++
		}
		if tagEnd := findTagTokenEnd(raw, tagStart, len(raw)); tagEnd > tagStart {
			return tagEnd, nil
		}
		return afterColon, nil
	}

	valStart, err := lineColOffset(raw, lineStarts, valNode.Line, valNode.Column)
	if err != nil {
		return 0, err
	}
	scalarStart := skipYAMLTag(raw, valStart)
	switch {
	case valNode.Style&yaml.SingleQuotedStyle != 0:
		return findQuotedScalarEnd(raw, scalarStart, '\'')
	case valNode.Style&yaml.DoubleQuotedStyle != 0:
		return findQuotedScalarEnd(raw, scalarStart, '"')
	default:
		// Plain flow scalar may span multiple lines until a flow delimiter
		// (',', '}', ']') or a comment ('#' preceded by whitespace).
		lastNonWS := scalarStart
		for i := scalarStart; i < len(raw); {
			b := raw[i]
			if b == ',' || b == '}' || b == ']' {
				break
			}
			if b == '#' && i > scalarStart && isYAMLWhitespace(raw[i-1]) {
				break
			}
			if isYAMLWhitespace(b) {
				i++
				continue
			}
			i++
			lastNonWS = i
		}
		if lastNonWS <= scalarStart {
			return 0, fmt.Errorf("cannot locate plain flow scalar bounds")
		}
		return lastNonWS, nil
	}
}

func findKeyTokenEnd(raw []byte, keyStart int, keyNode *yaml.Node, limit int) (int, error) {
	if keyStart < 0 || keyStart >= limit {
		return 0, fmt.Errorf("key offset %d out of range", keyStart)
	}
	tokenStart := skipYAMLTag(raw, keyStart)
	switch {
	case keyNode.Style&yaml.SingleQuotedStyle != 0:
		return findQuotedScalarEnd(raw, tokenStart, '\'')
	case keyNode.Style&yaml.DoubleQuotedStyle != 0:
		return findQuotedScalarEnd(raw, tokenStart, '"')
	default:
		end := tokenStart
		for end < limit {
			b := raw[end]
			if b == ':' || b == ',' || b == '}' || b == ']' || isYAMLWhitespace(b) {
				break
			}
			end++
		}
		if end <= tokenStart {
			return 0, fmt.Errorf("cannot locate plain key %q bounds", keyNode.Value)
		}
		return end, nil
	}
}

func findBoundedColon(raw []byte, start, limit int) int {
	for i := start; i < limit; i++ {
		b := raw[i]
		if b == ':' {
			return i
		}
		if b == ' ' || b == '\t' {
			continue
		}
		break
	}
	return -1
}

// findTagTokenEnd returns the byte offset immediately after a YAML tag token
// starting at raw[start] (e.g. `!!str`, `!<tag:yaml.org,2002:str>`), bounded by
// limit. If raw[start] is not '!', it returns start unchanged.
func findTagTokenEnd(raw []byte, start, limit int) int {
	if start < 0 || start >= limit || raw[start] != '!' {
		return start
	}
	i := start + 1
	if i < limit && raw[i] == '<' {
		for i < limit && raw[i] != '>' {
			i++
		}
		if i < limit {
			i++
		}
		return i
	}
	for i < limit && !isYAMLWhitespace(raw[i]) && !isYAMLFlowIndicator(raw[i]) {
		i++
	}
	return i
}

// skipYAMLTag advances past an optional YAML tag (e.g. `!!str`, `!<tag:...>`)
// and any following whitespace to the start of the scalar/collection token.
func skipYAMLTag(raw []byte, off int) int {
	end := findTagTokenEnd(raw, off, len(raw))
	if end == off {
		return off
	}
	for end < len(raw) && isYAMLWhitespace(raw[end]) {
		end++
	}
	return end
}

func hasCommentInRange(raw []byte, start, end int) bool {
	if start < 0 {
		start = 0
	}
	if end > len(raw) {
		end = len(raw)
	}
	for i := start; i < end; i++ {
		if raw[i] == '#' && (i == 0 || isYAMLWhitespace(raw[i-1])) {
			return true
		}
	}
	return false
}

// findInlineCommentAfterToken returns the byte offset of a YAML `#` comment
// immediately following a closed token (such as a closing quote) with optional
// intervening horizontal whitespace within raw[start:limit], or -1 if none.
func findInlineCommentAfterToken(raw []byte, start, limit int) int {
	for i := start; i < limit; i++ {
		if raw[i] == '\r' || raw[i] == '\n' {
			break
		}
		if raw[i] == '#' {
			return i
		}
		if raw[i] != ' ' && raw[i] != '\t' {
			break
		}
	}
	return -1
}

// findInlineComment returns the byte offset of the first YAML `#` comment
// within raw[start:limit] (requiring preceding whitespace when past start, or
// immediately after ':' / whitespace), or -1 if none exists.
func findInlineComment(raw []byte, start, limit int) int {
	for i := start; i < limit; i++ {
		if raw[i] == '\r' || raw[i] == '\n' {
			break
		}
		if raw[i] == '#' && (i == 0 || raw[i-1] == ' ' || raw[i-1] == '\t') {
			return i
		}
	}
	return -1
}

func offsetToLine(lineStarts []int, off int) int {
	lo, hi := 0, len(lineStarts)-1
	for lo < hi {
		mid := (lo + hi + 1) / 2
		if lineStarts[mid] <= off {
			lo = mid
		} else {
			hi = mid - 1
		}
	}
	return lo + 1
}

func lineBounds(raw []byte, lineStarts []int, line int) (int, int) {
	start := lineStarts[line-1]
	if line == 1 && bytes.HasPrefix(raw, utf8BOM) {
		start += len(utf8BOM)
	}
	end := len(raw)
	if line < len(lineStarts) {
		end = lineStarts[line]
	}
	return start, end
}

func scanLineIndent(line []byte) (indent int, firstByte byte, blank bool) {
	for _, b := range line {
		if b == ' ' {
			indent++
			continue
		}
		if b == '\t' || b == '\r' || b == '\n' {
			if b == '\t' {
				indent++
				continue
			}
			return indent, 0, true
		}
		return indent, b, false
	}
	return indent, 0, true
}

func isOnlyHorizontalWhitespaceBefore(raw []byte, lineStarts []int, line, off int) bool {
	start, _ := lineBounds(raw, lineStarts, line)
	for i := start; i < off; i++ {
		if raw[i] != ' ' && raw[i] != '\t' {
			return false
		}
	}
	return true
}

func isOnlyHorizontalWhitespaceAfter(raw []byte, lineStarts []int, line, off int) bool {
	_, end := lineBounds(raw, lineStarts, line)
	for i := off; i < end; i++ {
		if raw[i] != ' ' && raw[i] != '\t' && raw[i] != '\r' && raw[i] != '\n' {
			return false
		}
	}
	return true
}

func deleteDecodedReplicaName(doc any, dbIndex int) error {
	repMap, err := findDecodedReplicaMap(doc, dbIndex, -1)
	if err != nil {
		return err
	}
	if _, exists := repMap["name"]; !exists {
		return fmt.Errorf("replica in db entry %d does not have 'name' key", dbIndex)
	}
	delete(repMap, "name")
	return nil
}
