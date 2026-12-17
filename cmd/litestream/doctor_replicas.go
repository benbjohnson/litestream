package main

import (
	"bytes"
	"fmt"

	"go.yaml.in/yaml/v3"
)

type replicasFix struct {
	findingIndex int
	dbIndex      int
}

// diagnoseDeprecatedReplicas produces a warning finding and a rewrite plan for
// a single-element deprecated `replicas:` sequence on a database entry.
func diagnoseDeprecatedReplicas(dbPath, replicaType, configPath string, isStdin bool, findingIndex, dbIndex int) (DoctorFinding, replicasFix) {
	suggestion := fmt.Sprintf("run 'litestream doctor -config %s -fix' or replace 'replicas:' with singular 'replica:'", configPath)
	if isStdin {
		suggestion = "replace 'replicas:' list with singular 'replica:'"
	}
	finding := DoctorFinding{
		DBPath:      dbPath,
		ReplicaType: replicaType,
		Status:      "warn",
		Message:     "deprecated 'replicas' list; use singular 'replica' instead",
		Suggestion:  suggestion,
	}
	return finding, replicasFix{
		findingIndex: findingIndex,
		dbIndex:      dbIndex,
	}
}

func findUniqueMappingEntry(mapping *yaml.Node, key string) (*yaml.Node, *yaml.Node, error) {
	if mapping == nil || mapping.Kind != yaml.MappingNode {
		return nil, nil, nil
	}
	var foundKey, foundVal *yaml.Node
	for i := 0; i+1 < len(mapping.Content); i += 2 {
		if mapping.Content[i].Value == key {
			if foundKey != nil {
				return nil, nil, fmt.Errorf("refusing to rewrite duplicate %q key", key)
			}
			foundKey = mapping.Content[i]
			foundVal = mapping.Content[i+1]
		}
	}
	return foundKey, foundVal, nil
}

// planReplicasRewriteEdits plans byte-span edits to rewrite a single-element
// `replicas:` sequence into a singular `replica:` mapping while preserving all
// untouched bytes (comments, formatting, $ENV_VAR placeholders, escaped literal
// dollar signs, and line endings).
func planReplicasRewriteEdits(raw []byte, lineStarts []int, dbsNode *yaml.Node, fix replicasFix) ([]byteSpanEdit, error) {
	if fix.dbIndex < 0 || fix.dbIndex >= len(dbsNode.Content) {
		return nil, fmt.Errorf("db index %d out of range in YAML document", fix.dbIndex)
	}
	dbNode := dbsNode.Content[fix.dbIndex]
	if dbNode.Kind != yaml.MappingNode {
		return nil, fmt.Errorf("refusing to rewrite non-mapping db entry %d (aliases and templates are not modified automatically)", fix.dbIndex)
	}
	if dbNode.Anchor != "" {
		return nil, fmt.Errorf("refusing to rewrite anchored db entry %d (&%s)", fix.dbIndex, dbNode.Anchor)
	}
	if findMappingValue(dbNode, "<<") != nil {
		return nil, fmt.Errorf("refusing to rewrite db entry %d using YAML merge key (<<)", fix.dbIndex)
	}
	if findMappingValue(dbNode, "replica") != nil {
		return nil, fmt.Errorf("refusing to rewrite db entry %d with both 'replica' and 'replicas'", fix.dbIndex)
	}

	replicasKey, replicasVal, err := findUniqueMappingEntry(dbNode, "replicas")
	if err != nil {
		return nil, fmt.Errorf("db entry %d: %w", fix.dbIndex, err)
	}
	if replicasKey == nil || replicasVal == nil {
		return nil, fmt.Errorf("replicas key not found in db entry %d", fix.dbIndex)
	}
	if replicasKey.Kind != yaml.ScalarNode || replicasKey.Anchor != "" || replicasKey.Style&(yaml.LiteralStyle|yaml.FoldedStyle) != 0 {
		return nil, fmt.Errorf("refusing to rewrite non-scalar or anchored 'replicas' key in db entry %d", fix.dbIndex)
	}
	if replicasVal.Kind != yaml.SequenceNode {
		return nil, fmt.Errorf("refusing to rewrite non-sequence 'replicas' in db entry %d (aliases and templates are not modified automatically)", fix.dbIndex)
	}
	if replicasVal.Anchor != "" {
		return nil, fmt.Errorf("refusing to rewrite anchored 'replicas' sequence in db entry %d (&%s)", fix.dbIndex, replicasVal.Anchor)
	}
	if len(replicasVal.Content) != 1 {
		return nil, fmt.Errorf("refusing to rewrite 'replicas' with %d entries in db entry %d", len(replicasVal.Content), fix.dbIndex)
	}

	if err := rejectYAMLAnchorsAliasesAndMerges(replicasVal, fmt.Sprintf("db entry %d replicas subtree", fix.dbIndex)); err != nil {
		return nil, err
	}

	repNode := replicasVal.Content[0]
	if repNode == nil || repNode.Kind != yaml.MappingNode {
		return nil, fmt.Errorf("refusing to rewrite non-mapping replica in db entry %d (aliases and templates are not modified automatically)", fix.dbIndex)
	}

	keyEdit, err := planReplicasKeyEdit(raw, lineStarts, replicasKey)
	if err != nil {
		return nil, fmt.Errorf("db entry %d: %w", fix.dbIndex, err)
	}

	var seqEdits []byteSpanEdit
	if replicasVal.Style&yaml.FlowStyle != 0 {
		seqEdits, err = planFlowReplicasSequenceEdits(raw, lineStarts, replicasVal, repNode)
	} else {
		seqEdits, err = planBlockReplicasSequenceEdits(raw, lineStarts, replicasKey, replicasVal)
	}
	if err != nil {
		return nil, fmt.Errorf("db entry %d: %w", fix.dbIndex, err)
	}

	edits := make([]byteSpanEdit, 0, 1+len(seqEdits))
	edits = append(edits, keyEdit)
	edits = append(edits, seqEdits...)
	return edits, nil
}

func planReplicasKeyEdit(raw []byte, lineStarts []int, keyNode *yaml.Node) (byteSpanEdit, error) {
	start, err := lineColOffset(raw, lineStarts, keyNode.Line, keyNode.Column)
	if err != nil {
		return byteSpanEdit{}, err
	}
	switch {
	case keyNode.Style&yaml.SingleQuotedStyle != 0:
		const want = "'replicas'"
		if !bytes.HasPrefix(raw[start:], []byte(want)) {
			return byteSpanEdit{}, fmt.Errorf("expected single-quoted 'replicas' key")
		}
		return byteSpanEdit{start: start, end: start + len(want), replacement: "'replica'"}, nil
	case keyNode.Style&yaml.DoubleQuotedStyle != 0:
		const want = `"replicas"`
		if !bytes.HasPrefix(raw[start:], []byte(want)) {
			return byteSpanEdit{}, fmt.Errorf("expected double-quoted \"replicas\" key")
		}
		return byteSpanEdit{start: start, end: start + len(want), replacement: `"replica"`}, nil
	default:
		const want = "replicas"
		if !bytes.HasPrefix(raw[start:], []byte(want)) {
			return byteSpanEdit{}, fmt.Errorf("expected plain replicas key")
		}
		return byteSpanEdit{start: start, end: start + len(want), replacement: "replica"}, nil
	}
}

func planBlockReplicasSequenceEdits(raw []byte, lineStarts []int, keyNode, seqNode *yaml.Node) ([]byteSpanEdit, error) {
	if seqNode.Line <= keyNode.Line {
		return nil, fmt.Errorf("unexpected block sequence on same line as 'replicas' key")
	}
	dashOff, err := lineColOffset(raw, lineStarts, seqNode.Line, seqNode.Column)
	if err != nil {
		return nil, err
	}
	if dashOff >= len(raw) || raw[dashOff] != '-' {
		return nil, fmt.Errorf("expected '-' at block replicas sequence item")
	}
	if dashOff+1 >= len(raw) {
		return nil, fmt.Errorf("unexpected end of file after '-' in replicas sequence")
	}

	next := raw[dashOff+1]
	switch next {
	case ' ', '\r', '\n':
	default:
		return nil, fmt.Errorf("refusing to rewrite block sequence item with unsupported character after '-'")
	}

	// If the line containing '-' has only whitespace after '-', remove the
	// entire line cleanly so we don't leave a blank trailing-whitespace line.
	lineEnd := len(raw)
	if seqNode.Line < len(lineStarts) {
		lineEnd = lineStarts[seqNode.Line]
	}
	onlyWhitespaceAfterDash := true
	for i := dashOff + 1; i < lineEnd; i++ {
		if raw[i] != ' ' && raw[i] != '\t' && raw[i] != '\r' && raw[i] != '\n' {
			onlyWhitespaceAfterDash = false
			break
		}
	}
	if onlyWhitespaceAfterDash && seqNode.Line < len(lineStarts) {
		return []byteSpanEdit{{
			start:       lineStarts[seqNode.Line-1],
			end:         lineEnd,
			replacement: "",
		}}, nil
	}

	return []byteSpanEdit{{
		start:       dashOff,
		end:         dashOff + 1,
		replacement: " ",
	}}, nil
}

func planFlowReplicasSequenceEdits(raw []byte, lineStarts []int, seqNode, repNode *yaml.Node) ([]byteSpanEdit, error) {
	openOff, err := lineColOffset(raw, lineStarts, seqNode.Line, seqNode.Column)
	if err != nil {
		return nil, err
	}
	if openOff >= len(raw) || raw[openOff] != '[' {
		return nil, fmt.Errorf("expected '[' at flow replicas sequence")
	}
	if repNode.Style&yaml.FlowStyle == 0 {
		return nil, fmt.Errorf("refusing to rewrite non-flow mapping inside flow replicas sequence")
	}

	elemStartOff, err := lineColOffset(raw, lineStarts, repNode.Line, repNode.Column)
	if err != nil {
		return nil, err
	}
	if elemStartOff <= openOff || elemStartOff >= len(raw) || raw[elemStartOff] != '{' {
		return nil, fmt.Errorf("refusing to rewrite implicit mapping inside flow replicas sequence")
	}

	elemEndOff, err := findMatchingFlowClose(raw, elemStartOff, '{', '}')
	if err != nil {
		return nil, err
	}

	// Scan from elemEndOff+1 to the closing ']', allowing whitespace, comments,
	// and at most one trailing comma.
	trailingCommaOff := -1
	closeOff := -1
	for i := elemEndOff + 1; i < len(raw); {
		b := raw[i]
		switch b {
		case ' ', '\t', '\r', '\n':
			i++
		case '#':
			for i < len(raw) && raw[i] != '\n' {
				i++
			}
		case ',':
			if trailingCommaOff >= 0 {
				return nil, fmt.Errorf("unexpected extra comma in flow replicas sequence")
			}
			trailingCommaOff = i
			i++
		case ']':
			closeOff = i
			i = len(raw)
		default:
			return nil, fmt.Errorf("unexpected token %q before closing ']' in flow replicas sequence", b)
		}
	}
	if closeOff < 0 {
		return nil, fmt.Errorf("unterminated flow replicas sequence")
	}

	openReplacement := ""
	if openOff > 0 && raw[openOff-1] == ':' {
		openReplacement = " "
	}
	edits := []byteSpanEdit{
		{start: openOff, end: openOff + 1, replacement: openReplacement},
		{start: closeOff, end: closeOff + 1, replacement: ""},
	}
	if trailingCommaOff >= 0 {
		commaReplacement := ""
		if trailingCommaOff+1 < len(raw) && raw[trailingCommaOff+1] == '#' && (trailingCommaOff == 0 || !isYAMLWhitespace(raw[trailingCommaOff-1])) {
			commaReplacement = " "
		}
		edits = append(edits, byteSpanEdit{start: trailingCommaOff, end: trailingCommaOff + 1, replacement: commaReplacement})
	}
	return edits, nil
}

func findMatchingFlowClose(raw []byte, start int, openCh, closeCh byte) (int, error) {
	if start < 0 || start >= len(raw) || raw[start] != openCh {
		return -1, fmt.Errorf("expected %q at flow start", openCh)
	}
	depth := 0
	inPlainScalar := false
	for i := start; i < len(raw); {
		b := raw[i]
		switch {
		case b == '\'' && !inPlainScalar:
			i++
			for i < len(raw) {
				if raw[i] == '\'' {
					if i+1 < len(raw) && raw[i+1] == '\'' {
						i += 2
						continue
					}
					i++
					break
				}
				i++
			}
		case b == '"' && !inPlainScalar:
			i++
			for i < len(raw) {
				if raw[i] == '\\' {
					i += 2
					continue
				}
				if raw[i] == '"' {
					i++
					break
				}
				i++
			}
		case b == '#' && (!inPlainScalar || i == 0 || isYAMLWhitespace(raw[i-1])):
			for i < len(raw) && raw[i] != '\n' {
				i++
			}
			inPlainScalar = false
		case b == openCh:
			depth++
			inPlainScalar = false
			i++
		case b == closeCh:
			depth--
			inPlainScalar = false
			if depth == 0 {
				return i, nil
			}
			i++
		case b == '{' || b == '}' || b == '[' || b == ']' || b == ',':
			inPlainScalar = false
			i++
		case b == ':':
			if !inPlainScalar || i+1 >= len(raw) || isYAMLWhitespace(raw[i+1]) || isYAMLFlowIndicator(raw[i+1]) {
				inPlainScalar = false
			}
			i++
		case isYAMLWhitespace(b):
			i++
		default:
			inPlainScalar = true
			i++
		}
	}
	return -1, fmt.Errorf("unterminated flow collection starting with %q", openCh)
}

func isYAMLWhitespace(b byte) bool {
	return b == ' ' || b == '\t' || b == '\r' || b == '\n'
}

func isYAMLFlowIndicator(b byte) bool {
	return b == ',' || b == '[' || b == ']' || b == '{' || b == '}'
}

func rejectYAMLAnchorsAliasesAndMerges(node *yaml.Node, contextLabel string) error {
	if node == nil {
		return nil
	}
	if node.Kind == yaml.AliasNode {
		return fmt.Errorf("refusing to rewrite %s containing YAML alias (*%s)", contextLabel, node.Value)
	}
	if node.Anchor != "" {
		return fmt.Errorf("refusing to rewrite %s containing YAML anchor (&%s)", contextLabel, node.Anchor)
	}
	if node.Tag == "!!merge" {
		return fmt.Errorf("refusing to rewrite %s containing YAML merge key (<<)", contextLabel)
	}
	if node.Kind == yaml.MappingNode {
		for i := 0; i+1 < len(node.Content); i += 2 {
			key := node.Content[i]
			if key.Value == "<<" || key.Tag == "!!merge" {
				return fmt.Errorf("refusing to rewrite %s containing YAML merge key (<<)", contextLabel)
			}
		}
	}
	for _, child := range node.Content {
		if err := rejectYAMLAnchorsAliasesAndMerges(child, contextLabel); err != nil {
			return err
		}
	}
	return nil
}

func migrateDecodedReplicasToReplica(doc any, dbIndex int) error {
	root, ok := doc.(map[any]any)
	if !ok {
		return fmt.Errorf("unexpected root YAML type %T", doc)
	}
	dbs, ok := root["dbs"].([]any)
	if !ok || dbIndex < 0 || dbIndex >= len(dbs) {
		return fmt.Errorf("db index %d not found in decoded YAML", dbIndex)
	}
	dbMap, ok := dbs[dbIndex].(map[any]any)
	if !ok {
		return fmt.Errorf("db entry %d is not a mapping", dbIndex)
	}
	if _, hasReplica := dbMap["replica"]; hasReplica {
		return fmt.Errorf("db entry %d already has singular 'replica' key", dbIndex)
	}
	reps, ok := dbMap["replicas"].([]any)
	if !ok || len(reps) != 1 {
		return fmt.Errorf("db entry %d does not have a single-element 'replicas' sequence", dbIndex)
	}
	dbMap["replica"] = reps[0]
	delete(dbMap, "replicas")
	return nil
}

func verifyMigratedReplicas(afterCfg Config, replicasFixes []replicasFix) error {
	for _, fx := range replicasFixes {
		if fx.dbIndex < 0 || fx.dbIndex >= len(afterCfg.DBs) || afterCfg.DBs[fx.dbIndex] == nil {
			return fmt.Errorf("db entry %d missing after replicas migration", fx.dbIndex)
		}
		dbCfg := afterCfg.DBs[fx.dbIndex]
		if dbCfg.Replica == nil || len(dbCfg.Replicas) != 0 {
			return fmt.Errorf("db entry %d was not migrated to singular replica", fx.dbIndex)
		}
	}
	return nil
}
