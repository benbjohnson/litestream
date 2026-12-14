package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"text/tabwriter"

	"go.yaml.in/yaml/v3"
	yamlv2 "gopkg.in/yaml.v2"

	"github.com/benbjohnson/litestream"
	"github.com/benbjohnson/litestream/s3"
)

// DoctorCommand inspects a Litestream configuration for S3 region
// configuration risks (unpinned buckets, ambient AWS SDK region reliance,
// YAML-vs-URL region conflicts, and optional live S3 bucket region mismatches)
// and can optionally pin discovered regions in place with -fix.
type DoctorCommand struct {
	stdin  io.Reader
	stdout io.Writer
	stderr io.Writer
}

// DoctorReport is the structured output of `litestream doctor -json`.
type DoctorReport struct {
	ConfigPath string          `json:"config_path"`
	Findings   []DoctorFinding `json:"findings"`
	Fixed      bool            `json:"fixed,omitempty"`
}

// DoctorFinding describes the S3 region diagnosis for one configured replica.
type DoctorFinding struct {
	DBPath          string `json:"db_path"`
	ReplicaType     string `json:"replica_type,omitempty"`
	Bucket          string `json:"bucket,omitempty"`
	Status          string `json:"status"` // "ok", "warn", "error"
	EffectiveRegion string `json:"effective_region,omitempty"`
	RegionSource    string `json:"region_source,omitempty"`
	BucketRegion    string `json:"bucket_region,omitempty"`
	Message         string `json:"message,omitempty"`
	Suggestion      string `json:"suggestion,omitempty"`
	Fixed           bool   `json:"fixed,omitempty"`
}

type replicaFix struct {
	findingIndex int
	dbIndex      int
	legacyIndex  int // -1 for singular `replica`, >=0 for `replicas[i]`
	targetRegion string
}

type replicaSnapshot struct {
	dbIndex     int
	legacyIndex int
	bucket      string
	region      string
	endpoint    string
}

// Run executes the doctor command.
func (c *DoctorCommand) Run(ctx context.Context, args []string) error {
	stdin := c.stdin
	if stdin == nil {
		stdin = os.Stdin
	}
	stdout := c.stdout
	if stdout == nil {
		stdout = os.Stdout
	}
	stderr := c.stderr
	if stderr == nil {
		stderr = os.Stderr
	}

	fs := flag.NewFlagSet("litestream-doctor", flag.ContinueOnError)
	fs.SetOutput(stderr)
	configPath, noExpandEnv := registerConfigFlag(fs)
	checkS3 := fs.Bool("check-s3", false, "query S3 GetBucketLocation to verify actual bucket regions")
	fix := fs.Bool("fix", false, "write discovered explicit region: entries into the config file (implies -check-s3)")
	jsonOutput := fs.Bool("json", false, "output raw JSON")
	fs.Usage = c.Usage
	if err := fs.Parse(args); err != nil {
		return err
	} else if fs.NArg() != 0 {
		return fmt.Errorf("too many arguments")
	}

	resolvedPath, _ := resolveConfigPath(*configPath)
	isStdin := resolvedPath == stdinConfigPath
	if *fix {
		*checkS3 = true
		if isStdin {
			return fmt.Errorf("cannot use -fix with -config - (stdin)")
		}
	}

	expandEnv := !*noExpandEnv
	rawBytes, expandedPath, origInfo, err := readConfigSnapshot(resolvedPath, stdin, *fix)
	if err != nil {
		return err
	}

	cfg, err := ParseConfigNoLog(bytes.NewReader(rawBytes), expandEnv)
	if err != nil {
		return err
	}

	// Parse raw config with the same yaml.v2 decoder before global defaults are
	// propagated so replica-level `region:` is distinguished from global `region:`
	// identically for both files and stdin.
	rawCfg, err := unmarshalRawConfigV2(rawBytes, expandEnv)
	if err != nil {
		return err
	}

	var (
		sdkResolved bool
		sdkRegion   string
		sdkSource   string
		sdkErr      error
	)
	resolveSDK := func() (string, string, error) {
		if !sdkResolved {
			sdkRegion, sdkSource, sdkErr = s3.ResolveSDKRegion(ctx)
			sdkResolved = true
		}
		return sdkRegion, sdkSource, sdkErr
	}

	report := DoctorReport{
		ConfigPath: resolvedPath,
		Findings:   []DoctorFinding{},
	}
	var (
		fixes             []replicaFix
		hasUnfixableError bool
	)

	for dbIdx, dbCfg := range cfg.DBs {
		if dbCfg == nil {
			continue
		}
		dbPath := dbCfg.Path
		if dbPath == "" {
			dbPath = dbCfg.Dir
		}

		// Validate single-replica config shape to match NewDBFromConfig.
		if dbCfg.Replica != nil && len(dbCfg.Replicas) > 0 {
			report.Findings = append(report.Findings, DoctorFinding{
				DBPath:  dbPath,
				Status:  "error",
				Message: "cannot specify both 'replica' and deprecated 'replicas'",
			})
			hasUnfixableError = true
			continue
		}
		if dbCfg.Replica == nil && len(dbCfg.Replicas) == 0 {
			report.Findings = append(report.Findings, DoctorFinding{
				DBPath:  dbPath,
				Status:  "error",
				Message: "no replica configured",
			})
			hasUnfixableError = true
			continue
		}
		if len(dbCfg.Replicas) > 1 {
			report.Findings = append(report.Findings, DoctorFinding{
				DBPath:  dbPath,
				Status:  "error",
				Message: fmt.Sprintf("multiple replicas configured (%d); only one replica per database is supported", len(dbCfg.Replicas)),
			})
			hasUnfixableError = true
			continue
		}

		var rawDB *DBConfig
		if dbIdx < len(rawCfg.DBs) {
			rawDB = rawCfg.DBs[dbIdx]
		}

		var (
			repCfg      *ReplicaConfig
			rawRep      *ReplicaConfig
			legacyIndex int
		)
		if dbCfg.Replica != nil {
			repCfg = dbCfg.Replica
			if rawDB != nil {
				rawRep = rawDB.Replica
			}
			legacyIndex = -1
		} else {
			repCfg = dbCfg.Replicas[0]
			if rawDB != nil && len(rawDB.Replicas) > 0 {
				rawRep = rawDB.Replicas[0]
			}
			legacyIndex = 0
		}
		if repCfg == nil {
			report.Findings = append(report.Findings, DoctorFinding{
				DBPath:  dbPath,
				Status:  "error",
				Message: "replica entry is empty",
			})
			hasUnfixableError = true
			continue
		}

		// Reject malformed URLs before checking replica type so invalid S3 URLs
		// are never misclassified as healthy non-S3 replicas.
		if repCfg.URL != "" {
			if _, _, _, _, _, err := litestream.ParseReplicaURLWithQuery(repCfg.URL); err != nil {
				report.Findings = append(report.Findings, DoctorFinding{
					DBPath:  dbPath,
					Status:  "error",
					Message: fmt.Sprintf("invalid replica URL: %v", err),
				})
				hasUnfixableError = true
				continue
			}
		}

		repType := repCfg.ReplicaType()
		if repType != s3.ReplicaClientType {
			report.Findings = append(report.Findings, DoctorFinding{
				DBPath:      dbPath,
				ReplicaType: repType,
				Status:      "ok",
				Message:     "non-S3 replica",
			})
			continue
		}

		findingIdx := len(report.Findings)
		finding, fixTarget := diagnoseS3Replica(ctx, dbPath, repCfg, rawRep, cfg.Region, resolvedPath, isStdin, resolveSDK, *checkS3, findingIdx, dbIdx, legacyIndex)
		report.Findings = append(report.Findings, finding)
		if fixTarget != nil {
			fixes = append(fixes, *fixTarget)
		} else if finding.Status == "error" {
			hasUnfixableError = true
		}
	}

	if *fix && len(fixes) > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		if hasUnfixableError {
			if err := writeDoctorOutput(stdout, report, *jsonOutput); err != nil {
				return err
			}
			return fmt.Errorf("doctor aborted -fix because one or more replicas have unfixable errors")
		}

		beforeSnapshots, err := snapshotS3Replicas(cfg)
		if err != nil {
			return fmt.Errorf("snapshot config before fix: %w", err)
		}

		updated, err := applyYAMLRegionFixes(rawBytes, fixes)
		if err != nil {
			return fmt.Errorf("apply config fixes: %w", err)
		}

		if err := verifyFixedConfig(updated, expandEnv, beforeSnapshots, fixes); err != nil {
			return fmt.Errorf("verify updated config: %w", err)
		}

		if err := writeFileAtomicVerified(ctx, expandedPath, origInfo, rawBytes, updated); err != nil {
			return fmt.Errorf("write updated config: %w", err)
		}
		report.Fixed = true

		for _, fx := range fixes {
			f := &report.Findings[fx.findingIndex]
			f.Fixed = true
			f.Status = "ok"
			f.EffectiveRegion = fx.targetRegion
			f.RegionSource = "replica"
			f.Message = fmt.Sprintf("pinned region: %s in %s", fx.targetRegion, resolvedPath)
			f.Suggestion = ""
		}
	}

	if err := writeDoctorOutput(stdout, report, *jsonOutput); err != nil {
		return err
	}

	for _, f := range report.Findings {
		if f.Status == "error" {
			return fmt.Errorf("doctor found S3 region configuration errors")
		}
	}
	return nil
}

func diagnoseS3Replica(
	ctx context.Context,
	dbPath string,
	repCfg *ReplicaConfig,
	rawRep *ReplicaConfig,
	globalRegion string,
	configPath string,
	isStdin bool,
	resolveSDK func() (string, string, error),
	checkS3 bool,
	findingIndex, dbIndex, legacyIndex int,
) (DoctorFinding, *replicaFix) {
	finding := DoctorFinding{
		DBPath:      dbPath,
		ReplicaType: s3.ReplicaClientType,
		Status:      "ok",
	}

	client, err := NewS3ReplicaClientFromConfig(repCfg, nil)
	if err != nil {
		finding.Status = "error"
		finding.Message = fmt.Sprintf("invalid S3 replica config: %v", err)
		return finding, nil
	}
	finding.Bucket = client.Bucket

	rawReplicaRegion := ""
	if rawRep != nil {
		rawReplicaRegion = rawRep.Region
	}
	urlRegion := extractURLRegion(repCfg.URL)

	// Determine effective region and its source.
	switch {
	case rawReplicaRegion != "":
		finding.EffectiveRegion = client.Region
		finding.RegionSource = "replica"
	case globalRegion != "":
		finding.EffectiveRegion = client.Region
		finding.RegionSource = "global"
		if urlRegion != "" && urlRegion != globalRegion {
			finding.Status = "warn"
			finding.Message = fmt.Sprintf("inherited global region %q overrides URL region %q", globalRegion, urlRegion)
			finding.Suggestion = fmt.Sprintf("set 'region: %s' explicitly on the replica (or remove conflicting ?region= from URL)", urlRegion)
		}
	case client.Region != "":
		finding.EffectiveRegion = client.Region
		finding.RegionSource = "url"
	case client.Endpoint != "":
		finding.EffectiveRegion = s3.DefaultRegion
		finding.RegionSource = "custom-endpoint-default"
		finding.Message = "custom endpoint defaults to us-east-1"
		return finding, nil
	default:
		sdkRegion, sdkSource, sdkErr := resolveSDK()
		if sdkErr != nil {
			finding.Status = "error"
			finding.Message = fmt.Sprintf("cannot inspect AWS SDK region: %v", sdkErr)
			return finding, nil
		}
		if sdkRegion != "" {
			finding.EffectiveRegion = sdkRegion
			finding.RegionSource = sdkSource
			finding.Status = "warn"
			finding.Message = fmt.Sprintf("S3 region not pinned; uses %s=%s", sdkSource, sdkRegion)
		} else {
			finding.RegionSource = "bucket-discovery"
			finding.Status = "warn"
			finding.Message = "S3 region not pinned; relies on GetBucketLocation"
		}
		if isStdin {
			finding.Suggestion = "set 'region:' on the replica"
		} else {
			finding.Suggestion = fmt.Sprintf("run 'litestream doctor -config %s -fix' or set 'region:' on the replica", configPath)
		}
	}

	if !checkS3 || client.Endpoint != "" {
		return finding, nil
	}

	bucketRegion, err := client.LookupBucketRegion(ctx)
	if err != nil {
		finding.Status = "error"
		finding.Message = fmt.Sprintf("cannot verify bucket region via GetBucketLocation: %v", err)
		return finding, nil
	}
	finding.BucketRegion = bucketRegion

	if finding.EffectiveRegion != "" && finding.EffectiveRegion != bucketRegion {
		finding.Status = "error"
		finding.Message = fmt.Sprintf("region mismatch: effective %q (%s) != bucket %q", finding.EffectiveRegion, finding.RegionSource, bucketRegion)
		finding.Suggestion = fmt.Sprintf("set 'region: %s' on the replica", bucketRegion)
		return finding, &replicaFix{findingIndex: findingIndex, dbIndex: dbIndex, legacyIndex: legacyIndex, targetRegion: bucketRegion}
	}

	if finding.Status == "warn" {
		finding.Suggestion = fmt.Sprintf("set 'region: %s' on the replica", bucketRegion)
		return finding, &replicaFix{findingIndex: findingIndex, dbIndex: dbIndex, legacyIndex: legacyIndex, targetRegion: bucketRegion}
	}

	return finding, nil
}

func extractURLRegion(rawURL string) string {
	if rawURL == "" {
		return ""
	}
	_, host, _, query, _, err := litestream.ParseReplicaURLWithQuery(rawURL)
	if err != nil {
		return ""
	}
	if q := query.Get("region"); q != "" {
		return q
	}
	if strings.HasPrefix(host, "arn:") {
		return litestream.RegionFromS3ARN(host)
	}
	_, region, _, _ := s3.ParseHost(host)
	return region
}

func readConfigSnapshot(resolvedPath string, stdin io.Reader, requireWritableRegularFile bool) ([]byte, string, os.FileInfo, error) {
	if resolvedPath == stdinConfigPath {
		data, err := io.ReadAll(stdin)
		if err != nil {
			return nil, resolvedPath, nil, err
		}
		return data, resolvedPath, nil, nil
	}

	expandedPath, err := expand(resolvedPath)
	if err != nil {
		return nil, "", nil, err
	}

	var info os.FileInfo
	if requireWritableRegularFile {
		linfo, err := os.Lstat(expandedPath)
		if err != nil {
			return nil, "", nil, err
		}
		if linfo.Mode()&os.ModeSymlink != 0 {
			return nil, "", nil, fmt.Errorf("refusing to modify symlink %q with -fix; pass the target file path directly", resolvedPath)
		}
		if !linfo.Mode().IsRegular() {
			return nil, "", nil, fmt.Errorf("refusing to modify non-regular file %q with -fix", resolvedPath)
		}
		info = linfo
	} else {
		info, err = os.Stat(expandedPath)
		if err != nil {
			return nil, "", nil, err
		}
	}

	data, err := os.ReadFile(expandedPath)
	if err != nil {
		return nil, "", nil, err
	}
	return data, expandedPath, info, nil
}

func unmarshalRawConfigV2(raw []byte, expandEnv bool) (Config, error) {
	parseBytes := raw
	if expandEnv {
		parseBytes = []byte(expandConfigEnv(string(raw)))
	}
	var rawCfg Config
	if err := yamlv2.Unmarshal(parseBytes, &rawCfg); err != nil {
		return Config{}, err
	}
	return rawCfg, nil
}

// applyYAMLRegionFixes updates the raw YAML document in place using yaml.v3
// AST nodes so existing comments and unrelated $ENV_VAR placeholders are
// preserved. Multi-document YAML files, YAML aliases/merges, anchored region
// scalars, and templated region values are rejected rather than corrupted.
func applyYAMLRegionFixes(raw []byte, fixes []replicaFix) ([]byte, error) {
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	var doc yaml.Node
	if err := dec.Decode(&doc); err != nil {
		return nil, err
	}
	var extra yaml.Node
	if err := dec.Decode(&extra); err == nil {
		return nil, fmt.Errorf("refusing to rewrite multi-document YAML file with -fix")
	} else if !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("inspect YAML documents: %w", err)
	}
	if doc.Kind != yaml.DocumentNode || len(doc.Content) == 0 {
		return nil, fmt.Errorf("unexpected YAML document structure")
	}

	root := doc.Content[0]
	if root.Kind != yaml.MappingNode {
		return nil, fmt.Errorf("expected top-level YAML mapping")
	}
	dbsNode := findMappingValue(root, "dbs")
	if dbsNode == nil || dbsNode.Kind != yaml.SequenceNode {
		return nil, fmt.Errorf("no dbs sequence found in config")
	}

	for _, fix := range fixes {
		if fix.dbIndex < 0 || fix.dbIndex >= len(dbsNode.Content) {
			return nil, fmt.Errorf("db index %d out of range in YAML document", fix.dbIndex)
		}
		dbNode := dbsNode.Content[fix.dbIndex]
		if dbNode.Kind != yaml.MappingNode {
			return nil, fmt.Errorf("refusing to rewrite non-mapping db entry %d (aliases and templates are not modified automatically)", fix.dbIndex)
		}
		if findMappingValue(dbNode, "<<") != nil {
			return nil, fmt.Errorf("refusing to rewrite db entry %d using YAML merge key (<<)", fix.dbIndex)
		}

		var repNode *yaml.Node
		if fix.legacyIndex < 0 {
			repNode = findMappingValue(dbNode, "replica")
		} else {
			repsNode := findMappingValue(dbNode, "replicas")
			if repsNode == nil || repsNode.Kind != yaml.SequenceNode || fix.legacyIndex >= len(repsNode.Content) {
				return nil, fmt.Errorf("replicas[%d] not found in db entry %d", fix.legacyIndex, fix.dbIndex)
			}
			repNode = repsNode.Content[fix.legacyIndex]
		}
		if repNode == nil || repNode.Kind != yaml.MappingNode {
			return nil, fmt.Errorf("refusing to rewrite non-mapping replica in db entry %d (aliases and templates are not modified automatically)", fix.dbIndex)
		}
		if repNode.Anchor != "" {
			return nil, fmt.Errorf("refusing to rewrite anchored replica mapping in db entry %d", fix.dbIndex)
		}
		if findMappingValue(repNode, "<<") != nil {
			return nil, fmt.Errorf("refusing to rewrite replica using YAML merge key (<<) in db entry %d", fix.dbIndex)
		}

		if err := setMappingRegion(repNode, fix.targetRegion); err != nil {
			return nil, fmt.Errorf("db entry %d: %w", fix.dbIndex, err)
		}
	}

	var buf bytes.Buffer
	enc := yaml.NewEncoder(&buf)
	enc.SetIndent(2)
	if err := enc.Encode(&doc); err != nil {
		return nil, err
	}
	if err := enc.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func findMappingValue(mapping *yaml.Node, key string) *yaml.Node {
	if mapping == nil || mapping.Kind != yaml.MappingNode {
		return nil
	}
	for i := 0; i+1 < len(mapping.Content); i += 2 {
		if mapping.Content[i].Value == key {
			return mapping.Content[i+1]
		}
	}
	return nil
}

func setMappingRegion(mapping *yaml.Node, value string) error {
	for i := 0; i+1 < len(mapping.Content); i += 2 {
		if mapping.Content[i].Value == "region" {
			valNode := mapping.Content[i+1]
			if valNode.Kind != yaml.ScalarNode {
				return fmt.Errorf("refusing to overwrite non-scalar region value (aliases are not modified automatically)")
			}
			if valNode.Anchor != "" {
				return fmt.Errorf("refusing to overwrite anchored region value (&%s)", valNode.Anchor)
			}
			if strings.Contains(valNode.Value, "$") {
				return fmt.Errorf("refusing to overwrite templated region value %q; update the environment variable or pin region manually", valNode.Value)
			}
			valNode.Tag = "!!str"
			valNode.Value = value
			return nil
		}
	}
	mapping.Content = append(mapping.Content,
		&yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: "region"},
		&yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: value},
	)
	return nil
}

func snapshotS3Replicas(cfg Config) (map[[2]int]replicaSnapshot, error) {
	snaps := make(map[[2]int]replicaSnapshot)
	for dbIdx, dbCfg := range cfg.DBs {
		if dbCfg == nil {
			continue
		}
		var (
			repCfg      *ReplicaConfig
			legacyIndex int
		)
		if dbCfg.Replica != nil {
			repCfg = dbCfg.Replica
			legacyIndex = -1
		} else if len(dbCfg.Replicas) == 1 {
			repCfg = dbCfg.Replicas[0]
			legacyIndex = 0
		} else {
			continue
		}
		if repCfg == nil || repCfg.ReplicaType() != s3.ReplicaClientType {
			continue
		}
		client, err := NewS3ReplicaClientFromConfig(repCfg, nil)
		if err != nil {
			return nil, err
		}
		snaps[[2]int{dbIdx, legacyIndex}] = replicaSnapshot{
			dbIndex:     dbIdx,
			legacyIndex: legacyIndex,
			bucket:      client.Bucket,
			region:      client.Region,
			endpoint:    client.Endpoint,
		}
	}
	return snaps, nil
}

func verifyFixedConfig(updated []byte, expandEnv bool, before map[[2]int]replicaSnapshot, fixes []replicaFix) error {
	afterCfg, err := ParseConfigNoLog(bytes.NewReader(updated), expandEnv)
	if err != nil {
		return fmt.Errorf("reparse updated config: %w", err)
	}
	after, err := snapshotS3Replicas(afterCfg)
	if err != nil {
		return fmt.Errorf("inspect updated replicas: %w", err)
	}
	if len(after) != len(before) {
		return fmt.Errorf("updated config S3 replica count changed (%d -> %d)", len(before), len(after))
	}

	fixedTargets := make(map[[2]int]string, len(fixes))
	for _, fx := range fixes {
		fixedTargets[[2]int{fx.dbIndex, fx.legacyIndex}] = fx.targetRegion
	}

	for key, prev := range before {
		cur, ok := after[key]
		if !ok {
			return fmt.Errorf("replica %v missing after update", key)
		}
		if cur.bucket != prev.bucket || cur.endpoint != prev.endpoint {
			return fmt.Errorf("replica %v bucket/endpoint changed unexpectedly", key)
		}
		if wantRegion, isFixed := fixedTargets[key]; isFixed {
			if cur.region != wantRegion {
				return fmt.Errorf("replica %v region = %q after update, want %q", key, cur.region, wantRegion)
			}
		} else if cur.region != prev.region {
			return fmt.Errorf("unrelated replica %v region changed (%q -> %q)", key, prev.region, cur.region)
		}
	}
	return nil
}

func writeFileAtomicVerified(ctx context.Context, path string, origInfo os.FileInfo, expectedOriginal, data []byte) error {
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, ".litestream-doctor-*.tmp")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)

	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}

	// Recheck cancellation, file type/identity, permissions, and contents
	// immediately before applying permissions and renaming.
	if err := ctx.Err(); err != nil {
		return err
	}
	curInfo, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if curInfo.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("config file %q was replaced by a symlink during doctor run; aborting -fix", path)
	}
	if !curInfo.Mode().IsRegular() {
		return fmt.Errorf("config file %q is no longer a regular file; aborting -fix", path)
	}
	if !os.SameFile(origInfo, curInfo) {
		return fmt.Errorf("config file %q was replaced during doctor run; aborting -fix", path)
	}
	if curInfo.Mode().Perm() != origInfo.Mode().Perm() {
		return fmt.Errorf("config file %q permissions changed during doctor run; aborting -fix", path)
	}
	current, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	if !bytes.Equal(current, expectedOriginal) {
		return fmt.Errorf("config file %q changed during doctor run; aborting -fix", path)
	}

	if err := os.Chmod(tmpName, origInfo.Mode().Perm()); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return os.Rename(tmpName, path)
}

func writeDoctorOutput(w io.Writer, report DoctorReport, jsonOutput bool) error {
	if jsonOutput {
		out, err := json.MarshalIndent(report, "", "  ")
		if err != nil {
			return fmt.Errorf("marshal doctor report: %w", err)
		}
		_, err = fmt.Fprintln(w, string(out))
		return err
	}
	return printDoctorReport(w, report)
}

func printDoctorReport(w io.Writer, report DoctorReport) error {
	tw := tabwriter.NewWriter(w, 0, 8, 2, ' ', 0)
	if _, err := fmt.Fprintln(tw, "status\tpath\tbucket\tregion\tsource\tbucket_region\tnotes"); err != nil {
		return err
	}
	for _, f := range report.Findings {
		notes := f.Message
		if f.Suggestion != "" {
			if notes != "" {
				notes += " — " + f.Suggestion
			} else {
				notes = f.Suggestion
			}
		}
		if _, err := fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\t%s\n",
			strings.ToUpper(f.Status),
			f.DBPath,
			f.Bucket,
			f.EffectiveRegion,
			f.RegionSource,
			f.BucketRegion,
			notes,
		); err != nil {
			return err
		}
	}
	return tw.Flush()
}

// Usage prints the help screen to STDOUT.
func (c *DoctorCommand) Usage() {
	fmt.Printf(`
The doctor command inspects a Litestream configuration for S3 region
configuration issues (such as unpinned buckets relying on ambient AWS SDK
settings or cross-region mismatches) and can optionally pin discovered
regions with -fix.

Usage:

	litestream doctor [arguments]

Arguments:

	-config PATH
	    Specifies the configuration file. Use "-" to read from standard input.
	    Defaults to %s

	-check-s3
	    Query S3 GetBucketLocation to verify actual bucket regions and detect
	    cross-region mismatches.

	-fix
	    Pin discovered regions directly in the configuration file (implies
	    -check-s3). Preserves existing YAML comments and unrelated environment
	    variable placeholders; refuses multi-document files, symlinks, YAML
	    aliases/merges, and templated region values.

	-json
	    Output raw JSON instead of human-readable text.

	-no-expand-env
	    Disables environment variable expansion in configuration file.

Examples:

	$ litestream doctor -config /etc/litestream.yml
	$ litestream doctor -config /etc/litestream.yml -check-s3
	$ litestream doctor -config /etc/litestream.yml -fix
	$ litestream doctor -config /etc/litestream.yml -check-s3 -json

`[1:],
		DefaultConfigPath(),
	)
}
