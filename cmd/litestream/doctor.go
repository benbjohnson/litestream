package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"text/tabwriter"

	"go.yaml.in/yaml/v3"

	"github.com/benbjohnson/litestream"
	"github.com/benbjohnson/litestream/s3"
)

// DoctorCommand inspects a Litestream configuration for S3 region
// configuration risks (unpinned buckets, ambient AWS SDK region reliance,
// YAML-vs-URL region conflicts, and optional live S3 bucket region mismatches)
// and can optionally pin discovered regions in place with -fix.
type DoctorCommand struct {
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
	ReplicaType     string `json:"replica_type"`
	Bucket          string `json:"bucket,omitempty"`
	Status          string `json:"status"` // "ok", "warn", "error"
	EffectiveRegion string `json:"effective_region,omitempty"`
	RegionSource    string `json:"region_source,omitempty"`
	BucketRegion    string `json:"bucket_region,omitempty"`
	Message         string `json:"message,omitempty"`
	Suggestion      string `json:"suggestion,omitempty"`
	Fixed           bool   `json:"fixed,omitempty"`
}

type replicaLocation struct {
	dbIndex      int
	legacyIndex  int // -1 for singular `replica`, >=0 for `replicas[i]`
	targetRegion string
}

// Run executes the doctor command.
func (c *DoctorCommand) Run(ctx context.Context, args []string) error {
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
	if *fix {
		*checkS3 = true
		if resolvedPath == stdinConfigPath {
			return fmt.Errorf("cannot use -fix with -config - (stdin)")
		}
	}

	expandEnv := !*noExpandEnv
	var (
		cfg Config
		err error
	)
	if resolvedPath == stdinConfigPath {
		cfg, err = ParseConfigNoLog(os.Stdin, expandEnv)
	} else {
		cfg, err = ReadConfigNoLog(resolvedPath, expandEnv)
	}
	if err != nil {
		return err
	}

	// Also parse raw config before global defaults are merged so we can
	// distinguish replica-level `region:` from inherited global `region:`.
	rawCfg, rawBytes, fileMode, err := readRawConfig(resolvedPath, expandEnv)
	if err != nil {
		return err
	}

	sdkRegion, sdkSource, sdkErr := s3.ResolveSDKRegion(ctx)

	report := DoctorReport{ConfigPath: resolvedPath}
	var fixes []replicaLocation

	for dbIdx, dbCfg := range cfg.DBs {
		var rawDB *DBConfig
		if dbIdx < len(rawCfg.DBs) {
			rawDB = rawCfg.DBs[dbIdx]
		}

		// Collect replicas (singular or legacy slice).
		type replicaEntry struct {
			cfg         *ReplicaConfig
			raw         *ReplicaConfig
			legacyIndex int
		}
		var entries []replicaEntry
		if dbCfg.Replica != nil {
			var rawRep *ReplicaConfig
			if rawDB != nil {
				rawRep = rawDB.Replica
			}
			entries = append(entries, replicaEntry{cfg: dbCfg.Replica, raw: rawRep, legacyIndex: -1})
		}
		for i, rep := range dbCfg.Replicas {
			var rawRep *ReplicaConfig
			if rawDB != nil && i < len(rawDB.Replicas) {
				rawRep = rawDB.Replicas[i]
			}
			entries = append(entries, replicaEntry{cfg: rep, raw: rawRep, legacyIndex: i})
		}

		dbPath := dbCfg.Path
		if dbPath == "" {
			dbPath = dbCfg.Dir
		}

		for _, entry := range entries {
			repType := entry.cfg.ReplicaType()
			if repType != s3.ReplicaClientType {
				report.Findings = append(report.Findings, DoctorFinding{
					DBPath:      dbPath,
					ReplicaType: repType,
					Status:      "ok",
					Message:     "non-S3 replica",
				})
				continue
			}

			finding, fixLoc := diagnoseS3Replica(ctx, dbPath, entry.cfg, entry.raw, cfg.Region, resolvedPath, sdkRegion, sdkSource, sdkErr, *checkS3, dbIdx, entry.legacyIndex)
			report.Findings = append(report.Findings, finding)
			if fixLoc != nil {
				fixes = append(fixes, *fixLoc)
			}
		}
	}

	if *fix && len(fixes) > 0 {
		updated, err := applyYAMLRegionFixes(rawBytes, fixes)
		if err != nil {
			return fmt.Errorf("apply config fixes: %w", err)
		}
		if err := writeFileAtomic(resolvedPath, updated, fileMode); err != nil {
			return fmt.Errorf("write updated config: %w", err)
		}
		report.Fixed = true

		for i := range report.Findings {
			f := &report.Findings[i]
			if f.ReplicaType != s3.ReplicaClientType || f.BucketRegion == "" {
				continue
			}
			if f.Status == "warn" || f.Status == "error" {
				f.Fixed = true
				f.Status = "ok"
				f.EffectiveRegion = f.BucketRegion
				f.RegionSource = "replica"
				f.Message = fmt.Sprintf("pinned region: %s in %s", f.BucketRegion, resolvedPath)
				f.Suggestion = ""
			}
		}
	}

	if *jsonOutput {
		out, err := json.MarshalIndent(report, "", "  ")
		if err != nil {
			return fmt.Errorf("marshal doctor report: %w", err)
		}
		fmt.Fprintln(stdout, string(out))
	} else {
		printDoctorReport(stdout, report)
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
	sdkRegion, sdkSource string,
	sdkErr error,
	checkS3 bool,
	dbIndex, legacyIndex int,
) (DoctorFinding, *replicaLocation) {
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
		// Unpinned AWS S3 replica.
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
		finding.Suggestion = fmt.Sprintf("run 'litestream doctor -config %s -fix' or set 'region:' on the replica", configPath)
	}

	if !checkS3 || client.Endpoint != "" {
		return finding, nil
	}

	bucketRegion, err := client.LookupBucketRegion(ctx)
	if err != nil {
		finding.Status = "error"
		finding.Message = fmt.Sprintf("cannot lookup bucket region: %v", err)
		return finding, nil
	}
	finding.BucketRegion = bucketRegion

	if finding.EffectiveRegion != "" && finding.EffectiveRegion != bucketRegion {
		finding.Status = "error"
		finding.Message = fmt.Sprintf("region mismatch: effective %q (%s) != bucket %q", finding.EffectiveRegion, finding.RegionSource, bucketRegion)
		finding.Suggestion = fmt.Sprintf("set 'region: %s' on the replica", bucketRegion)
		return finding, &replicaLocation{dbIndex: dbIndex, legacyIndex: legacyIndex, targetRegion: bucketRegion}
	}

	if finding.Status == "warn" {
		finding.Suggestion = fmt.Sprintf("set 'region: %s' on the replica", bucketRegion)
		return finding, &replicaLocation{dbIndex: dbIndex, legacyIndex: legacyIndex, targetRegion: bucketRegion}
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

func readRawConfig(configPath string, expandEnv bool) (Config, []byte, os.FileMode, error) {
	var (
		data []byte
		mode os.FileMode = 0o600
		err  error
	)
	if configPath == stdinConfigPath {
		return Config{}, nil, mode, nil
	}
	info, err := os.Stat(configPath)
	if err != nil {
		return Config{}, nil, mode, err
	}
	mode = info.Mode().Perm()
	data, err = os.ReadFile(configPath)
	if err != nil {
		return Config{}, nil, mode, err
	}
	parseBytes := data
	if expandEnv {
		parseBytes = []byte(expandConfigEnv(string(data)))
	}
	var rawCfg Config
	if err := yaml.Unmarshal(parseBytes, &rawCfg); err != nil {
		return Config{}, nil, mode, err
	}
	return rawCfg, data, mode, nil
}

// applyYAMLRegionFixes updates the raw YAML document in place using yaml.v3
// AST nodes so existing comments, formatting, and $ENV_VAR placeholders are
// preserved.
func applyYAMLRegionFixes(raw []byte, fixes []replicaLocation) ([]byte, error) {
	var doc yaml.Node
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		return nil, err
	}
	if doc.Kind != yaml.DocumentNode || len(doc.Content) == 0 {
		return nil, fmt.Errorf("unexpected YAML document structure")
	}
	root := doc.Content[0]
	dbsNode := findMappingValue(root, "dbs")
	if dbsNode == nil || dbsNode.Kind != yaml.SequenceNode {
		return nil, fmt.Errorf("no dbs sequence found in config")
	}

	for _, fix := range fixes {
		if fix.dbIndex < 0 || fix.dbIndex >= len(dbsNode.Content) {
			continue
		}
		dbNode := dbsNode.Content[fix.dbIndex]
		var repNode *yaml.Node
		if fix.legacyIndex < 0 {
			repNode = findMappingValue(dbNode, "replica")
		} else {
			repsNode := findMappingValue(dbNode, "replicas")
			if repsNode != nil && repsNode.Kind == yaml.SequenceNode && fix.legacyIndex < len(repsNode.Content) {
				repNode = repsNode.Content[fix.legacyIndex]
			}
		}
		if repNode == nil || repNode.Kind != yaml.MappingNode {
			continue
		}
		setMappingString(repNode, "region", fix.targetRegion)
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

func setMappingString(mapping *yaml.Node, key, value string) {
	for i := 0; i+1 < len(mapping.Content); i += 2 {
		if mapping.Content[i].Value == key {
			mapping.Content[i+1].Kind = yaml.ScalarNode
			mapping.Content[i+1].Tag = "!!str"
			mapping.Content[i+1].Value = value
			return
		}
	}
	mapping.Content = append(mapping.Content,
		&yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: key},
		&yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: value},
	)
}

func writeFileAtomic(path string, data []byte, mode os.FileMode) error {
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, ".litestream-doctor-*.tmp")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)

	if err := tmp.Chmod(mode); err != nil {
		_ = tmp.Close()
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmpName, path)
}

func printDoctorReport(w io.Writer, report DoctorReport) {
	tw := tabwriter.NewWriter(w, 0, 8, 2, ' ', 0)
	defer tw.Flush()

	fmt.Fprintln(tw, "status\tpath\tbucket\tregion\tsource\tbucket_region\tnotes")
	for _, f := range report.Findings {
		notes := f.Message
		if f.Suggestion != "" {
			if notes != "" {
				notes += " — " + f.Suggestion
			} else {
				notes = f.Suggestion
			}
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\t%s\n",
			strings.ToUpper(f.Status),
			f.DBPath,
			f.Bucket,
			f.EffectiveRegion,
			f.RegionSource,
			f.BucketRegion,
			notes,
		)
	}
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
	    -check-s3). Preserves existing YAML comments and environment variable
	    placeholders.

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
